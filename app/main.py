import asyncio
import contextlib
import os
import time
from contextlib import asynccontextmanager

import orjson
from fastapi import Depends, FastAPI, Query, Response, status
from fastapi.responses import ORJSONResponse
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.cache import (
    close_redis,
    enqueue_user,
    enqueue_users_bulk,
    get_cached_users_page,
    get_queue_length,
    get_redis,
    set_cached_users_page,
    start_enqueue_batcher,
    stop_enqueue_batcher,
)
from app.database import AsyncSessionLocal, Base, engine, get_db
from app.models import User
from app.schemas import (
    UserBulkCreate,
    UserBulkQueuedResponse,
    UserCreate,
    UserQueuedResponse,
    UserResponse,
)
from app.worker import run_worker_loop

ENABLE_INLINE_WORKER = os.getenv("ENABLE_INLINE_WORKER", "true").lower() == "true"
L1_CACHE_TTL_SECONDS = 3.0
L1_MAX_ENTRIES = 500

_page_locks: dict[tuple[int, int], asyncio.Lock] = {}
_l1_cache: dict[tuple[int, int], tuple[float, bytes]] = {}


def _get_l1_page(cache_key: tuple[int, int]) -> bytes | None:
    entry = _l1_cache.get(cache_key)
    if entry is not None and entry[0] > time.monotonic():
        return entry[1]
    return None


def _set_l1_page(cache_key: tuple[int, int], payload: bytes) -> None:
    if len(_l1_cache) >= L1_MAX_ENTRIES:
        _l1_cache.pop(next(iter(_l1_cache)))
    _l1_cache[cache_key] = (time.monotonic() + L1_CACHE_TTL_SECONDS, payload)


def _get_page_lock(cache_key: tuple[int, int]) -> asyncio.Lock:
    lock = _page_locks.get(cache_key)
    if lock is None:
        lock = asyncio.Lock()
        _page_locks[cache_key] = lock
    return lock


@asynccontextmanager
async def lifespan(_app: FastAPI):
    """Initialize DB tables, verify Redis, and manage background workers."""
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)

    await get_redis().ping()
    start_enqueue_batcher()

    stop_event = asyncio.Event()
    worker_task = None
    if ENABLE_INLINE_WORKER:
        worker_task = asyncio.create_task(run_worker_loop(stop_event))

    try:
        yield
    finally:
        await stop_enqueue_batcher()
        stop_event.set()
        if worker_task is not None:
            with contextlib.suppress(asyncio.TimeoutError):
                await asyncio.wait_for(worker_task, timeout=10.0)
        await close_redis()
        await engine.dispose()


app = FastAPI(
    title="User Management API",
    default_response_class=ORJSONResponse,
    lifespan=lifespan,
)


@app.get("/")
async def root():
    return {"message": "User Management API is running"}


@app.get("/health")
async def health(db: AsyncSession = Depends(get_db)):
    """Inspect PostgreSQL row count and pending Redis write queue depth."""
    total_users = await db.scalar(select(func.count()).select_from(User))
    queued_writes = await get_queue_length()
    return {
        "status": "ok",
        "total_users_in_db": int(total_users or 0),
        "queued_writes": queued_writes,
    }


# API 1: Create User (Queued in Redis -> Batched into PostgreSQL)
@app.post(
    "/users",
    status_code=status.HTTP_202_ACCEPTED,
    responses={202: {"model": UserQueuedResponse}},
)
async def create_user(user: UserCreate):
    await enqueue_user(user.name, user.email)
    return ORJSONResponse(
        status_code=status.HTTP_202_ACCEPTED,
        content={
            "status": "queued",
            "message": "User accepted for creation",
            "email": user.email,
        },
    )


# API 1B: Bulk Create Users (Single-call multi-user ingestion)
@app.post(
    "/users/bulk",
    status_code=status.HTTP_202_ACCEPTED,
    responses={202: {"model": UserBulkQueuedResponse}},
)
async def create_users_bulk(payload: UserBulkCreate):
    queued_count = await enqueue_users_bulk([(u.name, u.email) for u in payload.users])
    return ORJSONResponse(
        status_code=status.HTTP_202_ACCEPTED,
        content={
            "status": "queued",
            "queued_count": queued_count,
        },
    )


# API 2: Get Users (Cursor Pagination + L1 RAM Cache + L2 Redis Cache + Edge Cache Headers)
@app.get("/users", response_model=list[UserResponse])
async def get_users(
    after_id: int = Query(0, ge=0, description="Return users with id greater than this value"),
    limit: int = Query(20, ge=1, le=100, description="Maximum number of users to return"),
):
    cache_headers = {"Cache-Control": "public, max-age=5"}
    cache_key = (after_id, limit)
    l1_bytes = _get_l1_page(cache_key)
    if l1_bytes is not None:
        return Response(content=l1_bytes, media_type="application/json", headers=cache_headers)

    cached_bytes = await get_cached_users_page(after_id, limit)
    if cached_bytes is not None:
        _set_l1_page(cache_key, cached_bytes)
        return Response(content=cached_bytes, media_type="application/json", headers=cache_headers)

    async with _get_page_lock(cache_key):
        l1_bytes = _get_l1_page(cache_key)
        if l1_bytes is not None:
            return Response(content=l1_bytes, media_type="application/json", headers=cache_headers)

        cached_bytes = await get_cached_users_page(after_id, limit)
        if cached_bytes is not None:
            _set_l1_page(cache_key, cached_bytes)
            return Response(content=cached_bytes, media_type="application/json", headers=cache_headers)

        async with AsyncSessionLocal() as db:
            stmt = (
                select(User)
                .where(User.id > after_id)
                .order_by(User.id)
                .limit(limit)
            )
            result = await db.execute(stmt)
            users = result.scalars().all()

        payload = orjson.dumps(
            [{"id": u.id, "name": u.name, "email": u.email} for u in users]
        )
        await set_cached_users_page(after_id, limit, payload)
        _set_l1_page(cache_key, payload)
        return Response(content=payload, media_type="application/json", headers=cache_headers)
