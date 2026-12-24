import asyncio
import contextlib
import os
from typing import Optional

import orjson
from dotenv import load_dotenv
from redis.asyncio import BlockingConnectionPool, Redis

load_dotenv(override=True)

REDIS_URL = os.getenv("REDIS_URL", "redis://127.0.0.1:6379/0")
USERS_QUEUE_KEY = "users:write_queue"
USERS_CACHE_PREFIX = "users:page:"
CACHE_TTL_SECONDS = 30

# Atomic batch pop compatible with Redis 3.0+ (avoids Streams/UNLINK from newer versions)
_POP_BATCH_LUA = """
local items = redis.call('LRANGE', KEYS[1], 0, tonumber(ARGV[1]) - 1)
if #items > 0 then
    redis.call('LTRIM', KEYS[1], tonumber(ARGV[1]), -1)
end
return items
"""

_pool: Optional[BlockingConnectionPool] = None
_redis: Optional[Redis] = None
_ENQUEUE_BATCH_MAX = 128
_ENQUEUE_BATCH_WAIT_S = 0.002
_enqueue_buffer: list[tuple[bytes, asyncio.Future[None]]] = []
_enqueue_wakeup: Optional[asyncio.Event] = None
_enqueue_task: Optional[asyncio.Task] = None
_enqueue_stop: Optional[asyncio.Event] = None


def get_redis() -> Redis:
    """Return a shared async Redis client backed by a blocking connection pool."""
    global _pool, _redis
    if _redis is None:
        _pool = BlockingConnectionPool.from_url(
            REDIS_URL,
            max_connections=30,
            timeout=20,
            decode_responses=False,
            protocol=2,
            lib_name=None,
            lib_version=None,
        )
        _redis = Redis(connection_pool=_pool)
    return _redis


async def _flush_enqueue_buffer() -> None:
    if not _enqueue_buffer:
        return
    batch = _enqueue_buffer[:_ENQUEUE_BATCH_MAX]
    del _enqueue_buffer[:_ENQUEUE_BATCH_MAX]
    payloads = [item[0] for item in batch]
    futures = [item[1] for item in batch]
    try:
        await get_redis().rpush(USERS_QUEUE_KEY, *payloads)
    except Exception as exc:
        for fut in futures:
            if not fut.done():
                fut.set_exception(exc)
    else:
        for fut in futures:
            if not fut.done():
                fut.set_result(None)


async def _enqueue_batcher_loop(stop_event: asyncio.Event, wakeup: asyncio.Event) -> None:
    """Coalesce concurrent POST RPUSH calls into single multi-arg Redis RPUSH commands."""
    while not stop_event.is_set() or _enqueue_buffer:
        if not _enqueue_buffer:
            wakeup.clear()
            if stop_event.is_set():
                break
            wait_wake = asyncio.create_task(wakeup.wait())
            wait_stop = asyncio.create_task(stop_event.wait())
            done, pending = await asyncio.wait(
                {wait_wake, wait_stop}, return_when=asyncio.FIRST_COMPLETED
            )
            for task in pending:
                task.cancel()
            continue

        if len(_enqueue_buffer) < _ENQUEUE_BATCH_MAX and not stop_event.is_set():
            await asyncio.sleep(_ENQUEUE_BATCH_WAIT_S)

        await _flush_enqueue_buffer()


def start_enqueue_batcher() -> None:
    """Start the background micro-batcher for Redis RPUSH calls."""
    global _enqueue_wakeup, _enqueue_task, _enqueue_stop
    if _enqueue_task is None or _enqueue_task.done():
        _enqueue_wakeup = asyncio.Event()
        _enqueue_stop = asyncio.Event()
        _enqueue_task = asyncio.create_task(
            _enqueue_batcher_loop(_enqueue_stop, _enqueue_wakeup)
        )


async def stop_enqueue_batcher() -> None:
    """Flush remaining buffered enqueues and stop the micro-batcher cleanly."""
    global _enqueue_task, _enqueue_wakeup, _enqueue_stop
    if _enqueue_stop is not None:
        _enqueue_stop.set()
    if _enqueue_wakeup is not None:
        _enqueue_wakeup.set()
    if _enqueue_task is not None:
        with contextlib.suppress(asyncio.TimeoutError):
            await asyncio.wait_for(_enqueue_task, timeout=5.0)
        _enqueue_task = None
    _enqueue_wakeup = None
    _enqueue_stop = None


async def close_redis() -> None:
    """Close Redis client and connection pool cleanly."""
    global _pool, _redis
    if _redis is not None:
        await _redis.aclose()
        _redis = None
    if _pool is not None:
        await _pool.disconnect()
        _pool = None


def _page_key(after_id: int, limit: int) -> str:
    return f"{USERS_CACHE_PREFIX}{after_id}:{limit}"


async def get_cached_users_page(after_id: int, limit: int) -> Optional[bytes]:
    """Fetch pre-serialized JSON bytes for a user page from Redis."""
    client = get_redis()
    return await client.get(_page_key(after_id, limit))


async def set_cached_users_page(after_id: int, limit: int, payload: bytes) -> None:
    """Store pre-serialized JSON bytes for a user page in Redis with TTL."""
    client = get_redis()
    await client.setex(_page_key(after_id, limit), CACHE_TTL_SECONDS, payload)


async def invalidate_users_cache() -> None:
    """Delete all cached GET /users pages using Redis 3.0-compatible SCAN + DEL."""
    client = get_redis()
    cursor = 0
    pattern = f"{USERS_CACHE_PREFIX}*"
    while True:
        cursor, keys = await client.scan(cursor=cursor, match=pattern, count=100)
        if keys:
            await client.delete(*keys)
        if cursor == 0:
            break


async def enqueue_user(name: str, email: str) -> None:
    """Queue a user payload via micro-batched RPUSH and await Redis confirmation."""
    payload = orjson.dumps({"name": name, "email": email})
    if _enqueue_task is not None and not _enqueue_task.done() and _enqueue_wakeup is not None:
        loop = asyncio.get_running_loop()
        fut: asyncio.Future[None] = loop.create_future()
        _enqueue_buffer.append((payload, fut))
        _enqueue_wakeup.set()
        await fut
        return
    await get_redis().rpush(USERS_QUEUE_KEY, payload)


async def enqueue_users_bulk(users: list[tuple[str, str]]) -> int:
    """Push a batch of validated users in a single Redis RPUSH command."""
    if not users:
        return 0
    payloads = [orjson.dumps({"name": name, "email": email}) for name, email in users]
    await get_redis().rpush(USERS_QUEUE_KEY, *payloads)
    return len(payloads)


async def requeue_users_front(raw_items: list[bytes]) -> None:
    """Push failed batch items back to the front of the queue to avoid data loss."""
    if not raw_items:
        return
    client = get_redis()
    await client.lpush(USERS_QUEUE_KEY, *reversed(raw_items))


async def pop_user_batch(batch_size: int) -> list[bytes]:
    """Atomically pop up to batch_size items from the front of the write queue."""
    client = get_redis()
    return await client.eval(_POP_BATCH_LUA, 1, USERS_QUEUE_KEY, batch_size)


async def get_queue_length() -> int:
    """Return number of pending user writes currently buffered in Redis."""
    client = get_redis()
    return int(await client.llen(USERS_QUEUE_KEY))
