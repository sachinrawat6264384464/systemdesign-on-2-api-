import asyncio
import logging

import orjson
from sqlalchemy.dialects.postgresql import insert

from app.cache import (
    close_redis,
    invalidate_users_cache,
    pop_user_batch,
    requeue_users_front,
)
from app.database import AsyncSessionLocal, engine
from app.models import User

logger = logging.getLogger("app.worker")

BATCH_SIZE = 500
FLUSH_INTERVAL_SECONDS = 0.2


async def flush_batch_once(batch_size: int = BATCH_SIZE) -> int:
    """Pop a batch of queued users from Redis and bulk-insert into PostgreSQL."""
    raw_items = await pop_user_batch(batch_size)
    if not raw_items:
        return 0

    deduped_by_email: dict[str, dict[str, str]] = {}
    for raw in raw_items:
        item = orjson.loads(raw)
        email = item["email"]
        if email not in deduped_by_email:
            deduped_by_email[email] = {"name": item["name"], "email": email}

    records = list(deduped_by_email.values())
    if not records:
        return 0

    try:
        async with AsyncSessionLocal() as db:
            stmt = (
                insert(User)
                .values(records)
                .on_conflict_do_nothing(index_elements=["email"])
            )
            result = await db.execute(stmt)
            await db.commit()
            inserted_count = result.rowcount or 0
    except Exception:
        logger.exception("Batch insert failed; re-queuing %d items", len(raw_items))
        await requeue_users_front(raw_items)
        raise

    if inserted_count > 0:
        await invalidate_users_cache()

    return len(raw_items)


async def run_worker_loop(stop_event: asyncio.Event) -> None:
    """Continuously drain the Redis write queue into PostgreSQL in batches."""
    while not stop_event.is_set():
        try:
            processed = await flush_batch_once(BATCH_SIZE)
            if processed >= BATCH_SIZE:
                # Drain immediately without waiting when queue has backlog
                continue
        except Exception:
            await asyncio.sleep(1.0)
            continue

        try:
            await asyncio.wait_for(stop_event.wait(), timeout=FLUSH_INTERVAL_SECONDS)
        except asyncio.TimeoutError:
            pass

    # Final drain on shutdown so queued writes are not left behind
    while True:
        try:
            processed = await flush_batch_once(BATCH_SIZE)
            if processed == 0:
                break
        except Exception:
            break


async def main() -> None:
    """Run standalone batch worker process (useful with multi-worker uvicorn)."""
    stop_event = asyncio.Event()
    try:
        await run_worker_loop(stop_event)
    finally:
        await close_redis()
        await engine.dispose()


if __name__ == "__main__":
    asyncio.run(main())
