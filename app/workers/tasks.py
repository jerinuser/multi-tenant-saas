"""
Celery tasks.

Two task types:
  1. process_batch  – orchestrates one batch: reclaims stale items, fans out chunk tasks
  2. process_chunk  – processes a single chunk of items against the third-party API

Idempotency at item level:
  - Before calling the third-party API we mark the item as `processing`.
  - If the worker crashes and the task retries, the item is already in DB;
    we skip items that are already succeeded/failed.
  - process_batch reclaims `processing` → `pending` on startup, so a retry
    of the *batch* task will re-queue stale items.
"""

import asyncio
import uuid

from celery import Task
from sqlalchemy import select

from app.core.config import get_settings
from app.core.logging import get_logger
from app.db.redis import get_redis
from app.core.rate_limiter import TokenBucketLimiter
from app.db.session import AsyncSessionFactory
from app.models.batch import Batch, BatchItem, BatchStatus, ItemStatus
from app.services.batch_service import BatchService
from app.services.third_party_client import ThirdPartyAPIError, ThirdPartyClient
from app.workers.celery_app import celery_app

logger = get_logger(__name__)
settings = get_settings()


def _run(coro):
    """Run an async coroutine from a sync Celery task."""
    return asyncio.get_event_loop().run_until_complete(coro)


# ── Task: Orchestrate a full batch ───────────────────────────────────────────

@celery_app.task(
    bind=True,
    name="app.workers.tasks.process_batch",
    queue="batches",
    max_retries=3,
    default_retry_delay=10,
)
def process_batch(self: Task, batch_id: str) -> None:
    """
    Fan out chunk tasks for all pending items in a batch.
    Safe to retry: reclaims stale `processing` items first.
    """
    _run(_process_batch_async(self, uuid.UUID(batch_id)))


async def _process_batch_async(task: Task, batch_id: uuid.UUID) -> None:
    async with AsyncSessionFactory() as db:
        service = BatchService(db)

        batch = await service.get_batch_by_id(batch_id)
        if batch is None:
            logger.error("process_batch_not_found", batch_id=str(batch_id))
            return

        if batch.status in (BatchStatus.completed, BatchStatus.failed):
            logger.info("process_batch_already_done", batch_id=str(batch_id))
            return

        # Reclaim any items that were in-flight when worker previously crashed
        await service.reclaim_stale_processing_items(batch_id)

        # Mark batch as processing
        from sqlalchemy import update
        await db.execute(
            update(Batch)
            .where(Batch.id == batch_id)
            .values(status=BatchStatus.processing)
        )
        await db.commit()

        # Load pending items
        pending = await service.get_pending_items(batch_id)
        if not pending:
            # All items already done (e.g. duplicate task delivery)
            await service.recompute_batch_status(batch_id)
            await db.commit()
            return

        logger.info(
            "dispatching_chunks",
            batch_id=str(batch_id),
            pending_count=len(pending),
        )

    # Fan out chunk tasks (respecting max_concurrency)
    chunk_size = settings.chunk_size
    chunks = [
        pending[i : i + chunk_size] for i in range(0, len(pending), chunk_size)
    ]

    item_ids_per_chunk = [
        [str(item.id) for item in chunk] for chunk in chunks
    ]

    # Dispatch with a semaphore-style throttle via Celery chords/groups
    # We use simple task dispatch here; concurrency is bounded by
    # the worker --concurrency flag (set to 4) × replica count.
    for item_ids in item_ids_per_chunk:
        process_chunk.apply_async(
            args=[str(batch_id), item_ids],
            queue="chunks",
        )

    logger.info(
        "batch_chunks_dispatched",
        batch_id=str(batch_id),
        chunks=len(chunks),
    )


# ── Task: Process a chunk of items ───────────────────────────────────────────

@celery_app.task(
    bind=True,
    name="app.workers.tasks.process_chunk",
    queue="chunks",
    max_retries=0,  # Retry logic is handled inside for per-item granularity
    acks_late=True,
)
def process_chunk(self: Task, batch_id: str, item_ids: list[str]) -> None:
    """
    Process a chunk of items. Handles per-item retries internally.
    The task itself does not retry at Celery level (all retry logic is
    in the async call to the third-party client).
    """
    _run(_process_chunk_async(uuid.UUID(batch_id), [uuid.UUID(i) for i in item_ids]))


async def _process_chunk_async(
    batch_id: uuid.UUID, item_ids: list[uuid.UUID]
) -> None:
    redis = get_redis()
    limiter = TokenBucketLimiter(redis)
    client = ThirdPartyClient()

    # Process items with bounded concurrency via semaphore
    sem = asyncio.Semaphore(settings.max_concurrency)

    async def process_one(item_id: uuid.UUID) -> None:
        async with sem:
            await _process_single_item(item_id, batch_id, limiter, client)

    await asyncio.gather(*[process_one(iid) for iid in item_ids])

    # Recompute batch status after this chunk completes
    async with AsyncSessionFactory() as db:
        service = BatchService(db)
        await service.recompute_batch_status(batch_id)
        await db.commit()

    await redis.aclose()


async def _process_single_item(
    item_id: uuid.UUID,
    batch_id: uuid.UUID,
    limiter: TokenBucketLimiter,
    client: ThirdPartyClient,
) -> None:
    """
    Idempotent per-item processor.

    Steps:
      1. Load the item. Skip if already succeeded/failed.
      2. Acquire rate-limit token (with backoff if denied).
      3. Mark as `processing`.
      4. Call third-party API.
      5. Persist result or failure.
    """
    async with AsyncSessionFactory() as db:
        result = await db.execute(
            select(BatchItem).where(BatchItem.id == item_id)
        )
        item: BatchItem | None = result.scalar_one_or_none()

        if item is None:
            logger.error("item_not_found", item_id=str(item_id))
            return

        # Idempotency: skip already-completed items
        if item.status in (ItemStatus.succeeded, ItemStatus.failed):
            logger.debug(
                "item_already_done",
                item_id=str(item_id),
                status=item.status,
            )
            return

        tenant_id = item.tenant_id
        text = item.text
        attempt_count = item.attempt_count

    # Acquire rate-limit token (spin-wait with backoff)
    await _acquire_token(limiter, tenant_id)

    # Mark as processing (durable; survives crash)
    async with AsyncSessionFactory() as db:
        service = BatchService(db)
        await service.mark_item_processing(item_id)
        await db.commit()

    # Call third-party API
    try:
        analysis_result = await client.analyse(text)
        async with AsyncSessionFactory() as db:
            service = BatchService(db)
            await service.mark_item_succeeded(item_id, analysis_result, attempt_count + 1)
            await db.commit()
        logger.debug("item_succeeded", item_id=str(item_id))

    except ThirdPartyAPIError as exc:
        async with AsyncSessionFactory() as db:
            service = BatchService(db)
            await service.mark_item_failed(item_id, str(exc), attempt_count + 1)
            await db.commit()
        logger.warning("item_permanently_failed", item_id=str(item_id), error=str(exc))


async def _acquire_token(limiter: TokenBucketLimiter, tenant_id: str) -> None:
    """
    Block until a rate-limit token is available for the tenant.
    Uses progressive sleep to avoid hammering Redis.
    """
    wait = 0.1
    while True:
        result = await limiter.consume(tenant_id)
        if result.allowed:
            return
        logger.debug(
            "rate_limit_waiting",
            tenant_id=tenant_id,
            tokens_remaining=result.tokens_remaining,
            wait=wait,
        )
        await asyncio.sleep(wait)
        wait = min(wait * 1.5, 5.0)  # cap at 5s between polls