"""
BatchService: all database operations for batch management.

Separated from the API layer so workers can reuse the same logic
without importing FastAPI.
"""

import hashlib
import json
import uuid

from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.batch import Batch, BatchItem, BatchStatus, IdempotencyRecord, ItemStatus
from app.core.logging import get_logger

logger = get_logger(__name__)


def _payload_hash(items: list[str]) -> str:
    """SHA-256 of the canonical JSON representation of the items list."""
    canonical = json.dumps(items, ensure_ascii=False, sort_keys=False)
    return hashlib.sha256(canonical.encode()).hexdigest()


class ConflictError(Exception):
    """Idempotency key reused with a different payload."""


class BatchService:
    def __init__(self, db: AsyncSession) -> None:
        self._db = db

    # ── Idempotency ──────────────────────────────────────────────────────────

    async def find_idempotency_record(
        self, tenant_id: str, idempotency_key: str
    ) -> IdempotencyRecord | None:
        result = await self._db.execute(
            select(IdempotencyRecord).where(
                IdempotencyRecord.tenant_id == tenant_id,
                IdempotencyRecord.idempotency_key == idempotency_key,
            )
        )
        return result.scalar_one_or_none()

    async def create_batch(
        self,
        tenant_id: str,
        idempotency_key: str,
        items: list[str],
    ) -> tuple[Batch, bool]:
        """
        Create a new batch (and its items) inside the current transaction.

        Returns (batch, created):
          - created=True  → fresh batch
          - created=False → existing batch returned (idempotent replay)

        Raises ConflictError if the idempotency key exists for a different payload.
        """
        payload_hash = _payload_hash(items)

        existing = await self.find_idempotency_record(tenant_id, idempotency_key)
        if existing:
            if existing.payload_hash != payload_hash:
                raise ConflictError(
                    f"Idempotency key '{idempotency_key}' was already used with a different payload."
                )
            batch = await self.get_batch(existing.batch_id, tenant_id)
            return batch, False  # type: ignore[return-value]

        # Build batch
        batch_id = uuid.uuid4()
        batch = Batch(
            id=batch_id,
            tenant_id=tenant_id,
            status=BatchStatus.pending,
            total_items=len(items),
        )
        self._db.add(batch)

        # Build items
        for idx, text in enumerate(items):
            self._db.add(
                BatchItem(
                    batch_id=batch_id,
                    tenant_id=tenant_id,
                    item_index=idx,
                    text=text,
                    status=ItemStatus.pending,
                )
            )

        # Record idempotency key
        self._db.add(
            IdempotencyRecord(
                tenant_id=tenant_id,
                idempotency_key=idempotency_key,
                payload_hash=payload_hash,
                batch_id=batch_id,
            )
        )

        await self._db.flush()  # assigns IDs without committing
        logger.info("batch_created", batch_id=str(batch_id), items=len(items))
        return batch, True

    # ── Reads ────────────────────────────────────────────────────────────────

    async def get_batch(
        self, batch_id: uuid.UUID, tenant_id: str
    ) -> Batch | None:
        result = await self._db.execute(
            select(Batch).where(
                Batch.id == batch_id,
                Batch.tenant_id == tenant_id,
            )
        )
        return result.scalar_one_or_none()

    async def get_successful_items(
        self, batch_id: uuid.UUID, tenant_id: str
    ) -> list[BatchItem]:
        result = await self._db.execute(
            select(BatchItem)
            .where(
                BatchItem.batch_id == batch_id,
                BatchItem.tenant_id == tenant_id,
                BatchItem.status == ItemStatus.succeeded,
            )
            .order_by(BatchItem.item_index)
        )
        return list(result.scalars().all())

    async def get_failed_items(
        self, batch_id: uuid.UUID, tenant_id: str
    ) -> list[BatchItem]:
        result = await self._db.execute(
            select(BatchItem)
            .where(
                BatchItem.batch_id == batch_id,
                BatchItem.tenant_id == tenant_id,
                BatchItem.status == ItemStatus.failed,
            )
            .order_by(BatchItem.item_index)
        )
        return list(result.scalars().all())

    # ── Item-level updates (used by workers) ─────────────────────────────────

    async def mark_item_succeeded(
        self, item_id: uuid.UUID, result: str, attempt_count: int
    ) -> None:
        await self._db.execute(
            update(BatchItem)
            .where(BatchItem.id == item_id)
            .values(
                status=ItemStatus.succeeded,
                result=result,
                attempt_count=attempt_count,
                last_error=None,
            )
        )

    async def mark_item_failed(
        self, item_id: uuid.UUID, error: str, attempt_count: int
    ) -> None:
        await self._db.execute(
            update(BatchItem)
            .where(BatchItem.id == item_id)
            .values(
                status=ItemStatus.failed,
                last_error=error,
                attempt_count=attempt_count,
            )
        )

    async def mark_item_processing(self, item_id: uuid.UUID) -> None:
        await self._db.execute(
            update(BatchItem)
            .where(BatchItem.id == item_id)
            .values(status=ItemStatus.processing)
        )

    async def reclaim_stale_processing_items(
        self, batch_id: uuid.UUID
    ) -> int:
        """
        Reset items stuck in 'processing' back to 'pending'.
        Called on worker startup / task retry to handle crash-recovery.
        Returns number of items reclaimed.
        """
        result = await self._db.execute(
            update(BatchItem)
            .where(
                BatchItem.batch_id == batch_id,
                BatchItem.status == ItemStatus.processing,
            )
            .values(status=ItemStatus.pending)
        )
        count = result.rowcount
        if count:
            logger.info("reclaimed_stale_items", batch_id=str(batch_id), count=count)
        return count

    # ── Batch-level status update ─────────────────────────────────────────────

    async def recompute_batch_status(self, batch_id: uuid.UUID) -> Batch:
        """
        Recompute and persist batch status from item counts.
        Must be called after a set of items finishes.
        """
        items_result = await self._db.execute(
            select(BatchItem.status).where(BatchItem.batch_id == batch_id)
        )
        statuses = [row[0] for row in items_result.all()]

        total = len(statuses)
        done = sum(1 for s in statuses if s == ItemStatus.succeeded)
        failed = sum(1 for s in statuses if s == ItemStatus.failed)
        in_progress = sum(
            1 for s in statuses if s in (ItemStatus.pending, ItemStatus.processing)
        )

        if in_progress > 0:
            new_status = BatchStatus.processing
        elif failed == 0:
            new_status = BatchStatus.completed
        elif done == 0:
            new_status = BatchStatus.failed
        else:
            new_status = BatchStatus.partially_failed

        await self._db.execute(
            update(Batch)
            .where(Batch.id == batch_id)
            .values(
                status=new_status,
                total_items=total,
                done_items=done,
                failed_items=failed,
            )
        )
        await self._db.flush()

        batch = await self.get_batch_by_id(batch_id)
        logger.info(
            "batch_status_updated",
            batch_id=str(batch_id),
            status=new_status,
            done=done,
            failed=failed,
            total=total,
        )
        return batch  # type: ignore[return-value]

    async def get_batch_by_id(self, batch_id: uuid.UUID) -> Batch | None:
        """Load batch without tenant check (for internal worker use)."""
        result = await self._db.execute(
            select(Batch).where(Batch.id == batch_id)
        )
        return result.scalar_one_or_none()

    async def get_pending_items(self, batch_id: uuid.UUID) -> list[BatchItem]:
        result = await self._db.execute(
            select(BatchItem)
            .where(
                BatchItem.batch_id == batch_id,
                BatchItem.status == ItemStatus.pending,
            )
            .order_by(BatchItem.item_index)
        )
        return list(result.scalars().all())