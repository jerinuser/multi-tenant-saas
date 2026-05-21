"""
Batch API endpoints.

POST   /batches                      – submit a batch
GET    /batches/{batch_id}           – status + counts
GET    /batches/{batch_id}/results   – successful items (queryable mid-run)
GET    /batches/{batch_id}/failures  – permanently failed items
"""

import uuid

from fastapi import APIRouter, Depends, Header, HTTPException, status
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.deps import require_tenant
from app.db.session import get_db
from app.schemas.batch import (
    BatchFailuresResponse,
    BatchResultsResponse,
    BatchStatusResponse,
    BatchSubmitRequest,
    BatchSubmitResponse,
)
from app.services.batch_service import BatchService, ConflictError
from app.workers.tasks import process_batch
from app.core.logging import get_logger

logger = get_logger(__name__)

router = APIRouter(prefix="/batches", tags=["batches"])


@router.post(
    "",
    response_model=BatchSubmitResponse,
    status_code=status.HTTP_202_ACCEPTED,
    summary="Submit a batch for analysis",
)
async def submit_batch(
    body: BatchSubmitRequest,
    idempotency_key: str = Header(..., alias="Idempotency-Key"),
    tenant_id: str = Depends(require_tenant),
    db: AsyncSession = Depends(get_db),
) -> BatchSubmitResponse:
    """
    Submit an array of text items for asynchronous analysis.

    - Requires `Idempotency-Key` header to prevent duplicate submissions.
    - Same key + same payload → returns original batch_id (no new work).
    - Same key + different payload → 409 Conflict.
    """
    service = BatchService(db)

    try:
        batch, created = await service.create_batch(
            tenant_id=tenant_id,
            idempotency_key=idempotency_key,
            items=body.items,
        )
    except ConflictError as exc:
        raise HTTPException(status_code=409, detail=str(exc))

    if created:
        # Dispatch the Celery task only for fresh batches
        process_batch.apply_async(
            args=[str(batch.id)],
            queue="batches",
        )
        logger.info(
            "batch_submitted",
            batch_id=str(batch.id),
            tenant_id=tenant_id,
            items=batch.total_items,
        )

    return BatchSubmitResponse(
        batch_id=batch.id,
        status=batch.status,
        total_items=batch.total_items,
    )


@router.get(
    "/{batch_id}",
    response_model=BatchStatusResponse,
    summary="Get batch status and progress counts",
)
async def get_batch_status(
    batch_id: uuid.UUID,
    tenant_id: str = Depends(require_tenant),
    db: AsyncSession = Depends(get_db),
) -> BatchStatusResponse:
    batch = await BatchService(db).get_batch(batch_id, tenant_id)
    if batch is None:
        raise HTTPException(status_code=404, detail="Batch not found")
    return BatchStatusResponse.model_validate(batch)


@router.get(
    "/{batch_id}/results",
    response_model=BatchResultsResponse,
    summary="Get successful results (available while batch is still running)",
)
async def get_batch_results(
    batch_id: uuid.UUID,
    tenant_id: str = Depends(require_tenant),
    db: AsyncSession = Depends(get_db),
) -> BatchResultsResponse:
    service = BatchService(db)
    batch = await service.get_batch(batch_id, tenant_id)
    if batch is None:
        raise HTTPException(status_code=404, detail="Batch not found")

    items = await service.get_successful_items(batch_id, tenant_id)
    return BatchResultsResponse(
        batch_id=batch.id,
        status=batch.status,
        items=[
            {
                "id": item.id,
                "item_index": item.item_index,
                "status": item.status,
                "result": item.result,
            }
            for item in items
        ],
    )


@router.get(
    "/{batch_id}/failures",
    response_model=BatchFailuresResponse,
    summary="Get permanently failed items with error details",
)
async def get_batch_failures(
    batch_id: uuid.UUID,
    tenant_id: str = Depends(require_tenant),
    db: AsyncSession = Depends(get_db),
) -> BatchFailuresResponse:
    service = BatchService(db)
    batch = await service.get_batch(batch_id, tenant_id)
    if batch is None:
        raise HTTPException(status_code=404, detail="Batch not found")

    items = await service.get_failed_items(batch_id, tenant_id)
    return BatchFailuresResponse(
        batch_id=batch.id,
        status=batch.status,
        failures=[
            {
                "id": item.id,
                "item_index": item.item_index,
                "attempt_count": item.attempt_count,
                "last_error": item.last_error,
            }
            for item in items
        ],
    )