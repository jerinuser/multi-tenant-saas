from __future__ import annotations

import uuid
from datetime import datetime

from pydantic import BaseModel, ConfigDict, Field

from app.models.batch import BatchStatus, ItemStatus


# ── Request Schemas ──────────────────────────────────────────────────────────

class BatchSubmitRequest(BaseModel):
    items: list[str] = Field(
        ...,
        min_length=1,
        max_length=10_000,
        description="Array of text items to analyse",
    )


# ── Response Schemas ─────────────────────────────────────────────────────────

class BatchSubmitResponse(BaseModel):
    batch_id: uuid.UUID
    status: BatchStatus
    total_items: int


class BatchStatusResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    batch_id: uuid.UUID = Field(alias="id")
    tenant_id: str
    status: BatchStatus
    total: int = Field(alias="total_items")
    done: int = Field(alias="done_items")
    failed: int = Field(alias="failed_items")
    created_at: datetime
    updated_at: datetime

    model_config = ConfigDict(from_attributes=True, populate_by_name=True)


class ItemResultResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    item_id: uuid.UUID = Field(alias="id")
    item_index: int
    status: ItemStatus
    result: str | None

    model_config = ConfigDict(from_attributes=True, populate_by_name=True)


class ItemFailureResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    item_id: uuid.UUID = Field(alias="id")
    item_index: int
    attempt_count: int
    last_error: str | None

    model_config = ConfigDict(from_attributes=True, populate_by_name=True)


class BatchResultsResponse(BaseModel):
    batch_id: uuid.UUID
    status: BatchStatus
    items: list[ItemResultResponse]


class BatchFailuresResponse(BaseModel):
    batch_id: uuid.UUID
    status: BatchStatus
    failures: list[ItemFailureResponse]