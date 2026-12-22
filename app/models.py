"""Pydantic models: CSV rows, API responses, and the upstream Hospital shape."""

from datetime import datetime
from enum import Enum
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field


def hospital_key(name: str, address: str) -> tuple[str, str]:
    """Identity of a hospital inside one batch.

    The upstream API has no idempotency key, so name + address is what we use to
    recognise a hospital we already created. The CSV parser rejects two rows with
    the same key, which is what makes that lookup safe.
    """
    return name.strip().casefold(), address.strip().casefold()


class HospitalRow(BaseModel):
    """One validated CSV data row. `row` is 1-based and does not count the header."""

    model_config = ConfigDict(frozen=True)

    row: int
    name: str
    address: str
    phone: str | None = None


class RowError(BaseModel):
    """A CSV problem. `row` is null when the problem is about the file as a whole."""

    row: int | None = None
    field: str | None = None
    message: str


class ValidationErrorResponse(BaseModel):
    detail: str
    errors: list[RowError]


class ValidateResponse(BaseModel):
    valid: bool
    total_hospitals: int
    errors: list[RowError]


class RowStatus(str, Enum):
    CREATED_AND_ACTIVATED = "created_and_activated"
    CREATED = "created"
    FAILED = "failed"


class BatchState(str, Enum):
    PENDING = "pending"  # accepted, nothing sent upstream yet
    PROCESSING = "processing"  # rows are being created (first run or resume)
    COMPLETED = "completed"  # every row created, activation did not go through
    PARTIALLY_FAILED = "partially_failed"  # at least one row failed, batch left inactive
    ACTIVATED = "activated"  # every row created and the batch is active


class HospitalResult(BaseModel):
    row: int
    hospital_id: int | None
    name: str
    status: RowStatus
    # Only failed rows carry an error; hospital_id always appears, as null when missing.
    error: str | None = Field(default=None, exclude_if=lambda value: value is None)


class BulkResponse(BaseModel):
    batch_id: UUID
    total_hospitals: int
    processed_hospitals: int
    failed_hospitals: int
    processing_time_seconds: float
    batch_activated: bool
    hospitals: list[HospitalResult]


class BatchStatusResponse(BaseModel):
    batch_id: UUID
    state: BatchState
    total_hospitals: int
    processed_hospitals: int
    failed_hospitals: int
    batch_activated: bool


class RollbackResponse(BaseModel):
    batch_id: UUID
    rolled_back: bool


class UpstreamHospital(BaseModel):
    """Hospital as the upstream API returns it (field names from its /openapi.json)."""

    model_config = ConfigDict(extra="ignore")

    id: int
    name: str
    address: str
    phone: str | None = None
    creation_batch_id: UUID | None = None
    active: bool = True
    created_at: datetime | None = None
