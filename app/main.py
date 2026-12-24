"""FastAPI app: routes and wiring. The logic lives in csv_parser, processor, client and store."""

import logging
from collections.abc import AsyncIterator
from contextlib import AsyncExitStack, asynccontextmanager
from typing import Annotated, Any
from uuid import UUID, uuid4

import httpx
from fastapi import APIRouter, BackgroundTasks, Depends, FastAPI, File, HTTPException, Query, Request, UploadFile
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse

from app.client import UpstreamClient, UpstreamError
from app.config import Settings, configure_logging
from app.csv_parser import CsvValidationError, parse_csv
from app.models import (
    BatchState,
    BatchStatusResponse,
    BulkResponse,
    HospitalRow,
    RollbackResponse,
    RowError,
    ValidateResponse,
    ValidationErrorResponse,
)
from app.processor import BulkProcessor, to_bulk_response, to_status_response
from app.redis_store import RedisBatchStore, UpstashRedis
from app.store import BatchStore, InMemoryBatchStore, StoreError

logger = logging.getLogger(__name__)
router = APIRouter()


# app.state is untyped, so each accessor names the type it hands out.
def get_settings(request: Request) -> Settings:
    settings: Settings = request.app.state.settings
    return settings


def get_store(request: Request) -> BatchStore:
    store: BatchStore = request.app.state.store
    return store


def get_processor(request: Request) -> BulkProcessor:
    processor: BulkProcessor = request.app.state.processor
    return processor


SettingsDep = Annotated[Settings, Depends(get_settings)]
StoreDep = Annotated[BatchStore, Depends(get_store)]
ProcessorDep = Annotated[BulkProcessor, Depends(get_processor)]
CsvUpload = Annotated[UploadFile, File(description="CSV with columns name,address,phone (phone optional)")]

CSV_ERRORS: dict[int | str, dict[str, Any]] = {
    422: {"model": ValidationErrorResponse, "description": "The CSV was rejected"}
}


async def read_rows(file: UploadFile, settings: Settings) -> list[HospitalRow]:
    # Read one byte past the limit: enough to know the file is too big without loading all of it.
    content = await file.read(settings.max_file_bytes + 1)
    return parse_csv(content, max_rows=settings.max_rows, max_bytes=settings.max_file_bytes)


@router.get("/health")
async def health(settings: SettingsDep) -> dict[str, str]:
    """Liveness only. It calls neither the upstream nor Redis, so neither can fail our health check."""
    return {"status": "ok", "store": "redis" if settings.uses_redis else "memory"}


@router.post(
    "/hospitals/bulk",
    response_model=BulkResponse,
    responses={
        **CSV_ERRORS,
        202: {"model": BatchStatusResponse, "description": "Accepted (background=true)"},
        400: {"description": "background=true on a deployment that cannot run background work"},
    },
)
async def bulk_create(
    file: CsvUpload,
    background_tasks: BackgroundTasks,
    settings: SettingsDep,
    store: StoreDep,
    processor: ProcessorDep,
    background: Annotated[
        bool,
        Query(
            description="Return 202 with the batch_id right away and poll the status endpoint. "
            "Not available on serverless deployments, which answer 400."
        ),
    ] = False,
) -> BulkResponse | JSONResponse:
    """Validate the CSV, create every hospital upstream, and activate the batch if all rows succeed."""
    if background and not settings.background_enabled:
        raise HTTPException(
            status_code=400,
            detail="background mode is not available on this deployment; send the request without background=true",
        )
    rows = await read_rows(file, settings)
    batch_id = uuid4()
    pending = await store.add(batch_id, rows)
    if background:
        background_tasks.add_task(processor.run, batch_id)
        return JSONResponse(status_code=202, content=to_status_response(pending).model_dump(mode="json"))
    batch = await processor.run(batch_id)
    if batch is None:  # cannot happen for a batch we just added; kept for the type checker
        raise HTTPException(status_code=500, detail="batch could not be started")
    return to_bulk_response(batch)


@router.post("/hospitals/bulk/validate", response_model=ValidateResponse)
async def validate_csv(file: CsvUpload, settings: SettingsDep) -> ValidateResponse:
    """Dry run: the same checks as the bulk endpoint, with no upstream calls and nothing stored."""
    try:
        rows = await read_rows(file, settings)
    except CsvValidationError as exc:
        return ValidateResponse(valid=False, total_hospitals=0, errors=exc.errors)
    return ValidateResponse(valid=True, total_hospitals=len(rows), errors=[])


@router.get("/hospitals/bulk/{batch_id}/status", response_model=BatchStatusResponse)
async def batch_status(batch_id: UUID, store: StoreDep) -> BatchStatusResponse:
    batch = await store.get(batch_id)
    if batch is None:
        raise HTTPException(status_code=404, detail="batch not found")
    return to_status_response(batch)


@router.post("/hospitals/bulk/{batch_id}/resume", response_model=BulkResponse)
async def resume_batch(batch_id: UUID, store: StoreDep, processor: ProcessorDep) -> BulkResponse:
    """Retry only the failed rows, then activate if every row is now created."""
    batch = await store.get(batch_id)
    if batch is None:
        raise HTTPException(status_code=404, detail="batch not found (it may have expired or been rolled back)")
    if batch.state is BatchState.ACTIVATED:
        return to_bulk_response(batch)  # nothing left to do; resume is safe to call again
    resumed = await processor.run(batch_id, resume=True)
    if resumed is None:
        raise HTTPException(status_code=409, detail="batch is still being processed")
    return to_bulk_response(resumed)


@router.delete("/hospitals/bulk/{batch_id}", response_model=RollbackResponse)
async def rollback_batch(batch_id: UUID, store: StoreDep, processor: ProcessorDep) -> RollbackResponse:
    """Rollback: delete every hospital of the batch upstream. Works even if we no longer hold the batch."""
    batch = await store.get(batch_id)
    if batch is not None and batch.state in (BatchState.PENDING, BatchState.PROCESSING):
        raise HTTPException(status_code=409, detail="batch is still being processed")
    try:
        deleted_upstream = await processor.rollback(batch_id)
    except UpstreamError as exc:
        raise HTTPException(status_code=502, detail=f"upstream rollback failed: {exc}") from exc
    if batch is None and not deleted_upstream:
        raise HTTPException(status_code=404, detail="batch not found")
    return RollbackResponse(batch_id=batch_id, rolled_back=True)


async def csv_error_handler(request: Request, exc: CsvValidationError) -> JSONResponse:
    body = ValidationErrorResponse(detail="CSV validation failed", errors=exc.errors)
    return JSONResponse(status_code=422, content=body.model_dump(mode="json"))


async def request_error_handler(request: Request, exc: RequestValidationError) -> JSONResponse:
    """Give FastAPI's own 422s (no file, bad batch_id) the same shape as CSV errors."""
    errors = [
        RowError(field=".".join(str(part) for part in error["loc"][1:]) or None, message=error["msg"])
        for error in exc.errors()
    ]
    body = ValidationErrorResponse(detail="Invalid request", errors=errors)
    return JSONResponse(status_code=422, content=body.model_dump(mode="json"))


async def store_error_handler(request: Request, exc: StoreError) -> JSONResponse:
    logger.error("batch store failed", extra={"reason": str(exc)})
    return JSONResponse(status_code=503, content={"detail": "batch store is unavailable, try again shortly"})


def create_app(settings: Settings | None = None) -> FastAPI:
    settings = settings or Settings.from_env()
    configure_logging(settings.log_level)

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        async with AsyncExitStack() as stack:
            # One pooled HTTP client for the life of the process; read timeout is also the default for write/pool.
            timeout = httpx.Timeout(settings.read_timeout_seconds, connect=settings.connect_timeout_seconds)
            http = await stack.enter_async_context(
                httpx.AsyncClient(base_url=settings.upstream_base_url, timeout=timeout)
            )
            store: BatchStore
            if settings.redis_rest_url and settings.redis_rest_token:
                redis_http = await stack.enter_async_context(
                    httpx.AsyncClient(
                        base_url=settings.redis_rest_url,
                        headers={"Authorization": f"Bearer {settings.redis_rest_token}"},
                        timeout=5.0,
                    )
                )
                store = RedisBatchStore(UpstashRedis(redis_http), ttl_seconds=settings.batch_ttl_seconds)
            else:
                store = InMemoryBatchStore(max_batches=settings.max_stored_batches)
            app.state.settings = settings
            app.state.store = store
            app.state.processor = BulkProcessor(
                UpstreamClient(http, settings), store, deadline_seconds=settings.run_deadline_seconds
            )
            yield

    app = FastAPI(
        title="Hospital Bulk Processing System",
        description="Bulk-create hospitals from a CSV through the Hospital Directory API.",
        version="1.0.0",
        lifespan=lifespan,
    )
    app.include_router(router)
    app.exception_handler(CsvValidationError)(csv_error_handler)
    app.exception_handler(RequestValidationError)(request_error_handler)
    app.exception_handler(StoreError)(store_error_handler)
    return app


app = create_app()
