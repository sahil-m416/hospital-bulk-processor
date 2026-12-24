"""Batch orchestration: create the rows concurrently, then activate only if every row made it."""

import asyncio
import logging
import time
from uuid import UUID

from app.client import UpstreamClient, UpstreamError
from app.models import BatchStatusResponse, BulkResponse, HospitalResult, HospitalRow
from app.store import Batch, BatchStore

logger = logging.getLogger(__name__)


class BulkProcessor:
    def __init__(self, client: UpstreamClient, store: BatchStore, *, deadline_seconds: float | None = None) -> None:
        self._client = client
        self._store = store
        self._deadline_seconds = deadline_seconds  # None means a run may take as long as it needs

    async def run(self, batch_id: UUID, *, resume: bool = False) -> Batch | None:
        """Process a batch and return its final state.

        The first run creates every row. A resume creates only the rows that are
        not created yet, looking each one up first in case an earlier attempt
        landed. Returns None when the batch cannot be started (see BatchStore.start).
        """
        rows = await self._store.start(batch_id, resume=resume)
        if rows is None:
            return None
        log = {"batch_id": str(batch_id)}
        logger.info("batch run started", extra={**log, "rows_to_create": len(rows), "resume": resume})
        started = time.perf_counter()
        activated = False
        try:
            async with asyncio.timeout(self._deadline_seconds):
                if rows:
                    await self._create_rows(batch_id, rows, check_first=resume)
                if await self._store.all_created(batch_id):
                    activated = await self._activate(batch_id)
        except TimeoutError:
            # Out of time: unfinished rows are settled as failed below, and a resume picks them up.
            logger.error("run deadline reached", extra={**log, "deadline_seconds": self._deadline_seconds})
        finally:
            # Always settle the batch, even if the run is cancelled, so it never stays "processing".
            elapsed = time.perf_counter() - started
            batch = await self._store.finish(batch_id, activated=activated, elapsed_seconds=elapsed)
            logger.info(
                "batch run finished",
                extra={
                    **log,
                    "state": batch.state.value,
                    "processed": batch.processed,
                    "failed": batch.failed,
                    "seconds": round(batch.processing_seconds, 3),
                },
            )
        return batch

    async def rollback(self, batch_id: UUID) -> bool:
        """Delete the batch upstream and forget it locally. False when upstream had nothing to delete."""
        deleted = await self._client.delete_batch(batch_id)
        await self._store.remove(batch_id)
        logger.info("batch rolled back", extra={"batch_id": str(batch_id), "deleted_upstream": deleted})
        return deleted

    async def _create_rows(self, batch_id: UUID, rows: list[HospitalRow], *, check_first: bool) -> None:
        started = time.perf_counter()
        try:
            await self._client.wake()
        except UpstreamError as exc:
            # Upstream is down: fail fast without sending a single create.
            logger.error("upstream unavailable", extra={"batch_id": str(batch_id), "reason": str(exc)})
            for row in rows:
                await self._store.mark_failed(batch_id, row.row, f"upstream unavailable: {exc}")
            return
        logger.info(
            "upstream is up", extra={"batch_id": str(batch_id), "seconds": round(time.perf_counter() - started, 3)}
        )
        # The client's semaphore caps how many of these run at once.
        await asyncio.gather(*(self._create_row(batch_id, row, check_first) for row in rows))

    async def _create_row(self, batch_id: UUID, row: HospitalRow, check_first: bool) -> None:
        try:
            hospital = await self._client.create_hospital(row, batch_id, check_first=check_first)
        except UpstreamError as exc:
            logger.warning("row failed", extra={"batch_id": str(batch_id), "row": row.row, "reason": str(exc)})
            await self._store.mark_failed(batch_id, row.row, str(exc))
        except Exception:  # a bug on one row must not sink the other rows
            logger.exception("row failed unexpectedly", extra={"batch_id": str(batch_id), "row": row.row})
            await self._store.mark_failed(batch_id, row.row, "unexpected internal error")
        else:
            await self._store.mark_created(batch_id, row.row, hospital.id)

    async def _activate(self, batch_id: UUID) -> bool:
        try:
            await self._client.activate_batch(batch_id)
        except UpstreamError as exc:
            logger.error(
                "activation failed, batch left inactive", extra={"batch_id": str(batch_id), "reason": str(exc)}
            )
            return False
        return True


def to_bulk_response(batch: Batch) -> BulkResponse:
    return BulkResponse(
        batch_id=batch.batch_id,
        total_hospitals=batch.total,
        processed_hospitals=batch.processed,
        failed_hospitals=batch.failed,
        processing_time_seconds=round(batch.processing_seconds, 3),
        batch_activated=batch.activated,
        hospitals=[
            HospitalResult(row=r.row.row, hospital_id=r.hospital_id, name=r.row.name, status=r.status, error=r.error)
            for r in batch.rows
            if r.status is not None
        ],
    )


def to_status_response(batch: Batch) -> BatchStatusResponse:
    return BatchStatusResponse(
        batch_id=batch.batch_id,
        state=batch.state,
        total_hospitals=batch.total,
        processed_hospitals=batch.processed,
        failed_hospitals=batch.failed,
        batch_activated=batch.activated,
    )
