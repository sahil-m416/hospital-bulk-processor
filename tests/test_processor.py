"""Processor behaviour that needs a run to be in flight, which the HTTP tests cannot observe."""

import asyncio
from collections.abc import AsyncIterator
from uuid import uuid4

import httpx
import pytest

from app.client import UpstreamClient
from app.config import Settings
from app.models import BatchState, HospitalRow, RowStatus
from app.processor import BulkProcessor
from app.store import BatchStore
from tests.conftest import UPSTREAM, FakeUpstream

ROWS = [HospitalRow(row=i, name=f"Hospital {i}", address=f"{i} Main St") for i in range(1, 4)]


@pytest.fixture
async def http() -> AsyncIterator[httpx.AsyncClient]:
    async with httpx.AsyncClient(base_url=UPSTREAM) as client:
        yield client


async def test_batch_is_processing_while_rows_are_in_flight_and_cannot_be_started_twice(
    http: httpx.AsyncClient, settings: Settings, upstream: FakeUpstream, store: BatchStore
) -> None:
    processor = BulkProcessor(UpstreamClient(http, settings), store)
    batch_id = uuid4()
    await store.add(batch_id, ROWS)
    assert (await store.get(batch_id)).state is BatchState.PENDING
    upstream.create_delay = 0.05

    run = asyncio.create_task(processor.run(batch_id))
    await asyncio.sleep(0.01)

    assert (await store.get(batch_id)).state is BatchState.PROCESSING
    assert await processor.run(batch_id) is None
    assert await processor.run(batch_id, resume=True) is None

    batch = await run
    assert batch.state is BatchState.ACTIVATED
    assert upstream.create.call_count == 3


async def test_cancelled_run_is_settled_and_can_be_resumed(
    http: httpx.AsyncClient, settings: Settings, upstream: FakeUpstream, store: BatchStore
) -> None:
    processor = BulkProcessor(UpstreamClient(http, settings), store)
    batch_id = uuid4()
    await store.add(batch_id, ROWS)
    upstream.create_delay = 0.05

    run = asyncio.create_task(processor.run(batch_id))
    await asyncio.sleep(0.01)
    run.cancel()
    with pytest.raises(asyncio.CancelledError):
        await run

    interrupted = await store.get(batch_id)
    assert interrupted.state is BatchState.PARTIALLY_FAILED  # not stuck in "processing"
    assert all(r.status is RowStatus.FAILED for r in interrupted.rows)

    upstream.create_delay = 0.0
    resumed = await processor.run(batch_id, resume=True)
    assert resumed.state is BatchState.ACTIVATED
    assert len(upstream.hospitals) == 3


async def test_run_stops_at_its_deadline_and_a_resume_finishes_the_batch(
    http: httpx.AsyncClient, settings: Settings, upstream: FakeUpstream, store: BatchStore
) -> None:
    batch_id = uuid4()
    await store.add(batch_id, ROWS)
    upstream.create_delay = 0.5  # far slower than the deadline

    batch = await BulkProcessor(UpstreamClient(http, settings), store, deadline_seconds=0.02).run(batch_id)

    # The caller still gets an answer, with the batch_id, well before the slow creates would have finished.
    assert batch.state is BatchState.PARTIALLY_FAILED
    assert [r.error for r in batch.rows] == ["not processed: the run was interrupted"] * 3
    assert batch.processing_seconds < 0.3
    assert (await store.get(batch_id)).state is BatchState.PARTIALLY_FAILED

    upstream.create_delay = 0.0
    resumed = await BulkProcessor(UpstreamClient(http, settings), store).run(batch_id, resume=True)
    assert resumed.state is BatchState.ACTIVATED
    assert len(upstream.hospitals) == 3


async def test_unexpected_error_on_one_row_does_not_sink_the_others(
    http: httpx.AsyncClient,
    settings: Settings,
    upstream: FakeUpstream,
    store: BatchStore,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client = UpstreamClient(http, settings)
    real_create = client.create_hospital

    async def buggy_create(row: HospitalRow, *args: object, **kwargs: object) -> object:
        if row.row == 2:
            raise RuntimeError("bug")
        return await real_create(row, *args, **kwargs)

    monkeypatch.setattr(client, "create_hospital", buggy_create)
    batch_id = uuid4()
    await store.add(batch_id, ROWS)

    batch = await BulkProcessor(client, store).run(batch_id)

    assert [r.status for r in batch.rows] == [RowStatus.CREATED, RowStatus.FAILED, RowStatus.CREATED]
    assert batch.rows[1].error == "unexpected internal error"
    assert batch.state is BatchState.PARTIALLY_FAILED
