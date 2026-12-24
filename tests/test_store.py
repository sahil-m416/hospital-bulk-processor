"""Store behaviour. Tests that take `store` run twice: on the in-memory store and on the Redis store."""

import asyncio
from uuid import uuid4

from app.models import BatchState, HospitalRow, RowStatus
from app.store import BatchStore, InMemoryBatchStore


def rows(count: int) -> list[HospitalRow]:
    return [HospitalRow(row=i, name=f"Hospital {i}", address=f"{i} Main St") for i in range(1, count + 1)]


async def test_first_run_claims_a_pending_batch_only_once(store: BatchStore) -> None:
    batch_id = uuid4()
    await store.add(batch_id, rows(2))

    assert [r.row for r in await store.start(batch_id) or []] == [1, 2]
    assert await store.start(batch_id) is None  # already processing
    assert await store.start(batch_id, resume=True) is None
    assert (await store.get(batch_id)).state is BatchState.PROCESSING


async def test_resume_returns_only_rows_that_are_not_created(store: BatchStore) -> None:
    batch_id = uuid4()
    await store.add(batch_id, rows(3))
    await store.start(batch_id)
    await store.mark_created(batch_id, 1, hospital_id=11)
    await store.mark_failed(batch_id, 2, "boom")
    await store.mark_created(batch_id, 3, hospital_id=13)
    finished = await store.finish(batch_id, activated=False, elapsed_seconds=0.1)
    assert finished.state is BatchState.PARTIALLY_FAILED
    assert (finished.rows[1].status, finished.rows[1].error) == (RowStatus.FAILED, "boom")

    assert [r.row for r in await store.start(batch_id, resume=True) or []] == [2]
    in_flight = await store.get(batch_id)
    assert (in_flight.processed, in_flight.failed) == (2, 0)  # the retried row counts as pending again


async def test_finish_settles_state_and_marks_unfinished_rows_failed(store: BatchStore) -> None:
    batch_id = uuid4()
    await store.add(batch_id, rows(2))
    await store.start(batch_id)
    await store.mark_created(batch_id, 1, hospital_id=11)

    interrupted = await store.finish(batch_id, activated=False, elapsed_seconds=0.1)

    assert interrupted.state is BatchState.PARTIALLY_FAILED
    assert interrupted.rows[1].status is RowStatus.FAILED
    assert interrupted.rows[1].error == "not processed: the run was interrupted"
    assert await store.get(batch_id) == interrupted  # what finish returns is what was stored


async def test_finish_states(store: BatchStore) -> None:
    completed, activated = uuid4(), uuid4()
    for batch_id in (completed, activated):
        await store.add(batch_id, rows(1))
        await store.start(batch_id)
        await store.mark_created(batch_id, 1, hospital_id=1)

    assert (await store.finish(completed, activated=False, elapsed_seconds=0)).state is BatchState.COMPLETED
    done = await store.finish(activated, activated=True, elapsed_seconds=1.5)
    assert done.state is BatchState.ACTIVATED
    assert done.rows[0].status is RowStatus.CREATED_AND_ACTIVATED
    assert (done.activated, done.processing_seconds) == (True, 1.5)


async def test_get_returns_a_copy(store: BatchStore) -> None:
    batch_id = uuid4()
    await store.add(batch_id, rows(1))

    (await store.get(batch_id)).state = BatchState.ACTIVATED

    assert (await store.get(batch_id)).state is BatchState.PENDING


async def test_rows_keep_their_data_and_order(store: BatchStore) -> None:
    batch_id = uuid4()
    original = [
        HospitalRow(
            row=i, name=f'St. Mary\'s "Unit {i}", North', address=f"{i} Main St", phone=None if i % 2 else "+91 98"
        )
        for i in range(1, 13)
    ]
    await store.add(batch_id, original)

    assert [r.row for r in (await store.get(batch_id)).rows] == original


async def test_concurrent_writers_do_not_lose_updates(store: BatchStore) -> None:
    batch_id = uuid4()
    await store.add(batch_id, rows(20))
    await store.start(batch_id)

    await asyncio.gather(*(store.mark_created(batch_id, i, 100 + i) for i in range(1, 21)))

    batch = await store.get(batch_id)
    assert batch.processed == 20
    assert [r.hospital_id for r in batch.rows] == list(range(101, 121))
    assert await store.all_created(batch_id)


async def test_remove_forgets_the_batch(store: BatchStore) -> None:
    batch_id = uuid4()
    await store.add(batch_id, rows(1))

    await store.remove(batch_id)

    assert await store.get(batch_id) is None
    assert await store.start(batch_id) is None
    assert await store.start(uuid4(), resume=True) is None  # a batch that never existed


async def test_oldest_finished_batches_are_evicted_but_in_flight_ones_are_kept() -> None:
    store = InMemoryBatchStore(max_batches=2)
    in_flight, finished, newest = uuid4(), uuid4(), uuid4()
    await store.add(in_flight, rows(1))
    await store.start(in_flight)
    await store.add(finished, rows(1))
    await store.start(finished)
    await store.finish(finished, activated=False, elapsed_seconds=0)

    await store.add(newest, rows(1))

    assert await store.get(in_flight) is not None
    assert await store.get(finished) is None
    assert await store.get(newest) is not None
