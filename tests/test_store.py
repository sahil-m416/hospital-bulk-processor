import threading
from uuid import uuid4

from app.models import BatchState, HospitalRow, RowStatus
from app.store import BatchStore


def rows(count: int) -> list[HospitalRow]:
    return [HospitalRow(row=i, name=f"Hospital {i}", address=f"{i} Main St") for i in range(1, count + 1)]


def test_first_run_claims_a_pending_batch_only_once() -> None:
    store = BatchStore()
    batch_id = uuid4()
    store.add(batch_id, rows(2))

    assert [r.row for r in store.start(batch_id) or []] == [1, 2]
    assert store.start(batch_id) is None  # already processing
    assert store.start(batch_id, resume=True) is None
    assert store.get(batch_id).state is BatchState.PROCESSING


def test_resume_returns_only_rows_that_are_not_created() -> None:
    store = BatchStore()
    batch_id = uuid4()
    store.add(batch_id, rows(3))
    store.start(batch_id)
    store.mark_created(batch_id, 1, hospital_id=11)
    store.mark_failed(batch_id, 2, "boom")
    store.mark_created(batch_id, 3, hospital_id=13)
    finished = store.finish(batch_id, activated=False, elapsed_seconds=0.1)
    assert finished.state is BatchState.PARTIALLY_FAILED

    assert [r.row for r in store.start(batch_id, resume=True) or []] == [2]
    in_flight = store.get(batch_id)
    assert (in_flight.processed, in_flight.failed) == (2, 0)  # the retried row counts as pending again


def test_finish_settles_state_and_marks_unfinished_rows_failed() -> None:
    store = BatchStore()
    batch_id = uuid4()
    store.add(batch_id, rows(2))
    store.start(batch_id)
    store.mark_created(batch_id, 1, hospital_id=11)

    interrupted = store.finish(batch_id, activated=False, elapsed_seconds=0.1)

    assert interrupted.state is BatchState.PARTIALLY_FAILED
    assert interrupted.rows[1].status is RowStatus.FAILED
    assert interrupted.rows[1].error == "not processed: the run was interrupted"


def test_finish_states() -> None:
    store = BatchStore()
    completed, activated = uuid4(), uuid4()
    for batch_id in (completed, activated):
        store.add(batch_id, rows(1))
        store.start(batch_id)
        store.mark_created(batch_id, 1, hospital_id=1)

    assert store.finish(completed, activated=False, elapsed_seconds=0).state is BatchState.COMPLETED
    done = store.finish(activated, activated=True, elapsed_seconds=0)
    assert done.state is BatchState.ACTIVATED
    assert done.rows[0].status is RowStatus.CREATED_AND_ACTIVATED


def test_get_returns_a_copy() -> None:
    store = BatchStore()
    batch_id = uuid4()
    store.add(batch_id, rows(1))

    store.get(batch_id).state = BatchState.ACTIVATED

    assert store.get(batch_id).state is BatchState.PENDING


def test_oldest_finished_batches_are_evicted_but_in_flight_ones_are_kept() -> None:
    store = BatchStore(max_batches=2)
    in_flight, finished, newest = uuid4(), uuid4(), uuid4()
    store.add(in_flight, rows(1))
    store.start(in_flight)
    store.add(finished, rows(1))
    store.start(finished)
    store.finish(finished, activated=False, elapsed_seconds=0)

    store.add(newest, rows(1))

    assert store.get(in_flight) is not None
    assert store.get(finished) is None
    assert store.get(newest) is not None


def test_concurrent_writers_do_not_lose_updates() -> None:
    store = BatchStore()
    batch_id = uuid4()
    store.add(batch_id, rows(20))
    store.start(batch_id)

    threads = [threading.Thread(target=store.mark_created, args=(batch_id, i, 100 + i)) for i in range(1, 21)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()

    batch = store.get(batch_id)
    assert batch.processed == 20
    assert [r.hospital_id for r in batch.rows] == list(range(101, 121))
