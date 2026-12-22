"""In-memory batch state. This is the only mutable shared state in the service.

Every method takes the lock, does a small amount of work and returns; nothing
awaits while holding it. Readers get deep copies, so nobody can change a batch
without going through the store.
"""

import copy
import threading
from dataclasses import dataclass
from uuid import UUID

from app.models import BatchState, HospitalRow, RowStatus

_IN_FLIGHT = (BatchState.PENDING, BatchState.PROCESSING)


@dataclass
class RowState:
    row: HospitalRow
    status: RowStatus | None = None  # None until this row has an outcome
    hospital_id: int | None = None
    error: str | None = None


@dataclass
class Batch:
    batch_id: UUID
    rows: list[RowState]
    state: BatchState = BatchState.PENDING
    activated: bool = False
    processing_seconds: float = 0.0  # duration of the most recent run (first run or resume)

    @property
    def total(self) -> int:
        return len(self.rows)

    @property
    def processed(self) -> int:
        return sum(1 for r in self.rows if r.status in (RowStatus.CREATED, RowStatus.CREATED_AND_ACTIVATED))

    @property
    def failed(self) -> int:
        return sum(1 for r in self.rows if r.status is RowStatus.FAILED)


class BatchStore:
    def __init__(self, max_batches: int = 1000) -> None:
        self._lock = threading.Lock()
        self._batches: dict[UUID, Batch] = {}
        self._max_batches = max_batches

    def add(self, batch_id: UUID, rows: list[HospitalRow]) -> Batch:
        with self._lock:
            batch = Batch(batch_id=batch_id, rows=[RowState(row=row) for row in rows])
            self._batches[batch_id] = batch
            self._evict_oldest_finished()
            return copy.deepcopy(batch)

    def get(self, batch_id: UUID) -> Batch | None:
        with self._lock:
            return copy.deepcopy(self._batches.get(batch_id))

    def start(self, batch_id: UUID, *, resume: bool = False) -> list[HospitalRow] | None:
        """Claim the batch for one processing run and return the rows still to create.

        A first run needs a pending batch; a resume needs a finished, not yet
        activated one. Returns None otherwise, so of two concurrent resume calls
        only one gets to work.
        """
        startable = (BatchState.COMPLETED, BatchState.PARTIALLY_FAILED) if resume else (BatchState.PENDING,)
        with self._lock:
            batch = self._batches.get(batch_id)
            if batch is None or batch.state not in startable:
                return None
            batch.state = BatchState.PROCESSING
            todo: list[HospitalRow] = []
            for row_state in batch.rows:
                if row_state.status is not RowStatus.CREATED:
                    row_state.status = None
                    row_state.error = None
                    todo.append(row_state.row)
            return todo

    def mark_created(self, batch_id: UUID, row: int, hospital_id: int) -> None:
        with self._lock:
            row_state = self._batches[batch_id].rows[row - 1]
            row_state.status = RowStatus.CREATED
            row_state.hospital_id = hospital_id
            row_state.error = None

    def mark_failed(self, batch_id: UUID, row: int, error: str) -> None:
        with self._lock:
            row_state = self._batches[batch_id].rows[row - 1]
            row_state.status = RowStatus.FAILED
            row_state.error = error

    def all_created(self, batch_id: UUID) -> bool:
        with self._lock:
            batch = self._batches[batch_id]
            return batch.processed == batch.total

    def finish(self, batch_id: UUID, *, activated: bool, elapsed_seconds: float) -> Batch:
        """Close a processing run and settle the batch state."""
        with self._lock:
            batch = self._batches[batch_id]
            for row_state in batch.rows:
                if row_state.status is None:  # the run was cut short before this row finished
                    row_state.status = RowStatus.FAILED
                    row_state.error = "not processed: the run was interrupted"
                elif activated and row_state.status is RowStatus.CREATED:
                    row_state.status = RowStatus.CREATED_AND_ACTIVATED
            batch.activated = activated
            batch.processing_seconds = elapsed_seconds
            if activated:
                batch.state = BatchState.ACTIVATED
            elif batch.failed:
                batch.state = BatchState.PARTIALLY_FAILED
            else:
                batch.state = BatchState.COMPLETED
            return copy.deepcopy(batch)

    def remove(self, batch_id: UUID) -> None:
        with self._lock:
            self._batches.pop(batch_id, None)

    def _evict_oldest_finished(self) -> None:
        """Keep memory bounded. Dicts keep insertion order, so the first finished batch is the oldest."""
        excess = len(self._batches) - self._max_batches
        if excess <= 0:
            return
        finished = [batch_id for batch_id, batch in self._batches.items() if batch.state not in _IN_FLIGHT]
        for batch_id in finished[:excess]:
            del self._batches[batch_id]
