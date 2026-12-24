"""Batch state: the store interface, the batch itself, and the in-memory store.

The store is the only mutable shared state in the service. The in-memory store
is the default for local runs and tests. `app/redis_store.py` keeps the same
state in Redis, for deployments where requests do not share memory. Readers get
copies, so nobody can change a batch without going through the store.
"""

import copy
from dataclasses import dataclass
from typing import Protocol
from uuid import UUID

from app.models import BatchState, HospitalRow, RowStatus

_IN_FLIGHT = (BatchState.PENDING, BatchState.PROCESSING)


class StoreError(Exception):
    """The store could not be reached or gave an answer we cannot use."""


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

    def begin_run(self) -> list[HospitalRow]:
        """Move to processing and return the rows still to create, with their old outcome cleared."""
        self.state = BatchState.PROCESSING
        todo: list[HospitalRow] = []
        for row_state in self.rows:
            if row_state.status is not RowStatus.CREATED:
                row_state.status = None
                row_state.error = None
                todo.append(row_state.row)
        return todo

    def settle(self, *, activated: bool, elapsed_seconds: float) -> None:
        """Close a processing run and settle the batch state."""
        for row_state in self.rows:
            if row_state.status is None:  # the run was cut short before this row finished
                row_state.status = RowStatus.FAILED
                row_state.error = "not processed: the run was interrupted"
            elif activated and row_state.status is RowStatus.CREATED:
                row_state.status = RowStatus.CREATED_AND_ACTIVATED
        self.activated = activated
        self.processing_seconds = elapsed_seconds
        if activated:
            self.state = BatchState.ACTIVATED
        elif self.failed:
            self.state = BatchState.PARTIALLY_FAILED
        else:
            self.state = BatchState.COMPLETED


class BatchStore(Protocol):
    """What the routes and the processor need from a store. Both stores implement exactly this."""

    async def add(self, batch_id: UUID, rows: list[HospitalRow]) -> Batch: ...

    async def get(self, batch_id: UUID) -> Batch | None: ...

    async def start(self, batch_id: UUID, *, resume: bool = False) -> list[HospitalRow] | None:
        """Claim the batch for one processing run and return the rows still to create.

        A first run needs a pending batch; a resume needs a finished, not yet
        activated one. Returns None otherwise, so of two concurrent resume calls
        only one gets to work.
        """
        ...

    async def mark_created(self, batch_id: UUID, row: int, hospital_id: int) -> None: ...

    async def mark_failed(self, batch_id: UUID, row: int, error: str) -> None: ...

    async def all_created(self, batch_id: UUID) -> bool: ...

    async def finish(self, batch_id: UUID, *, activated: bool, elapsed_seconds: float) -> Batch:
        """Close a processing run, settle the batch state and return the batch."""
        ...

    async def remove(self, batch_id: UUID) -> None: ...


class InMemoryBatchStore:
    """A dict. No method awaits, so each one runs to completion on the event loop and needs no lock."""

    def __init__(self, max_batches: int = 1000) -> None:
        self._batches: dict[UUID, Batch] = {}
        self._max_batches = max_batches

    async def add(self, batch_id: UUID, rows: list[HospitalRow]) -> Batch:
        batch = Batch(batch_id=batch_id, rows=[RowState(row=row) for row in rows])
        self._batches[batch_id] = batch
        self._evict_oldest_finished()
        return copy.deepcopy(batch)

    async def get(self, batch_id: UUID) -> Batch | None:
        return copy.deepcopy(self._batches.get(batch_id))

    async def start(self, batch_id: UUID, *, resume: bool = False) -> list[HospitalRow] | None:
        startable = (BatchState.COMPLETED, BatchState.PARTIALLY_FAILED) if resume else (BatchState.PENDING,)
        batch = self._batches.get(batch_id)
        if batch is None or batch.state not in startable:
            return None
        return batch.begin_run()

    async def mark_created(self, batch_id: UUID, row: int, hospital_id: int) -> None:
        row_state = self._batches[batch_id].rows[row - 1]
        row_state.status = RowStatus.CREATED
        row_state.hospital_id = hospital_id
        row_state.error = None

    async def mark_failed(self, batch_id: UUID, row: int, error: str) -> None:
        row_state = self._batches[batch_id].rows[row - 1]
        row_state.status = RowStatus.FAILED
        row_state.error = error

    async def all_created(self, batch_id: UUID) -> bool:
        batch = self._batches[batch_id]
        return batch.processed == batch.total

    async def finish(self, batch_id: UUID, *, activated: bool, elapsed_seconds: float) -> Batch:
        batch = self._batches[batch_id]
        batch.settle(activated=activated, elapsed_seconds=elapsed_seconds)
        return copy.deepcopy(batch)

    async def remove(self, batch_id: UUID) -> None:
        self._batches.pop(batch_id, None)

    def _evict_oldest_finished(self) -> None:
        """Keep memory bounded. Dicts keep insertion order, so the first finished batch is the oldest."""
        excess = len(self._batches) - self._max_batches
        if excess <= 0:
            return
        finished = [batch_id for batch_id, batch in self._batches.items() if batch.state not in _IN_FLIGHT]
        for batch_id in finished[:excess]:
            del self._batches[batch_id]
