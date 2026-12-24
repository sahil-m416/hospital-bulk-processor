"""Batch state in Redis, for deployments where requests do not share memory (serverless).

One Redis hash per batch:

    meta         JSON: state, activated, processing_seconds
    row:<n>      JSON: the CSV row, written once
    result:<n>   JSON: that row's outcome; absent until the row has one

A row's outcome is a single HSET on its own field, so rows finishing at the same
time cannot overwrite each other. A run is claimed with a lock key (SET NX). The
lock expires by itself if the process dies, and the batch expires after its TTL,
so nothing has to be cleaned up by hand.

Redis is reached through the Upstash REST API: one HTTPS POST per command, which
suits serverless functions because there is no connection to keep open.
"""

import json
from typing import Any, Protocol
from uuid import UUID

import httpx

from app.models import BatchState, HospitalRow, RowStatus
from app.store import Batch, RowState, StoreError

# Longer than any run can last (the platform stops a function at 300s), so a live run never loses its lock.
LOCK_SECONDS = 900


class Redis(Protocol):
    async def execute(self, *command: str | int) -> Any: ...


class UpstashRedis:
    """Runs Redis commands through the Upstash REST API.

    `http` must be created with the database's REST URL as base_url and the
    token as a bearer Authorization header.
    """

    def __init__(self, http: httpx.AsyncClient) -> None:
        self._http = http

    async def execute(self, *command: str | int) -> Any:
        name = command[0]
        try:
            response = await self._http.post("/", json=list(command))
        except httpx.HTTPError as exc:
            raise StoreError(f"redis {name} failed: {type(exc).__name__}") from exc
        if response.status_code != 200:
            raise StoreError(f"redis {name} failed: HTTP {response.status_code}")
        return response.json()["result"]


def _key(batch_id: UUID) -> str:
    return f"hbp:batch:{batch_id}"


def _lock_key(batch_id: UUID) -> str:
    return f"hbp:batch:{batch_id}:lock"


def _meta(batch: Batch) -> str:
    return json.dumps(
        {"state": batch.state.value, "activated": batch.activated, "processing_seconds": batch.processing_seconds}
    )


def _result(status: RowStatus | None, hospital_id: int | None = None, error: str | None = None) -> str:
    return json.dumps({"status": status, "hospital_id": hospital_id, "error": error})


def _to_batch(batch_id: UUID, reply: list[str]) -> Batch | None:
    """Rebuild a batch from an HGETALL reply, which is a flat list: field, value, field, value."""
    fields = dict(zip(reply[::2], reply[1::2], strict=True))
    if "meta" not in fields:
        return None
    meta = json.loads(fields["meta"])
    rows: list[RowState] = []
    for number in range(1, sum(1 for name in fields if name.startswith("row:")) + 1):
        row_state = RowState(row=HospitalRow.model_validate_json(fields[f"row:{number}"]))
        if f"result:{number}" in fields:
            result = json.loads(fields[f"result:{number}"])
            row_state.status = RowStatus(result["status"])
            row_state.hospital_id = result["hospital_id"]
            row_state.error = result["error"]
        rows.append(row_state)
    return Batch(
        batch_id=batch_id,
        rows=rows,
        state=BatchState(meta["state"]),
        activated=meta["activated"],
        processing_seconds=meta["processing_seconds"],
    )


class RedisBatchStore:
    def __init__(self, redis: Redis, *, ttl_seconds: int) -> None:
        self._redis = redis
        self._ttl_seconds = ttl_seconds

    async def add(self, batch_id: UUID, rows: list[HospitalRow]) -> Batch:
        batch = Batch(batch_id=batch_id, rows=[RowState(row=row) for row in rows])
        fields = ["meta", _meta(batch)]
        for row in rows:
            fields += [f"row:{row.row}", row.model_dump_json()]
        await self._redis.execute("HSET", _key(batch_id), *fields)
        await self._redis.execute("EXPIRE", _key(batch_id), self._ttl_seconds)
        return batch

    async def get(self, batch_id: UUID) -> Batch | None:
        return _to_batch(batch_id, await self._redis.execute("HGETALL", _key(batch_id)))

    async def start(self, batch_id: UUID, *, resume: bool = False) -> list[HospitalRow] | None:
        lock = _lock_key(batch_id)
        if await self._redis.execute("SET", lock, "1", "NX", "EX", LOCK_SECONDS) is None:
            return None  # another run holds this batch
        batch = await self.get(batch_id)
        # We hold the lock, so a batch that still says "processing" belongs to a run that died. Resume may take it.
        startable = (
            (BatchState.COMPLETED, BatchState.PARTIALLY_FAILED, BatchState.PROCESSING)
            if resume
            else (BatchState.PENDING,)
        )
        if batch is None or batch.state not in startable:
            await self._redis.execute("DEL", lock)
            return None
        todo = batch.begin_run()
        await self._redis.execute("HSET", _key(batch_id), "meta", _meta(batch))
        if todo:
            await self._redis.execute("HDEL", _key(batch_id), *(f"result:{row.row}" for row in todo))
        return todo

    async def mark_created(self, batch_id: UUID, row: int, hospital_id: int) -> None:
        outcome = _result(RowStatus.CREATED, hospital_id=hospital_id)
        await self._redis.execute("HSET", _key(batch_id), f"result:{row}", outcome)

    async def mark_failed(self, batch_id: UUID, row: int, error: str) -> None:
        outcome = _result(RowStatus.FAILED, error=error)
        await self._redis.execute("HSET", _key(batch_id), f"result:{row}", outcome)

    async def all_created(self, batch_id: UUID) -> bool:
        batch = await self.get(batch_id)
        return batch is not None and batch.processed == batch.total

    async def finish(self, batch_id: UUID, *, activated: bool, elapsed_seconds: float) -> Batch:
        batch = await self.get(batch_id)
        if batch is None:
            raise StoreError(f"batch {batch_id} is no longer in the store")
        batch.settle(activated=activated, elapsed_seconds=elapsed_seconds)
        fields = ["meta", _meta(batch)]
        for row_state in batch.rows:
            outcome = _result(row_state.status, row_state.hospital_id, row_state.error)
            fields += [f"result:{row_state.row.row}", outcome]
        await self._redis.execute("HSET", _key(batch_id), *fields)
        await self._redis.execute("DEL", _lock_key(batch_id))
        return batch

    async def remove(self, batch_id: UUID) -> None:
        await self._redis.execute("DEL", _key(batch_id), _lock_key(batch_id))
