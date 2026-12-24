"""What only the Redis store does: state shared between processes, the run lock, expiry, the REST client."""

import json
from uuid import uuid4

import httpx
import pytest
import respx

from app.models import BatchState, HospitalRow, RowStatus
from app.redis_store import LOCK_SECONDS, RedisBatchStore, UpstashRedis
from app.store import StoreError
from tests.conftest import REDIS, REDIS_TOKEN, FakeRedis

ROWS = [HospitalRow(row=i, name=f"Hospital {i}", address=f"{i} Main St") for i in range(1, 4)]


def two_processes() -> tuple[RedisBatchStore, RedisBatchStore, FakeRedis]:
    """Two store objects that share nothing but the Redis behind them, like two serverless invocations."""
    redis = FakeRedis()
    return RedisBatchStore(redis, ttl_seconds=3600), RedisBatchStore(redis, ttl_seconds=3600), redis


async def test_a_batch_written_by_one_process_is_read_by_another() -> None:
    first, second, _ = two_processes()
    batch_id = uuid4()
    await first.add(batch_id, ROWS)
    await first.start(batch_id)
    await first.mark_created(batch_id, 1, hospital_id=11)
    await first.mark_failed(batch_id, 2, "boom")
    await first.mark_created(batch_id, 3, hospital_id=13)
    await first.finish(batch_id, activated=False, elapsed_seconds=2.5)

    seen = await second.get(batch_id)

    assert seen.state is BatchState.PARTIALLY_FAILED
    assert [(r.status, r.hospital_id, r.error) for r in seen.rows] == [
        (RowStatus.CREATED, 11, None),
        (RowStatus.FAILED, None, "boom"),
        (RowStatus.CREATED, 13, None),
    ]
    assert [r.row for r in seen.rows] == ROWS
    assert seen.processing_seconds == 2.5


async def test_only_one_process_can_run_a_batch_at_a_time() -> None:
    first, second, _ = two_processes()
    batch_id = uuid4()
    await first.add(batch_id, ROWS)

    assert await first.start(batch_id) is not None
    assert await second.start(batch_id) is None
    assert await second.start(batch_id, resume=True) is None

    await first.mark_failed(batch_id, 1, "boom")
    await first.finish(batch_id, activated=False, elapsed_seconds=0)
    assert [r.row for r in await second.start(batch_id, resume=True) or []] == [1, 2, 3]  # finish released the lock


async def test_a_refused_start_does_not_keep_the_lock() -> None:
    first, second, redis = two_processes()
    batch_id = uuid4()
    await first.add(batch_id, ROWS)

    assert await first.start(batch_id, resume=True) is None  # pending batches are not resumable
    assert redis.strings == {}
    assert await second.start(batch_id) is not None


async def test_a_run_that_died_can_be_resumed_once_its_lock_expires() -> None:
    first, second, redis = two_processes()
    batch_id = uuid4()
    await first.add(batch_id, ROWS)
    await first.start(batch_id)
    await first.mark_created(batch_id, 1, hospital_id=11)
    # The process dies here: no finish, so the batch still says "processing".

    assert await second.start(batch_id, resume=True) is None  # the lock is still held
    assert list(redis.expiry.values())[-1] == LOCK_SECONDS  # ...but only for a limited time
    redis.strings.clear()  # the lock expires

    assert [r.row for r in await second.start(batch_id, resume=True) or []] == [2, 3]


async def test_batches_expire_and_rollback_leaves_nothing_behind() -> None:
    redis = FakeRedis()
    store = RedisBatchStore(redis, ttl_seconds=3600)
    batch_id = uuid4()
    await store.add(batch_id, ROWS)

    assert redis.expiry == {f"hbp:batch:{batch_id}": 3600}

    await store.start(batch_id)
    await store.remove(batch_id)
    assert (redis.hashes, redis.strings) == ({}, {})


async def test_finishing_a_batch_that_is_gone_is_a_store_error() -> None:
    store = RedisBatchStore(FakeRedis(), ttl_seconds=3600)

    with pytest.raises(StoreError, match="no longer in the store"):
        await store.finish(uuid4(), activated=False, elapsed_seconds=0)


async def test_rest_client_sends_the_command_as_json_with_the_bearer_token(router: respx.MockRouter) -> None:
    route = router.post(f"{REDIS}/").respond(200, json={"result": ["meta", "{}"]})
    async with httpx.AsyncClient(base_url=REDIS, headers={"Authorization": f"Bearer {REDIS_TOKEN}"}) as http:
        result = await UpstashRedis(http).execute("SET", "lock", "1", "NX", "EX", 900)

    assert result == ["meta", "{}"]
    request = route.calls.last.request
    assert json.loads(request.content) == ["SET", "lock", "1", "NX", "EX", 900]
    assert request.headers["Authorization"] == f"Bearer {REDIS_TOKEN}"


@pytest.mark.parametrize("failure", [401, 500, httpx.ConnectError("no route")])
async def test_rest_client_turns_failures_into_store_errors_without_the_token(
    router: respx.MockRouter, failure: int | Exception
) -> None:
    route = router.post(f"{REDIS}/")
    if isinstance(failure, int):
        route.respond(failure, json={"error": "nope"})
    else:
        route.mock(side_effect=failure)

    async with httpx.AsyncClient(base_url=REDIS, headers={"Authorization": f"Bearer {REDIS_TOKEN}"}) as http:
        with pytest.raises(StoreError) as caught:
            await UpstashRedis(http).execute("HGETALL", "hbp:batch:x")

    assert "redis HGETALL failed" in str(caught.value)
    assert REDIS_TOKEN not in str(caught.value)
