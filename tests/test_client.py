"""Unit tests for the retry rules in UpstreamClient."""

import asyncio
from collections.abc import AsyncIterator
from dataclasses import replace
from uuid import UUID, uuid4

import httpx
import pytest

from app.client import UpstreamClient, UpstreamError
from app.config import Settings
from app.models import HospitalRow
from tests.conftest import UPSTREAM, FakeUpstream

ROW = HospitalRow(row=1, name="City Hospital", address="12 Main St", phone=None)


@pytest.fixture
async def http() -> AsyncIterator[httpx.AsyncClient]:
    async with httpx.AsyncClient(base_url=UPSTREAM) as client:
        yield client


@pytest.fixture
def batch_id() -> UUID:
    return uuid4()


async def test_create_sends_the_fields_from_the_upstream_spec(
    http: httpx.AsyncClient, settings: Settings, upstream: FakeUpstream, batch_id: UUID
) -> None:
    hospital = await UpstreamClient(http, settings).create_hospital(ROW, batch_id)

    assert hospital.id == 1
    assert upstream.hospitals[0] == {
        "id": 1,
        "name": "City Hospital",
        "address": "12 Main St",
        "phone": None,
        "creation_batch_id": str(batch_id),
        "active": False,
        "created_at": "2026-01-01T00:00:00",
    }


async def test_4xx_is_not_retried(
    http: httpx.AsyncClient, settings: Settings, upstream: FakeUpstream, batch_id: UUID
) -> None:
    upstream.script[ROW.name] = [422]

    with pytest.raises(UpstreamError, match="upstream HTTP 422: scripted 422"):
        await UpstreamClient(http, settings).create_hospital(ROW, batch_id)

    assert upstream.create.call_count == 1


async def test_429_is_retried_without_a_lookup(
    http: httpx.AsyncClient, settings: Settings, upstream: FakeUpstream, batch_id: UUID
) -> None:
    upstream.script[ROW.name] = [429, 429]

    hospital = await UpstreamClient(http, settings).create_hospital(ROW, batch_id)

    assert hospital.id == 1
    assert upstream.create.call_count == 3
    assert upstream.list_batch.call_count == 0  # a 429 means nothing was created, no need to look


async def test_gives_up_after_max_attempts(
    http: httpx.AsyncClient, settings: Settings, upstream: FakeUpstream, batch_id: UUID
) -> None:
    upstream.script[ROW.name] = [503, 503, 503, 503]

    with pytest.raises(UpstreamError, match="upstream HTTP 503 after 3 attempts"):
        await UpstreamClient(http, settings).create_hospital(ROW, batch_id)

    assert upstream.create.call_count == 3
    assert upstream.hospitals == []


async def test_timeout_after_create_is_found_and_not_posted_again(
    http: httpx.AsyncClient, settings: Settings, upstream: FakeUpstream, batch_id: UUID
) -> None:
    upstream.script[ROW.name] = ["timeout_after_create"]

    hospital = await UpstreamClient(http, settings).create_hospital(ROW, batch_id)

    assert hospital.id == 1
    assert upstream.create.call_count == 1
    assert len(upstream.hospitals) == 1


async def test_timeout_without_create_is_posted_again(
    http: httpx.AsyncClient, settings: Settings, upstream: FakeUpstream, batch_id: UUID
) -> None:
    upstream.script[ROW.name] = ["timeout"]

    hospital = await UpstreamClient(http, settings).create_hospital(ROW, batch_id)

    assert hospital.id == 1
    assert upstream.create.call_count == 2
    assert upstream.list_batch.call_count == 1
    assert len(upstream.hospitals) == 1


async def test_lost_response_on_the_last_attempt_is_still_found(
    http: httpx.AsyncClient, settings: Settings, upstream: FakeUpstream, batch_id: UUID
) -> None:
    upstream.script[ROW.name] = [503, 503, "timeout_after_create"]

    hospital = await UpstreamClient(http, settings).create_hospital(ROW, batch_id)

    assert hospital.id == 1
    assert upstream.create.call_count == 3
    assert len(upstream.hospitals) == 1


async def test_no_second_post_when_the_lookup_itself_fails(
    http: httpx.AsyncClient, settings: Settings, upstream: FakeUpstream, batch_id: UUID
) -> None:
    upstream.script[ROW.name] = ["timeout_after_create"]
    upstream.list_failures = 3

    with pytest.raises(UpstreamError, match="could not verify"):
        await UpstreamClient(http, settings).create_hospital(ROW, batch_id)

    assert upstream.create.call_count == 1  # unverified means no retry, so no duplicate
    assert len(upstream.hospitals) == 1


async def test_dropped_connection_is_retried(
    http: httpx.AsyncClient, settings: Settings, upstream: FakeUpstream, batch_id: UUID
) -> None:
    upstream.health.mock(side_effect=[httpx.ConnectError("refused"), httpx.Response(200, json={"status": "OK"})])

    await UpstreamClient(http, settings).wake()

    assert upstream.health.call_count == 2


async def test_backoff_grows_and_honours_retry_after(
    http: httpx.AsyncClient, upstream: FakeUpstream, batch_id: UUID, monkeypatch: pytest.MonkeyPatch
) -> None:
    delays: list[float] = []

    async def fake_sleep(seconds: float) -> None:
        delays.append(seconds)

    monkeypatch.setattr("app.client.asyncio.sleep", fake_sleep)
    monkeypatch.setattr("app.client.random.uniform", lambda low, high: high)  # take the top of the jitter range
    settings = Settings(upstream_base_url=UPSTREAM, backoff_base_seconds=0.5, backoff_max_seconds=8.0)
    client = UpstreamClient(http, settings)

    upstream.health.mock(side_effect=[httpx.Response(503), httpx.Response(503), httpx.Response(200)])
    await client.wake()
    assert delays == [0.5, 1.0]

    delays.clear()
    upstream.health.mock(side_effect=[httpx.Response(429, headers={"Retry-After": "3"}), httpx.Response(200)])
    await client.wake()
    assert delays == [3.0]

    delays.clear()
    upstream.health.mock(side_effect=[httpx.Response(429, headers={"Retry-After": "600"}), httpx.Response(200)])
    await client.wake()
    assert delays == [8.0]  # Retry-After is capped, so one bad header cannot stall a batch


async def test_empty_batch_listing_is_an_empty_list_and_delete_reports_it(
    http: httpx.AsyncClient, settings: Settings, upstream: FakeUpstream, batch_id: UUID
) -> None:
    client = UpstreamClient(http, settings)

    assert await client.list_batch(batch_id) == []
    assert await client.delete_batch(batch_id) is False


async def test_create_calls_never_exceed_the_concurrency_limit(
    http: httpx.AsyncClient, settings: Settings, upstream: FakeUpstream, batch_id: UUID
) -> None:
    upstream.create_delay = 0.01
    client = UpstreamClient(http, replace(settings, concurrency=3))
    rows = [HospitalRow(row=i, name=f"Hospital {i}", address=f"{i} Main St") for i in range(1, 13)]

    await asyncio.gather(*(client.create_hospital(row, batch_id) for row in rows))

    assert upstream.max_in_flight == 3
    assert len(upstream.hospitals) == 12
