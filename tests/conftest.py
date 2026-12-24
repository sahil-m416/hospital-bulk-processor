"""Shared fixtures. `FakeUpstream` is a small in-memory stand-in for the Hospital Directory API."""

import asyncio
import json
import re
from collections.abc import AsyncIterator, Iterator
from typing import Any

import httpx
import pytest
import respx
from fastapi import FastAPI

from app.config import Settings
from app.main import create_app
from app.store import BatchStore, InMemoryBatchStore

UPSTREAM = "https://upstream.test"
_BATCH = rf"^{re.escape(UPSTREAM)}/hospitals/batch/[0-9a-f-]{{36}}"


class FakeUpstream:
    """Behaves like the real API (ids, 404 for an empty batch, activate, delete).

    `script` maps a hospital name to the outcomes of its successive POST attempts:
      an int                  respond with that status, nothing is created
      "timeout"               the request times out, nothing is created
      "timeout_after_create"  the hospital IS created, but the response is lost
    Anything not scripted succeeds.
    """

    def __init__(self, router: respx.MockRouter) -> None:
        self.hospitals: list[dict[str, Any]] = []
        self.script: dict[str, list[int | str]] = {}
        self.list_failures = 0  # the next N batch listings answer 500
        self.activate_failures = 0  # the next N activate calls answer 500
        self.create_delay = 0.0
        self.max_in_flight = 0
        self._in_flight = 0
        self._next_id = 1

        self.health = router.get(f"{UPSTREAM}/").respond(200, json={"status": "OK"})
        self.create = router.post(f"{UPSTREAM}/hospitals/").mock(side_effect=self._create)
        self.activate = router.patch(url__regex=_BATCH + r"/activate$").mock(side_effect=self._activate)
        self.list_batch = router.get(url__regex=_BATCH + r"$").mock(side_effect=self._list_batch)
        self.delete = router.delete(url__regex=_BATCH + r"$").mock(side_effect=self._delete)

    def posts_for(self, name: str) -> int:
        return sum(1 for call in self.create.calls if json.loads(call.request.content)["name"] == name)

    async def _create(self, request: httpx.Request) -> httpx.Response:
        self._in_flight += 1
        self.max_in_flight = max(self.max_in_flight, self._in_flight)
        try:
            await asyncio.sleep(self.create_delay)
            body = json.loads(request.content)
            queue = self.script.get(body["name"], [])
            outcome = queue.pop(0) if queue else "ok"
            if outcome == "timeout":
                raise httpx.ReadTimeout("scripted timeout", request=request)
            if isinstance(outcome, int):
                return httpx.Response(outcome, json={"detail": f"scripted {outcome}"})
            hospital = {
                "id": self._next_id,
                "name": body["name"],
                "address": body["address"],
                "phone": body["phone"],
                "creation_batch_id": body["creation_batch_id"],
                "active": False,
                "created_at": "2026-01-01T00:00:00",
            }
            self._next_id += 1
            self.hospitals.append(hospital)
            if outcome == "timeout_after_create":
                raise httpx.ReadTimeout("scripted timeout after create", request=request)
            return httpx.Response(200, json=hospital)
        finally:
            self._in_flight -= 1

    def _in_batch(self, request: httpx.Request) -> list[dict[str, Any]]:
        batch_id = request.url.path.split("/")[3]
        return [h for h in self.hospitals if h["creation_batch_id"] == batch_id]

    def _list_batch(self, request: httpx.Request) -> httpx.Response:
        if self.list_failures > 0:
            self.list_failures -= 1
            return httpx.Response(500, json={"detail": "scripted 500"})
        found = self._in_batch(request)
        if not found:
            return httpx.Response(404, json={"detail": "No hospitals found with the specified batch ID"})
        return httpx.Response(200, json=found)

    def _activate(self, request: httpx.Request) -> httpx.Response:
        if self.activate_failures > 0:
            self.activate_failures -= 1
            return httpx.Response(500, json={"detail": "scripted 500"})
        found = self._in_batch(request)
        if not found:
            return httpx.Response(404, json={"detail": "No hospitals found with the specified batch ID"})
        for hospital in found:
            hospital["active"] = True
        return httpx.Response(200, json={"activated_count": len(found)})

    def _delete(self, request: httpx.Request) -> httpx.Response:
        found = self._in_batch(request)
        if not found:
            return httpx.Response(404, json={"detail": "No hospitals found with the specified batch ID"})
        self.hospitals = [h for h in self.hospitals if h not in found]
        return httpx.Response(200, json={"deleted_count": len(found)})


@pytest.fixture
def settings() -> Settings:
    # Zero backoff keeps retry tests instant.
    return Settings(upstream_base_url=UPSTREAM, backoff_base_seconds=0.0, backoff_max_seconds=0.0)


@pytest.fixture
def store() -> BatchStore:
    return InMemoryBatchStore()


@pytest.fixture
def upstream() -> Iterator[FakeUpstream]:
    with respx.mock(assert_all_called=False) as router:
        yield FakeUpstream(router)


@pytest.fixture
async def app(settings: Settings, upstream: FakeUpstream) -> AsyncIterator[FastAPI]:
    """The app with its lifespan running, so app.state holds the store and processor."""
    application = create_app(settings)
    async with application.router.lifespan_context(application):
        yield application


@pytest.fixture
async def api(app: FastAPI) -> AsyncIterator[httpx.AsyncClient]:
    """HTTP client wired straight to the app, no network involved."""
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://api.test") as client:
        yield client


def make_csv(rows: list[tuple[str, str, str]]) -> bytes:
    return ("name,address,phone\n" + "".join(f"{name},{address},{phone}\n" for name, address, phone in rows)).encode()


def hospital_rows(count: int) -> list[tuple[str, str, str]]:
    return [(f"Hospital {i}", f"{i} Main St", f"555-01{i:02d}") for i in range(1, count + 1)]


async def upload(
    api: httpx.AsyncClient, content: bytes, path: str = "/hospitals/bulk", **params: str
) -> httpx.Response:
    return await api.post(path, files={"file": ("hospitals.csv", content, "text/csv")}, params=params)
