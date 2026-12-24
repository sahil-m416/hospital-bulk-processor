"""End-to-end tests through the HTTP API, with the upstream replaced by FakeUpstream."""

import dataclasses
import json
import logging
from uuid import uuid4

import httpx
import pytest
from fastapi import FastAPI

from app.config import JsonFormatter, Settings
from app.models import HospitalRow
from tests.conftest import FakeRedis, FakeUpstream, hospital_rows, make_csv, running, upload


def statuses(body: dict) -> list[str]:
    return [h["status"] for h in body["hospitals"]]


# --- POST /hospitals/bulk -------------------------------------------------------------


async def test_happy_path_20_rows_all_activated(api: httpx.AsyncClient, upstream: FakeUpstream) -> None:
    response = await upload(api, make_csv(hospital_rows(20)))

    assert response.status_code == 200
    body = response.json()
    assert list(body) == [
        "batch_id",
        "total_hospitals",
        "processed_hospitals",
        "failed_hospitals",
        "processing_time_seconds",
        "batch_activated",
        "hospitals",
    ]
    assert (body["total_hospitals"], body["processed_hospitals"], body["failed_hospitals"]) == (20, 20, 0)
    assert body["batch_activated"] is True
    assert body["processing_time_seconds"] >= 0
    assert statuses(body) == ["created_and_activated"] * 20
    assert [h["row"] for h in body["hospitals"]] == list(range(1, 21))
    assert body["hospitals"][0] == {
        "row": 1,
        "hospital_id": body["hospitals"][0]["hospital_id"],
        "name": "Hospital 1",
        "status": "created_and_activated",
    }  # no "error" key on a successful row

    assert upstream.create.call_count == 20
    assert upstream.activate.call_count == 1
    assert len(upstream.hospitals) == 20
    assert all(h["active"] and h["creation_batch_id"] == body["batch_id"] for h in upstream.hospitals)
    assert upstream.max_in_flight <= 5


async def test_row_rejected_by_upstream_fails_without_retry_and_batch_is_not_activated(
    api: httpx.AsyncClient, upstream: FakeUpstream
) -> None:
    upstream.script["Hospital 2"] = [422]

    body = (await upload(api, make_csv(hospital_rows(3)))).json()

    assert (body["total_hospitals"], body["processed_hospitals"], body["failed_hospitals"]) == (3, 2, 1)
    assert body["batch_activated"] is False
    assert statuses(body) == ["created", "failed", "created"]
    assert body["hospitals"][1] == {
        "row": 2,
        "hospital_id": None,
        "name": "Hospital 2",
        "status": "failed",
        "error": "upstream HTTP 422: scripted 422",
    }
    assert upstream.posts_for("Hospital 2") == 1  # a 4xx is permanent, so no retry
    assert upstream.activate.call_count == 0
    assert not any(h["active"] for h in upstream.hospitals)


async def test_row_failing_with_5xx_is_retried_three_times_then_fails(
    api: httpx.AsyncClient, upstream: FakeUpstream
) -> None:
    upstream.script["Hospital 1"] = [500, 500, 500]

    body = (await upload(api, make_csv(hospital_rows(2)))).json()

    assert statuses(body) == ["failed", "created"]
    assert body["hospitals"][0]["error"] == "upstream HTTP 500 after 3 attempts"
    assert body["batch_activated"] is False
    assert upstream.posts_for("Hospital 1") == 3


async def test_timeout_where_the_row_was_created_is_not_duplicated(
    api: httpx.AsyncClient, upstream: FakeUpstream
) -> None:
    upstream.script["Hospital 2"] = ["timeout_after_create"]

    body = (await upload(api, make_csv(hospital_rows(3)))).json()

    assert (body["processed_hospitals"], body["failed_hospitals"]) == (3, 0)
    assert body["batch_activated"] is True
    assert statuses(body) == ["created_and_activated"] * 3
    assert upstream.posts_for("Hospital 2") == 1  # found via the batch lookup, never posted again
    assert upstream.list_batch.call_count == 1
    assert sorted(h["name"] for h in upstream.hospitals) == ["Hospital 1", "Hospital 2", "Hospital 3"]
    created = next(h for h in upstream.hospitals if h["name"] == "Hospital 2")
    assert body["hospitals"][1]["hospital_id"] == created["id"]


async def test_timeout_where_nothing_was_created_is_retried(api: httpx.AsyncClient, upstream: FakeUpstream) -> None:
    upstream.script["Hospital 1"] = ["timeout"]

    body = (await upload(api, make_csv(hospital_rows(2)))).json()

    assert body["batch_activated"] is True
    assert upstream.posts_for("Hospital 1") == 2
    assert len(upstream.hospitals) == 2


@pytest.mark.parametrize("status", [429, 500, 503])
async def test_retry_after_429_or_5xx_succeeds(api: httpx.AsyncClient, upstream: FakeUpstream, status: int) -> None:
    upstream.script["Hospital 1"] = [status, status]

    body = (await upload(api, make_csv(hospital_rows(2)))).json()

    assert (body["processed_hospitals"], body["failed_hospitals"]) == (2, 0)
    assert body["batch_activated"] is True
    assert upstream.posts_for("Hospital 1") == 3
    assert len(upstream.hospitals) == 2


async def test_upstream_down_fails_every_row_without_any_create(api: httpx.AsyncClient, upstream: FakeUpstream) -> None:
    upstream.health.respond(503)

    body = (await upload(api, make_csv(hospital_rows(3)))).json()

    assert (body["processed_hospitals"], body["failed_hospitals"]) == (0, 3)
    assert body["batch_activated"] is False
    assert all(h["error"].startswith("upstream unavailable") for h in body["hospitals"])
    assert upstream.create.call_count == 0


async def test_activation_failure_leaves_rows_created_and_resume_finishes_the_job(
    api: httpx.AsyncClient, upstream: FakeUpstream
) -> None:
    upstream.activate_failures = 3

    body = (await upload(api, make_csv(hospital_rows(2)))).json()

    assert (body["processed_hospitals"], body["failed_hospitals"]) == (2, 0)
    assert body["batch_activated"] is False
    assert statuses(body) == ["created", "created"]
    status = (await api.get(f"/hospitals/bulk/{body['batch_id']}/status")).json()
    assert status["state"] == "completed"

    resumed = (await api.post(f"/hospitals/bulk/{body['batch_id']}/resume")).json()

    assert resumed["batch_activated"] is True
    assert statuses(resumed) == ["created_and_activated"] * 2
    assert upstream.create.call_count == 2  # resume only had activation left to do


# --- invalid CSV: rejected with 422 before any upstream call ----------------------------


@pytest.mark.parametrize(
    ("content", "expected"),
    [
        (
            b"City Hospital,12 Main St,555-0100\n",
            {"row": None, "field": None, "message": "missing header row: the first line must be name,address,phone"},
        ),
        (
            make_csv(hospital_rows(21)),
            {"row": None, "field": None, "message": "file has 21 data rows; the maximum is 20"},
        ),
        (
            b"name,address,phone\nCity Hospital,12 Main St,\n,9 Shore Rd,\n",
            {"row": 2, "field": "name", "message": "name is required"},
        ),
        (b"", {"row": None, "field": None, "message": "file is empty"}),
    ],
    ids=["missing-header", "more-than-20-rows", "missing-name", "empty-file"],
)
async def test_invalid_csv_is_rejected_before_any_upstream_call(
    api: httpx.AsyncClient, upstream: FakeUpstream, content: bytes, expected: dict
) -> None:
    response = await upload(api, content)

    assert response.status_code == 422
    assert response.json() == {"detail": "CSV validation failed", "errors": [expected]}
    assert upstream.health.call_count == 0
    assert upstream.create.call_count == 0


async def test_oversized_upload_is_rejected(api: httpx.AsyncClient, upstream: FakeUpstream) -> None:
    response = await upload(api, b"name,address\n" + b"x" * (100 * 1024))

    assert response.status_code == 422
    assert response.json()["errors"][0]["message"] == "file is larger than the 102400 byte limit"
    assert upstream.create.call_count == 0


async def test_request_without_a_file_uses_the_same_error_shape(api: httpx.AsyncClient) -> None:
    response = await api.post("/hospitals/bulk")

    assert response.status_code == 422
    assert response.json() == {
        "detail": "Invalid request",
        "errors": [{"row": None, "field": "file", "message": "Field required"}],
    }


# --- POST /hospitals/bulk/validate ------------------------------------------------------


async def test_validate_accepts_a_good_file_without_calling_upstream(
    api: httpx.AsyncClient, upstream: FakeUpstream
) -> None:
    response = await upload(api, make_csv(hospital_rows(3)), path="/hospitals/bulk/validate")

    assert response.status_code == 200
    assert response.json() == {"valid": True, "total_hospitals": 3, "errors": []}
    assert upstream.health.call_count == 0
    assert upstream.create.call_count == 0


async def test_validate_reports_every_problem(api: httpx.AsyncClient, upstream: FakeUpstream) -> None:
    content = b"name,address,phone\n,12 Main St,\nLakeside Clinic,,\n"

    response = await upload(api, content, path="/hospitals/bulk/validate")

    assert response.status_code == 200
    assert response.json() == {
        "valid": False,
        "total_hospitals": 0,
        "errors": [
            {"row": 1, "field": "name", "message": "name is required"},
            {"row": 2, "field": "address", "message": "address is required"},
        ],
    }
    assert upstream.create.call_count == 0


# --- POST /hospitals/bulk/{batch_id}/resume ---------------------------------------------


async def test_resume_retries_only_the_failed_row_and_activates(api: httpx.AsyncClient, upstream: FakeUpstream) -> None:
    upstream.script["Hospital 2"] = [500, 500, 500]
    first = (await upload(api, make_csv(hospital_rows(3)))).json()
    assert (first["processed_hospitals"], first["failed_hospitals"], first["batch_activated"]) == (2, 1, False)
    status = (await api.get(f"/hospitals/bulk/{first['batch_id']}/status")).json()
    assert status["state"] == "partially_failed"

    response = await api.post(f"/hospitals/bulk/{first['batch_id']}/resume")

    assert response.status_code == 200
    resumed = response.json()
    assert resumed["batch_id"] == first["batch_id"]
    assert (resumed["processed_hospitals"], resumed["failed_hospitals"]) == (3, 0)
    assert resumed["batch_activated"] is True
    assert statuses(resumed) == ["created_and_activated"] * 3
    assert upstream.posts_for("Hospital 1") == 1  # rows that were fine are not sent again
    assert upstream.posts_for("Hospital 2") == 4
    assert len(upstream.hospitals) == 3
    assert all(h["active"] for h in upstream.hospitals)


async def test_resume_finds_a_row_that_actually_landed_and_does_not_post_it_again(
    api: httpx.AsyncClient, upstream: FakeUpstream
) -> None:
    # The create lands but its response is lost, and the lookup fails too: the row is reported failed.
    upstream.script["Hospital 1"] = ["timeout_after_create"]
    upstream.list_failures = 3
    first = (await upload(api, make_csv(hospital_rows(2)))).json()
    assert statuses(first) == ["failed", "created"]
    assert "could not verify" in first["hospitals"][0]["error"]

    resumed = (await api.post(f"/hospitals/bulk/{first['batch_id']}/resume")).json()

    assert resumed["batch_activated"] is True
    assert upstream.posts_for("Hospital 1") == 1  # resume looked first and found it
    assert len(upstream.hospitals) == 2


async def test_resume_that_still_fails_stays_partially_failed(api: httpx.AsyncClient, upstream: FakeUpstream) -> None:
    upstream.script["Hospital 1"] = [422, 422]
    first = (await upload(api, make_csv(hospital_rows(2)))).json()

    resumed = (await api.post(f"/hospitals/bulk/{first['batch_id']}/resume")).json()

    assert (resumed["processed_hospitals"], resumed["failed_hospitals"]) == (1, 1)
    assert resumed["batch_activated"] is False
    assert upstream.activate.call_count == 0


async def test_resume_on_an_activated_batch_changes_nothing(api: httpx.AsyncClient, upstream: FakeUpstream) -> None:
    first = (await upload(api, make_csv(hospital_rows(2)))).json()

    response = await api.post(f"/hospitals/bulk/{first['batch_id']}/resume")

    assert response.status_code == 200
    assert response.json() == first
    assert upstream.create.call_count == 2
    assert upstream.activate.call_count == 1


async def test_resume_unknown_batch_is_404(api: httpx.AsyncClient) -> None:
    assert (await api.post(f"/hospitals/bulk/{uuid4()}/resume")).status_code == 404


# --- GET /hospitals/bulk/{batch_id}/status ----------------------------------------------


async def test_status_after_a_successful_batch(api: httpx.AsyncClient, upstream: FakeUpstream) -> None:
    body = (await upload(api, make_csv(hospital_rows(3)))).json()

    response = await api.get(f"/hospitals/bulk/{body['batch_id']}/status")

    assert response.status_code == 200
    assert response.json() == {
        "batch_id": body["batch_id"],
        "state": "activated",
        "total_hospitals": 3,
        "processed_hospitals": 3,
        "failed_hospitals": 0,
        "batch_activated": True,
    }


async def test_background_mode_returns_202_then_status_shows_the_result(
    api: httpx.AsyncClient, upstream: FakeUpstream
) -> None:
    response = await upload(api, make_csv(hospital_rows(3)), background="true")

    assert response.status_code == 202
    accepted = response.json()
    assert accepted["state"] == "pending"
    assert (accepted["total_hospitals"], accepted["processed_hospitals"]) == (3, 0)

    # The in-process test transport runs the background task before handing back the response.
    status = (await api.get(f"/hospitals/bulk/{accepted['batch_id']}/status")).json()
    assert status["state"] == "activated"
    assert status["processed_hospitals"] == 3


async def test_status_unknown_batch_is_404_and_bad_id_is_422(api: httpx.AsyncClient) -> None:
    assert (await api.get(f"/hospitals/bulk/{uuid4()}/status")).status_code == 404

    response = await api.get("/hospitals/bulk/not-a-uuid/status")
    assert response.status_code == 422
    assert response.json()["errors"][0]["field"] == "batch_id"


# --- DELETE /hospitals/bulk/{batch_id} --------------------------------------------------


async def test_rollback_deletes_the_batch_upstream_and_forgets_it(
    api: httpx.AsyncClient, upstream: FakeUpstream
) -> None:
    upstream.script["Hospital 2"] = [422]
    body = (await upload(api, make_csv(hospital_rows(3)))).json()
    assert len(upstream.hospitals) == 2

    response = await api.delete(f"/hospitals/bulk/{body['batch_id']}")

    assert response.status_code == 200
    assert response.json() == {"batch_id": body["batch_id"], "rolled_back": True}
    assert upstream.hospitals == []
    assert (await api.get(f"/hospitals/bulk/{body['batch_id']}/status")).status_code == 404


async def test_rollback_unknown_batch_is_404(api: httpx.AsyncClient, upstream: FakeUpstream) -> None:
    assert (await api.delete(f"/hospitals/bulk/{uuid4()}")).status_code == 404


async def test_rollback_reports_502_when_upstream_fails_and_keeps_the_batch(
    api: httpx.AsyncClient, upstream: FakeUpstream
) -> None:
    body = (await upload(api, make_csv(hospital_rows(2)))).json()
    upstream.delete.respond(500)

    response = await api.delete(f"/hospitals/bulk/{body['batch_id']}")

    assert response.status_code == 502
    assert (await api.get(f"/hospitals/bulk/{body['batch_id']}/status")).status_code == 200


async def test_rollback_and_resume_are_refused_while_a_batch_is_in_flight(
    api: httpx.AsyncClient, app: FastAPI, upstream: FakeUpstream
) -> None:
    batch_id = uuid4()
    await app.state.store.add(batch_id, [HospitalRow(row=1, name="City Hospital", address="12 Main St")])  # pending

    assert (await api.delete(f"/hospitals/bulk/{batch_id}")).status_code == 409
    assert (await api.post(f"/hospitals/bulk/{batch_id}/resume")).status_code == 409
    assert upstream.delete.call_count == 0


async def test_health(api: httpx.AsyncClient, upstream: FakeUpstream) -> None:
    response = await api.get("/health")

    assert response.status_code == 200
    assert response.json() == {"status": "ok", "store": "memory"}
    assert upstream.health.call_count == 0  # liveness does not depend on the upstream


# --- Serverless deployment: state in Redis, no background work ------------------------


async def test_other_instances_serve_status_resume_and_rollback_when_state_is_in_redis(
    redis_settings: Settings, upstream: FakeUpstream, redis: FakeRedis
) -> None:
    upstream.script = {"Hospital 2": [400]}
    async with running(redis_settings) as first:
        created = (await upload(first, make_csv(hospital_rows(3)))).json()
    assert (created["processed_hospitals"], created["failed_hospitals"]) == (2, 1)
    batch = f"/hospitals/bulk/{created['batch_id']}"

    # A second instance shares no memory with the first one; the batch has to come from Redis.
    async with running(redis_settings) as second:
        assert (await second.get("/health")).json() == {"status": "ok", "store": "redis"}
        assert (await second.get(f"{batch}/status")).json()["state"] == "partially_failed"
        resumed = (await second.post(f"{batch}/resume")).json()
    assert resumed["batch_activated"] is True
    assert statuses(resumed) == ["created_and_activated"] * 3
    assert upstream.posts_for("Hospital 1") == 1  # the resume did not create the good rows again

    async with running(redis_settings) as third:
        assert (await third.get(f"{batch}/status")).json()["state"] == "activated"
        assert (await third.delete(batch)).status_code == 200
        assert (await third.get(f"{batch}/status")).status_code == 404
    assert (redis.hashes, redis.strings) == ({}, {})


async def test_background_mode_is_refused_where_it_cannot_run(settings: Settings, upstream: FakeUpstream) -> None:
    async with running(dataclasses.replace(settings, background_enabled=False)) as api:
        refused = await upload(api, make_csv(hospital_rows(3)), background="true")
        normal = await upload(api, make_csv(hospital_rows(3)))

    assert refused.status_code == 400
    assert "background mode is not available" in refused.json()["detail"]
    assert normal.status_code == 200
    assert upstream.create.call_count == 3  # only the normal call reached the upstream


async def test_store_outage_is_a_503_and_nothing_is_sent_upstream(
    redis_settings: Settings, upstream: FakeUpstream, redis: FakeRedis
) -> None:
    redis.fail_with = 500
    async with running(redis_settings) as api:
        response = await upload(api, make_csv(hospital_rows(3)))

    assert response.status_code == 503
    assert response.json() == {"detail": "batch store is unavailable, try again shortly"}
    assert (upstream.health.call_count, upstream.create.call_count) == (0, 0)


async def test_logs_are_json_lines_carrying_the_batch_id(
    api: httpx.AsyncClient, upstream: FakeUpstream, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.INFO)

    body = (await upload(api, make_csv(hospital_rows(1)))).json()

    entries = [json.loads(JsonFormatter().format(record)) for record in caplog.records]
    finished = next(e for e in entries if e["message"] == "batch run finished")
    assert finished["batch_id"] == body["batch_id"]
    assert (finished["state"], finished["processed"], finished["failed"]) == ("activated", 1, 0)
    created = next(e for e in entries if e["message"] == "hospital created")
    assert (created["batch_id"], created["row"], created["level"]) == (body["batch_id"], 1, "INFO")
