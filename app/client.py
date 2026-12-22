"""Client for the upstream Hospital Directory API: retries, backoff and duplicate-safe creates."""

import asyncio
import logging
import random
from typing import Any
from uuid import UUID

import httpx

from app.config import Settings
from app.models import HospitalRow, UpstreamHospital, hospital_key

logger = logging.getLogger(__name__)


class UpstreamError(Exception):
    """An upstream call failed for good (retries, if any applied, are used up)."""

    def __init__(self, message: str, *, status_code: int | None = None) -> None:
        super().__init__(message)
        self.status_code = status_code


class _RetryableError(Exception):
    """One attempt failed in a way worth retrying: timeout, dropped connection, 5xx or 429."""

    def __init__(self, reason: str, *, ambiguous: bool, retry_after: float | None = None) -> None:
        super().__init__(reason)
        self.reason = reason
        # True when upstream may have applied the request even though we saw no success.
        self.ambiguous = ambiguous
        self.retry_after = retry_after


class UpstreamClient:
    def __init__(self, http: httpx.AsyncClient, settings: Settings) -> None:
        self._http = http
        self._settings = settings
        # One semaphore for the whole process, so two uploads at once still
        # send at most `concurrency` creates to the upstream.
        self._create_slots = asyncio.Semaphore(settings.concurrency)

    async def wake(self) -> None:
        """Hit the upstream health check. Wakes a sleeping free-tier instance with a harmless GET."""
        await self._send_idempotent("GET", "/")

    async def create_hospital(
        self, row: HospitalRow, batch_id: UUID, *, check_first: bool = False
    ) -> UpstreamHospital:
        """Create one hospital, never twice.

        The upstream POST has no idempotency key. Whenever an earlier attempt may
        have been applied (timeout, dropped connection, 5xx), we look for the row
        in the batch before sending another POST. `check_first` does that lookup
        before the very first POST too; resume uses it.
        """
        payload = {
            "name": row.name,
            "address": row.address,
            "phone": row.phone,
            "creation_batch_id": str(batch_id),
        }
        log = {"batch_id": str(batch_id), "row": row.row}
        max_attempts = self._settings.max_attempts
        may_exist = check_first
        last_reason = ""

        async with self._create_slots:
            for attempt in range(1, max_attempts + 1):
                if may_exist:
                    existing = await self._find_existing(row, batch_id)
                    if existing is not None:
                        return existing
                try:
                    response = await self._send_once("POST", "/hospitals/", payload)
                except _RetryableError as exc:
                    may_exist = exc.ambiguous
                    last_reason = exc.reason
                    logger.warning(
                        "create attempt failed",
                        extra={**log, "attempt": attempt, "max_attempts": max_attempts, "reason": exc.reason},
                    )
                    if attempt < max_attempts:
                        await self._sleep_before_retry(attempt, exc.retry_after)
                    continue
                hospital = _parse_hospital(response)
                logger.info("hospital created", extra={**log, "hospital_id": hospital.id, "attempt": attempt})
                return hospital

            # Out of attempts. If the last one may have landed, look once more before calling it failed.
            if may_exist:
                existing = await self._find_existing(row, batch_id)
                if existing is not None:
                    return existing
        raise UpstreamError(f"{last_reason} after {max_attempts} attempts")

    async def list_batch(self, batch_id: UUID) -> list[UpstreamHospital]:
        try:
            response = await self._send_idempotent("GET", f"/hospitals/batch/{batch_id}")
        except UpstreamError as exc:
            if exc.status_code == 404:  # upstream answers 404 when the batch has no hospitals
                return []
            raise
        try:
            return [UpstreamHospital.model_validate(item) for item in response.json()]
        except (ValueError, TypeError) as exc:
            raise UpstreamError("upstream returned an unexpected batch listing") from exc

    async def activate_batch(self, batch_id: UUID) -> None:
        await self._send_idempotent("PATCH", f"/hospitals/batch/{batch_id}/activate")

    async def delete_batch(self, batch_id: UUID) -> bool:
        """Delete every hospital in the batch. False when upstream had none (404)."""
        try:
            await self._send_idempotent("DELETE", f"/hospitals/batch/{batch_id}")
        except UpstreamError as exc:
            if exc.status_code == 404:
                return False
            raise
        return True

    async def _find_existing(self, row: HospitalRow, batch_id: UUID) -> UpstreamHospital | None:
        try:
            hospitals = await self.list_batch(batch_id)
        except UpstreamError as exc:
            # We cannot prove the row is absent, so we must not POST it again.
            raise UpstreamError(
                f"could not verify whether the hospital already exists upstream ({exc}); "
                "not retrying, to avoid a duplicate"
            ) from exc
        key = hospital_key(row.name, row.address)
        for hospital in hospitals:
            if hospital_key(hospital.name, hospital.address) == key:
                logger.info(
                    "hospital already exists upstream, not creating it again",
                    extra={"batch_id": str(batch_id), "row": row.row, "hospital_id": hospital.id},
                )
                return hospital
        return None

    async def _send_idempotent(self, method: str, path: str) -> httpx.Response:
        """Send a call that is safe to repeat (GET, activate, delete), with retries."""
        max_attempts = self._settings.max_attempts
        for attempt in range(1, max_attempts + 1):
            try:
                return await self._send_once(method, path)
            except _RetryableError as exc:
                logger.warning(
                    "upstream call failed",
                    extra={"method": method, "path": path, "attempt": attempt, "reason": exc.reason},
                )
                if attempt == max_attempts:
                    raise UpstreamError(f"{exc.reason} after {max_attempts} attempts") from exc
                await self._sleep_before_retry(attempt, exc.retry_after)
        raise AssertionError("unreachable: the loop returns or raises")

    async def _send_once(self, method: str, path: str, json: dict[str, Any] | None = None) -> httpx.Response:
        """One attempt. Sorts the outcome into success, retryable, or permanent failure."""
        try:
            response = await self._http.request(method, path, json=json)
        except httpx.TimeoutException as exc:
            raise _RetryableError(f"upstream timeout ({type(exc).__name__})", ambiguous=True) from exc
        except httpx.TransportError as exc:
            raise _RetryableError(f"upstream connection error ({type(exc).__name__})", ambiguous=True) from exc

        status = response.status_code
        if status == 429:  # rejected before doing any work, so nothing was created
            raise _RetryableError("upstream HTTP 429", ambiguous=False, retry_after=_retry_after(response))
        if status >= 500:  # a 502/504 from a proxy can hide a write that succeeded
            raise _RetryableError(f"upstream HTTP {status}", ambiguous=True)
        if not response.is_success:  # other 4xx (or a redirect): retrying the same request cannot help
            raise UpstreamError(f"upstream HTTP {status}: {_error_detail(response)}", status_code=status)
        return response

    async def _sleep_before_retry(self, attempt: int, retry_after: float | None) -> None:
        """Exponential backoff with full jitter; honours Retry-After up to the cap."""
        cap = self._settings.backoff_max_seconds
        delay = random.uniform(0, min(cap, self._settings.backoff_base_seconds * 2 ** (attempt - 1)))
        if retry_after is not None:
            delay = max(delay, min(retry_after, cap))
        await asyncio.sleep(delay)


def _parse_hospital(response: httpx.Response) -> UpstreamHospital:
    try:
        return UpstreamHospital.model_validate(response.json())
    except ValueError as exc:  # bad JSON and pydantic validation errors are both ValueError
        raise UpstreamError("upstream returned an unexpected response to the create call") from exc


def _retry_after(response: httpx.Response) -> float | None:
    try:
        return max(0.0, float(response.headers["Retry-After"]))
    except (KeyError, ValueError):  # header absent, or in the HTTP-date form we do not bother with
        return None


def _error_detail(response: httpx.Response) -> str:
    """Pull the readable part out of a FastAPI-style error body."""
    try:
        detail = response.json()["detail"]
    except (ValueError, KeyError, TypeError):
        return response.text[:200]
    if isinstance(detail, list):  # 422 validation errors: [{"loc": [...], "msg": "..."}]
        return "; ".join(
            f"{'.'.join(str(part) for part in item.get('loc', []))}: {item.get('msg', '')}"
            if isinstance(item, dict)
            else str(item)
            for item in detail
        )
    return str(detail)
