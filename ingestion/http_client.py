"""Resilient rate-limited HTTP client for keyless public financial APIs."""

from __future__ import annotations

from collections.abc import Callable, Mapping
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
import logging
import time
from typing import Any

import httpx

logger = logging.getLogger(__name__)

RETRYABLE_STATUS_CODES: frozenset[int] = frozenset({424, 429, 500, 502, 503, 504})


class PublicApiError(RuntimeError):
    """Raised when a public API request fails after retries or returns a non-retryable error."""

    def __init__(
        self,
        message: str,
        *,
        url: str | None = None,
        status_code: int | None = None,
        response_body: str | None = None,
    ) -> None:
        super().__init__(message)
        self.url = url
        self.status_code = status_code
        self.response_body = response_body


def parse_retry_after_seconds(
    header_value: str | None,
    *,
    now_utc: datetime | None = None,
) -> float | None:
    """Parse an HTTP Retry-After header (delta-seconds or RFC-7231 date) into non-negative seconds."""
    if not header_value:
        return None
    raw = header_value.strip()
    if not raw:
        return None
    try:
        return max(0.0, float(raw))
    except ValueError:
        pass
    try:
        target_dt = parsedate_to_datetime(raw)
        if target_dt.tzinfo is None:
            target_dt = target_dt.replace(tzinfo=timezone.utc)
        ref_now = now_utc or datetime.now(timezone.utc)
        return max(0.0, (target_dt - ref_now).total_seconds())
    except (TypeError, ValueError, OverflowError):
        return None


class ResilientHttpClient:
    """Synchronous httpx wrapper enforcing fair-access request spacing and exponential retry backoff."""

    def __init__(
        self,
        *,
        headers: Mapping[str, str] | None = None,
        timeout_seconds: float = 30.0,
        min_interval_seconds: float = 0.25,
        max_retries: int = 3,
        backoff_base_seconds: float = 1.0,
        max_backoff_seconds: float = 30.0,
        retryable_statuses: frozenset[int] = RETRYABLE_STATUS_CODES,
        transport: httpx.BaseTransport | None = None,
        sleep_fn: Callable[[float], None] = time.sleep,
        clock_fn: Callable[[], float] = time.monotonic,
    ) -> None:
        if min_interval_seconds < 0:
            raise ValueError("min_interval_seconds must be >= 0.")
        if max_retries < 0:
            raise ValueError("max_retries must be >= 0.")

        self.min_interval_seconds = float(min_interval_seconds)
        self.max_retries = int(max_retries)
        self.backoff_base_seconds = float(backoff_base_seconds)
        self.max_backoff_seconds = float(max_backoff_seconds)
        self.retryable_statuses = retryable_statuses
        self._sleep = sleep_fn
        self._clock = clock_fn
        self._last_request_ts: float | None = None

        merged_headers: dict[str, str] = {
            "Accept": "application/json",
            "Accept-Encoding": "gzip, deflate",
        }
        if headers:
            merged_headers.update(headers)

        self._client = httpx.Client(
            headers=merged_headers,
            timeout=httpx.Timeout(timeout_seconds),
            follow_redirects=True,
            transport=transport,
        )

    def __enter__(self) -> ResilientHttpClient:
        return self

    def __exit__(self, exc_type, exc_val, exc_tb) -> None:
        self.close()

    def close(self) -> None:
        self._client.close()

    def _throttle(self) -> None:
        if self.min_interval_seconds <= 0:
            self._last_request_ts = self._clock()
            return
        now = self._clock()
        if self._last_request_ts is not None:
            elapsed = now - self._last_request_ts
            remaining = self.min_interval_seconds - elapsed
            if remaining > 1e-9:
                self._sleep(remaining)
                now = self._clock()
        self._last_request_ts = now

    def _compute_backoff(self, attempt: int, retry_after_header: str | None = None) -> float:
        parsed_ra = parse_retry_after_seconds(retry_after_header)
        if parsed_ra is not None:
            return min(self.max_backoff_seconds, parsed_ra)
        exp_delay = self.backoff_base_seconds * (2 ** (attempt - 1))
        return min(self.max_backoff_seconds, exp_delay)

    def request(
        self,
        method: str,
        url: str,
        *,
        params: Mapping[str, Any] | None = None,
        headers: Mapping[str, str] | None = None,
    ) -> httpx.Response:
        """Execute an HTTP request with spacing, Retry-After support, and bounded retries."""
        total_attempts = self.max_retries + 1
        last_error: Exception | None = None

        for attempt in range(1, total_attempts + 1):
            self._throttle()
            try:
                resp = self._client.request(method, url, params=params, headers=headers)
            except httpx.TransportError as exc:
                last_error = exc
                if attempt <= self.max_retries:
                    delay = self._compute_backoff(attempt)
                    logger.warning(
                        "HTTP transport error (%s) on %s %s [attempt %d/%d]; retrying in %.2fs",
                        exc.__class__.__name__,
                        method,
                        url,
                        attempt,
                        total_attempts,
                        delay,
                    )
                    if delay > 0:
                        self._sleep(delay)
                    continue
                raise PublicApiError(
                    f"HTTP transport failure after {total_attempts} attempts for {url}: {exc}",
                    url=url,
                ) from exc

            if 200 <= resp.status_code < 300:
                return resp

            body_snippet = resp.text[:500] if resp.text else ""
            if resp.status_code in self.retryable_statuses and attempt <= self.max_retries:
                delay = self._compute_backoff(attempt, resp.headers.get("Retry-After"))
                logger.warning(
                    "Retryable HTTP %d on %s %s [attempt %d/%d]; retrying in %.2fs",
                    resp.status_code,
                    method,
                    url,
                    attempt,
                    total_attempts,
                    delay,
                )
                if delay > 0:
                    self._sleep(delay)
                continue

            raise PublicApiError(
                f"Public API request failed with HTTP {resp.status_code} for {url} "
                f"(attempt {attempt}/{total_attempts}): {body_snippet}",
                url=url,
                status_code=resp.status_code,
                response_body=body_snippet,
            )

        raise PublicApiError(
            f"Exhausted retries for {url}: {last_error}",
            url=url,
        )

    def get(
        self,
        url: str,
        *,
        params: Mapping[str, Any] | None = None,
        headers: Mapping[str, str] | None = None,
    ) -> httpx.Response:
        return self.request("GET", url, params=params, headers=headers)

    def get_json(
        self,
        url: str,
        *,
        params: Mapping[str, Any] | None = None,
        headers: Mapping[str, str] | None = None,
    ) -> Any:
        resp = self.get(url, params=params, headers=headers)
        try:
            return resp.json()
        except ValueError as exc:
            snippet = resp.text[:500] if resp.text else ""
            raise PublicApiError(
                f"Invalid JSON payload returned from {url}: {exc}",
                url=url,
                status_code=resp.status_code,
                response_body=snippet,
            ) from exc
