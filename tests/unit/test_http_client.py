"""Unit tests for ResilientHttpClient rate throttling, Retry-After, retries, and timestamp parsing."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from email.utils import format_datetime

import httpx
import pandas as pd
import pytest

from ingestion.http_client import (
    PublicApiError,
    ResilientHttpClient,
    parse_retry_after_seconds,
)
from ingestion.validators.rules import parse_timestamps


class FakeClock:
    """Deterministic monotonic clock and sleep recorder for fast unit tests."""

    def __init__(self, initial: float = 100.0) -> None:
        self.now = initial
        self.sleeps: list[float] = []

    def clock(self) -> float:
        return self.now

    def sleep(self, duration: float) -> None:
        self.sleeps.append(round(duration, 6))
        self.now += duration


def test_rate_limit_request_spacing_throttles_consecutive_calls() -> None:
    clock = FakeClock()
    call_timestamps: list[float] = []

    def handler(request: httpx.Request) -> httpx.Response:
        call_timestamps.append(clock.now)
        # Simulate 0.05s network time per call
        clock.now += 0.05
        return httpx.Response(200, json={"ok": True, "url": str(request.url)})

    with ResilientHttpClient(
        min_interval_seconds=0.25,
        transport=httpx.MockTransport(handler),
        sleep_fn=clock.sleep,
        clock_fn=clock.clock,
    ) as client:
        assert client.get_json("https://data.sec.gov/submissions/CIK0000320193.json")["ok"] is True
        assert client.get_json("https://data.sec.gov/submissions/CIK0000789019.json")["ok"] is True
        assert client.get_json("https://data.sec.gov/submissions/CIK0000019617.json")["ok"] is True

    # First call happens immediately; next two calls sleep 0.20s each (0.25s interval - 0.05s elapsed)
    assert clock.sleeps == [0.2, 0.2]
    assert round(call_timestamps[1] - call_timestamps[0], 4) >= 0.25
    assert round(call_timestamps[2] - call_timestamps[1], 4) >= 0.25


def test_429_honors_retry_after_header_and_recovers() -> None:
    clock = FakeClock()
    attempts = 0

    def handler(_request: httpx.Request) -> httpx.Response:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            return httpx.Response(
                429,
                headers={"Retry-After": "3.5"},
                json={"error": "rate limited"},
            )
        return httpx.Response(200, json={"recovered": True, "attempts": attempts})

    with ResilientHttpClient(
        min_interval_seconds=0.0,
        max_retries=2,
        backoff_base_seconds=1.0,
        transport=httpx.MockTransport(handler),
        sleep_fn=clock.sleep,
        clock_fn=clock.clock,
    ) as client:
        payload = client.get_json("https://api.fdic.gov/banks/institutions")

    assert payload == {"recovered": True, "attempts": 2}
    assert clock.sleeps == [3.5]


def test_parse_retry_after_supports_http_date_and_seconds() -> None:
    ref = datetime(2026, 11, 25, 12, 0, 0, tzinfo=timezone.utc)
    future_hdr = format_datetime(ref + timedelta(seconds=7), usegmt=True)
    assert parse_retry_after_seconds("4", now_utc=ref) == 4.0
    assert pytest.approx(parse_retry_after_seconds(future_hdr, now_utc=ref) or 0.0, abs=0.01) == 7.0
    assert parse_retry_after_seconds("not-a-date", now_utc=ref) is None


def test_503_and_timeout_exponential_backoff_recovery() -> None:
    clock = FakeClock()
    attempts = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise httpx.ReadTimeout("Upstream read timed out", request=request)
        if attempts == 2:
            return httpx.Response(503, text="Service temporarily unavailable")
        return httpx.Response(200, json={"status": "ok", "attempts": attempts})

    with ResilientHttpClient(
        min_interval_seconds=0.0,
        max_retries=3,
        backoff_base_seconds=1.5,
        transport=httpx.MockTransport(handler),
        sleep_fn=clock.sleep,
        clock_fn=clock.clock,
    ) as client:
        data = client.get_json("https://www.consumerfinance.gov/data-research/consumer-complaints/search/api/v1/")

    assert data == {"status": "ok", "attempts": 3}
    # Attempt 1 backoff = 1.5 * 2^0 = 1.5; Attempt 2 backoff = 1.5 * 2^1 = 3.0
    assert clock.sleeps == [1.5, 3.0]


def test_terminal_failure_after_exhausting_retries_and_immediate_4xx_error() -> None:
    clock = FakeClock()
    calls_503 = 0

    def always_503(_request: httpx.Request) -> httpx.Response:
        nonlocal calls_503
        calls_503 += 1
        return httpx.Response(503, text="Upstream down")

    with ResilientHttpClient(
        min_interval_seconds=0.0,
        max_retries=2,
        backoff_base_seconds=0.5,
        transport=httpx.MockTransport(always_503),
        sleep_fn=clock.sleep,
        clock_fn=clock.clock,
    ) as client:
        with pytest.raises(PublicApiError) as exc_info:
            client.get("https://api.fdic.gov/banks/financials")

    assert calls_503 == 3
    assert exc_info.value.status_code == 503
    assert clock.sleeps == [0.5, 1.0]

    # Non-retryable 403 fails on attempt 1 without sleeping
    calls_403 = 0
    clock_403 = FakeClock()

    def forbidden(_request: httpx.Request) -> httpx.Response:
        nonlocal calls_403
        calls_403 += 1
        return httpx.Response(403, text="Missing User-Agent")

    with ResilientHttpClient(
        min_interval_seconds=0.0,
        max_retries=3,
        transport=httpx.MockTransport(forbidden),
        sleep_fn=clock_403.sleep,
        clock_fn=clock_403.clock,
    ) as client:
        with pytest.raises(PublicApiError) as exc_403:
            client.get("https://data.sec.gov/api/xbrl/companyfacts/CIK0000320193.json")

    assert calls_403 == 1
    assert exc_403.value.status_code == 403
    assert clock_403.sleeps == []


def test_follows_301_redirects_automatically() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.host == "banks.data.fdic.gov":
            return httpx.Response(
                301,
                headers={"Location": "https://api.fdic.gov/banks/institutions"},
            )
        return httpx.Response(200, json={"host": request.url.host})

    with ResilientHttpClient(
        min_interval_seconds=0.0,
        transport=httpx.MockTransport(handler),
    ) as client:
        res = client.get_json("https://banks.data.fdic.gov/api/institutions")

    assert res == {"host": "api.fdic.gov"}


def test_parse_timestamps_handles_fractional_ms_and_existing_formats() -> None:
    raw = pd.Series(
        [
            "2026-11-23T22:01:27.000Z",
            "2026-11-23T22:01:27.123456+00:00",
            "2025-01-15T08:30:00Z",
            "2025-01-15 08:30:00",
            None,
            "NOT_A_TIMESTAMP",
        ],
        dtype=object,
    )
    parsed = parse_timestamps(raw)
    assert parsed.iloc[0] == pd.Timestamp("2026-11-23T22:01:27Z")
    assert parsed.iloc[1] == pd.Timestamp("2026-11-23T22:01:27.123456Z")
    assert parsed.iloc[2] == pd.Timestamp("2025-01-15T08:30:00Z")
    assert parsed.iloc[3] == pd.Timestamp("2025-01-15T08:30:00Z")
    assert pd.isna(parsed.iloc[4])
    assert pd.isna(parsed.iloc[5])
