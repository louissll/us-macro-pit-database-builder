"""Rate-limited client for the FRED/ALFRED API."""

from __future__ import annotations

import json
import os
import time
from collections.abc import Iterator
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import urlopen

BASE_URL = "https://api.stlouisfed.org/fred"
EARLIEST_REALTIME_DATE = "1776-07-04"
LATEST_REALTIME_DATE = "9999-12-31"
OBSERVATION_PAGE_SIZE = 100_000
LIST_PAGE_SIZE = 10_000
MIN_SECONDS_BETWEEN_REQUESTS = 0.55  # FRED allows 120 requests a minute
RETRYABLE_HTTP = {429, 500, 502, 503, 504}


class FredAPIError(RuntimeError):
    pass


# FRED/ALFRED API client, throttled to FRED's rate limit
class FredClient:
    # key comes from FRED_API_KEY unless given
    def __init__(self, api_key: str | None = None, timeout: int = 120, max_attempts: int = 5) -> None:
        self.api_key = api_key or os.environ.get("FRED_API_KEY")
        if not self.api_key:
            raise FredAPIError("FRED_API_KEY is required; export it before downloading.")
        self.timeout = timeout
        self.max_attempts = max_attempts
        self._last_request = 0.0
        self.requests_made = 0

    # wait so requests stay under 120 a minute
    def _throttle(self) -> None:
        wait = MIN_SECONDS_BETWEEN_REQUESTS - (time.monotonic() - self._last_request)
        if wait > 0:
            time.sleep(wait)
        self._last_request = time.monotonic()

    # one API call, retried with backoff on 429/5xx and network errors
    def _get(self, endpoint: str, **params: Any) -> dict[str, Any]:
        query = urlencode({"api_key": self.api_key, "file_type": "json", **params})
        url = f"{BASE_URL}/{endpoint}?{query}"
        for attempt in range(self.max_attempts):
            self._throttle()
            self.requests_made += 1
            try:
                with urlopen(url, timeout=self.timeout) as response:
                    payload = json.load(response)
            except HTTPError as exc:
                if exc.code not in RETRYABLE_HTTP or attempt == self.max_attempts - 1:
                    detail = exc.read().decode("utf-8", "replace")[:300]
                    raise FredAPIError(f"{endpoint} failed with HTTP {exc.code}: {detail}") from exc
            except (URLError, TimeoutError, ConnectionError) as exc:
                if attempt == self.max_attempts - 1:
                    raise FredAPIError(f"{endpoint} failed: {exc}") from exc
            else:
                if "error_code" in payload:
                    raise FredAPIError(payload.get("error_message", "FRED API error"))
                return payload
            time.sleep(min(60, 2 ** (attempt + 1)))
        raise AssertionError("unreachable")

    # follow offset pagination until every row is read
    def _paged(self, endpoint: str, key: str, page_size: int, **params: Any) -> Iterator[dict[str, Any]]:
        offset = 0
        while True:
            payload = self._get(endpoint, limit=page_size, offset=offset, **params)
            page = payload.get(key, [])
            yield from page
            offset += len(page)
            if not page or offset >= int(payload.get("count", 0)):
                return

    # title, frequency, units and last_updated stamp
    def series_metadata(self, series_id: str) -> dict[str, Any]:
        series = self._get("series", series_id=series_id).get("seriess", [])
        if not series:
            raise FredAPIError(f"No metadata returned for {series_id}")
        return series[0]

    # the release a series is published in, if any
    def series_release(self, series_id: str) -> dict[str, Any] | None:
        releases = self._get("series/release", series_id=series_id).get("releases", [])
        return releases[0] if releases else None

    # publication dates on or after realtime_start
    def vintage_dates(self, series_id: str, realtime_start: str = EARLIEST_REALTIME_DATE) -> list[str]:
        return [
            str(d)
            for d in self._paged(
                "series/vintagedates", "vintage_dates", LIST_PAGE_SIZE,
                series_id=series_id, realtime_start=realtime_start,
                realtime_end=LATEST_REALTIME_DATE, sort_order="asc",
            )
        ]

    # value intervals in a real-time window, clipped to it by ALFRED
    def observations(self, series_id: str, realtime_start: str, realtime_end: str) -> list[dict[str, Any]]:
        return list(
            self._paged(
                "series/observations", "observations", OBSERVATION_PAGE_SIZE,
                series_id=series_id, realtime_start=realtime_start, realtime_end=realtime_end,
                output_type=1, sort_order="asc",
            )
        )

    # past and scheduled publication dates of a release
    def release_dates(self, release_id: int) -> list[str]:
        return [
            row["date"]
            for row in self._paged(
                "release/dates", "release_dates", LIST_PAGE_SIZE,
                release_id=release_id, realtime_start=EARLIEST_REALTIME_DATE,
                realtime_end=LATEST_REALTIME_DATE, sort_order="asc",
                include_release_dates_with_no_data="true",
            )
        ]
