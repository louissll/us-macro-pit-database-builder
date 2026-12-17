"""Tests for vintage stitching, incremental updates, repair and backfill."""

from __future__ import annotations

import itertools
from datetime import date, timedelta

import pandas as pd
import pytest

from src.config import SeriesSpec
from src.database import (
    OPEN_END,
    compact,
    connect,
    integrity_report,
    rebuild_backfill,
    repair,
)
from src.download import plan_windows, sync_calendars, sync_series
from src.fred import FredAPIError
from src.pit import known_at


def d(text: str) -> date:
    return date.fromisoformat(text)


# in-memory ALFRED that clips intervals to the requested window like the real API
class FakeAlfred:

    def __init__(
        self, truth: dict[str, dict[str, float | None]], max_vintages: int = 1000, stamp: str = "2020-01-01 00:00:00-05"
    ):
        self.truth = dict(sorted(truth.items()))
        self.max_vintages = max_vintages
        self.stamp = stamp
        self.requests_made = 0
        self.fail_on_call: int | None = None
        self.observation_calls = 0

    # ground truth as merged intervals
    def intervals(self) -> list[tuple[str, str, float, str, str]]:
        vintages = list(self.truth)
        obs_dates = sorted({o for snapshot in self.truth.values() for o in snapshot})
        out = []
        for obs in obs_dates:
            current = None
            for i, v in enumerate(vintages):
                end = OPEN_END if i + 1 == len(vintages) else (d(vintages[i + 1]) - timedelta(days=1)).isoformat()
                value = self.truth[v].get(obs)
                if value is not None and current and current[2] == value and current[4] == (d(v) - timedelta(days=1)).isoformat():
                    current = (current[0], current[1], value, current[3], end)
                    out[-1] = current
                elif value is not None:
                    current = ("X", obs, value, v, end)
                    out.append(current)
                else:
                    current = None
        return sorted(out, key=lambda r: (r[1], r[3]))

    def series_metadata(self, series_id):
        return {"id": series_id, "title": "Fake", "frequency": "Monthly", "units": "Index",
                "last_updated": self.stamp}

    def series_release(self, series_id):
        return {"id": 10, "name": "Fake Release"}

    def vintage_dates(self, series_id, realtime_start="1776-07-04"):
        return [v for v in self.truth if v >= realtime_start]

    def observations(self, series_id, realtime_start, realtime_end):
        self.observation_calls += 1
        if self.fail_on_call == self.observation_calls:
            raise FredAPIError("simulated outage")
        spanned = [v for v in self.truth if realtime_start <= v <= realtime_end]
        if len(spanned) > self.max_vintages:
            raise FredAPIError("too many vintage dates")
        rows = []
        for _, obs, value, start, end in self.intervals():
            if start <= realtime_end and end >= realtime_start:
                rows.append({"date": obs, "value": str(value),
                             "realtime_start": max(start, realtime_start),
                             "realtime_end": min(end, realtime_end)})
        return rows

    def release_dates(self, release_id):
        return list(self.truth)


# stored rows in comparable form
def stored(connection) -> list[tuple]:
    rows = connection.execute(
        "SELECT series_id, observation_date, value, realtime_start, realtime_end FROM observations "
        "ORDER BY observation_date, realtime_start"
    ).fetchall()
    return [(s, o.isoformat(), v, a.isoformat(), b.isoformat()) for s, o, v, a, b in rows]


TRUTH = {
    "2020-01-02": {"2019-11-01": 1.0, "2019-12-01": 2.0},
    "2020-01-03": {"2019-11-01": 1.0, "2019-12-01": 2.1},
    "2020-01-05": {"2019-11-01": 1.0, "2019-12-01": 2.1},
    "2020-01-08": {"2019-11-01": 1.5, "2019-12-01": 2.1, "2020-01-01": 3.0},
    "2020-01-09": {"2019-11-01": 1.5, "2019-12-01": None, "2020-01-01": 3.0},
    "2020-01-10": {"2019-11-01": 1.5, "2019-12-01": 2.2, "2020-01-01": 3.0},
    "2020-02-11": {"2019-11-01": 1.5, "2019-12-01": 2.2, "2020-01-01": 3.1, "2020-02-01": 4.0},
}
SPEC = SeriesSpec("X", "test")


def test_windows_are_contiguous_and_bounded() -> None:
    vintages = list(TRUTH)
    windows = plan_windows(vintages, "1776-07-04", chunk=3)
    assert windows[0][0] == "1776-07-04" and windows[-1][1] == OPEN_END
    for (_, end), (start, _) in itertools.pairwise(windows):
        assert d(start) - d(end) == timedelta(days=1)


@pytest.mark.parametrize("chunk", [1, 2, 3, 100])
def test_chunked_full_load_reproduces_alfred_exactly(chunk: int) -> None:
    fake = FakeAlfred(TRUTH, max_vintages=chunk)
    connection = connect(":memory:")
    sync_series(fake, connection, SPEC, chunk=chunk)
    assert stored(connection) == fake.intervals()
    report = integrity_report(connection)
    assert report[["inverted", "overlapping", "redundant_splits"]].sum().sum() == 0


def test_incremental_update_equals_full_load() -> None:
    vintages = list(TRUTH)
    connection = connect(":memory:")
    for k in range(1, len(vintages) + 1):
        partial = FakeAlfred({v: TRUTH[v] for v in vintages[:k]}, stamp=f"2020-02-{k:02d} 00:00:00-05")
        sync_series(partial, connection, SPEC, chunk=2)
    assert stored(connection) == FakeAlfred(TRUTH).intervals()


def test_unchanged_stamp_skips_download() -> None:
    connection = connect(":memory:")
    fake = FakeAlfred(TRUTH)
    sync_series(fake, connection, SPEC)
    calls = fake.observation_calls
    assert "unchanged" in sync_series(fake, connection, SPEC)
    assert fake.observation_calls == calls


def test_interrupted_download_resumes_consistently() -> None:
    connection = connect(":memory:")
    fake = FakeAlfred(TRUTH, max_vintages=2)
    fake.fail_on_call = 3
    with pytest.raises(FredAPIError):
        sync_series(fake, connection, SPEC, chunk=2)
    fake.fail_on_call = None
    sync_series(fake, connection, SPEC, chunk=2)
    assert stored(connection) == fake.intervals()


def test_repair_fixes_old_downloader_output() -> None:
    fake = FakeAlfred(TRUTH, max_vintages=100)
    vintages = list(TRUTH)
    connection = connect(":memory:")
    old_windows = [("1776-07-04", vintages[2]), (vintages[3], vintages[5]), (vintages[6], OPEN_END)]
    for start, end in old_windows:
        for row in fake.observations("X", start, end):
            connection.execute(
                "INSERT INTO observations VALUES ('X', ?, ?, ?, ?, NULL)",
                [row["date"], float(row["value"]), row["realtime_start"], row["realtime_end"]],
            )
    assert connection.execute("SELECT count(*) FROM pit_vintage('X', '2020-01-06')").fetchone()[0] == 0
    repair(connection)
    assert stored(connection) == fake.intervals()
    assert connection.execute("SELECT count(*) FROM pit_vintage('X', '2020-01-06')").fetchone()[0] == 2
    before = stored(connection)
    repair(connection)
    assert stored(connection) == before


def test_backfill_extends_history_before_first_vintage_and_is_flagged() -> None:
    connection = connect(":memory:")
    rows = [
        ("2015-01-01", 1.0, "2020-01-10", OPEN_END),
        ("2019-11-01", 2.0, "2020-01-10", OPEN_END),
        ("2020-01-01", 3.0, "2020-01-11", OPEN_END),
        ("2020-02-01", 4.0, "2020-02-13", OPEN_END),
        ("2020-03-01", 5.0, "2020-03-15", OPEN_END),
    ]
    for obs, value, start, end in rows:
        connection.execute("INSERT INTO observations VALUES ('X', ?, ?, ?, ?, NULL)", [obs, value, start, end])
    assert rebuild_backfill(connection) == 2
    lag = connection.execute("SELECT DISTINCT assumed_lag_days FROM backfill_observations").fetchone()[0]
    assert lag == 14
    strict = connection.execute("SELECT count(*) FROM pit_vintage('X', '2019-12-31')").fetchone()[0]
    extended = connection.execute("SELECT * FROM pit_vintage_extended('X', '2019-12-31')").fetchdf()
    assert strict == 0
    assert extended["observation_date"].astype(str).tolist() == ["2015-01-01", "2019-11-01"]
    assert set(extended["source"]) == {"backfill"}
    early = connection.execute("SELECT * FROM pit_vintage_extended('X', '2019-11-14')").fetchdf()
    assert early["observation_date"].astype(str).tolist() == ["2015-01-01"]


def test_known_at_never_uses_future_vintages() -> None:
    fake = FakeAlfred(TRUTH)
    connection = connect(":memory:")
    sync_series(fake, connection, SPEC)
    frame = known_at(connection, ["X"], ["2020-01-04", "2020-01-08", "2020-01-09", "2020-03-01"])
    assert frame["observation_date"].astype(str).tolist() == ["2019-12-01", "2020-01-01", "2020-01-01", "2020-02-01"]
    assert frame["value"].tolist() == [2.1, 3.0, 3.0, 4.0]
    assert (pd.to_datetime(frame["realtime_start"]) <= pd.to_datetime(frame["as_of_date"])).all()


def test_withdrawn_value_is_invisible_while_withdrawn() -> None:
    fake = FakeAlfred(TRUTH)
    connection = connect(":memory:")
    sync_series(fake, connection, SPEC, chunk=2)
    seen = connection.execute("SELECT observation_date::VARCHAR FROM pit_vintage('X', '2020-01-09')").fetchall()
    assert ("2019-12-01",) not in seen
    seen = connection.execute("SELECT value FROM pit_vintage('X', '2020-01-10') WHERE observation_date = '2019-12-01'").fetchall()
    assert seen == [(2.2,)]


def test_interrupted_full_refresh_is_not_skipped() -> None:
    connection = connect(":memory:")
    fake = FakeAlfred(TRUTH, max_vintages=2)
    sync_series(fake, connection, SPEC, chunk=2)
    fake.fail_on_call = fake.observation_calls + 2
    with pytest.raises(FredAPIError):
        sync_series(fake, connection, SPEC, full_refresh=True, chunk=2)
    fake.fail_on_call = None
    assert "unchanged" not in sync_series(fake, connection, SPEC, chunk=2)
    assert stored(connection) == fake.intervals()


def test_release_calendar_is_replaced() -> None:
    connection = connect(":memory:")
    fake = FakeAlfred(TRUTH)
    sync_series(fake, connection, SPEC)
    assert sync_calendars(fake, connection) == 1
    fake.truth = {v: TRUTH[v] for v in list(TRUTH)[:3]}
    sync_calendars(fake, connection)
    dates = connection.execute("SELECT release_date::VARCHAR FROM release_dates ORDER BY 1").fetchall()
    assert [row[0] for row in dates] == list(TRUTH)[:3]


def test_compact_keeps_every_row(tmp_path) -> None:
    path = tmp_path.joinpath("it's here", "macro.duckdb")
    connection = connect(path)
    fake = FakeAlfred(TRUTH)
    sync_series(fake, connection, SPEC)
    connection.close()
    compact(path)
    connection = connect(path)
    assert stored(connection) == fake.intervals()
    assert connection.execute("SELECT count(*) FROM vintages").fetchone()[0] == len(TRUTH)
