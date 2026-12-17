"""Create or incrementally update the database from FRED/ALFRED."""

from __future__ import annotations

import argparse
import time
from datetime import date, timedelta
from pathlib import Path

import duckdb

from .config import DEFAULT_DB, GROUPS, SERIES, SeriesSpec, selected_series
from .database import (
    OPEN_END,
    apply_window,
    connect,
    delete_series_observations,
    finish_series,
    last_vintage,
    rebuild_backfill,
    record_vintages,
    replace_release_dates,
    stored_last_updated,
    upsert_series,
)
from .fred import EARLIEST_REALTIME_DATE, FredAPIError, FredClient

MAX_VINTAGES_PER_REQUEST = 2_000  # more per request and ALFRED rejects the window


# contiguous real-time windows of at most `chunk` vintages
def plan_windows(vintages: list[str], first_window_start: str, chunk: int = MAX_VINTAGES_PER_REQUEST) -> list[tuple[str, str]]:
    windows: list[tuple[str, str]] = []
    for offset in range(0, len(vintages), chunk):
        start = first_window_start if offset == 0 else vintages[offset]
        if offset + chunk < len(vintages):
            end = (date.fromisoformat(vintages[offset + chunk]) - timedelta(days=1)).isoformat()
        else:
            end = OPEN_END
        windows.append((start, end))
    return windows


# bring one series up to date; metadata is saved last so an interrupted run resumes
def sync_series(
    client: FredClient,
    connection: duckdb.DuckDBPyConnection,
    spec: SeriesSpec,
    full_refresh: bool = False,
    chunk: int = MAX_VINTAGES_PER_REQUEST,
) -> str:
    metadata = client.series_metadata(spec.series_id)
    previous_stamp = stored_last_updated(connection, spec.series_id)
    known_last = None if full_refresh else last_vintage(connection, spec.series_id)
    if known_last and previous_stamp == str(metadata.get("last_updated", ""))[:19]:
        finish_series(connection, spec.series_id)
        return "unchanged (FRED last_updated stamp)"

    release = client.series_release(spec.series_id)
    if full_refresh:
        delete_series_observations(connection, spec.series_id)

    since = (known_last + timedelta(days=1)).isoformat() if known_last else EARLIEST_REALTIME_DATE
    vintages = client.vintage_dates(spec.series_id, realtime_start=since)
    if not vintages:
        upsert_series(connection, metadata, spec.category, release)
        finish_series(connection, spec.series_id)
        return "no new vintages"

    first_start = vintages[0] if known_last else EARLIEST_REALTIME_DATE
    inserted = 0
    for window_start, window_end in plan_windows(vintages, first_start, chunk):
        rows = client.observations(spec.series_id, window_start, window_end)
        inserted += apply_window(connection, spec.series_id, rows, window_start, window_end)
    record_vintages(connection, spec.series_id, vintages)
    upsert_series(connection, metadata, spec.category, release)
    finish_series(connection, spec.series_id)
    return f"{len(vintages):,} new vintage(s), {inserted:,} new value interval(s)"


# refresh the calendar of every stored release
def sync_calendars(client: FredClient, connection: duckdb.DuckDBPyConnection) -> int:
    release_ids = [
        row[0] for row in connection.execute(
            "SELECT DISTINCT release_id FROM series WHERE release_id IS NOT NULL ORDER BY 1"
        ).fetchall()
    ]
    for release_id in release_ids:
        replace_release_dates(connection, release_id, client.release_dates(release_id))
    return len(release_ids)


# command-line options
def arguments() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Create or update the US macro PIT database.")
    parser.add_argument("--groups", nargs="+", choices=GROUPS, help="Only these categories (default: all).")
    parser.add_argument("--series", nargs="+", help="Only these configured series IDs.")
    parser.add_argument("--database", type=Path, default=DEFAULT_DB)
    parser.add_argument("--full-refresh", action="store_true", help="Discard and re-download selected series.")
    parser.add_argument("--calendar-only", action="store_true", help="Only refresh release calendars.")
    parser.add_argument("--skip-calendar", action="store_true", help="Do not refresh release calendars.")
    return parser.parse_args()


# series picked by --series or --groups
def resolve_specs(args: argparse.Namespace) -> tuple[SeriesSpec, ...]:
    if args.series:
        requested = {series_id.upper() for series_id in args.series}
        specs = tuple(spec for spec in SERIES if spec.series_id in requested)
        missing = requested - {spec.series_id for spec in specs}
        if missing:
            raise SystemExit(f"Unknown series (add them to src/config.py): {', '.join(sorted(missing))}")
        return specs
    return selected_series(set(args.groups)) if args.groups else SERIES


# update the database, one status line per series
def main() -> None:
    args = arguments()
    client = FredClient()
    connection = connect(args.database)
    started = time.monotonic()
    failures: list[str] = []
    try:
        if not args.calendar_only:
            for spec in resolve_specs(args):
                try:
                    status = sync_series(client, connection, spec, full_refresh=args.full_refresh)
                except FredAPIError as exc:
                    failures.append(spec.series_id)
                    status = f"FAILED: {exc}"
                print(f"{spec.series_id:<14} {status}", flush=True)
            print(f"Backfill rows rebuilt: {rebuild_backfill(connection):,}")
        if not args.skip_calendar:
            print(f"Release calendars refreshed: {sync_calendars(client, connection)}")
    finally:
        connection.close()
    print(f"Done in {time.monotonic() - started:,.0f}s using {client.requests_made} API requests.")
    if failures:
        raise SystemExit(f"Failed series (rerun to retry; stored data is consistent): {', '.join(failures)}")


if __name__ == "__main__":
    try:
        main()
    except FredAPIError as exc:
        raise SystemExit(f"Download failed: {exc}") from exc
