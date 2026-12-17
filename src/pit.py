"""Query, validate and repair the database."""

from __future__ import annotations

import argparse
from collections.abc import Iterable
from pathlib import Path

import duckdb
import pandas as pd

from .config import DEFAULT_DB
from .database import compact, connect, integrity_report, rebuild_backfill, repair


# a series as it could be seen at the end of as_of
def asof(connection: duckdb.DuckDBPyConnection, series_id: str, as_of: str, extended: bool = False) -> pd.DataFrame:
    macro = "pit_vintage_extended" if extended else "pit_vintage"
    return connection.execute(f"SELECT * FROM {macro}(?, ?)", [series_id, as_of]).fetchdf()


# every revision of one observation
def history(connection: duckdb.DuckDBPyConnection, series_id: str, observation_date: str) -> pd.DataFrame:
    return connection.execute(
        """
        SELECT observation_date, value, realtime_start, realtime_end
        FROM observations WHERE series_id = ? AND observation_date = ?
        ORDER BY realtime_start
        """,
        [series_id, observation_date],
    ).fetchdf()


# latest value known on each date, using no later information
def known_at(
    connection: duckdb.DuckDBPyConnection,
    series_ids: Iterable[str],
    dates: Iterable[str | pd.Timestamp],
    extended: bool = False,
) -> pd.DataFrame:
    calendar = pd.DataFrame({"as_of_date": pd.to_datetime(list(dates)).date}).drop_duplicates()
    wanted = pd.DataFrame({"series_id": list(series_ids)})
    table = "observations_extended" if extended else "observations"
    source = "source" if extended else "'alfred' AS source"
    connection.register("_known_calendar", calendar)
    connection.register("_known_series", wanted)
    try:
        return connection.execute(
            f"""
            SELECT c.as_of_date, s.series_id, k.observation_date, k.value,
                   k.realtime_start, k.realtime_end, k.source
            FROM _known_calendar c CROSS JOIN _known_series s
            LEFT JOIN LATERAL (
                SELECT observation_date, value, realtime_start, realtime_end, {source}
                FROM {table} o
                WHERE o.series_id = s.series_id
                  AND o.realtime_start <= c.as_of_date AND o.realtime_end >= c.as_of_date
                ORDER BY observation_date DESC LIMIT 1
            ) k ON TRUE
            ORDER BY c.as_of_date, s.series_id
            """
        ).fetchdf()
    finally:
        connection.unregister("_known_calendar")
        connection.unregister("_known_series")


# match vintage dates to the release calendar and flag overdue updates
def release_alignment(connection: duckdb.DuckDBPyConnection) -> pd.DataFrame:
    return connection.execute(
        """
        WITH v AS (
            SELECT s.series_id, s.release_id, v.vintage_date,
                   EXISTS (SELECT 1 FROM release_dates r WHERE r.release_id = s.release_id
                           AND r.release_date = v.vintage_date) AS exact,
                   EXISTS (SELECT 1 FROM release_dates r WHERE r.release_id = s.release_id
                           AND r.release_date BETWEEN v.vintage_date - 3 AND v.vintage_date - 1) AS late
            FROM series s JOIN vintages v USING (series_id)
            WHERE s.release_id IS NOT NULL
        ), summary AS (
            SELECT series_id, count(*) AS vintages,
                   count(*) FILTER (WHERE exact) AS on_release_date,
                   count(*) FILTER (WHERE NOT exact AND late) AS posted_1_3d_late,
                   count(*) FILTER (WHERE NOT exact AND NOT late) AS unmatched
            FROM v GROUP BY series_id
        ), calendar AS (
            SELECT release_id,
                   max(release_date) FILTER (WHERE release_date <= current_date) AS last_publication,
                   min(release_date) FILTER (WHERE release_date > current_date) AS next_publication
            FROM release_dates GROUP BY release_id
        )
        SELECT s.series_id, s.release_name, s.first_vintage, s.last_vintage,
               m.vintages, m.on_release_date, m.posted_1_3d_late, m.unmatched,
               c.last_publication, c.next_publication,
               coalesce(c.last_publication > s.last_vintage, FALSE) AS update_due
        FROM series s
        LEFT JOIN summary m USING (series_id)
        LEFT JOIN calendar c ON c.release_id = s.release_id
        ORDER BY s.series_id
        """
    ).fetchdf()


# integrity, backfill and calendar checks in one table
def validation_report(connection: duckdb.DuckDBPyConnection) -> pd.DataFrame:
    integrity = integrity_report(connection)
    backfill = connection.execute(
        """
        SELECT series_id, count(*) AS backfill_rows, min(realtime_start) AS backfill_from,
               any_value(assumed_lag_days) AS backfill_lag_days
        FROM backfill_observations GROUP BY series_id
        """
    ).fetchdf()
    alignment = release_alignment(connection)
    return integrity.merge(backfill, on="series_id", how="left").merge(alignment, on="series_id", how="outer")


# command-line options
def arguments() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Query, validate and repair the PIT database.")
    parser.add_argument("--database", type=Path, default=DEFAULT_DB)
    commands = parser.add_subparsers(dest="command", required=True)
    asof_cmd = commands.add_parser("asof", help="Series as seen at the end of a date.")
    asof_cmd.add_argument("series_id")
    asof_cmd.add_argument("date")
    asof_cmd.add_argument("--extended", action="store_true", help="Include flagged pre-ALFRED backfill.")
    asof_cmd.add_argument("--tail", type=int, default=12, help="Show only the last N observations.")
    history_cmd = commands.add_parser("history", help="Revision history of one observation.")
    history_cmd.add_argument("series_id")
    history_cmd.add_argument("observation_date")
    validate_cmd = commands.add_parser("validate", help="Integrity and release-calendar report.")
    validate_cmd.add_argument("--output", type=Path, default=Path("output/pit_database_validation.csv"))
    commands.add_parser("repair", help="Close real-time gaps, merge split rows, rebuild backfill, compact.")
    commands.add_parser("compact", help="Rewrite the database file to reclaim free space.")
    return parser.parse_args()


# run one subcommand
def main() -> None:
    args = arguments()
    pd.set_option("display.width", 200)
    pd.set_option("display.max_columns", 30)
    if not args.database.exists():
        raise SystemExit(f"{args.database} does not exist; run python -m src.download first.")
    connection = connect(args.database)
    try:
        if args.command == "asof":
            print(asof(connection, args.series_id.upper(), args.date, args.extended).tail(args.tail).to_string(index=False))
        elif args.command == "history":
            print(history(connection, args.series_id.upper(), args.observation_date).to_string(index=False))
        elif args.command == "validate":
            report = validation_report(connection)
            args.output.parent.mkdir(parents=True, exist_ok=True)
            report.to_csv(args.output, index=False)
            print(report.to_string(index=False))
            print(f"\nWritten to {args.output}")
        elif args.command == "repair":
            print(repair(connection))
            print(f"Backfill rows rebuilt: {rebuild_backfill(connection):,}")
    finally:
        connection.close()
    if args.command in {"repair", "compact"}:
        before, after = compact(args.database)
        print(f"Compacted {args.database}: {before / 1e6:,.1f} MB -> {after / 1e6:,.1f} MB")


if __name__ == "__main__":
    main()
