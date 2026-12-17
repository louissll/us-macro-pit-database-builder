"""DuckDB storage for the point-in-time macro database."""

from __future__ import annotations

from collections.abc import Iterable, Iterator, Sequence
from contextlib import contextmanager
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import duckdb
import pandas as pd

OPEN_END = "9999-12-31"

SCHEMA = f"""
CREATE TABLE IF NOT EXISTS observations (
    series_id VARCHAR NOT NULL,
    observation_date DATE NOT NULL,
    value DOUBLE NOT NULL,
    realtime_start DATE NOT NULL,
    realtime_end DATE NOT NULL,
    retrieved_at TIMESTAMP,
    PRIMARY KEY (series_id, observation_date, realtime_start)
);
CREATE TABLE IF NOT EXISTS series (
    series_id VARCHAR PRIMARY KEY,
    name VARCHAR,
    category VARCHAR,
    frequency VARCHAR,
    units VARCHAR,
    source VARCHAR,
    observation_start DATE,
    observation_end DATE,
    last_updated TIMESTAMP
);
ALTER TABLE series ADD COLUMN IF NOT EXISTS seasonal_adjustment VARCHAR;
ALTER TABLE series ADD COLUMN IF NOT EXISTS release_id INTEGER;
ALTER TABLE series ADD COLUMN IF NOT EXISTS release_name VARCHAR;
ALTER TABLE series ADD COLUMN IF NOT EXISTS first_vintage DATE;
ALTER TABLE series ADD COLUMN IF NOT EXISTS last_vintage DATE;
ALTER TABLE series ADD COLUMN IF NOT EXISTS last_checked TIMESTAMP;
CREATE TABLE IF NOT EXISTS vintages (
    series_id VARCHAR NOT NULL,
    vintage_date DATE NOT NULL,
    PRIMARY KEY (series_id, vintage_date)
);
CREATE TABLE IF NOT EXISTS releases (
    release_id INTEGER PRIMARY KEY,
    name VARCHAR,
    link VARCHAR,
    last_checked TIMESTAMP
);
CREATE TABLE IF NOT EXISTS release_dates (
    release_id INTEGER NOT NULL,
    release_date DATE NOT NULL,
    PRIMARY KEY (release_id, release_date)
);
CREATE TABLE IF NOT EXISTS backfill_observations (
    series_id VARCHAR NOT NULL,
    observation_date DATE NOT NULL,
    value DOUBLE NOT NULL,
    realtime_start DATE NOT NULL,
    realtime_end DATE NOT NULL,
    assumed_lag_days INTEGER NOT NULL,
    PRIMARY KEY (series_id, observation_date)
);

CREATE OR REPLACE VIEW observations_extended AS
SELECT series_id, observation_date, value, realtime_start, realtime_end, 'alfred' AS source
FROM observations
UNION ALL
SELECT series_id, observation_date, value, realtime_start, realtime_end, 'backfill' AS source
FROM backfill_observations;

CREATE OR REPLACE VIEW latest AS
SELECT series_id, observation_date, value, realtime_start
FROM observations WHERE realtime_end = DATE '{OPEN_END}';

CREATE OR REPLACE VIEW first_release AS
SELECT series_id, observation_date,
       arg_min(value, realtime_start) AS value,
       min(realtime_start) AS release_date
FROM observations GROUP BY series_id, observation_date;

CREATE OR REPLACE MACRO pit_vintage(sid, d) AS TABLE
SELECT observation_date, value, realtime_start, realtime_end
FROM observations
WHERE series_id = sid AND realtime_start <= CAST(d AS DATE) AND realtime_end >= CAST(d AS DATE)
ORDER BY observation_date;

CREATE OR REPLACE MACRO pit_vintage_extended(sid, d) AS TABLE
SELECT observation_date, value, realtime_start, realtime_end, source
FROM observations_extended
WHERE series_id = sid AND realtime_start <= CAST(d AS DATE) AND realtime_end >= CAST(d AS DATE)
ORDER BY observation_date;
"""


# open the database, creating tables and views if needed
def connect(path: Path | str, read_only: bool = False) -> duckdb.DuckDBPyConnection:
    if str(path) != ":memory:":
        Path(path).parent.mkdir(parents=True, exist_ok=True)
    connection = duckdb.connect(str(path), read_only=read_only)
    if not read_only:
        connection.execute(SCHEMA)
    return connection


# current UTC time, stored without a time zone
def _now() -> datetime:
    return datetime.now(UTC).replace(tzinfo=None)


# first column of the first row
def _scalar(connection: duckdb.DuckDBPyConnection, query: str, params: Sequence[Any] = ()) -> Any:
    row = connection.execute(query, params).fetchone()
    return row[0] if row else None


# commit on success, roll back on any error
@contextmanager
def transaction(connection: duckdb.DuckDBPyConnection) -> Iterator[None]:
    connection.execute("BEGIN")
    try:
        yield
    except Exception:
        connection.execute("ROLLBACK")
        raise
    connection.execute("COMMIT")


# save FRED metadata and the series' release
def upsert_series(
    connection: duckdb.DuckDBPyConnection,
    metadata: dict[str, Any],
    category: str,
    release: dict[str, Any] | None,
) -> None:
    connection.execute(
        """
        INSERT INTO series (series_id, name, category, frequency, units, source,
                            observation_start, observation_end, last_updated,
                            seasonal_adjustment, release_id, release_name)
        VALUES (?, ?, ?, ?, ?, 'FRED/ALFRED', ?, ?, ?, ?, ?, ?)
        ON CONFLICT (series_id) DO UPDATE SET
            name = excluded.name, category = excluded.category,
            frequency = excluded.frequency, units = excluded.units,
            observation_start = excluded.observation_start,
            observation_end = excluded.observation_end,
            last_updated = excluded.last_updated,
            seasonal_adjustment = excluded.seasonal_adjustment,
            release_id = excluded.release_id, release_name = excluded.release_name
        """,
        [
            metadata["id"], metadata.get("title"), category, metadata.get("frequency"),
            metadata.get("units"), metadata.get("observation_start"),
            metadata.get("observation_end"), _fred_timestamp(metadata.get("last_updated")),
            metadata.get("seasonal_adjustment"),
            release.get("id") if release else None, release.get("name") if release else None,
        ],
    )
    if release:
        connection.execute(
            """
            INSERT INTO releases (release_id, name, link) VALUES (?, ?, ?)
            ON CONFLICT (release_id) DO UPDATE SET name = excluded.name, link = excluded.link
            """,
            [release["id"], release.get("name"), release.get("link")],
        )


# drop the UTC offset from FRED's stamp
def _fred_timestamp(value: str | None) -> str | None:
    return value[:19] if value else None


# saved FRED stamp, or None if missing
def stored_last_updated(connection: duckdb.DuckDBPyConnection, series_id: str) -> str | None:
    row = connection.execute(
        "SELECT last_updated, release_id FROM series WHERE series_id = ?", [series_id]
    ).fetchone()
    if not row or row[0] is None or row[1] is None:
        return None
    return str(row[0])[:19]


# latest vintage stored for a series
def last_vintage(connection: duckdb.DuckDBPyConnection, series_id: str) -> date | None:
    return _scalar(
        connection,
        """
        SELECT greatest(
            (SELECT max(vintage_date) FROM vintages WHERE series_id = $1),
            (SELECT max(realtime_start) FROM observations WHERE series_id = $1))
        """,
        [series_id],
    )


# add vintage dates, skipping ones already stored
def record_vintages(connection: duckdb.DuckDBPyConnection, series_id: str, dates: Iterable[str]) -> None:
    connection.execute("INSERT OR IGNORE INTO vintages SELECT ?, unnest(?::DATE[])", [series_id, list(dates)])


# refresh first/last vintage and the last check time
def finish_series(connection: duckdb.DuckDBPyConnection, series_id: str) -> None:
    connection.execute(
        """
        UPDATE series SET
            first_vintage = (SELECT min(vintage_date) FROM vintages WHERE series_id = $1),
            last_vintage = (SELECT max(vintage_date) FROM vintages WHERE series_id = $1),
            last_checked = $2
        WHERE series_id = $1
        """,
        [series_id, _now()],
    )


# swap in a release's full calendar
def replace_release_dates(connection: duckdb.DuckDBPyConnection, release_id: int, dates: Sequence[str]) -> None:
    with transaction(connection):
        connection.execute("DELETE FROM release_dates WHERE release_id = ?", [release_id])
        connection.execute(
            "INSERT OR IGNORE INTO release_dates SELECT ?, unnest(?::DATE[])", [release_id, list(dates)]
        )
        connection.execute("UPDATE releases SET last_checked = ? WHERE release_id = ?", [_now(), release_id])


# parse API rows; 9999-12-31 is too late for pandas timestamps
def _window_frame(rows: Iterable[dict[str, Any]]) -> pd.DataFrame:
    records = [
        (row["date"], float(row["value"]), row["realtime_start"], row["realtime_end"])
        for row in rows
        if row.get("value") not in (None, ".", "")
    ]
    frame = pd.DataFrame(records, columns=["observation_date", "value", "realtime_start", "realtime_end"])
    for column in ("observation_date", "realtime_start"):
        frame[column] = pd.to_datetime(frame[column]).dt.date
    frame["realtime_end"] = [date.fromisoformat(value) for value in frame["realtime_end"]]
    return frame


# stitch one real-time window onto stored history; windows must be contiguous and in order
def apply_window(
    connection: duckdb.DuckDBPyConnection,
    series_id: str,
    rows: Iterable[dict[str, Any]],
    window_start: str,
    window_end: str,
) -> int:
    frame = _window_frame(rows)
    frame.loc[frame["realtime_end"] >= date.fromisoformat(window_end), "realtime_end"] = date.fromisoformat(OPEN_END)
    retrieved_at = _now()
    with transaction(connection):
        connection.register("_window_raw", frame)
        connection.execute(
            """
            CREATE OR REPLACE TEMP TABLE _window AS
            SELECT CAST(observation_date AS DATE) AS observation_date, value,
                   CAST(realtime_start AS DATE) AS realtime_start,
                   CAST(realtime_end AS DATE) AS realtime_end,
                   FALSE AS continues
            FROM _window_raw
            """
        )
        connection.unregister("_window_raw")
        connection.execute(
            f"""
            UPDATE _window w SET continues = TRUE
            FROM observations o
            WHERE o.series_id = $1
              AND o.observation_date = w.observation_date
              AND o.realtime_end = DATE '{OPEN_END}'
              AND o.value = w.value
              AND w.realtime_start = CAST($2 AS DATE)
            """,
            [series_id, window_start],
        )
        connection.execute(
            f"""
            UPDATE observations o SET realtime_end = w.realtime_end, retrieved_at = $3
            FROM _window w
            WHERE w.continues
              AND o.series_id = $1
              AND o.observation_date = w.observation_date
              AND o.realtime_end = DATE '{OPEN_END}'
              AND o.realtime_start < CAST($2 AS DATE)
            """,
            [series_id, window_start, retrieved_at],
        )
        connection.execute(
            f"""
            UPDATE observations SET realtime_end = CAST($2 AS DATE) - 1
            WHERE series_id = $1
              AND realtime_end = DATE '{OPEN_END}'
              AND realtime_start < CAST($2 AS DATE)
              AND NOT EXISTS (
                  SELECT 1 FROM _window w
                  WHERE w.continues AND w.observation_date = observations.observation_date)
            """,
            [series_id, window_start],
        )
        inserted = _scalar(
            connection,
            """
            INSERT INTO observations
            SELECT $1, observation_date, value, realtime_start, realtime_end, $2
            FROM _window WHERE NOT continues
            """,
            [series_id, retrieved_at],
        )
        connection.execute("DROP TABLE _window")
    return int(inserted)


# drop a series' data and stamp so a full refresh can't be skipped
def delete_series_observations(connection: duckdb.DuckDBPyConnection, series_id: str) -> None:
    connection.execute("DELETE FROM observations WHERE series_id = ?", [series_id])
    connection.execute("DELETE FROM vintages WHERE series_id = ?", [series_id])
    connection.execute("UPDATE series SET last_updated = NULL WHERE series_id = ?", [series_id])


# close gaps and merge splits left by non-contiguous windows; safe to rerun
def repair(connection: duckdb.DuckDBPyConnection) -> dict[str, int]:
    before = _scalar(connection, "SELECT count(*) FROM observations")
    with transaction(connection):
        connection.execute(
            "INSERT OR IGNORE INTO vintages SELECT DISTINCT series_id, realtime_start FROM observations"
        )
        gaps = _scalar(
            connection,
            """
            WITH pairs AS (
                SELECT series_id, value, realtime_end,
                       lead(realtime_start) OVER w AS next_start,
                       lead(value) OVER w AS next_value
                FROM observations
                WINDOW w AS (PARTITION BY series_id, observation_date ORDER BY realtime_start)
            ), boundaries AS (
                SELECT series_id, realtime_end AS boundary_end, min(next_start) AS boundary_next
                FROM pairs
                WHERE next_start > realtime_end + 1 AND next_value = value
                GROUP BY series_id, realtime_end
            ), confirmed AS (
                SELECT b.* FROM boundaries b
                WHERE NOT EXISTS (
                    SELECT 1 FROM observations o
                    WHERE o.series_id = b.series_id
                      AND o.realtime_start > b.boundary_end AND o.realtime_start < b.boundary_next)
            )
            UPDATE observations o SET realtime_end = b.boundary_next - 1
            FROM confirmed b
            WHERE o.series_id = b.series_id AND o.realtime_end = b.boundary_end
            """
        )
        coalesce_intervals(connection)
    after = _scalar(connection, "SELECT count(*) FROM observations")
    connection.execute(
        """
        UPDATE series SET
            first_vintage = (SELECT min(vintage_date) FROM vintages v WHERE v.series_id = series.series_id),
            last_vintage = (SELECT max(vintage_date) FROM vintages v WHERE v.series_id = series.series_id)
        """
    )
    return {"rows_before": before, "rows_after": after, "gaps_closed": int(gaps)}


# merge touching intervals of one observation with the same value
def coalesce_intervals(connection: duckdb.DuckDBPyConnection) -> None:
    connection.execute(
        """
        CREATE OR REPLACE TEMP TABLE _merged AS
        WITH flagged AS (
            SELECT *,
                   CASE WHEN lag(realtime_end) OVER w = realtime_start - 1
                         AND lag(value) OVER w = value THEN 0 ELSE 1 END AS new_island
            FROM observations
            WINDOW w AS (PARTITION BY series_id, observation_date ORDER BY realtime_start)
        ), islands AS (
            SELECT *, sum(new_island) OVER (PARTITION BY series_id, observation_date
                                            ORDER BY realtime_start) AS island
            FROM flagged
        )
        SELECT series_id, observation_date, any_value(value) AS value,
               min(realtime_start) AS realtime_start, max(realtime_end) AS realtime_end,
               max(retrieved_at) AS retrieved_at
        FROM islands GROUP BY series_id, observation_date, island
        HAVING count(*) > 1
        """
    )
    connection.execute(
        """
        DELETE FROM observations o USING _merged m
        WHERE o.series_id = m.series_id AND o.observation_date = m.observation_date
          AND o.realtime_start BETWEEN m.realtime_start AND m.realtime_end
        """
    )
    connection.execute(
        """
        INSERT INTO observations
        SELECT series_id, observation_date, value, realtime_start, realtime_end, retrieved_at FROM _merged
        """
    )
    connection.execute("DROP TABLE _merged")


# date pre-archive values by a high quantile of the series' publication lag
def rebuild_backfill(connection: duckdb.DuckDBPyConnection, quantile: float = 0.95) -> int:
    with transaction(connection):
        connection.execute("DELETE FROM backfill_observations")
        inserted = _scalar(
            connection,
            f"""
            INSERT INTO backfill_observations
            WITH first_vintage AS (
                SELECT series_id, min(realtime_start) AS first_vintage
                FROM observations GROUP BY series_id
            ), first_seen AS (
                SELECT series_id, observation_date,
                       min(realtime_start) AS seen, arg_min(value, realtime_start) AS value
                FROM observations GROUP BY series_id, observation_date
            ), lags AS (
                SELECT s.series_id,
                       ceil(quantile_cont(date_diff('day', s.observation_date, s.seen), {quantile}))::INTEGER AS lag
                FROM first_seen s JOIN first_vintage f USING (series_id)
                WHERE s.seen > f.first_vintage
                  AND s.observation_date >= f.first_vintage - 366
                  AND date_diff('day', s.observation_date, s.seen) BETWEEN 0 AND 400
                GROUP BY s.series_id
            )
            SELECT s.series_id, s.observation_date, s.value,
                   s.observation_date + l.lag AS realtime_start,
                   f.first_vintage - 1 AS realtime_end,
                   l.lag
            FROM first_seen s
            JOIN first_vintage f USING (series_id)
            JOIN lags l USING (series_id)
            WHERE s.seen = f.first_vintage
              AND s.observation_date + l.lag < f.first_vintage
            """
        )
    return int(inserted)


# rewrite the file to reclaim space, checking row counts first
def compact(path: Path) -> tuple[int, int]:
    path = Path(path)
    target = path.with_name(path.name + ".compacting")
    target.unlink(missing_ok=True)
    before = path.stat().st_size
    source = connect(path)
    try:
        name = _scalar(source, "SELECT current_database()")
        tables = [row[0] for row in source.execute(
            "SELECT table_name FROM duckdb_tables() WHERE database_name = current_database()"
        ).fetchall()]
        counts = {t: _scalar(source, f'SELECT count(*) FROM "{t}"') for t in tables}
        quoted_target = str(target).replace("'", "''")
        source.execute(f"ATTACH '{quoted_target}' AS compacted")
        source.execute(f'COPY FROM DATABASE "{name}" TO compacted')
        for table, count in counts.items():
            copied = _scalar(source, f'SELECT count(*) FROM compacted."{table}"')
            if copied != count:
                raise RuntimeError(f"Compaction verification failed for {table}: {copied} != {count}")
        source.execute("DETACH compacted")
    finally:
        source.close()
    target.replace(path)
    Path(str(path) + ".wal").unlink(missing_ok=True)
    return before, path.stat().st_size


# per-series interval problems; all zero when healthy
def integrity_report(connection: duckdb.DuckDBPyConnection) -> pd.DataFrame:
    return connection.execute(
        """
        WITH o AS (
            SELECT series_id, observation_date, value, realtime_start, realtime_end,
                   lead(realtime_start) OVER w AS next_start,
                   lead(value) OVER w AS next_value
            FROM observations
            WINDOW w AS (PARTITION BY series_id, observation_date ORDER BY realtime_start)
        )
        SELECT series_id,
               count(*) AS rows,
               count(*) FILTER (WHERE realtime_end < realtime_start) AS inverted,
               count(*) FILTER (WHERE next_start <= realtime_end) AS overlapping,
               count(*) FILTER (WHERE next_start = realtime_end + 1 AND next_value = value) AS redundant_splits,
               count(*) FILTER (WHERE next_start > realtime_end + 1) AS reappearances
        FROM o GROUP BY series_id ORDER BY series_id
        """
    ).fetchdf()
