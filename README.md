# US macro point-in-time database

A DuckDB database of 40 US macro series, stored as they were published on each date. It is built from ALFRED, the St. Louis Fed's archive of past FRED releases.

- Every revision is kept. Nothing is overwritten.
- Queries can be limited to what was known on a given date.
- Updates only download what changed.
- Each stored release date is checked against the official release calendar.

## Why it matters

![First-published versus revised US GDP growth and payroll changes, 2007-2009](docs/revisions_2008.png)

Macro data gets revised for years.

- The first estimate of Q4 2008 GDP growth was -3.8% (annualised). Today it is -8.5%.
- Payroll losses in 2008 were first reported at about half their current size.

A model trained on today's FRED data uses numbers nobody had at the time. This database lets you use only the numbers that were out on each date.

## Setup

Requires Python 3.11+ and a free [FRED API key](https://fred.stlouisfed.org/docs/api/api_key.html).

```bash
python -m venv .venv
.venv/bin/pip install -r requirements.txt
export FRED_API_KEY='your-key'
```

The key is read from `FRED_API_KEY` only. It is never saved.

## Series

The series are listed in `src/config.py`, in seven groups: `inflation`, `interest_rates`, `money_fed`, `economic_activity`, `labour_market`, `housing` and `financial_conditions`.

To track another FRED series, add a `SeriesSpec` line there.

## Download and update

```bash
python -m src.download                       # all series
python -m src.download --groups inflation    # one or more groups
python -m src.download --series GDP UNRATE   # specific series
python -m src.download --series GDP --full-refresh
python -m src.download --calendar-only       # release calendars only
```

How an update works:

- Series whose FRED `last_updated` stamp hasn't changed are skipped.
- For the rest, only releases newer than the last stored one are fetched.
- Each batch is written in one transaction. An interrupted run leaves no partial data, and the next run picks up where it stopped.
- Requests stay under FRED's limit of 120 a minute. Failed requests are retried.
- At the end, the backfill (see below) and release calendars are refreshed.

## Data model

| Table or view | Contents |
| --- | --- |
| `observations` | One row per value and the period it was current: from `realtime_start` to `realtime_end`. `9999-12-31` means still current. |
| `vintages` | Every release date per series. |
| `series` | FRED metadata, release, first and last release date. |
| `releases`, `release_dates` | Official release calendar, past and scheduled. |
| `backfill_observations` | Estimated history from before ALFRED's archive starts. |
| `observations_extended` | `observations` plus backfill, with a `source` column. |
| `latest` | Today's values, as plain FRED shows them. |
| `first_release` | The first published value of each observation, and its date. |

Dates:

- `realtime_start` is the date ALFRED archived the release. This is usually the official release date, sometimes a day or two later.
- "As of date D" means after the close of D, so it includes releases from D. If you trade at the open, query `D - 1`.

### Backfill

ALFRED's archive starts late for some series, such as 2010-11-22 for VIX and 2005-06-28 for the 10-year yield. Everything before that is stamped with the archive's first date, so a strict query sees no earlier history.

`backfill_observations` fills this gap:

- Each value counts as known from `observation_date + lag`.
- `lag` is the 95th percentile of the series' own publication delay, so it errs on the late side.
- Values come from the first archived release and may include revisions. They are near exact for market data (rates, VIX) and approximate for revised macro data.
- Backfill is only used when you ask for it, through the `_extended` views and macros.

## Queries

SQL:

```sql
-- GDP as it could be seen at the end of 2009-03-15
SELECT * FROM pit_vintage('GDP', '2009-03-15');

-- Same, including backfill
SELECT * FROM pit_vintage_extended('VIXCLS', '2001-09-28');

-- Every revision of one observation
SELECT * FROM observations
WHERE series_id = 'CPIAUCSL' AND observation_date = DATE '2008-09-01'
ORDER BY realtime_start;
```

Python:

```python
from src.database import connect
from src.pit import asof, known_at

con = connect("data/us_macro.duckdb")
asof(con, "GDP", "2009-03-15")                                       # one full release
known_at(con, ["UNRATE", "CPIAUCSL"], ["2008-09-30", "2008-10-31"])  # latest value known on each date
```

Command line:

```bash
python -m src.pit asof GDP 2009-03-15
python -m src.pit history CPIAUCSL 2008-09-01
```

## Maintenance

```bash
python -m src.pit validate   # health report, saved to output/pit_database_validation.csv
python -m src.pit repair     # fix gaps and duplicate rows in place, no downloads
python -m src.pit compact    # shrink the file after large updates
```

`validate` reports per series:

- Interval problems. These should all be zero. `reappearances` is the exception: it counts values ALFRED genuinely dropped and later restored.
- Backfill rows and the lag used.
- How many release dates match the official calendar, or came 1 to 3 days late.
- The last and next scheduled release, and `update_due` if a release is missing.

## Tests

```bash
python -m pytest -q
```

The tests use an in-memory database and a fake FRED client. No API key or network is needed.

## Data source

This product uses the FRED® API but is not endorsed or certified by the Federal Reserve Bank of St. Louis.

Some series belong to third parties and have their own terms, for example S&P CoreLogic Case-Shiller, Cboe VIX and Moody's yields.

The database is not included in this repository. Build it with your own API key.

## License

MIT. See `LICENSE`.
