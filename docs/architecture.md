# System architecture

This repository is a collection of Python scripts that download historical equities, indexes, and futures prices from IBKR through `ib_insync`, store them in SQLite, derive futures term structures, and collect SPX index ticks into a separate SQLite database. The scripts share configuration and interface modules; manual entry points remain available, and a resident maintenance scheduler (`maintainAll.py`) coordinates scheduled lane work in one process.

## Components

```mermaid
flowchart LR
    W["Watchlists<br/>tickerList.csv<br/>futuresWatchlist.csv"] --> E["Equities and indexes<br/>getHistoricalData.py"]
    W --> F["Futures maintenance<br/>maintainHistoricalData_futures.py<br/>maintainHistoricalData_futures_v2.py"]
    C["config.py<br/>paths, intervals, symbol metadata"] --> E
    C --> F
    C --> T["Term structure<br/>maintainTermStructure.py"]
    C --> X["SPX tick maintenance<br/>maintainSPXTicks.py"]
    MA["Resident maintenance scheduler<br/>maintainAll.py"] --> X
    MA --> E
    MA --> F
    MA --> T
    MA --> I
    MA --> MS[("Scheduler state SQLite<br/>maintenance_state.db")]
    MA --> P["Shared single-instance lock<br/>process_lock.py"]
    X --> P

    E --> I["interface_ibkr.py"]
    F --> I
    X --> I
    I <--> B["IBKR TWS / API"]

    E --> Y["Bounded split sync<br/>stock_split_sync.py"]
    Y --> Z["Yahoo Finance<br/>yfinance_splits.py"]
    Y --> D

    E --> D["SQLite interface<br/>interface_localDB.py"]
    F --> D
    L["Legacy compatibility<br/>interface_localDb_old.py"] --> D
    D <--> S[("Equities SQLite<br/>Futures SQLite")]
    D --> H["Shared SQLite helpers<br/>local_db_shared.py"]
    H --> S
    S --> T
    T --> TS[("Term-structure SQLite")]

    TI["Table identity<br/>table_identity.py<br/>grammar, classification, parsing"]
    E --> TI
    F --> TI
    D --> TI
    K --> TI

    X --> K["Tick interface<br/>interface_ticks.py"]
    K <--> TX[("Ticks SQLite<br/>WAL")]
    TX --> R["R / RSQLite research"]
    TX -.-> M["Realtime monitor<br/>planned bounded reads"]
```

### Collection and storage

- **Equities and indexes:** [`getHistoricalData.py`](../getHistoricalData.py) reads the ticker watchlist, compares it with SQLite metadata, and fetches new or stale history. It also has a backward history pass. On an NYSE trading day, a running pass yields after its current saved IBKR request when 5:15 p.m. New York time is reached, refreshes current records once, and resumes from persisted progress. It uses [`interface_localDB.py`](../interface_localDB.py) for database access.
- **Futures:** [`maintainHistoricalData_futures.py`](../maintainHistoricalData_futures.py) handles contract discovery, history updates, and gap work. [`maintainHistoricalData_futures_v2.py`](../maintainHistoricalData_futures_v2.py) is another maintenance entry point; it queues work by contract and interval and records progress in `00-progress_tracker`. Its queue can also be filtered to active or expired contracts, prepared once, checked for completeness per partition, and driven one forward-fetch or gap-fill unit per call, yielding before its next IBKR request at chunk or gap boundaries; the manual `main()` drains the queue until empty.
- **IBKR access:** [`interface_ibkr.py`](../interface_ibkr.py) connects to local TWS, constructs stock, index, and futures requests, retrieves historical bars, and paces requests. `setupConnection()` prints failures and exits for manual scripts; `connect_or_raise()` disconnects a failed client and raises `ConnectionError` for callers that handle retries.
- **Split history:** [`stock_split_sync.py`](../stock_split_sync.py) selects tracked non-index symbols from the equity watchlist and existing stock tables. At startup and during each bulk-update cycle it checks up to 50 due symbols or runs for 120 seconds, whichever comes first. A successful symbol is due again after 24 hours. Yahoo requests are at least one second apart. The provider-wide exponential cooldown after a rate limit is persisted, so IBKR history work can continue and a later cycle or run can resume split checks. [`yfinance_splits.py`](../yfinance_splits.py) fetches and validates Yahoo's full split history.
- **SQLite access:** [`interface_localDB.py`](../interface_localDB.py) writes price history, removes duplicate dates, and updates lookup metadata. [`interface_localDb_old.py`](../interface_localDb_old.py) forwards legacy calls to it. Shared connection, date, string, and exchange lookup helpers live in [`local_db_shared.py`](../local_db_shared.py). [`db_utils.py`](../db_utils.py) contains additional database maintenance utilities. [`table_identity.py`](../table_identity.py) constructs and parses instrument-table names: price-history tables use symbol, instrument type or futures expiry, and interval, such as `SPY_stock_1day` or `ES_202612_1day`. Its classification reads `config.index_symbols`, the only index registry.
- **SPX index ticks:** [`maintainSPXTicks.py`](../maintainSPXTicks.py) collects event-driven SPX ticks from IBKR historical tick requests into its own SQLite file. It does not write the equities or futures databases, and the bar collectors do not discover or alter tick tables. See [SPX tick history](#spx-tick-history).

Split data is stored in the equities database in `00-split_events` (dates, ratios, source, observation times, and omission flags), `00-split_sync` (per-symbol attempts and successful checks), and `00-split_provider_state` (Yahoo cooldown). Successful full responses update ratios and flag prior events omitted by Yahoo without deleting them. Empty responses record a successful check. Yahoo errors leave events intact. The `00-` prefix excludes these tables from price-table discovery. Split sync does not read, audit, adjust, or replace OHLCV rows; the existing IBKR `TRADES` request and price write flow are unchanged.

### Maintenance scheduler

[`maintainAll.py`](../maintainAll.py) is a resident process that stores per-lane success, retry, and error state in a scheduler SQLite database and runs due lanes sequentially. It takes a single-instance lock beside the state database and, because all lanes execute in this one process, shares `interface_ibkr`'s process-global pacing ledger for the account-wide IBKR budget; no second historical collector should run while it is active. `--status` reads state without taking that lock or connecting to IBKR. It schedules tick latest and stock/index latest on completed NYSE sessions: both carry a 17:00 ET due time with the first attempt gated at 17:15 ET, selection and retry order put tick latest first, and the daily lanes do not gate each other. Timed stock and tick units run to natural completion, while Ctrl+C and stop signals are observed at collector request or session checkpoints. Failures retry after 5, 10, 20, 40, then 60 minutes from the failure time without advancing success. Tick latest keeps its own tick writer lock and IBKR connection. Stock latest uses the scheduler's shared `ConnectionManager`, which refreshes the IBKR connection after 30 minutes or a connection error and invalidates it on a failed or retried unit; supplied-connection updates skip the collector's own periodic reconnect. Stock latest updates stale records, checks the SPX daily bar for the session, and runs one bounded split-sync batch on success. Futures weekly is due 17:30 ET on the last CMES session of the week (Friday, or Thursday before a Friday holiday) and keeps active/unexpired contracts current through futures v2 forward-fetch and gap-fill units: each unit is bounded to 15 minutes, continues until the active queue is complete, yields to due tick or stock work, and retries failures without advancing the successful week. After futures weekly succeeds, the term-structure rebuild runs as a derived lane for that week, with failures retried without advancing success. Idle lanes run only when no timed lane is due, one bounded 15-minute unit at a time in round-robin order; idle may use gaps between timed retries while yielding when a timed lane or retry becomes due. Stock prehistory is the first idle lane: it runs the existing backward prehistory fill on the shared connection, yields between requests or chunks, skips exhausted symbol/interval pairs, checkpoints progress, and never advances a timed lane's successful session. Futures backfill is the second idle lane: it initializes tracker rows once (without resetting active-contract statuses) and drives only the expired-contract partition of the futures v2 queue through unit-addressable forward-fetch and gap-fill work, yielding during preparation and work, never touching active contracts, and reporting done only when the expired queue is complete. Tick backfill is the third idle lane: it fills missing SPX tick sessions oldest-first over the configured backfill range using the tick writer lock and its own tick client connection, within a 15-minute unit budget, stopping at the next session boundary when the budget expires or a timed lane becomes due; its lock is released between units and a second tick writer is rejected. An idle lane that reports done is deferred for 60 minutes before rechecking, so completed backfills do not busy-loop or repeatedly open IBKR connections. The scheduler writes NDJSON records (one JSON object per line with `ts`, `level`, `event`, `message`, and flat snake_case context fields) to stderr and to `logs/maintain_all.log`, which rotates at midnight and keeps 30 backups; scheduler lifecycle, attempt, success, progress, retry, and disconnect-failure events and tick Lane runner events share that file. Failures carry `error_type` and `error`, with `traceback` only on an unexpected boundary failure such as scheduler startup failure; handled abnormal conditions are `WARN` records without a traceback. Per-Lane stdout continues to be captured in dated `logs/<lane>_YYYYMMDD.log` files for print-based Lanes during this iteration. [`maintenance_schedule.py`](../maintenance_schedule.py) holds the pure due-time and selection logic, [`maintenance_state.py`](../maintenance_state.py) owns lane state, and [`maintenance_runners.py`](../maintenance_runners.py) wraps collector calls in bounded lane runners. The manual entry points remain runnable; `getHistoricalData.updateRecords` accepts a supplied connection without disconnecting it and still connects/disconnects on its own when none is supplied.

### SPX tick history

[`maintainSPXTicks.py`](../maintainSPXTicks.py) requests SPX index ticks with `reqHistoricalTicks` (`TRADES`, regular hours, 1,000 ticks per request) and stores them in a separate SQLite database, `X:/data/ibkr/historicalData_ticks.db` (`config.dbname_ticks`). The file uses WAL, `synchronous=NORMAL`, and a 5-second busy timeout, so R/RSQLite readers can query it while a collector writes; an intended monitor reader could use the same path once wired. Read-only commands open a `mode=ro` URI with `PRAGMA query_only=ON`.

[`interface_ticks.py`](../interface_ticks.py) owns the schema and queries:

- `SPX_index_ticks` (`date TEXT PRIMARY KEY`, `price REAL`, `WITHOUT ROWID`) is the canonical tick table. [`table_identity.py`](../table_identity.py) builds the `<symbol>_index_ticks` names; the clustered primary key makes date-range scans contiguous. There are no bar, symbol, or size columns, and no bars are derived or forward-filled.
- `00-tick_sessions` is the expected-session state table keyed by `(symbol, session_date)`: calendar open and close, `status`, row count, first and last tick, request and attempt counts, last error, and fetch time. Statuses are `pending`, `in_progress`, `retry`, `complete`, `partial`, `unavailable`, and `failed`. Audit uses this table plus the tick rows; it does not infer completeness from `MAX(date)` alone.

`date` is naive Eastern time text in `YYYY-MM-DD HH:MM:SS`, matching the existing bar tables, so joins and comparisons need no conversion. IBKR request start strings use UTC notation (`YYYYMMDD-HH:MM:SS`). Provider timestamps are UTC-aware and are converted to `America/New_York` before storage, so the TWS timezone setting does not change the result. `00-tick_sessions` uses the same Eastern text for its open, close, first, and last values.

The collector creates one pending state row per expected NYSE session, fetches each incomplete session in ascending date order, and checkpoints each page in its own transaction. An `in_progress` session resumes from `last_tick + 1 second`; a `complete` or `unavailable` session is skipped unless repair forces it. A session is `complete` when its last tick reaches the close within the configured tolerance, `partial` when it ends earlier, and `unavailable` after the configured attempts return no data. Request errors stop the run, reconnect and retry the page, or fail the session for a later attempt depending on the IBKR error code.

```mermaid
flowchart TD
    A["Expected NYSE sessions<br/>calendar open and close"] --> B["Pending rows in 00-tick_sessions"]
    B --> C["Incomplete sessions, oldest first"]
    C --> D["Request a tick page<br/>UTC start string"]
    D --> E["Validate price and session window<br/>convert UTC to Eastern"]
    E --> F["Upsert into SPX_index_ticks<br/>checkpoint session state"]
    F --> G["Next page at last tick + 1 second"]
    G --> C
    C --> H["Audit: status, bounds, gaps, density, unexpected rows"]
    H --> I["Repair: targeted cleanup and forced re-fetch"]
```

Audit compares expected sessions with stored rows. Errors are missing or incomplete sessions, early ends, gaps of 30 minutes or more, invalid prices, and rows outside the session window or on a non-trading day. Warnings are a first tick more than 5 minutes after the open, gaps of 10 minutes or more, and density below half the trailing 20-session median. `unavailable` sessions are informational because the provider retention boundary is an expected outcome. `--strict` turns warnings into a failing exit code.

Repair audits first, deletes invalid prices and out-of-window rows inside the selected range, then re-fetches the selected sessions through the normal upsert path. A session's valid rows are not deleted before the re-fetch, so an interrupted repair leaves the existing rows in place. The exit code is the post-repair audit's.

Run the maintenance commands from this directory:

```powershell
..\venv\Scripts\python.exe maintainSPXTicks.py --backfill
..\venv\Scripts\python.exe maintainSPXTicks.py --daily
..\venv\Scripts\python.exe maintainSPXTicks.py --audit --start 2026-01-01 --end 2026-11-18
..\venv\Scripts\python.exe maintainSPXTicks.py --repair --start 2026-01-01 --end 2026-11-18
..\venv\Scripts\python.exe maintainSPXTicks.py --status
```

- `--backfill` fills every incomplete session in the inclusive range. The default range is three years back through the latest completed NYSE session; `--start`, `--end`, and `--max-runtime-minutes` override it. The runtime limit stops before the next session when the budget is exhausted, so repeated runs resume where the previous one stopped. This is the command for the initial multi-day backfill.
- `--daily` has its own window: it discovers the last 14 calendar days but only processes incomplete sessions whose close passed within the last 7 calendar days. It does not use `--start`, `--end`, or `--max-runtime-minutes`. Schedule it after the bar collector on trading days.
- `--audit` is read-only. It exits 1 when any error is present; `--strict` also exits 1 on warnings.
- `--repair` audits and re-fetches session errors. `--include-warnings` adds warnings and `--force-unavailable` retries informational `unavailable` sessions.
- `--status` is read-only and reports status counts, complete-session bounds, total rows, and database size.
- `--db-path` selects another database file. Tests and smoke runs must use a temporary path.

Every command exits 1 and emits a `tick.command_failed` `ERROR` record when it fails, including a refused IBKR connection or a dropped socket, so an unattended scheduler does not treat a failed run as success.

A single-instance lock at `<absolute db path>.lock` (using the shared `process_lock.py` primitive) stops two tick writers, so relative and absolute spellings of the same database share one lock. The primitive is reusable by other single-instance maintenance processes; it does not coordinate with the bar or futures collectors. IBKR's historical-data pacing budget is shared at the account level, so do not run `--backfill`, `--daily`, or `--repair` while `getHistoricalData.py` or a futures maintenance script is making requests. Run the initial backfill when those collectors are idle, and run `--daily` after the bar collector finishes. The standalone CLI writes NDJSON records to stderr and to `logs/spx_ticks.log`, which rotates at midnight and keeps 30 backups. Records cover command start, per-session progress, status/audit/repair summaries, audit findings at their severity level, run completion, and failures (`error_type` and `error`, with `traceback` for unexpected boundary failures; handled abnormal conditions such as retries and disconnect cleanup failures are `WARN` without a traceback). When the scheduler runs tick Lanes, those `spx_ticks` records go to `logs/maintain_all.log`. New runs no longer create dated `spx_ticks_YYYYMMDD.log` files; existing dated tick log files are left on disk.

### Tick read access

R with RSQLite reads the tick database directly today; the realtime monitor is an intended reader once its tick read path is wired. WAL permits reads during a collector run. Bound every query by date: a full three-year scan is about 17.7 million rows.

```r
library(DBI)
library(RSQLite)

con <- dbConnect(SQLite(), "X:/data/ibkr/historicalData_ticks.db")
on.exit(dbDisconnect(con), add = TRUE)

ticks <- dbGetQuery(
  con,
  "SELECT date, price
     FROM SPX_index_ticks
    WHERE date >= ? AND date < ?
    ORDER BY date",
  params = list("2026-11-18 09:30:00", "2026-11-18 16:00:00")
)
ticks$date <- as.POSIXct(ticks$date, tz = "America/New_York")
```

Use `flags = RSQLite::SQLITE_RO` to enforce read-only access, and `dbFetch(n = 100000)` for large results instead of materialising a whole table. Bar joins attach the equities database:

```r
dbExecute(con, "ATTACH DATABASE 'X:/data/ibkr/historicalData_index.db' AS px")
dbGetQuery(con, "
  SELECT t.date, t.price, b.close
    FROM SPX_index_ticks t
    LEFT JOIN px.SPX_index_1min b
      ON b.date = substr(t.date, 1, 17) || '00'
   WHERE t.date >= '2026-11-18 09:30:00'
     AND t.date <  '2026-11-18 16:00:00'
")
```

Each tick maps to its containing minute bar, so the tick timestamp must be bucketed to the bar's minute. Bar dates are minute-aligned while ticks are event-driven; joining `b.date = t.date` directly would match only ticks that fall exactly on a bar timestamp.

In Python, `interface_ticks.get_ticks(conn, start, end)` returns a sorted `date, price` DataFrame with parsed dates for bounded windows. The realtime monitor does not read ticks yet; it can use this helper or an equivalent bounded query when that read path is added, and it must not load the full table for z-scores.

## Historical data flow

```mermaid
flowchart TD
    A["Watchlist + configured intervals"] --> B["Compare with SQLite lookup and progress metadata"]
    B --> C{"History needed?"}
    C -- Yes --> D["Request bars from IBKR"]
    D --> E["Format bars as pandas data"]
    E --> F["Append to symbol or contract table"]
    F --> G["Remove duplicate dates<br/>update lookup or progress metadata"]
    C -- No --> H["Skip"]
    G --> J["Later maintenance: earlier history and gaps"]
```

The two futures maintenance scripts use different control flows. The v2 script persists contract and interval status in `00-progress_tracker` so its queue can resume across runs; it can be driven one bounded forward-fetch or gap-fill unit at a time for active or expired contracts, yielding before its next request at chunk or gap boundaries. The diagram shows their shared data path, not a single execution sequence followed by every script.

## Derived data and consumers

[`maintainTermStructure.py`](../maintainTermStructure.py) reads stored futures contracts, uses expiry and roll settings in [`config.py`](../config.py), builds term-structure rows, and saves them to a separate SQLite database. [`checkDataIntegrity.py`](../checkDataIntegrity.py) supplies missing-date checks used by futures and term-structure work. [`realtime_monitor.py`](../realtime_monitor.py) and [`backtest.py`](../backtest.py) are other data consumers outside the main historical collection flow. R/RSQLite reads the tick database today through bounded windows; the realtime monitor is an intended tick reader and can use `interface_ticks.get_ticks` when that path is wired. See [Tick read access](#tick-read-access).

Database and watchlist locations come from `config.py`. Its current equities, futures, and tick database paths point to `X:/data/ibkr`, while its term-structure path uses `/workbench/...`. Check these paths before running a script that can write data.
