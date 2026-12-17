# Logging improvement iteration — design

Date: 2026-12-17
Status: proposed (awaiting approval)
Scope: focused first pass on structured, low-complexity logging for the maintenance path.

## Intent

Make failures and state changes of the unattended maintenance work discoverable from one
consistent record stream, without adding a logging platform, observability stack, or new
dependency. Today logging exists in only two modules (`maintainSPXTicks.py` and
`maintainAll.py`), with different formats, different file-lifecycle rules, no shared wrapper,
and several silent or print-only failure paths. Everything else still reports through
`print()` captured by stdout redirection into dated lane files.

## Goals

- One small shared logging module with three operations (`info`, `warn`, `error`) and one
  entry-point configuration call, backed by stdlib `logging`.
- One newline-delimited JSON (NDJSON) record per meaningful event, with a timezone-aware
  timestamp, level, stable event name, concise message, and flat context fields.
- Bounded local log growth through simple rotation (midnight rotation, 30 backups).
- Errors carry `error_type` and `error`; unexpected boundary exceptions also carry a
  `traceback` string; handled abnormal conditions stay `WARN` without a stack trace.
- Add missing lifecycle, summary, and progress events for the scheduler and tick lane.
- Keep tests, README, and `docs/architecture.md` aligned in the same change.

## Non-goals

- Converting the print-based collectors and interfaces (`getHistoricalData.py`,
  `maintainHistoricalData_futures.py`, `maintainHistoricalData_futures_v2.py`,
  `maintainTermStructure.py`, `interface_ibkr.py`, `interface_localDB.py`,
  `stock_split_sync.py`, scripts) in this iteration.
- Replacing per-lane stdout capture for lanes that still print.
- Log aggregation, dashboards, alerting, metrics, traces, or any third-party logging library.
- Changing collection, storage, scheduling, retry, or exit-code behavior.
- Deleting existing log files on disk.

## Anti-goals

- Logging every function call, every request, or duplicating one exception at multiple layers.
- Logging secrets, tokens, or unnecessary personal data.
- Letting a logging failure change application correctness or hide the original exception.
- Treating a logging record as a substitute for persisted lane state or session state.

## Constraints

- Local, single-operator, non-commercial Python app; stdlib only.
- Keep user-facing CLI stdout stable (`maintainAll.py --status` human text, tick audit exit
  codes). Tick CLI informational output moves to NDJSON records on stderr; the log file and
  console use the same record format.
- Use the repository's TDD workflow and `unittest`; database tests stay in temporary or
  in-memory SQLite and mock IBKR.
- Preserve the domain vocabulary in `GLOSSARY.md` (Lane, Backfill, Prehistory) and update
  `docs/architecture.md` where logging behavior is described.

## Current state (verified)

- `maintainSPXTicks.py`: logger `spx_ticks`, plain-text `%(asctime)s %(levelname)s %(message)s`,
  console handler (stderr) plus append-only `logs/spx_ticks_YYYYMMDD.log`, no retention bound.
  Logs only from CLI paths (`command=...`, job/status/audit/repair summaries, failure
  traceback); scheduler-driven tick runs emit no summary, no per-session progress, and no
  command event.
- `maintainAll.py`: logger `maintain_all`, `TimedRotatingFileHandler` on
  `logs/maintain_all.log` (midnight, 30 backups), file handler only (no console handler).
  Logs `attempt`, `success`, `progress`, `retry` lines; no start/stop events, no duration, and
  startup `RuntimeError`/`OSError`/`sqlite3.Error` only prints to stderr. `ConnectionManager.invalidate()`
  swallows disconnect errors.
- Per-lane output: `Scheduler._execute_work` redirects stdout to `logs/<lane>_YYYYMMDD.log`
  for the duration of each lane call; `maintenance_runners` calls `tick.configure_logging()`
  so tick's own logger writes a second daily file plus stderr while the print-based collector
  chatter lands in the lane file.
- Existing tests assert `spx_ticks_20261119.log` and `command=status` text, `maintain_all.log`
  existence, and per-lane stdout capture.

## Approaches considered

- **Scope**: (a) focused pass over the shared wrapper + `maintainAll.py`,
  `maintenance_runners.py`, `maintainSPXTicks.py` — chosen; (b) full maintenance path
  including print-based collectors — deferred to a later pass; (c) whole repo — rejected as too
  broad for one iteration.
- **Record format**: NDJSON — chosen (project is pandas/SQLite/R-heavy; skill default;
  queryable with `pandas.read_json(lines=True)` or `jq`) vs stable plain-text `key=value` —
  rejected for weaker structure.
- **API shape**: one small wrapper module with three operations + a configuration call —
  chosen (matches skill; keeps call sites narrow and decoupled from the backend) vs calling
  `logging.getLogger()` directly everywhere with a shared formatter.
- **File layout**: one log file per writing process, rotating at midnight with 30 backups —
  chosen (`maintain_all.log` for the scheduler process including tick-runner events;
  `spx_ticks.log` for the standalone tick CLI) vs separate per-component files inside one
  scheduler process, vs a single shared file for all writers.
- **Error detail**: selective traceback — chosen: `error_type` + `error` on every failure;
  `traceback` string only on the single boundary record catching an unexpected exception;
  handled conditions (retry, unavailable data, cleanup disconnect failure) are `WARN` with
  type/message only. Alternatives: full traceback on every exception (bulky during retry
  storms, mostly library frames), no tracebacks at all (diagnostic regression for unexpected
  bugs), structured frame objects (over-engineered here).

## Design

### Shared module

- New module `app_logging.py` owns configuration and record formatting. Application code uses
  only `info(event, message, **fields)`, `warn(event, message, **fields)`, and
  `error(event, message, **fields)` through a component logger bound to its existing stdlib
  logger name (`maintain_all`, `spx_ticks`), so `assertLogs` and named-logger filtering still
  work.
- A single entry-point call installs an NDJSON formatter on a stderr console handler and a
  `TimedRotatingFileHandler` (`when='midnight'`, 30 backups, UTF-8) on the given log path,
  closing/replacing any handlers it previously installed so repeated `main()` calls in tests
  stay clean.
- One file per writing process: `maintainAll.py` configures `logs/maintain_all.log` for both
  `maintain_all` and `spx_ticks` loggers; standalone `maintainSPXTicks.py` configures
  `logs/spx_ticks.log`. Tick runners no longer call `tick.configure_logging()` inside the
  scheduler process.
- Old log files (`spx_ticks_YYYYMMDD.log`, existing lane files) are left in place; new runs
  stop creating dated tick files. Per-lane stdout capture into `<lane>_YYYYMMDD.log` stays
  unchanged for print-based lanes.

### Record schema

```json
{"ts":"2026-12-17T09:08:25.084-05:00","level":"INFO","event":"scheduler.attempt","message":"attempt lane=tick_latest session=2026-12-16","lane":"tick_latest","session":"2026-12-16"}
```

- Envelope keys: `ts` (ISO 8601 with explicit UTC offset, millisecond precision), `level`
  (`INFO` / `WARN` / `ERROR`), `event` (dot-namespaced, stable), `message` (concise readable
  text). Context fields are snake_case top-level keys; non-serializable values are rendered
  safely. One JSON object per line, control characters escaped by JSON encoding.
- Error policy: failure records include `error_type` and `error`. The single boundary record
  for an unexpected exception also includes `traceback` (formatted traceback string).
  Handled abnormal conditions (`WARN`) include `error_type`/`error` only. Exceptions are not
  re-logged at inner layers.

### Events

Scheduler (`maintain_all`):

- `scheduler.started` INFO: command (`run`/`once`), lane (for `--once`), `state_db`, `pid`.
- `scheduler.stopped` INFO: command, stop reason (`completed`, `signal`, `keyboard_interrupt`),
  `uptime_ms`.
- `scheduler.startup_failed` ERROR: `error_type`, `error`, `traceback` (replaces the stderr
  print-only startup failure path; record reaches `maintain_all.log`).
- `scheduler.attempt` INFO: `lane`, `session`.
- `scheduler.success` INFO: `lane`, `session`, `duration_ms`.
- `scheduler.progress` INFO: `lane`, `duration_ms`.
- `scheduler.retry` WARN: `lane`, `session`, `next_attempt_at`, `error_type`, `error`,
  `duration_ms`.
- `scheduler.disconnect_failed` WARN: `error_type`, `error` (disconnect cleanup raised inside
  `ConnectionManager.invalidate()`).

Tick (`spx_ticks`):

- `tick.command_started` INFO: `command`, `db`.
- `tick.run_completed` INFO: `command`, `start_date`, `end_date`, `processed`, `skipped`,
  `stopped_early`, `status_counts` — emitted on both the CLI path and the scheduler runner path
  (`run_tick_latest`, `run_tick_backfill_unit`).
- `tick.session_completed` INFO per processed session: `session`, `status`, `requests`,
  `tick_count`, `attempts`, and `last_error` when present.
- `tick.status` INFO: `symbol`, `sessions`, `tick_rows`, `db_size_bytes`, `status_counts`,
  `earliest_complete`, `latest_complete`.
- `tick.audit_summary` INFO: `start_date`, `end_date`, `findings`, `severity`.
- `tick.audit_finding` at the finding's severity level: `session_date`, `finding`, `detail`,
  `severity`.
- `tick.repair_summary` INFO: `start_date`, `end_date`, `sessions`, `processed`,
  `status_counts`, `cleanup` (plus its audit findings).
- `tick.command_failed` ERROR: `command`, `error_type`, `error`, `traceback`.
- `tick.disconnect_failed` WARN: `error_type`, `error` (IBKR cleanup disconnect raised).

## Documentation

- `README.md`: update the tick log description (no more dated `spx_ticks_YYYYMMDD.log`) and
  note NDJSON record files.
- `docs/architecture.md`: update scheduler/tick logging sentences and the per-lane capture
  description to match the new layout and event stream.
- No ADR: format, file layout, and wrapper API are cheap to change later. No new glossary
  terms: existing Lane/Backfill/Prehistory vocabulary is unchanged.

## Verification

- Test-first: add a new `test_app_logging.py` (allowlisted in `.gitignore`) covering record
  shape, timezone-aware `ts`, event names, flat context fields, error policy, stderr + file
  destinations, replacement of prior handlers, and bounded rotation settings.
- Update `test_spx_tick_jobs.py`, `test_maintainAll.py`, and `test_maintenance_runners.py` to
  assert structured fields and event names instead of exact rendered message strings.
- Confirm `maintainAll.py --status` stdout text and tick audit exit codes are unchanged; mock
  IBKR everywhere; keep SQLite tests on temporary or in-memory databases.
- Run the relevant unit test modules with `..\venv\Scripts\python.exe -m unittest ... -v`.

## Left to the builder

- Exact wrapper signatures and internal formatter/registry structure.
- Whether `app_logging.py` uses a tiny logger class or module functions to expose the three
  operations.
- Test organization and helper utilities for reading NDJSON records.
