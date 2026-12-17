# Maintenance scheduler design

Status: approved
Date: 2026-12-11
Amended: 2026-12-16 (tick latest precedes stock latest)
Feature: maintenance-scheduler

## Intent

Replace manual runs of the stock/index, futures, and tick entry points with one
resident Python process, `maintainAll.py`, started once. The process owns the
schedule, serializes all IBKR historical requests, runs the daily and weekly
maintenance lanes, and uses the remaining time for historical backfill. Existing
entry points stay usable for manual and debugging runs.

## Goals

- One entry point and one maintained schedule; no manual job selection.
- One IBKR request stream while the process runs, respecting the account-wide
  historical-data pacing budget.
- Timed jobs take priority; long backfill work yields at safe checkpoints when
  a timed job becomes due.
- Survive TWS/IBKR disconnects, transient failures, and process restarts without
  losing progress or double-fetching completed work.
- Persist per-lane success state and catch up missed sessions and weeks.
- Non-interactive logging and a read-only status view.
- Keep the existing scripts runnable for manual work.

## Non-goals

- Changing price or tick schemas or collection semantics.
- Parallel collectors or multi-process pacing.
- A dashboard, alerting, or an auto-start at boot. Starting at logon through
  Windows Task Scheduler is an operational option, not part of the process.
- New repair or audit behavior beyond what already exists.

## Schedule

All times are America/New_York and DST-aware.

| Lane | Due | Work | Success |
|---|---|---|---|
| Tick latest | 17:00 ET on a completed NYSE session; first attempt 17:15; selected before stock latest | `run_daily` | Target session is `complete` or `unavailable` |
| Stock/index latest | 17:00 ET on a completed NYSE session; first attempt 17:15 | `updateRecords`, then one bounded Yahoo split-sync batch | SPX daily bar exists for the session |
| Futures weekly | 17:30 ET on the last CMES session of the week (Friday normally, Thursday when Friday is a holiday) | Active/near contracts only, forward fetch then gap fill | No non-complete active rows; then rebuild term structure |
| Idle | Only when no timed lane is due or outstanding | Round-robin: stock prehistory chunk, expired-futures backfill chunk, tick backfill session | Progress checkpointed |

- Failures retry at 5, 10, 20, 40, then 60 minutes per lane without advancing
  success. Idle work may run between retries.
- State stores the last successful session or week, so a restart catches up
  stale lanes. Jobs are idempotent.
- Stock and tick timed lanes run to natural completion. The 15-minute unit
  budget applies only to idle units and futures-weekly units.
- Ctrl+C stops at the next safe request or unit boundary. Every collector
  checkpoints per request or chunk, so restart is safe.

## Priority

1. Tick latest
2. Stock latest
3. Futures weekly, in bounded units; outranks idle until complete
4. Term structure, after the futures pass
5. Idle round-robin

## Approaches considered

### A. One resident scheduler process (chosen)

`maintainAll.py` imports the existing modules and calls callable job functions
in one loop. Timed lanes are checked first; when none are due, it runs one
bounded idle unit at a time. Everything shares one process, so
`interface_ibkr`'s pacing ledger is shared automatically. Stock prehistory
already yields between requests; the same hook is added to the futures v2 queue
loop and tick backfill deadlines.

Trade-off: the entry points must be refactored from `__main__` code into
callable functions that take a connection, return progress, and raise instead
of calling `exit()`.

### B. Resident supervisor plus subprocesses

The scheduler launches the existing scripts as child processes. Minimal script
changes and process isolation, but each child starts a fresh pacing ledger, so
back-to-back jobs can violate the account-wide limit. Making it safe requires a
cross-process pacing coordinator and a Windows-friendly stop protocol.
Preemption is coarse and three sets of logs must be managed.

### C. OS-scheduled dispatcher

One Windows Task Scheduler entry runs `maintainAll.py --dispatch` every few
minutes; each run does at most one bounded piece of work and exits. Survives
reboots without a resident process, but pacing state must persist across
invocations, every run pays IBKR connect cost, and "start once" becomes "install
once, then trust Task Scheduler." More moving parts for the same result.

Approach A was chosen because it matches how the code already works and gives
the simplest operational story.

## Architecture

### Process and state

- New `maintainAll.py`: CLI and resident loop.
- New `maintenance_schedule.py`: pure due-time and priority logic.
- New `maintenance_state.py`: SQLite-backed lane state.
- New `maintenance_jobs.py`: bounded job wrappers around existing collectors.
- New shared process-lock module extracted from `maintainSPXTicks.py`.
- State database: `X:/data/ibkr/maintenance_state.db`
  (`config.dbname_scheduler_state`), table `maintenance_state`.
- Columns: `lane`, `last_success_session`, `last_attempt_session`,
  `last_success_at`, `last_attempt_at`, `next_attempt_at`, `attempt_count`,
  `last_error`, `details`.
- Single-instance lock beside the state database.

### Connections

The scheduler owns one IBKR connection for stock and futures work and reconnects
with backoff. The tick lane uses its own `_write_resources` connection with
`config.tick_client_id`. Everything is sequential in one process, so
`interface_ibkr`'s pacing globals cover all lanes. A non-exiting
`connect_or_raise` helper is added; legacy `exit()`/`SystemExit` paths are
caught and treated as lane failures.

### Refactors

- `getHistoricalData`: `updateRecords(ibkr=None)` accepts an optional
  connection; add `run_latest(ibkr, now)` that updates, verifies the benchmark
  daily bar, and runs one bounded split batch. Keep
  `updatePreHistoricData(ibkr, should_yield)` as the stock backfill unit.
- `maintainHistoricalData_futures_v2`: split `main()` into `prepare`,
  `run_work_unit(..., active_only, should_yield)`, and `is_complete(...)`. Add
  yield checks inside the forward-fetch chunk loop and the gap loop. Keep the
  manual `main()` as a thin drain loop.
- `maintainSPXTicks`: reuse `run_daily` and `run_backfill` with a deadline;
  keep its own lock and session state. Extract the lock primitives for reuse.
- `maintainTermStructure`: call `update_term_structure_data()` after the weekly
  futures pass.
- Logging: scheduler events go to a dated scheduler log; each job unit's stdout
  is captured to a per-lane dated log with colors disabled. The tick module
  keeps its existing log.
- CLI: `run` (default), `--once <lane>`, `--status`, `--state-db`.

### Loop

1. Open and verify the state database; take the single-instance lock.
2. Select the highest-priority due work whose retry time has arrived.
3. If none, select the weekly futures lane; if complete, term structure.
4. If none, run one idle unit in round-robin order.
5. Ensure the required IBKR connection; on failure record the lane error and
   back off without advancing success.
6. Run the unit until its natural boundary, deadline, or a `should_yield` check
   reports a due higher-priority lane.
7. Record success or failure atomically; reconnect or refresh if unhealthy.
8. On SIGINT/SIGTERM, set the stop flag; the current unit stops at its next
   safe checkpoint; persist and exit 0.

## Decisions from the builder review

- Timed stock and tick lanes run to completion; only idle and futures-weekly
  work is unit-budgeted.
- Tick latest precedes stock latest in selection and retry order. Both daily
  lanes are due at 17:15 ET; this is selection order only, so a running stock or
  tick unit still runs to natural completion.
- Collectors keep their best-effort internals. The scheduler verifies outcomes
  (SPX bar for stocks, the active futures queue being complete, tick target
  session) and retries. No change to swallowed-error behavior inside the
  collectors.
- The futures queue is split by expiry: active contracts for the weekly lane,
  expired contracts for idle backfill. Term structure rebuilds after the active
  pass only.
- The futures week key is the last CMES session date in the week, not the ISO
  week.
- Tick success is per target session, not all sessions in its seven-day window.
  Older failed sessions remain in tick state and are retried by daily/backfill
  without blocking the lane.

## Testing

- Due/schedule tests: weekdays, NYSE holidays, half days, DST, Friday holidays,
  missed sessions, restarts, and catch-up.
- State and retry tests on temporary SQLite.
- Selection, priority, and preemption tests.
- Job-wrapper tests with mocked IBKR/DB, including `SystemExit` containment and
  no concurrent IBKR work.
- Existing isolated tests stay green.

## Out of scope

- Live IBKR smoke runs during development; use mocks or temporary databases.
- Changing the v1 futures entry point beyond keeping it importable.
- Repairing historical gaps beyond the existing prehistory, v2 gap-fill, and
  tick backfill paths.
