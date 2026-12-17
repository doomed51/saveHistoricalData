# Maintenance Scheduler Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Add one resident `maintainAll.py` process that runs the stock/index, futures, and tick maintenance lanes on a maintained schedule, with historical backfill using idle time.

**Architecture:** A single process owns all IBKR historical requests. A pure schedule module decides which lane is due, a SQLite state store persists per-lane success and retry state, and thin job wrappers call the existing collectors with yield/deadline hooks so backfill stops at safe checkpoints when timed work becomes due.

**Tech Stack:** Python 3, `ib_insync`, SQLite, `pandas_market_calendars`, `unittest`.

**Spec:** `.scratch/maintenance-scheduler/spec.md`

## Global Constraints

- Work from `F:\workbench\historicalData\saveHistoricalData`; run Python as `..\venv\Scripts\python.exe`.
- All IBKR historical work runs sequentially in one process. Never start a second collector while `maintainAll.py` is running.
- Schedule times use `America/New_York` through `zoneinfo`; no fixed UTC offsets.
- Tests use temporary or in-memory SQLite and mock IBKR. Never call live IBKR or write production databases from tests.
- Existing `__main__` entry points stay runnable; refactors preserve their manual behavior.
- Do not commit `config.py`, `*.db`, `*.csv`, `logs/`, or generated output.
- New `test_*.py` files are ignored by default; add each to the `.gitignore` allowlist.
- Use `unittest`, not pytest.

## Review Focus

- TWS unavailable at a due time: the lane records a retry, does not advance success, and the process survives.
- Process killed mid-unit: restart resumes from persisted collector state and does not skip a session or double-fetch completed work.
- Clock boundaries: 17:15 ET, half days, weekends, DST, and a Friday futures holiday select the correct lane and session.
- Legacy `exit()` paths raise `SystemExit`; the scheduler contains it as a lane failure instead of terminating.
- No overlapping IBKR work: one job unit at a time; tick's own connection is opened and closed inside its unit; pacing globals stay shared because everything is one process.

---

### Task 1: State store and shared process lock

**Files:**
- Create: `process_lock.py`
- Create: `maintenance_state.py`
- Create: `test_process_lock.py`
- Create: `test_maintenance_state.py`
- Modify: `maintainSPXTicks.py:678-724` (remove local lock functions, import the shared ones)
- Modify: `.gitignore` (allow the new tests)

**Interfaces:**
- Consumes: nothing.
- Produces:
  - `process_lock.acquire_lock(path: str) -> IO[str]`
  - `process_lock.release_lock(handle, path: str) -> None`
  - `process_lock.process_lock(path: str)` context manager
  - `maintenance_state.LaneState` dataclass with fields `lane`, `last_success_session`, `last_attempt_session`, `last_success_at`, `last_attempt_at`, `next_attempt_at`, `attempt_count`, `last_error`, `details`.
  - `maintenance_state.StateStore(path: str)` with `initialize()`, `close()`, `get(lane) -> LaneState`, `all() -> dict[str, LaneState]`, `record_attempt(lane, now, session=None)`, `record_success(lane, now, session=None, details=None)`, `record_failure(lane, now, error, next_attempt_at, session=None)`.
  - `maintenance_state.LANES` tuple containing `stock_latest`, `tick_latest`, `futures_weekly`, `term_structure`, `stock_prehistory`, `futures_backfill`, `tick_backfill`.

- [ ] **Step 1: Write the failing lock test**

```python
# test_process_lock.py
class TestProcessLock(unittest.TestCase):
    def test_second_acquire_fails_and_release_allows_reacquire(self):
        path = os.path.join(self.tmp.name, 'state.db.lock')
        handle = acquire_lock(path)
        with self.assertRaises(RuntimeError):
            acquire_lock(path)
        release_lock(handle, path)
        again = acquire_lock(path)
        release_lock(again, path)

    def test_lock_file_is_removed_on_release(self):
        path = os.path.join(self.tmp.name, 'nested', 'state.db.lock')
        handle = acquire_lock(path)
        self.assertTrue(os.path.exists(path))
        release_lock(handle, path)
        self.assertFalse(os.path.exists(path))
```

- [ ] **Step 2: Run it and confirm failure**

Run: `..\venv\Scripts\python.exe -m unittest test_process_lock -v`
Expected: FAIL because `process_lock.py` does not exist.

- [ ] **Step 3: Implement `process_lock.py`**

Move the bodies of `acquire_lock` and `release_lock` from `maintainSPXTicks.py:678-724`. Keep the Windows `msvcrt` and POSIX `fcntl` branches. Add:

```python
@contextlib.contextmanager
def process_lock(path):
    handle = acquire_lock(path)
    try:
        yield handle
    finally:
        release_lock(handle, path)
```

- [ ] **Step 4: Point `maintainSPXTicks.py` at the shared module**

Add `from process_lock import acquire_lock, release_lock` and delete the local definitions. Keep `_lock_path`. Run:

`..\venv\Scripts\python.exe -m unittest test_process_lock test_spx_tick_jobs -v`
Expected: PASS, including the existing tick lock tests.

- [ ] **Step 5: Write the failing state-store test**

```python
# test_maintenance_state.py
def test_missing_lane_returns_defaults(self):
    state = self.store.get('stock_latest')
    self.assertEqual(state.lane, 'stock_latest')
    self.assertIsNone(state.last_success_session)
    self.assertEqual(state.attempt_count, 0)

def test_all_returns_every_lane(self):
    self.assertEqual(set(self.store.all()), set(LANES))

def test_success_resets_retry_state_and_keeps_details(self):
    now = datetime.datetime(2026, 10, 21, 18, 0, tzinfo=EASTERN)
    self.store.record_failure(
        'stock_latest', now, 'boom', now + datetime.timedelta(minutes=5),
        session='2026-10-21',
    )
    self.store.record_success(
        'stock_latest', now, session='2026-10-21', details={'verified': True},
    )
    state = self.store.get('stock_latest')
    self.assertEqual(state.last_success_session, '2026-10-21')
    self.assertEqual(state.attempt_count, 0)
    self.assertIsNone(state.next_attempt_at)
    self.assertIsNone(state.last_error)
    self.assertEqual(state.details, {'verified': True})

def test_state_survives_reopen(self):
    now = datetime.datetime(2026, 10, 21, 18, 0, tzinfo=EASTERN)
    self.store.record_success('tick_latest', now, session='2026-10-21')
    self.store.close()
    reopened = StateStore(self.path)
    reopened.initialize()
    self.assertEqual(reopened.get('tick_latest').last_success_session, '2026-10-21')
```

- [ ] **Step 6: Run it and confirm failure**

Run: `..\venv\Scripts\python.exe -m unittest test_maintenance_state -v`
Expected: FAIL because `maintenance_state.py` does not exist.

- [ ] **Step 7: Implement `maintenance_state.py`**

Create the table with:

```sql
CREATE TABLE IF NOT EXISTS maintenance_state (
  lane TEXT PRIMARY KEY,
  last_success_session TEXT,
  last_attempt_session TEXT,
  last_success_at TEXT,
  last_attempt_at TEXT,
  next_attempt_at TEXT,
  attempt_count INTEGER NOT NULL DEFAULT 0,
  last_error TEXT,
  details TEXT
)
```

Store timestamps as `datetime.isoformat()`. Store `details` as JSON. `record_failure` increments `attempt_count`; `record_success` sets it to `0` and clears `next_attempt_at` and `last_error`. `record_success` updates `last_success_session` only when `session is not None`. `all()` returns every lane in `LANES`, filling missing rows with defaults.

- [ ] **Step 8: Run the state tests**

Run: `..\venv\Scripts\python.exe -m unittest test_process_lock test_maintenance_state -v`
Expected: PASS.

- [ ] **Step 9: Allow the new tests in `.gitignore`**

After the existing allowlist entries, add:

```
!/test_process_lock.py
!/test_maintenance_state.py
```

- [ ] **Step 10: Commit**

```bash
git add process_lock.py maintenance_state.py test_process_lock.py test_maintenance_state.py maintainSPXTicks.py .gitignore
git commit -m "feat: add maintenance state store and shared process lock"
```

---

### Task 2: Session and due-time primitives

**Files:**
- Create: `maintenance_schedule.py`
- Create: `test_maintenance_schedule.py`
- Modify: `.gitignore` (allow `test_maintenance_schedule.py`)

**Interfaces:**
- Consumes: `maintenance_state.LaneState`.
- Produces:
  - `maintenance_schedule.EASTERN`
  - `latest_nyse_session(now: datetime) -> str | None` returning `YYYY-MM-DD`
  - `latest_cmes_week_session(now: datetime) -> str | None` returning the last CMES session date of the most recent completed week
  - `retry_ready(state: LaneState, now: datetime) -> bool`
  - `stock_lane_due(state, now) -> bool`
  - `tick_lane_due(state, now) -> bool`
  - `futures_lane_due(state, now) -> bool`
  - `term_structure_due(futures_state, term_state, now) -> bool`

- [ ] **Step 1: Write the failing session tests**

```python
# test_maintenance_schedule.py
def test_nyse_session_is_not_due_until_1715(self):
    self.assertEqual(
        latest_nyse_session(datetime.datetime(2026, 10, 21, 17, 14, tzinfo=EASTERN)),
        '2026-10-20',
    )
    self.assertEqual(
        latest_nyse_session(datetime.datetime(2026, 10, 21, 17, 15, tzinfo=EASTERN)),
        '2026-10-21',
    )

def test_nyse_holiday_falls_back_to_prior_session(self):
    self.assertEqual(
        latest_nyse_session(datetime.datetime(2026, 11, 26, 17, 30, tzinfo=EASTERN)),
        '2026-11-25',
    )

def test_weekend_uses_friday(self):
    self.assertEqual(
        latest_nyse_session(datetime.datetime(2026, 11, 28, 10, 0, tzinfo=EASTERN)),
        '2026-11-27',
    )

def test_dst_does_not_change_wall_clock_due(self):
    winter = datetime.datetime(2026, 1, 12, 17, 15, tzinfo=EASTERN)
    summer = datetime.datetime(2026, 7, 13, 17, 15, tzinfo=EASTERN)
    self.assertEqual(latest_nyse_session(winter), '2026-01-12')
    self.assertEqual(latest_nyse_session(summer), '2026-07-13')
```

- [ ] **Step 2: Run and confirm failure**

Run: `..\venv\Scripts\python.exe -m unittest test_maintenance_schedule -v`
Expected: FAIL because `maintenance_schedule.py` does not exist.

- [ ] **Step 3: Implement the NYSE primitive**

Use `pandas_market_calendars.get_calendar('NYSE')` at module import. Build the candidate due time as `datetime.combine(session_date, time(17, 15), tzinfo=EASTERN)`. Return the latest session date whose due time is `<= now`. Look back 21 calendar days.

- [ ] **Step 4: Write the failing futures-week tests**

```python
def test_futures_week_key_is_friday_after_1730(self):
    self.assertEqual(
        latest_cmes_week_session(datetime.datetime(2026, 10, 23, 17, 29, tzinfo=EASTERN)),
        '2026-10-16',
    )
    self.assertEqual(
        latest_cmes_week_session(datetime.datetime(2026, 10, 23, 17, 30, tzinfo=EASTERN)),
        '2026-10-23',
    )

def test_futures_week_key_uses_thursday_before_good_friday(self):
    self.assertEqual(
        latest_cmes_week_session(datetime.datetime(2026, 4, 3, 17, 30, tzinfo=EASTERN)),
        '2026-04-02',
    )

def test_missed_futures_week_stays_due_until_success(self):
    state = LaneState(lane='futures_weekly', last_success_session='2026-10-16')
    self.assertTrue(futures_lane_due(state, datetime.datetime(2026, 10, 24, 9, 0, tzinfo=EASTERN)))
```

- [ ] **Step 5: Implement the CMES week primitive**

Use `pandas_market_calendars.get_calendar('CMES')`, filter to Monday-Friday session dates, group by ISO year/week, take the max date per group, and keep the latest group whose due time (`17:30 ET` on that date) is `<= now`. Look back 21 calendar days. Return `YYYY-MM-DD` or `None`.

- [ ] **Step 6: Write the failing due tests**

```python
def test_stock_due_when_last_success_is_older(self):
    state = LaneState(lane='stock_latest', last_success_session='2026-10-20')
    now = datetime.datetime(2026, 10, 21, 17, 15, tzinfo=EASTERN)
    self.assertTrue(stock_lane_due(state, now))

def test_stock_and_tick_are_both_due_at_1715_without_cross_gate(self):
    now = datetime.datetime(2026, 10, 21, 17, 15, tzinfo=EASTERN)
    stock = LaneState(lane='stock_latest')
    tick = LaneState(lane='tick_latest')
    self.assertTrue(tick_lane_due(tick, now))
    self.assertTrue(stock_lane_due(stock, now))

def test_term_structure_waits_for_futures_week(self):
    now = datetime.datetime(2026, 10, 24, 9, 0, tzinfo=EASTERN)
    futures = LaneState(lane='futures_weekly', last_success_session='2026-10-23')
    term = LaneState(lane='term_structure')
    self.assertTrue(term_structure_due(futures, term, now))
    self.assertFalse(term_structure_due(LaneState(lane='futures_weekly'), term, now))

def test_backoff_blocks_a_due_lane(self):
    now = datetime.datetime(2026, 10, 21, 17, 15, tzinfo=EASTERN)
    state = LaneState(
        lane='stock_latest',
        next_attempt_at=(now + datetime.timedelta(minutes=5)).isoformat(),
    )
    self.assertFalse(stock_lane_due(state, now))
```

- [ ] **Step 7: Implement the due predicates**

`stock_lane_due`: latest NYSE session exists, retry is ready, and `last_success_session` is missing or older than the session. `tick_lane_due`: same latest NYSE session, retry ready, and tick not already successful for the session. The daily lanes do not gate each other; both are due at 17:15 and selection order puts tick first. `futures_lane_due`: latest CMES week session exists, retry ready, and `last_success_session` is older. `term_structure_due`: futures success for the week, term not successful for the week, retry ready.

- [ ] **Step 8: Run the schedule tests**

Run: `..\venv\Scripts\python.exe -m unittest test_maintenance_schedule -v`
Expected: PASS.

- [ ] **Step 9: Allow the test and commit**

Add `!/test_maintenance_schedule.py` to `.gitignore`.

```bash
git add maintenance_schedule.py test_maintenance_schedule.py .gitignore
git commit -m "feat: add maintenance due-time schedule"
```

---

### Task 3: Priority selection and idle rotation

**Files:**
- Modify: `maintenance_schedule.py`
- Modify: `test_maintenance_schedule.py`

**Interfaces:**
- Consumes: the due predicates from Task 2.
- Produces:
  - `maintenance_schedule.WorkItem` frozen dataclass with `lane: str`, `kind: str` (`timed`, `weekly`, `derived`, `idle`), `session: str | None`, `requires_shared_ibkr: bool`.
  - `maintenance_schedule.IDLE_LANES = ('stock_prehistory', 'futures_backfill', 'tick_backfill')`
  - `maintenance_schedule.select_next_work(states: dict[str, LaneState], now: datetime, idle_cursor: int = 0) -> tuple[WorkItem | None, int]`

- [ ] **Step 1: Write the failing selection tests**

```python
def test_priority_is_tick_then_stock_then_futures_then_term(self):
    now = datetime.datetime(2026, 10, 23, 17, 30, tzinfo=EASTERN)
    states = {
        'stock_latest': LaneState(lane='stock_latest'),
        'tick_latest': LaneState(lane='tick_latest'),
        'futures_weekly': LaneState(lane='futures_weekly'),
        'term_structure': LaneState(lane='term_structure'),
    }
    work, _ = select_next_work(states, now)
    self.assertEqual(work.lane, 'tick_latest')

def test_tick_backoff_skips_to_stock(self):
    now = datetime.datetime(2026, 10, 23, 17, 30, tzinfo=EASTERN)
    states = {
        'stock_latest': LaneState(lane='stock_latest'),
        'tick_latest': LaneState(lane='tick_latest'),
        'futures_weekly': LaneState(lane='futures_weekly'),
    }
    states['tick_latest'].next_attempt_at = (now + datetime.timedelta(minutes=10)).isoformat()
    work, _ = select_next_work(states, now)
    self.assertEqual(work.lane, 'stock_latest')

def test_backoff_skips_to_next_due_lane(self):
    now = datetime.datetime(2026, 10, 23, 17, 30, tzinfo=EASTERN)
    states = {
        'stock_latest': LaneState(lane='stock_latest'),
        'tick_latest': LaneState(
            lane='tick_latest',
            last_success_session='2026-10-23',
        ),
        'futures_weekly': LaneState(lane='futures_weekly'),
    }
    states['stock_latest'].next_attempt_at = (now + datetime.timedelta(minutes=10)).isoformat()
    work, _ = select_next_work(states, now)
    self.assertEqual(work.lane, 'futures_weekly')

def test_idle_rotation_advances_and_wraps(self):
    now = datetime.datetime(2026, 10, 21, 12, 0, tzinfo=EASTERN)
    states = {lane: LaneState(lane=lane) for lane in IDLE_LANES}
    states['stock_latest'] = LaneState(
        lane='stock_latest', last_success_session='2026-10-20',
        last_attempt_session='2026-10-20',
    )
    states['tick_latest'] = LaneState(
        lane='tick_latest', last_success_session='2026-10-20',
    )
    states['futures_weekly'] = LaneState(
        lane='futures_weekly', last_success_session='2026-10-16',
    )
    states['term_structure'] = LaneState(
        lane='term_structure', last_success_session='2026-10-16',
    )
    first, cursor = select_next_work(states, now, idle_cursor=0)
    second, cursor = select_next_work(states, now, idle_cursor=cursor)
    third, cursor = select_next_work(states, now, idle_cursor=cursor)
    fourth, _ = select_next_work(states, now, idle_cursor=cursor)
    self.assertEqual([first.lane, second.lane, third.lane, fourth.lane],
                     ['stock_prehistory', 'futures_backfill', 'tick_backfill', 'stock_prehistory'])
```

- [ ] **Step 2: Run and confirm failure**

Run: `..\venv\Scripts\python.exe -m unittest test_maintenance_schedule -v`
Expected: FAIL because `select_next_work` is missing.

- [ ] **Step 3: Implement selection**

Check timed lanes in order: tick, stock. Then futures weekly, then term structure. Return a `WorkItem` with the session from the corresponding due primitive. If none are ready, iterate `IDLE_LANES` from `idle_cursor`, skip lanes whose retry is not ready, and return the first available with the next cursor. If none, return `(None, idle_cursor)`.

Set `requires_shared_ibkr=True` for `stock_latest`, `futures_weekly`, `stock_prehistory`, and `futures_backfill`; `False` for tick lanes and `term_structure`.

- [ ] **Step 4: Run the tests and commit**

Run: `..\venv\Scripts\python.exe -m unittest test_maintenance_schedule -v`
Expected: PASS.

```bash
git add maintenance_schedule.py test_maintenance_schedule.py
git commit -m "feat: add maintenance lane selection"
```

---

### Task 4: Non-exiting IBKR connection helper

**Files:**
- Modify: `interface_ibkr.py:99-117`
- Create: `test_interface_ibkr.py`
- Modify: `.gitignore` (allow `test_interface_ibkr.py`)

**Interfaces:**
- Produces: `interface_ibkr.connect_or_raise(clientId=10, host='127.0.0.1', port=7496) -> IB`
- Keeps: `interface_ibkr.setupConnection(clientId=10)` behavior for standalone scripts.

- [ ] **Step 1: Write the failing test**

```python
# test_interface_ibkr.py
class TestConnectOrRaise(unittest.TestCase):
    def test_connect_failure_raises_and_disconnects(self):
        with unittest.mock.patch.object(interface_ibkr, 'IB') as ib_cls:
            ib_cls.return_value.connect.side_effect = ConnectionRefusedError('down')
            with self.assertRaises(ConnectionError):
                interface_ibkr.connect_or_raise()
            ib_cls.return_value.disconnect.assert_called_once()

    def test_setup_connection_still_exits_on_failure(self):
        with unittest.mock.patch.object(
            interface_ibkr, 'connect_or_raise', side_effect=ConnectionError('down')
        ):
            with self.assertRaises(SystemExit):
                interface_ibkr.setupConnection()
```

- [ ] **Step 2: Run and confirm failure**

Run: `..\venv\Scripts\python.exe -m unittest test_interface_ibkr -v`
Expected: FAIL because `connect_or_raise` is missing.

- [ ] **Step 3: Implement**

`connect_or_raise` creates `IB()`, calls `connect(host, port, clientId=clientId)`, and on any exception attempts `disconnect()` and raises `ConnectionError` from the original error. `setupConnection` delegates to it and, on `ConnectionError`, prints the existing failure messages and calls `exit()`.

- [ ] **Step 4: Run the test and commit**

Run: `..\venv\Scripts\python.exe -m unittest test_interface_ibkr -v`
Expected: PASS.

Add `!/test_interface_ibkr.py` to `.gitignore`.

```bash
git add interface_ibkr.py test_interface_ibkr.py .gitignore
git commit -m "feat: add non-exiting IBKR connection helper"
```

---

### Task 5: Stock latest and prehistory jobs

**Files:**
- Modify: `getHistoricalData.py:280-323` (`updateRecords` optional connection)
- Modify: `getHistoricalData.py:157-170` (keep `_maybe_sync_splits`)
- Create: `maintenance_jobs.py`
- Create: `test_maintenance_jobs.py`
- Modify: `.gitignore` (allow `test_maintenance_jobs.py`)

**Interfaces:**
- Produces:
  - `maintenance_jobs.JobResult` dataclass with `lane: str`, `status: str` (`done`, `progress`, `retry`), `detail: dict`, `error: str | None`.
  - `maintenance_jobs.run_stock_latest(ibkr, session: str, now: datetime | None = None) -> JobResult`
  - `maintenance_jobs.run_stock_prehistory_unit(ibkr, should_yield) -> JobResult`
  - `maintenance_jobs._benchmark_latest_date(conn, symbol='SPX', interval='1day') -> str | None`
- Modifies: `getHistoricalData.updateRecords(updateThresholdDays=1, ibkr=None)`.

- [ ] **Step 1: Write the failing `updateRecords` connection test**

```python
def _stale_equity_setup(self):
    records = pd.DataFrame([{'symbol': 'SPX', 'daysSinceLastUpdate': 2}])
    watchlist = pd.DataFrame({'symbol': ['SPX']})
    conn = MagicMock()
    conn.__enter__.return_value = conn
    return records, watchlist, conn

def test_update_records_uses_supplied_connection_without_disconnect(self):
    records, watchlist, conn = self._stale_equity_setup()
    fake = MagicMock()
    with unittest.mock.patch.object(historical.pd, 'read_csv', return_value=watchlist), \
         unittest.mock.patch.object(historical.db, 'sqlite_connection', return_value=conn), \
         unittest.mock.patch.object(historical.db, 'getRecords', return_value=records), \
         unittest.mock.patch.object(historical.ib, 'setupConnection') as setup, \
         unittest.mock.patch.object(historical, 'updateRecordHistory') as update:
        historical.updateRecords(ibkr=fake)
    setup.assert_not_called()
    fake.disconnect.assert_not_called()

def test_update_records_still_connects_and_disconnects_when_none(self):
    records, watchlist, conn = self._stale_equity_setup()
    fake = MagicMock()
    with unittest.mock.patch.object(historical.pd, 'read_csv', return_value=watchlist), \
         unittest.mock.patch.object(historical.db, 'sqlite_connection', return_value=conn), \
         unittest.mock.patch.object(historical.db, 'getRecords', return_value=records), \
         unittest.mock.patch.object(historical.ib, 'setupConnection', return_value=fake), \
         unittest.mock.patch.object(historical, 'updateRecordHistory'):
        historical.updateRecords()
    fake.disconnect.assert_called_once()
```

- [ ] **Step 2: Run and confirm failure**

Run: `..\venv\Scripts\python.exe -m unittest test_maintenance_jobs.TestStockJobs -v`
Expected: FAIL because the test module does not exist.

- [ ] **Step 3: Refactor `updateRecords`**

Add the optional `ibkr` parameter. If it is `None`, connect exactly as today and disconnect after `updateRecordHistory`. If it is supplied, use it and do not disconnect. Keep the existing error handling for connection failure.

- [ ] **Step 4: Write the failing job tests**

```python
def test_stock_latest_is_done_when_benchmark_has_session(self):
    fake_conn = MagicMock()
    fake_conn.__enter__.return_value = fake_conn
    with unittest.mock.patch.object(jobs.historical, 'updateRecords') as update, \
         unittest.mock.patch.object(jobs.db, 'sqlite_connection', return_value=fake_conn), \
         unittest.mock.patch.object(jobs, '_benchmark_latest_date', return_value='2026-10-21'), \
         unittest.mock.patch.object(jobs.historical, '_maybe_sync_splits') as splits:
        result = jobs.run_stock_latest(MagicMock(), '2026-10-21')
    self.assertEqual(result.status, 'done')
    update.assert_called_once()
    splits.assert_called_once()

def test_stock_latest_retries_when_benchmark_is_behind(self):
    fake_conn = MagicMock()
    fake_conn.__enter__.return_value = fake_conn
    with unittest.mock.patch.object(jobs.historical, 'updateRecords'), \
         unittest.mock.patch.object(jobs.db, 'sqlite_connection', return_value=fake_conn), \
         unittest.mock.patch.object(jobs, '_benchmark_latest_date', return_value='2026-10-20'):
        result = jobs.run_stock_latest(MagicMock(), '2026-10-21')
    self.assertEqual(result.status, 'retry')
    self.assertIn('SPX', result.error)

def test_stock_prehistory_maps_interrupted_to_progress(self):
    with unittest.mock.patch.object(jobs.historical, 'updatePreHistoricData', return_value=True) as update:
        result = jobs.run_stock_prehistory_unit(MagicMock(), should_yield=lambda: False)
    self.assertEqual(result.status, 'progress')
    self.assertIs(update.call_args.kwargs['should_yield'](), False)
```

- [ ] **Step 5: Implement `maintenance_jobs.py` stock functions**

`run_stock_latest` calls `historical.updateRecords(ibkr=ibkr)`, opens `config.dbname_stock`, calls `_benchmark_latest_date`, and returns `retry` with `error='SPX daily bar missing for <session>'` when the date is older. On success it calls `historical._maybe_sync_splits()` and returns `done`. `_benchmark_latest_date` queries `MAX(date)` from `"<symbol>_index_<interval>"` and returns the first 10 characters of a non-null value.

`run_stock_prehistory_unit` calls `historical.updatePreHistoricData(ibkr, should_yield=should_yield)` and returns `progress` when the call returns truthy, otherwise `done`.

- [ ] **Step 6: Run the job tests**

Run: `..\venv\Scripts\python.exe -m unittest test_maintenance_jobs.TestStockJobs -v`
Expected: PASS.

- [ ] **Step 7: Allow the test and commit**

Add `!/test_maintenance_jobs.py` to `.gitignore`.

```bash
git add getHistoricalData.py maintenance_jobs.py test_maintenance_jobs.py .gitignore
git commit -m "feat: add stock maintenance jobs"
```

---

### Task 6: Tick latest and backfill jobs

**Files:**
- Modify: `maintenance_jobs.py`
- Modify: `test_maintenance_jobs.py`

**Interfaces:**
- Produces:
  - `maintenance_jobs.run_tick_latest(now: datetime, session: str | None = None) -> JobResult`
  - `maintenance_jobs.run_tick_backfill_unit(max_runtime_minutes: float, now: datetime) -> JobResult`
  - `maintenance_jobs._tick_session_status(conn, session: str) -> str | None`

- [ ] **Step 1: Write the failing tick tests**

```python
def test_tick_latest_is_done_when_target_session_is_complete(self):
    with tick_resources(), \
         unittest.mock.patch.object(jobs.tick, 'run_daily', return_value={'processed': 1}), \
         unittest.mock.patch.object(jobs, '_tick_session_status', return_value='complete'):
        result = jobs.run_tick_latest(NOW)
    self.assertEqual(result.status, 'done')

def test_tick_latest_retries_when_target_session_is_partial(self):
    with tick_resources(), \
         unittest.mock.patch.object(jobs.tick, 'run_daily', return_value={'processed': 1}), \
         unittest.mock.patch.object(jobs, '_tick_session_status', return_value='partial'):
        result = jobs.run_tick_latest(NOW)
    self.assertEqual(result.status, 'retry')
    self.assertIn('partial', result.error)

def test_tick_latest_unavailable_counts_as_done(self):
    with tick_resources(), \
         unittest.mock.patch.object(jobs.tick, 'run_daily', return_value={'processed': 0}), \
         unittest.mock.patch.object(jobs, '_tick_session_status', return_value='unavailable'):
        result = jobs.run_tick_latest(NOW)
    self.assertEqual(result.status, 'done')

def test_tick_backfill_passes_runtime_budget(self):
    with tick_resources(), \
         unittest.mock.patch.object(jobs.tick, 'run_backfill', return_value={'processed': 2}) as backfill:
        result = jobs.run_tick_backfill_unit(15.0, NOW)
    self.assertEqual(result.status, 'progress')
    self.assertEqual(backfill.call_args.kwargs['max_runtime_minutes'], 15.0)
```

Define `tick_resources()` in the test module as a `contextlib.contextmanager` that patches `jobs.tick._write_resources` to yield `(MagicMock(), MagicMock(), MagicMock())`.

- [ ] **Step 2: Run and confirm failure**

Run: `..\venv\Scripts\python.exe -m unittest test_maintenance_jobs.TestTickJobs -v`
Expected: FAIL because the functions are missing.

- [ ] **Step 3: Implement the tick wrappers**

`run_tick_latest`: target session is the supplied `session` or `latest_nyse_session(now)`; if it is `None`, return `retry` with `error='no completed NYSE session'`. Inside `with tick._write_resources(config.dbname_ticks) as (tick_ib, conn, contract):`, call `tick.run_daily(tick_ib, conn, contract, now_et=now.astimezone(EASTERN).replace(tzinfo=None))`, then `_tick_session_status(conn, session)`. Return `done` for `complete` or `unavailable`; `retry` otherwise. `_tick_session_status` uses `interface_ticks.get_session(conn, config.tick_symbol, session)` and returns its `status` or `None`.

`run_tick_backfill_unit`: compute `start_date = (now.date() - relativedelta(years=config.tick_backfill_years)).isoformat()` and `end_date = latest_nyse_session(now)`. Inside the same resource context, call `tick.run_backfill(..., start_date, end_date, max_runtime_minutes=max_runtime_minutes)`. Return `progress` when `summary['processed'] > 0`, else `done`.

- [ ] **Step 4: Run the tests and commit**

Run: `..\venv\Scripts\python.exe -m unittest test_maintenance_jobs.TestTickJobs -v`
Expected: PASS.

```bash
git add maintenance_jobs.py test_maintenance_jobs.py
git commit -m "feat: add tick maintenance jobs"
```

---

### Task 7: Futures v2 queue filters and unit runner

**Files:**
- Modify: `maintainHistoricalData_futures_v2.py:260-270` (`_get_work_queue`)
- Modify: `maintainHistoricalData_futures_v2.py:273-359` (`_forward_fetch_contract`)
- Modify: `maintainHistoricalData_futures_v2.py:362-430` (`_verify_and_fill_gaps`)
- Modify: `maintainHistoricalData_futures_v2.py:432-517` (`main`)
- Create: `test_maintenance_futures_v2.py`
- Modify: `.gitignore` (allow `test_maintenance_futures_v2.py`)

**Interfaces:**
- Produces:
  - `_get_work_queue(conn, interval, active_only=None) -> DataFrame`
  - `is_complete(conn, active_only=None) -> bool`
  - `prepare(conn, ib) -> None`
  - `_forward_fetch_contract(conn, ib, row, should_yield=None) -> tuple[int, bool]`
  - `_verify_and_fill_gaps(conn, ib, row, date_of_last_gap_date_polled, should_yield=None) -> tuple[int, bool]`
  - `run_work_unit(conn, ib, active_only, should_yield=None) -> dict` with keys `did_work`, `interrupted`, `tablename`, `phase`, and `api_calls`.

- [ ] **Step 1: Write the failing filter test**

Create a temporary SQLite file, call `db.create_progress_tracker_table(conn)`, and insert two rows with `db.upsert_progress_tracker_row`:

```python
def test_active_filter_partitions_by_expiry(self):
    self.insert_row('ES_209912_1day', 'ES', '209912', '1 day', 'not_started')
    self.insert_row('ES_202001_1day', 'ES', '202001', '1 day', 'not_started')
    active = v2._get_work_queue(self.conn, '1 day', active_only=True)
    expired = v2._get_work_queue(self.conn, '1 day', active_only=False)
    self.assertEqual(active['tablename'].tolist(), ['ES_209912_1day'])
    self.assertEqual(expired['tablename'].tolist(), ['ES_202001_1day'])

def test_is_complete_respects_the_filter(self):
    self.insert_row('ES_209912_1day', 'ES', '209912', '1 day', 'complete')
    self.insert_row('ES_202001_1day', 'ES', '202001', '1 day', 'not_started')
    self.assertTrue(v2.is_complete(self.conn, active_only=True))
    self.assertFalse(v2.is_complete(self.conn, active_only=False))
```

- [ ] **Step 2: Run and confirm failure**

Run: `..\venv\Scripts\python.exe -m unittest test_maintenance_futures_v2 -v`
Expected: FAIL because the filter arguments are missing.

- [ ] **Step 3: Add the filter and completeness helpers**

Parse `expiry` with the existing `_parse_expiry_to_datetime`. For `active_only=True`, keep `expiry_dt >= pd.Timestamp.now().normalize()`; for `False`, keep `<`. `is_complete` returns True only when every `TRACKED_INTERVALS` queue is empty for the filter.

- [ ] **Step 4: Add `prepare`**

```python
def prepare(conn, ib):
    _initialize_progress_tracker(conn, ib)
    _set_active_contracts_in_progress_tracker(conn, ib)
```

- [ ] **Step 5: Write the failing yield test**

```python
def test_forward_fetch_returns_interrupted_at_a_chunk_boundary(self):
    row = self.row_for(
        'ES_209912_1day',
        last_fetched_end_date='2026-10-01',
        target_end_date='2026-10-31',
    )
    with unittest.mock.patch.object(v2, '_get_work_queue', return_value=pd.DataFrame([row])), \
         unittest.mock.patch.object(v2.ibkr, 'getEarliestTimeStamp', return_value=pd.Timestamp('2020-01-01')), \
         unittest.mock.patch.object(v2.ibkr, 'getBars_futures', return_value=pd.DataFrame()), \
         unittest.mock.patch.object(v2.db, 'saveHistoryToDB'), \
         unittest.mock.patch.object(v2.db, 'update_progress_tracker_fields'):
        calls, interrupted = v2._forward_fetch_contract(
            self.conn, MagicMock(), row, should_yield=lambda: True,
        )
    self.assertTrue(interrupted)
    self.assertEqual(calls, 0)
```

- [ ] **Step 6: Add yield hooks**

At the start of `_forward_fetch_contract`'s `while cursor < target_end_date` loop, return `(call_count, True)` when `should_yield()` is true. At the normal end return `(call_count, False)`. Do the same at the top of each gap iteration in `_verify_and_fill_gaps`, returning before marking the row complete.

- [ ] **Step 7: Write the failing unit-dispatch test**

```python
def test_run_work_unit_processes_one_forward_row(self):
    with unittest.mock.patch.object(v2, '_get_work_queue', side_effect=[pd.DataFrame([self.row]), pd.DataFrame()]), \
         unittest.mock.patch.object(v2, '_forward_fetch_contract', return_value=(1, False)) as forward, \
         unittest.mock.patch.object(v2, '_verify_and_fill_gaps') as gaps:
        result = v2.run_work_unit(self.conn, MagicMock(), active_only=True,
                                  should_yield=lambda: False)
    self.assertTrue(result['did_work'])
    self.assertEqual(result['phase'], 'forward')
    forward.assert_called_once()
    gaps.assert_not_called()
```

- [ ] **Step 8: Implement `run_work_unit`**

For each `TRACKED_INTERVALS`, get the queue for the filter, drop rows updated within the last five minutes, and take the first row. If its status is `not_started`, `forward_fetch_in_progress`, or `active`, call `_forward_fetch_contract` and return `{did_work: True, interrupted: interrupted, tablename, phase: 'forward', api_calls: calls}`. If its status is `gap_fill_in_progress`, read `GAP_DATES_TABLE` with `db.getTable` to get the row's `date_of_last_gap_date_polled` (or `None` when the table or row is missing), call `_verify_and_fill_gaps`, and return the same shape with `phase='gap'`. Process only one phase per call; the next unit re-reads the row and continues. If no rows are found in any interval, return `{did_work: False, interrupted: False, tablename: None, phase: None, api_calls: 0}`.

- [ ] **Step 9: Keep `main()` working**

Replace the body of `main()` with `prepare(conn, ib)` once and a loop over `run_work_unit(conn, ib, active_only=None)` until `did_work` is false. Accumulate `api_calls` and refresh the connection after `config.ibkr_max_consecutive_calls`. Add a smoke test that patches `prepare` and `run_work_unit` and asserts `main()` stops after the first empty unit.

- [ ] **Step 10: Run the tests and commit**

Run: `..\venv\Scripts\python.exe -m unittest test_maintenance_futures_v2 -v`
Expected: PASS.

Add `!/test_maintenance_futures_v2.py` to `.gitignore`.

```bash
git add maintainHistoricalData_futures_v2.py test_maintenance_futures_v2.py .gitignore
git commit -m "feat: make futures v2 queue unit-addressable"
```

---

### Task 8: Futures and term-structure job wrappers

**Files:**
- Modify: `maintenance_jobs.py`
- Modify: `test_maintenance_jobs.py`

**Interfaces:**
- Produces:
  - `maintenance_jobs.run_futures_weekly_unit(ibkr, week_session: str, should_yield) -> JobResult`
  - `maintenance_jobs.run_futures_backfill_unit(ibkr, should_yield) -> JobResult`
  - `maintenance_jobs.run_term_structure() -> JobResult`
  - `maintenance_jobs.reset_job_cache() -> None`
- Consumes: `maintainHistoricalData_futures_v2.prepare`, `run_work_unit`, `is_complete`; `maintainTermStructure.update_term_structure_data`.

- [ ] **Step 1: Write the failing prepare-once test**

```python
def setUp(self):
    jobs.reset_job_cache()

def test_futures_prepares_once_per_week(self):
    with unittest.mock.patch.object(jobs.futures_v2, 'prepare') as prepare, \
         unittest.mock.patch.object(jobs.futures_v2, 'run_work_unit', return_value={
             'did_work': True, 'interrupted': False, 'tablename': 'ES_202612_1day', 'phase': 'forward',
         }), \
         unittest.mock.patch.object(jobs.db, 'sqlite_connection', return_value=self.conn_ctx):
        first = jobs.run_futures_weekly_unit(MagicMock(), '2026-10-23', lambda: False)
        second = jobs.run_futures_weekly_unit(MagicMock(), '2026-10-23', lambda: False)
    self.assertEqual(first.status, 'progress')
    self.assertEqual(second.status, 'progress')
    prepare.assert_called_once()
```

- [ ] **Step 2: Run and confirm failure**

Run: `..\venv\Scripts\python.exe -m unittest test_maintenance_jobs.TestFuturesJobs -v`
Expected: FAIL because the wrappers are missing.

- [ ] **Step 3: Implement the wrappers**

Keep a module-level `_PREPARED_WEEK: str | None`. On the first unit for a week, call `prepare(conn, ibkr)`, set the cache, then continue with `run_work_unit(..., active_only=True, should_yield=should_yield)`. If it did no work and `is_complete(conn, active_only=True)` is true, return `done`; otherwise `progress`.

`run_futures_backfill_unit` uses the same prepare-once cache and `active_only=False`; an empty queue returns `done`.

`run_term_structure` calls `maintainTermStructure.update_term_structure_data()` and returns `done`.

- [ ] **Step 4: Write the completion tests**

```python
def test_futures_weekly_is_done_when_active_queue_is_complete(self):
    with unittest.mock.patch.object(jobs.futures_v2, 'prepare'), \
         unittest.mock.patch.object(jobs.futures_v2, 'run_work_unit', return_value={
             'did_work': False, 'interrupted': False, 'tablename': None, 'phase': None,
         }), \
         unittest.mock.patch.object(jobs.futures_v2, 'is_complete', return_value=True), \
         unittest.mock.patch.object(jobs.db, 'sqlite_connection', return_value=self.conn_ctx):
        result = jobs.run_futures_weekly_unit(MagicMock(), '2026-10-23', lambda: False)
    self.assertEqual(result.status, 'done')

def test_term_structure_calls_the_builder(self):
    with unittest.mock.patch.object(jobs.term, 'update_term_structure_data') as update:
        result = jobs.run_term_structure()
    self.assertEqual(result.status, 'done')
    update.assert_called_once()
```

- [ ] **Step 5: Run the tests and commit**

Run: `..\venv\Scripts\python.exe -m unittest test_maintenance_jobs.TestFuturesJobs -v`
Expected: PASS.

```bash
git add maintenance_jobs.py test_maintenance_jobs.py
git commit -m "feat: add futures and term structure maintenance jobs"
```

---

### Task 9: Resident scheduler loop and CLI

**Files:**
- Create: `maintainAll.py`
- Create: `test_maintainAll.py`
- Modify: `.gitignore` (allow `test_maintainAll.py`)

**Interfaces:**
- Produces:
  - `maintainAll.ConnectionManager(client_id=10)` with `get()`, `refresh()`, `invalidate()`, `close()`.
  - `maintainAll.Scheduler(state_store, jobs, connections=None, clock=eastern_now, stop=None, log_dir='logs')` with `step(now=None)`, `run_forever()`, `run_once(lane=None)`, `status_text()`.
  - `maintainAll.main(argv=None) -> int`
  - Module constants `POLL_SECONDS = 30` and `UNIT_BUDGET_MINUTES = 15`.
- `jobs` is a mapping from lane name to a callable `(WorkItem, ibkr, should_yield) -> JobResult`.

- [ ] **Step 1: Write the failing loop tests**

```python
# test_maintainAll.py
def test_step_runs_tick_first_and_records_success(self):
    store, jobs = self.make_store_and_jobs()
    scheduler = Scheduler(store, jobs, connections=self.connections, clock=lambda: NOW)
    work = scheduler.step(NOW)
    self.assertEqual(work.lane, 'tick_latest')
    self.assertEqual(store.get('tick_latest').last_success_session, '2026-10-21')
    self.assertEqual(jobs['tick_latest'].call_count, 1)

def test_system_exit_from_a_job_is_contained_as_retry(self):
    store, jobs = self.make_store_and_jobs()
    jobs['tick_latest'] = Mock(side_effect=SystemExit(1))
    scheduler = Scheduler(store, jobs, connections=self.connections, clock=lambda: NOW)
    work = scheduler.step(NOW)
    self.assertEqual(work.lane, 'tick_latest')
    state = store.get('tick_latest')
    self.assertEqual(state.attempt_count, 1)
    self.assertIsNotNone(state.next_attempt_at)

def test_connection_failure_does_not_advance_success(self):
    store, jobs = self.make_store_and_jobs()
    self.connections.get.side_effect = ConnectionError('TWS down')
    scheduler = Scheduler(store, jobs, connections=self.connections, clock=lambda: NOW)
    scheduler.step(NOW)
    state = store.get('tick_latest')
    self.assertIsNone(state.last_success_session)
    self.assertIsNotNone(state.next_attempt_at)

def test_progress_does_not_advance_the_session(self):
    store, jobs = self.make_store_and_jobs(
        futures_result=JobResult('futures_weekly', 'progress')
    )
    store.record_success('stock_latest', NOW_FRIDAY, session='2026-10-23')
    store.record_attempt('stock_latest', NOW_FRIDAY, session='2026-10-23')
    store.record_success('tick_latest', NOW_FRIDAY, session='2026-10-23')
    scheduler = Scheduler(store, jobs, connections=self.connections, clock=lambda: NOW_FRIDAY)
    scheduler.step(NOW_FRIDAY)
    self.assertIsNone(store.get('futures_weekly').last_success_session)
```

`make_store_and_jobs` creates a temporary `StateStore` and returns a dict of `Mock` callables. Its defaults leave stock and tick due for `2026-10-21` and futures and term structure due for `2026-10-16`; tests that need a lane already complete set its `last_success_session` explicitly. `NOW` is `datetime(2026, 10, 21, 17, 15, tzinfo=EASTERN)`.

- [ ] **Step 2: Run and confirm failure**

Run: `..\venv\Scripts\python.exe -m unittest test_maintainAll -v`
Expected: FAIL because `maintainAll.py` does not exist.

- [ ] **Step 3: Implement `Scheduler.step`**

Call `select_next_work(self.store.all(), now, self.idle_cursor)`. If there is no work, return `None`. Record the attempt with the work session. Build `should_yield` as a closure that returns True when `stop.is_set()`, when `self._higher_priority_due(work.lane, now)` is true, or when the work is unit-budgeted and `self.clock() >= deadline`. Timed stock and tick work has no deadline; idle and futures-weekly work gets `now + unit_budget_minutes`.

If `work.requires_shared_ibkr`, call `self.connections.get()`; otherwise pass `None` to the job. Around the job call, open `logs/<lane>_YYYYMMDD.log` in append mode using the Eastern date and redirect stdout to it. Call the job with `(work, ibkr, should_yield)`. On `KeyboardInterrupt`, re-raise. On any other `BaseException`, call `self.connections.invalidate()` when a connection was used, record a failure with the next backoff time, and return the work. Map `done` to `record_success(session=work.session)`, `progress` to `record_success(session=None)`, and `retry` to `record_failure`. When a `retry` result used the shared connection, also call `self.connections.invalidate()`.

`_higher_priority_due(lane, now)`: for an idle lane, return True if stock, tick, futures, or term structure is due; for `futures_weekly`, return True if stock or tick is due; otherwise False. Use the same due predicates as selection.

Backoff is `(5, 10, 20, 40, 60)` minutes, indexed by the current `attempt_count` capped at the last value.

- [ ] **Step 4: Implement the loop and CLI**

`run_forever` calls `step` in a loop, sleeps `poll_seconds` when there is no work, and exits cleanly when `stop.is_set()` is true. `run_once(lane)` builds a `WorkItem` for the named lane with the current session (or `None` for idle) and executes it once. `status_text` renders one line per lane with last success, last attempt, next attempt, and error.

`default_jobs(clock)` returns the real mapping:

```python
{
    'stock_latest': lambda work, ib, yield_now: run_stock_latest(ib, work.session),
    'tick_latest': lambda work, ib, yield_now: run_tick_latest(clock(), work.session),
    'futures_weekly': lambda work, ib, yield_now: run_futures_weekly_unit(ib, work.session, yield_now),
    'term_structure': lambda work, ib, yield_now: run_term_structure(),
    'stock_prehistory': lambda work, ib, yield_now: run_stock_prehistory_unit(ib, yield_now),
    'futures_backfill': lambda work, ib, yield_now: run_futures_backfill_unit(ib, yield_now),
    'tick_backfill': lambda work, ib, yield_now: run_tick_backfill_unit(unit_budget_minutes, clock()),
}
```

`ConnectionManager.get()` returns the existing connection or calls `interface_ibkr.connect_or_raise`. `refresh()` disconnects and reconnects. `invalidate()` disconnects and clears the handle. Refresh the shared connection after 30 minutes or after a connection error.

`main` uses `argparse` with `run` as the default, `--once` with choices from `LANES`, `--status`, and `--state-db` defaulting to `config.dbname_scheduler_state` when present, else `X:/data/ibkr/maintenance_state.db`. `--status` opens the state database read-only and prints without taking the writer lock or connecting to IBKR. The run path configures a `TimedRotatingFileHandler` in `logs/maintain_all.log`, takes `process_lock(state_path + '.lock')`, builds `ConnectionManager`, installs SIGINT/SIGTERM handlers that set the stop event, and runs. Return `0` on clean shutdown and `1` on startup errors.

Set `NO_COLOR=1` in `os.environ` before importing the collector modules so captured logs have no ANSI escapes.

- [ ] **Step 5: Write the status and CLI tests**

```python
def test_status_text_lists_every_lane(self):
    store, jobs = self.make_store_and_jobs()
    scheduler = Scheduler(store, jobs, connections=self.connections)
    text = scheduler.status_text()
    for lane in LANES:
        self.assertIn(lane, text)

def test_once_runs_a_named_lane_even_when_not_due(self):
    store, jobs = self.make_store_and_jobs()
    store.record_success('stock_latest', NOW, session='2026-10-21')
    scheduler = Scheduler(store, jobs, connections=self.connections, clock=lambda: NOW)
    scheduler.run_once('stock_latest')
    self.assertEqual(jobs['stock_latest'].call_count, 1)
```

- [ ] **Step 6: Run the scheduler tests**

Run: `..\venv\Scripts\python.exe -m unittest test_maintainAll -v`
Expected: PASS.

- [ ] **Step 7: Allow the test and commit**

Add `!/test_maintainAll.py` to `.gitignore`.

```bash
git add maintainAll.py test_maintainAll.py .gitignore
git commit -m "feat: add resident maintenance scheduler"
```

---

### Task 10: Documentation and final verification

**Files:**
- Modify: `README.md`
- Modify: `docs/architecture.md`
- Modify: `.gitignore` only if a new test file is still ignored

**Interfaces:**
- Consumes: the complete scheduler.
- Produces: operator documentation and an updated architecture description.

- [ ] **Step 1: Update `README.md`**

Add a "Single maintenance process" section with:

```powershell
..\venv\Scripts\python.exe maintainAll.py
..\venv\Scripts\python.exe maintainAll.py --status
..\venv\Scripts\python.exe maintainAll.py --once stock_latest
```

State that the process must be the only IBKR historical collector running, that it runs tick then stock/index daily after the close, futures weekly after the last session of the week, and backfill in idle time. Document `config.dbname_scheduler_state` as optional with the `X:/data/ibkr/maintenance_state.db` fallback. Mention that starting at logon through Task Scheduler is optional.

- [ ] **Step 2: Update `docs/architecture.md`**

Change the opening sentence that says the scripts have separate entry points. Add `maintainAll.py` as the orchestrator component in the mermaid diagram, with edges to the stock, futures, and tick modules and the state database. Add a short "Maintenance schedule" subsection describing the lanes and the single-process pacing constraint.

- [ ] **Step 3: Run the full safe test suite**

Run:

```powershell
..\venv\Scripts\python.exe -m unittest test_process_lock test_maintenance_state test_maintenance_schedule test_maintenance_jobs test_maintenance_futures_v2 test_maintainAll test_prehistory_tracking -v
..\venv\Scripts\python.exe -m unittest after_hours_update_test -v
..\venv\Scripts\python.exe -m unittest test_spx_tick_store test_spx_tick_jobs -v
```

Expected: PASS. Do not run scripts that contact IBKR or write the production databases.

- [ ] **Step 4: Check the working tree**

Run: `git status --short`
Expected: only the intended source, test, README, and architecture files are modified. No `config.py`, `*.db`, `*.csv`, or `logs/` entries staged.

- [ ] **Step 5: Commit the documentation**

```bash
git add README.md docs/architecture.md
git commit -m "docs: describe the maintenance scheduler"
```
