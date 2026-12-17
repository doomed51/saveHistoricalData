import contextlib
import datetime
import io
import os
import signal
import tempfile
import threading
import unittest
from unittest.mock import MagicMock, Mock, patch
from zoneinfo import ZoneInfo

import maintainAll
from maintenance_jobs import JobResult
from maintenance_state import LANES, StateStore
from process_lock import process_lock

EASTERN = ZoneInfo('America/New_York')
NOW = datetime.datetime(2026, 10, 21, 17, 15, tzinfo=EASTERN)
NOW_FRIDAY = datetime.datetime(2026, 10, 23, 17, 30, tzinfo=EASTERN)


class TestScheduler(unittest.TestCase):
    def setUp(self):
        self._dir = tempfile.TemporaryDirectory()
        self.addCleanup(self._dir.cleanup)
        self.state_path = os.path.join(self._dir.name, 'state.db')
        self.log_dir = os.path.join(self._dir.name, 'logs')
        self.store = StateStore(self.state_path)
        self.store.initialize()
        self.addCleanup(self.store.close)
        self.jobs = {
            'tick_latest': Mock(return_value=JobResult('tick_latest', 'done')),
        }

    def make_scheduler(self, **kwargs):
        kwargs.setdefault('clock', lambda: NOW)
        kwargs.setdefault('log_dir', self.log_dir)
        return maintainAll.Scheduler(self.store, self.jobs, **kwargs)

    def test_step_runs_tick_latest_and_records_success(self):
        scheduler = self.make_scheduler()
        work = scheduler.step(NOW)

        self.assertEqual(work.lane, 'tick_latest')
        self.assertEqual(work.session, '2026-10-21')
        state = self.store.get('tick_latest')
        self.assertEqual(state.last_success_session, '2026-10-21')
        self.assertEqual(state.last_attempt_session, '2026-10-21')
        self.assertEqual(state.attempt_count, 0)
        self.assertEqual(self.jobs['tick_latest'].call_count, 1)

    def test_state_survives_reopen_and_catches_up_missed_session(self):
        self.store.record_success(
            'tick_latest',
            datetime.datetime(2026, 10, 20, 18, 0, tzinfo=EASTERN),
            session='2026-10-20',
        )
        self.store.close()
        reopened = StateStore(self.state_path)
        reopened.initialize()
        self.addCleanup(reopened.close)
        scheduler = maintainAll.Scheduler(
            reopened, self.jobs, clock=lambda: NOW, log_dir=self.log_dir
        )

        work = scheduler.step(NOW)

        self.assertEqual(work.session, '2026-10-21')
        self.assertEqual(
            reopened.get('tick_latest').last_success_session, '2026-10-21'
        )
        self.assertEqual(self.jobs['tick_latest'].call_count, 1)

    def test_system_exit_from_job_is_contained_as_retry(self):
        self.jobs['tick_latest'] = Mock(side_effect=SystemExit(1))
        scheduler = self.make_scheduler()

        work = scheduler.step(NOW)

        self.assertEqual(work.lane, 'tick_latest')
        state = self.store.get('tick_latest')
        self.assertEqual(state.attempt_count, 1)
        self.assertIsNone(state.last_success_session)
        self.assertEqual(
            datetime.datetime.fromisoformat(state.next_attempt_at),
            NOW + datetime.timedelta(minutes=5),
        )
        self.assertTrue(state.last_error)

    def test_connection_failure_is_contained_as_retry(self):
        self.jobs['tick_latest'] = Mock(side_effect=ConnectionError('TWS down'))
        scheduler = self.make_scheduler()

        scheduler.step(NOW)

        state = self.store.get('tick_latest')
        self.assertIsNone(state.last_success_session)
        self.assertIn('TWS down', state.last_error)
        self.assertIsNotNone(state.next_attempt_at)

    def test_backoff_sequence_and_not_before_due(self):
        self.jobs['tick_latest'] = Mock(
            return_value=JobResult('tick_latest', 'retry', error='partial')
        )
        current = {'now': NOW}
        scheduler = maintainAll.Scheduler(
            self.store,
            self.jobs,
            clock=lambda: current['now'],
            log_dir=self.log_dir,
        )
        t = NOW
        for index, minutes in enumerate((5, 10, 20, 40, 60)):
            work = scheduler.step(t)
            self.assertEqual(work.lane, 'tick_latest')
            state = self.store.get('tick_latest')
            self.assertEqual(state.attempt_count, index + 1)
            expected_next = t + datetime.timedelta(minutes=minutes)
            self.assertEqual(
                datetime.datetime.fromisoformat(state.next_attempt_at),
                expected_next,
            )
            self.assertIsNone(state.last_success_session)

            current['now'] = expected_next - datetime.timedelta(seconds=1)
            self.assertIsNone(scheduler.step(current['now']))
            t = expected_next

        scheduler.step(t)
        state = self.store.get('tick_latest')
        self.assertEqual(state.attempt_count, 6)
        self.assertEqual(
            datetime.datetime.fromisoformat(state.next_attempt_at),
            t + datetime.timedelta(minutes=60),
        )

    def test_retry_failure_then_success_resets_retry_state(self):
        self.jobs['tick_latest'] = Mock(
            return_value=JobResult('tick_latest', 'retry', error='partial')
        )
        scheduler = self.make_scheduler()
        scheduler.step(NOW)
        state = self.store.get('tick_latest')
        self.assertEqual(state.last_error, 'partial')

        self.jobs['tick_latest'] = Mock(
            return_value=JobResult('tick_latest', 'done')
        )
        scheduler.step(NOW + datetime.timedelta(minutes=5))
        state = self.store.get('tick_latest')
        self.assertEqual(state.last_success_session, '2026-10-21')
        self.assertEqual(state.attempt_count, 0)
        self.assertIsNone(state.last_error)
        self.assertIsNone(state.next_attempt_at)

    def test_progress_result_does_not_advance_the_session(self):
        self.jobs['tick_latest'] = Mock(
            return_value=JobResult('tick_latest', 'progress')
        )
        scheduler = self.make_scheduler()

        scheduler.step(NOW)

        state = self.store.get('tick_latest')
        self.assertIsNone(state.last_success_session)
        self.assertEqual(state.attempt_count, 0)
        self.assertIsNone(state.next_attempt_at)

    def test_stop_flag_makes_should_yield_true(self):
        seen = []

        def fake_job(work, ibkr, should_yield):
            seen.append(should_yield())
            return JobResult('tick_latest', 'done')

        stop = threading.Event()
        stop.set()
        scheduler = maintainAll.Scheduler(
            self.store,
            {'tick_latest': fake_job},
            clock=lambda: NOW,
            stop=stop,
            log_dir=self.log_dir,
        )

        scheduler.step(NOW)

        self.assertEqual(seen, [True])

    def test_per_lane_log_captures_stdout(self):
        def fake_job(work, ibkr, should_yield):
            print('hello from tick latest')
            return JobResult('tick_latest', 'done')

        scheduler = maintainAll.Scheduler(
            self.store,
            {'tick_latest': fake_job},
            clock=lambda: NOW,
            log_dir=self.log_dir,
        )

        scheduler.step(NOW)

        log_path = os.path.join(self.log_dir, 'tick_latest_20261021.log')
        self.assertTrue(os.path.exists(log_path))
        with open(log_path, encoding='utf-8') as handle:
            self.assertIn('hello from tick latest', handle.read())

    def test_run_once_runs_named_lane_even_when_not_due(self):
        self.store.record_success('tick_latest', NOW, session='2026-10-21')
        scheduler = self.make_scheduler()

        scheduler.run_once('tick_latest')

        self.assertEqual(self.jobs['tick_latest'].call_count, 1)
        self.assertEqual(
            self.jobs['tick_latest'].call_args.args[0].lane, 'tick_latest'
        )

    def test_status_text_lists_every_lane_with_state(self):
        next_attempt = NOW + datetime.timedelta(minutes=5)
        self.store.record_failure(
            'tick_latest', NOW, 'boom', next_attempt, session='2026-10-21'
        )
        scheduler = self.make_scheduler()

        text = scheduler.status_text()

        for lane in LANES:
            self.assertIn(lane, text)
        self.assertIn('2026-10-21', text)
        self.assertIn('boom', text)
        self.assertIn(next_attempt.isoformat(), text)


class TestCli(unittest.TestCase):
    def setUp(self):
        self._dir = tempfile.TemporaryDirectory()
        self.addCleanup(self._dir.cleanup)
        self.state_path = os.path.join(self._dir.name, 'state.db')
        self.log_dir = os.path.join(self._dir.name, 'logs')

    def test_status_is_read_only_and_does_not_connect_or_lock(self):
        missing = os.path.join(self._dir.name, 'missing.db')
        output = io.StringIO()
        with patch.object(
            maintainAll, 'process_lock', side_effect=AssertionError
        ), patch.object(
            maintainAll, 'default_jobs', side_effect=AssertionError
        ), patch.object(
            maintainAll, 'Scheduler', side_effect=AssertionError
        ), contextlib.redirect_stdout(output):
            rc = maintainAll.main(['--status', '--state-db', missing])

        self.assertEqual(rc, 0)
        self.assertIn('tick_latest', output.getvalue())
        self.assertFalse(os.path.exists(missing))
        self.assertFalse(os.path.exists(missing + '.lock'))

    def test_status_prints_stored_state(self):
        store = StateStore(self.state_path)
        store.initialize()
        store.record_success('tick_latest', NOW, session='2026-10-21')
        store.close()
        output = io.StringIO()
        with contextlib.redirect_stdout(output):
            rc = maintainAll.main(
                ['--status', '--state-db', self.state_path]
            )
        self.assertEqual(rc, 0)
        self.assertIn('2026-10-21', output.getvalue())
        self.assertFalse(os.path.exists(self.state_path + '.lock'))

    def test_run_installs_signal_handler_and_restores_it(self):
        captured = {}
        original_handler = signal.getsignal(signal.SIGINT)

        class FakeScheduler:
            def __init__(
                self, store, jobs, connections=None, clock=None,
                stop=None, log_dir='logs',
            ):
                captured['stop'] = stop
                captured['store'] = store
                captured['log_dir'] = log_dir

            def run_forever(self):
                handler = signal.getsignal(signal.SIGINT)
                captured['handler'] = handler
                handler(signal.SIGINT, None)

        with patch.object(maintainAll, 'LOG_DIR', self.log_dir), \
             patch.object(maintainAll, 'Scheduler', FakeScheduler), \
             patch.object(maintainAll, 'default_jobs', return_value={}):
            rc = maintainAll.main(
                ['run', '--state-db', self.state_path]
            )

        self.assertEqual(rc, 0)
        self.assertIsNotNone(captured['handler'])
        self.assertTrue(captured['stop'].is_set())
        self.assertEqual(signal.getsignal(signal.SIGINT), original_handler)
        self.assertFalse(os.path.exists(self.state_path + '.lock'))
        self.assertTrue(
            os.path.exists(os.path.join(self.log_dir, 'maintain_all.log'))
        )

    def test_run_returns_one_when_a_second_instance_holds_the_lock(self):
        with patch.object(maintainAll, 'LOG_DIR', self.log_dir), \
             patch.object(maintainAll, 'default_jobs', return_value={}):
            with process_lock(self.state_path + '.lock'):
                rc = maintainAll.main(
                    ['run', '--state-db', self.state_path]
                )
        self.assertEqual(rc, 1)

    def test_run_returns_zero_on_keyboard_interrupt(self):
        class InterruptingScheduler:
            def __init__(self, *args, **kwargs):
                pass

            def run_forever(self):
                raise KeyboardInterrupt()

        with patch.object(maintainAll, 'LOG_DIR', self.log_dir), \
             patch.object(maintainAll, 'Scheduler', InterruptingScheduler), \
             patch.object(maintainAll, 'default_jobs', return_value={}):
            rc = maintainAll.main(
                ['run', '--state-db', self.state_path]
            )

        self.assertEqual(rc, 0)
        self.assertFalse(os.path.exists(self.state_path + '.lock'))

    def test_once_executes_named_lane_under_lock(self):
        called = []

        def fake_job(work, ibkr, should_yield):
            called.append(work.session)
            return JobResult('tick_latest', 'done')

        with patch.object(maintainAll, 'eastern_now', return_value=NOW), \
             patch.object(maintainAll, 'LOG_DIR', self.log_dir), \
             patch.object(
                 maintainAll, 'default_jobs', return_value={'tick_latest': fake_job}
             ):
            rc = maintainAll.main(
                ['--once', 'tick_latest', '--state-db', self.state_path]
            )

        self.assertEqual(rc, 0)
        self.assertEqual(called, ['2026-10-21'])
        self.assertFalse(os.path.exists(self.state_path + '.lock'))
        store = StateStore(self.state_path)
        store.initialize()
        try:
            self.assertEqual(
                store.get('tick_latest').last_success_session, '2026-10-21'
            )
        finally:
            store.close()


if __name__ == '__main__':
    unittest.main()
