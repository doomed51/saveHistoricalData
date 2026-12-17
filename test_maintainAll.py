import contextlib
import datetime
import io
import json
import logging
import os
import signal
import sqlite3
import tempfile
import threading
import unittest
from unittest.mock import MagicMock, Mock, patch
from zoneinfo import ZoneInfo

import app_logging
import maintainAll
from maintenance_runners import LaneResult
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
        self.runners = {
            'tick_latest': Mock(return_value=LaneResult('tick_latest', 'done')),
            'stock_latest': Mock(return_value=LaneResult('stock_latest', 'done')),
        }
        null_handler = logging.NullHandler()
        maintain_logger = logging.getLogger('maintain_all')
        maintain_logger.addHandler(null_handler)
        self.addCleanup(maintain_logger.removeHandler, null_handler)

    def make_scheduler(self, **kwargs):
        kwargs.setdefault('clock', lambda: NOW)
        kwargs.setdefault('log_dir', self.log_dir)
        return maintainAll.Scheduler(self.store, self.runners, **kwargs)

    def _park_idle_lanes(self, now):
        for lane in ('stock_prehistory', 'futures_backfill', 'tick_backfill'):
            self.store.record_failure(
                lane, now, 'parked', now + datetime.timedelta(days=1)
            )

    def test_step_runs_tick_latest_and_records_success(self):
        scheduler = self.make_scheduler()
        work = scheduler.step(NOW)

        self.assertEqual(work.lane, 'tick_latest')
        self.assertEqual(work.session, '2026-10-21')
        state = self.store.get('tick_latest')
        self.assertEqual(state.last_success_session, '2026-10-21')
        self.assertEqual(state.last_attempt_session, '2026-10-21')
        self.assertEqual(state.attempt_count, 0)
        self.assertEqual(self.runners['tick_latest'].call_count, 1)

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
            reopened, self.runners, clock=lambda: NOW, log_dir=self.log_dir
        )

        work = scheduler.step(NOW)

        self.assertEqual(work.session, '2026-10-21')
        self.assertEqual(
            reopened.get('tick_latest').last_success_session, '2026-10-21'
        )
        self.assertEqual(self.runners['tick_latest'].call_count, 1)

    def test_system_exit_from_lane_is_contained_as_retry(self):
        self.runners['tick_latest'] = Mock(side_effect=SystemExit(1))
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
        self.runners['tick_latest'] = Mock(side_effect=ConnectionError('TWS down'))
        scheduler = self.make_scheduler()

        scheduler.step(NOW)

        state = self.store.get('tick_latest')
        self.assertIsNone(state.last_success_session)
        self.assertIn('TWS down', state.last_error)
        self.assertIsNotNone(state.next_attempt_at)

    def test_backoff_sequence_and_not_before_due(self):
        self.runners['tick_latest'] = Mock(
            return_value=LaneResult('tick_latest', 'retry', error='partial')
        )
        self.store.record_success('stock_latest', NOW, session='2026-10-21')
        self.store.record_success('futures_weekly', NOW, session='2026-10-16')
        self.store.record_success('term_structure', NOW, session='2026-10-16')
        self._park_idle_lanes(NOW)
        current = {'now': NOW}
        scheduler = maintainAll.Scheduler(
            self.store,
            self.runners,
            clock=lambda: current['now'],
            log_dir=self.log_dir,
        )
        t = NOW
        for index, minutes in enumerate((5, 10, 20, 40, 60)):
            current['now'] = t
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

        current['now'] = t
        scheduler.step(t)
        state = self.store.get('tick_latest')
        self.assertEqual(state.attempt_count, 6)
        self.assertEqual(
            datetime.datetime.fromisoformat(state.next_attempt_at),
            t + datetime.timedelta(minutes=60),
        )

    def test_failure_backoff_is_measured_from_completion(self):
        self.store.record_success('stock_latest', NOW, session='2026-10-21')
        clock = {'now': NOW}

        def slow_failure(work, ibkr, should_yield):
            clock['now'] = NOW + datetime.timedelta(minutes=7)
            return LaneResult('tick_latest', 'retry', error='partial')

        scheduler = maintainAll.Scheduler(
            self.store,
            {'tick_latest': slow_failure},
            clock=lambda: clock['now'],
            log_dir=self.log_dir,
        )

        scheduler.step(NOW)

        state = self.store.get('tick_latest')
        self.assertEqual(
            datetime.datetime.fromisoformat(state.next_attempt_at),
            NOW + datetime.timedelta(minutes=12),
        )

    def test_retry_failure_then_success_resets_retry_state(self):
        self.runners['tick_latest'] = Mock(
            return_value=LaneResult('tick_latest', 'retry', error='partial')
        )
        scheduler = self.make_scheduler()
        scheduler.step(NOW)
        state = self.store.get('tick_latest')
        self.assertEqual(state.last_error, 'partial')

        self.runners['tick_latest'] = Mock(
            return_value=LaneResult('tick_latest', 'done')
        )
        scheduler.step(NOW + datetime.timedelta(minutes=5))
        state = self.store.get('tick_latest')
        self.assertEqual(state.last_success_session, '2026-10-21')
        self.assertEqual(state.attempt_count, 0)
        self.assertIsNone(state.last_error)
        self.assertIsNone(state.next_attempt_at)

    def test_progress_result_does_not_advance_the_session(self):
        self.runners['tick_latest'] = Mock(
            return_value=LaneResult('tick_latest', 'progress')
        )
        scheduler = self.make_scheduler()

        scheduler.step(NOW)

        state = self.store.get('tick_latest')
        self.assertIsNone(state.last_success_session)
        self.assertEqual(state.attempt_count, 0)
        self.assertIsNone(state.next_attempt_at)

    def test_stop_flag_makes_should_yield_true(self):
        seen = []

        def fake_lane(work, ibkr, should_yield):
            seen.append(should_yield())
            return LaneResult('tick_latest', 'done')

        stop = threading.Event()
        stop.set()
        scheduler = maintainAll.Scheduler(
            self.store,
            {'tick_latest': fake_lane},
            clock=lambda: NOW,
            stop=stop,
            log_dir=self.log_dir,
        )

        scheduler.step(NOW)

        self.assertEqual(seen, [True])

    def test_per_lane_log_captures_stdout(self):
        def fake_lane(work, ibkr, should_yield):
            print('hello from tick latest')
            return LaneResult('tick_latest', 'done')

        scheduler = maintainAll.Scheduler(
            self.store,
            {'tick_latest': fake_lane},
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

        self.assertEqual(self.runners['tick_latest'].call_count, 1)
        self.assertEqual(
            self.runners['tick_latest'].call_args.args[0].lane, 'tick_latest'
        )

    def test_tick_then_stock_use_separate_connections(self):
        connections = MagicMock()
        shared = MagicMock()
        connections.get.return_value = shared
        scheduler = self.make_scheduler(connections=connections)

        tick_work = scheduler.step(NOW)

        self.assertEqual(tick_work.lane, 'tick_latest')
        self.assertIsNone(self.runners['tick_latest'].call_args.args[1])
        connections.get.assert_not_called()

        stock_work = scheduler.step(NOW)

        self.assertEqual(stock_work.lane, 'stock_latest')
        self.assertIs(self.runners['stock_latest'].call_args.args[1], shared)
        connections.get.assert_called_once()
        self.assertEqual(
            self.store.get('stock_latest').last_success_session, '2026-10-21'
        )
        self.assertEqual(
            self.store.get('tick_latest').last_success_session, '2026-10-21'
        )

    def test_tick_retry_backoff_skips_to_stock_then_tick_retries(self):
        self.runners['tick_latest'] = Mock(
            return_value=LaneResult('tick_latest', 'retry', error='partial')
        )
        connections = MagicMock()
        connections.get.return_value = MagicMock()
        scheduler = self.make_scheduler(connections=connections)

        self.assertEqual(scheduler.step(NOW).lane, 'tick_latest')
        self.assertEqual(scheduler.step(NOW).lane, 'stock_latest')
        self.assertEqual(self.runners['tick_latest'].call_count, 1)
        self.assertEqual(self.runners['stock_latest'].call_count, 1)

        self.assertEqual(
            scheduler.step(NOW + datetime.timedelta(minutes=5)).lane,
            'tick_latest',
        )
        self.assertEqual(self.runners['tick_latest'].call_count, 2)
        self.assertEqual(self.runners['stock_latest'].call_count, 1)

    def test_stock_retry_invalidates_shared_connection_and_blocks(self):
        self.store.record_success('tick_latest', NOW, session='2026-10-21')
        self.store.record_success('futures_weekly', NOW, session='2026-10-16')
        self.store.record_success('term_structure', NOW, session='2026-10-16')
        self._park_idle_lanes(NOW)
        self.runners['stock_latest'] = Mock(
            return_value=LaneResult(
                'stock_latest', 'retry', error='SPX daily bar missing'
            )
        )
        connections = MagicMock()
        connections.get.return_value = MagicMock()
        scheduler = self.make_scheduler(connections=connections)

        work = scheduler.step(NOW)

        self.assertEqual(work.lane, 'stock_latest')
        state = self.store.get('stock_latest')
        self.assertIsNone(state.last_success_session)
        self.assertEqual(state.attempt_count, 1)
        connections.invalidate.assert_called_once()
        self.assertIsNone(scheduler.step(NOW))

    def test_failed_shared_lane_invalidates_connection(self):
        self.store.record_success('tick_latest', NOW, session='2026-10-21')
        self.runners['stock_latest'] = Mock(side_effect=ConnectionError('lost'))
        connections = MagicMock()
        connections.get.return_value = MagicMock()
        scheduler = self.make_scheduler(connections=connections)

        work = scheduler.step(NOW)

        self.assertEqual(work.lane, 'stock_latest')
        state = self.store.get('stock_latest')
        self.assertIn('lost', state.last_error)
        self.assertIsNone(state.last_success_session)
        connections.invalidate.assert_called_once()

    def test_tick_failure_never_touches_shared_connection(self):
        self.runners['tick_latest'] = Mock(side_effect=ConnectionError('tick down'))
        connections = MagicMock()
        scheduler = self.make_scheduler(connections=connections)

        scheduler.step(NOW)

        connections.get.assert_not_called()
        connections.invalidate.assert_not_called()

    def test_futures_weekly_unit_budget_and_shared_connection(self):
        self.store.record_success(
            'tick_latest', NOW_FRIDAY, session='2026-10-23'
        )
        self.store.record_success(
            'stock_latest', NOW_FRIDAY, session='2026-10-23'
        )
        connections = MagicMock()
        shared = MagicMock()
        connections.get.return_value = shared
        clock = {'now': NOW_FRIDAY}
        seen = []

        def weekly_runner(work, ibkr, should_yield):
            seen.append(work.session)
            clock['now'] = NOW_FRIDAY + datetime.timedelta(minutes=16)
            seen.append(should_yield())
            return LaneResult('futures_weekly', 'progress')

        scheduler = maintainAll.Scheduler(
            self.store,
            {'futures_weekly': weekly_runner},
            connections=connections,
            clock=lambda: clock['now'],
            log_dir=self.log_dir,
        )

        work = scheduler.step(clock['now'])

        self.assertEqual(work.lane, 'futures_weekly')
        self.assertEqual(work.kind, 'weekly')
        self.assertEqual(work.session, '2026-10-23')
        self.assertEqual(seen, ['2026-10-23', True])
        connections.get.assert_called_once()
        self.assertIsNone(
            self.store.get('futures_weekly').last_success_session
        )

    def test_futures_weekly_yields_when_tick_latest_becomes_due(self):
        self.store.record_success(
            'tick_latest', NOW_FRIDAY, session='2026-10-23'
        )
        self.store.record_success(
            'stock_latest', NOW_FRIDAY, session='2026-10-23'
        )
        clock = {'now': NOW_FRIDAY}
        seen = []

        def weekly_runner(work, ibkr, should_yield):
            clock['now'] = datetime.datetime(
                2026, 10, 26, 17, 15, tzinfo=EASTERN
            )
            seen.append(should_yield())
            return LaneResult('futures_weekly', 'progress')

        connections = MagicMock()
        connections.get.return_value = MagicMock()
        scheduler = maintainAll.Scheduler(
            self.store,
            {'futures_weekly': weekly_runner},
            connections=connections,
            clock=lambda: clock['now'],
            log_dir=self.log_dir,
        )

        scheduler.step(clock['now'])

        self.assertEqual(seen, [True])

    def test_futures_weekly_retry_keeps_week_and_invalidates_connection(self):
        self.store.record_success(
            'tick_latest', NOW_FRIDAY, session='2026-10-23'
        )
        self.store.record_success(
            'stock_latest', NOW_FRIDAY, session='2026-10-23'
        )
        self.store.record_success(
            'futures_weekly',
            datetime.datetime(2026, 10, 16, 18, 0, tzinfo=EASTERN),
            session='2026-10-16',
        )
        self._park_idle_lanes(NOW_FRIDAY)
        weekly_runner = Mock(
            return_value=LaneResult(
                'futures_weekly', 'retry', error='not complete'
            )
        )
        connections = MagicMock()
        connections.get.return_value = MagicMock()
        clock = {'now': NOW_FRIDAY}
        scheduler = maintainAll.Scheduler(
            self.store,
            {'futures_weekly': weekly_runner},
            connections=connections,
            clock=lambda: clock['now'],
            log_dir=self.log_dir,
        )

        work = scheduler.step(clock['now'])

        self.assertEqual(work.lane, 'futures_weekly')
        self.assertEqual(work.session, '2026-10-23')
        state = self.store.get('futures_weekly')
        self.assertEqual(state.last_success_session, '2026-10-16')
        self.assertEqual(state.attempt_count, 1)
        self.assertEqual(
            datetime.datetime.fromisoformat(state.next_attempt_at),
            NOW_FRIDAY + datetime.timedelta(minutes=5),
        )
        connections.invalidate.assert_called_once()
        self.assertIsNone(scheduler.step(clock['now']))

    def test_term_structure_runs_after_futures_weekly_success(self):
        self.store.record_success(
            'tick_latest', NOW_FRIDAY, session='2026-10-23'
        )
        self.store.record_success(
            'stock_latest', NOW_FRIDAY, session='2026-10-23'
        )
        self.store.record_success(
            'futures_weekly', NOW_FRIDAY, session='2026-10-23'
        )
        self._park_idle_lanes(NOW_FRIDAY)
        term_runner = Mock(
            return_value=LaneResult('term_structure', 'done')
        )
        scheduler = maintainAll.Scheduler(
            self.store,
            {'term_structure': term_runner},
            clock=lambda: NOW_FRIDAY,
            log_dir=self.log_dir,
        )

        work = scheduler.step(NOW_FRIDAY)

        self.assertEqual(work.lane, 'term_structure')
        self.assertEqual(work.kind, 'derived')
        self.assertEqual(work.session, '2026-10-23')
        self.assertEqual(
            self.store.get('term_structure').last_success_session,
            '2026-10-23',
        )
        term_runner.assert_called_once()
        self.assertIsNone(scheduler.step(NOW_FRIDAY))

    def test_timed_stock_unit_has_no_unit_deadline(self):
        self.store.record_success('tick_latest', NOW, session='2026-10-21')
        clock = {'now': NOW}
        seen = []

        def stock_runner(work, ibkr, should_yield):
            clock['now'] = NOW + datetime.timedelta(hours=1)
            seen.append(should_yield())
            return LaneResult('stock_latest', 'done')

        connections = MagicMock()
        connections.get.return_value = MagicMock()
        scheduler = maintainAll.Scheduler(
            self.store,
            {'stock_latest': stock_runner},
            connections=connections,
            clock=lambda: clock['now'],
            log_dir=self.log_dir,
        )

        work = scheduler.step(clock['now'])

        self.assertEqual(work.kind, 'timed')
        self.assertEqual(seen, [False])

    def _complete_timed_lanes(self, now, tick_session, stock_session,
                              week_session):
        self.store.record_success(
            'tick_latest', now, session=tick_session
        )
        self.store.record_success(
            'stock_latest', now, session=stock_session
        )
        self.store.record_success(
            'futures_weekly', now, session=week_session
        )
        self.store.record_success(
            'term_structure', now, session=week_session
        )

    def test_idle_stock_prehistory_runs_bounded_with_shared_connection(self):
        off_hours = datetime.datetime(2026, 10, 21, 12, 0, tzinfo=EASTERN)
        self._complete_timed_lanes(
            off_hours, '2026-10-20', '2026-10-20', '2026-10-16'
        )
        connections = MagicMock()
        shared = MagicMock()
        connections.get.return_value = shared
        clock = {'now': off_hours}
        seen = {}

        def prehistory_runner(work, ibkr, should_yield):
            seen['kind'] = work.kind
            seen['session'] = work.session
            seen['shared'] = ibkr is shared
            clock['now'] = off_hours + datetime.timedelta(minutes=16)
            seen['yield'] = should_yield()
            return LaneResult('stock_prehistory', 'progress')

        scheduler = maintainAll.Scheduler(
            self.store,
            {'stock_prehistory': prehistory_runner},
            connections=connections,
            clock=lambda: clock['now'],
            log_dir=self.log_dir,
        )

        work = scheduler.step(off_hours)

        self.assertEqual(work.lane, 'stock_prehistory')
        self.assertEqual(work.kind, 'idle')
        self.assertIsNone(work.session)
        self.assertEqual(seen['kind'], 'idle')
        self.assertIsNone(seen['session'])
        self.assertTrue(seen['shared'])
        self.assertTrue(seen['yield'])
        connections.get.assert_called_once()
        self.assertIsNone(
            self.store.get('stock_prehistory').last_success_session
        )
        self.assertEqual(
            self.store.get('tick_latest').last_success_session, '2026-10-20'
        )
        self.assertEqual(
            self.store.get('stock_latest').last_success_session, '2026-10-20'
        )

    def test_idle_yields_when_timed_lane_becomes_due(self):
        before = datetime.datetime(2026, 10, 21, 17, 14, tzinfo=EASTERN)
        self._complete_timed_lanes(
            before, '2026-10-20', '2026-10-20', '2026-10-16'
        )
        clock = {'now': before}
        seen = []

        def prehistory_runner(work, ibkr, should_yield):
            clock['now'] = datetime.datetime(
                2026, 10, 21, 17, 15, tzinfo=EASTERN
            )
            seen.append(should_yield())
            return LaneResult('stock_prehistory', 'progress')

        connections = MagicMock()
        connections.get.return_value = MagicMock()
        scheduler = maintainAll.Scheduler(
            self.store,
            {'stock_prehistory': prehistory_runner},
            connections=connections,
            clock=lambda: clock['now'],
            log_dir=self.log_dir,
        )

        scheduler.step(before)

        self.assertEqual(seen, [True])

    def test_idle_rotation_runs_all_backfill_lanes_and_wraps(self):
        off_hours = datetime.datetime(2026, 10, 21, 12, 0, tzinfo=EASTERN)
        self._complete_timed_lanes(
            off_hours, '2026-10-20', '2026-10-20', '2026-10-16'
        )
        connections = MagicMock()
        shared = MagicMock()
        connections.get.return_value = shared
        calls = []

        def runner_for(lane):
            def run(work, ibkr, should_yield):
                calls.append((lane, ibkr is shared))
                return LaneResult(lane, 'progress')
            return run

        scheduler = maintainAll.Scheduler(
            self.store,
            {
                'stock_prehistory': runner_for('stock_prehistory'),
                'futures_backfill': runner_for('futures_backfill'),
                'tick_backfill': runner_for('tick_backfill'),
            },
            connections=connections,
            clock=lambda: off_hours,
            log_dir=self.log_dir,
        )

        works = [scheduler.step(off_hours) for _ in range(4)]

        self.assertEqual(
            [work.lane for work in works],
            [
                'stock_prehistory',
                'futures_backfill',
                'tick_backfill',
                'stock_prehistory',
            ],
        )
        self.assertEqual(
            calls,
            [
                ('stock_prehistory', True),
                ('futures_backfill', True),
                ('tick_backfill', False),
                ('stock_prehistory', True),
            ],
        )
        self.assertEqual(connections.get.call_count, 3)
        self.assertEqual(
            self.store.get('tick_latest').last_success_session, '2026-10-20'
        )
        self.assertIsNone(
            self.store.get('futures_backfill').last_success_session
        )
        self.assertIsNone(
            self.store.get('tick_backfill').last_success_session
        )

    def test_idle_done_defers_lane_without_advancing_timed_lanes(self):
        off_hours = datetime.datetime(2026, 10, 21, 12, 0, tzinfo=EASTERN)
        self._complete_timed_lanes(
            off_hours, '2026-10-20', '2026-10-20', '2026-10-16'
        )
        for lane in ('futures_backfill', 'tick_backfill'):
            self.store.record_failure(
                lane, off_hours, 'parked',
                off_hours + datetime.timedelta(days=1),
            )
        runner = Mock(
            return_value=LaneResult('stock_prehistory', 'done')
        )
        connections = MagicMock()
        connections.get.return_value = MagicMock()
        scheduler = maintainAll.Scheduler(
            self.store,
            {'stock_prehistory': runner},
            connections=connections,
            clock=lambda: off_hours,
            log_dir=self.log_dir,
        )

        work = scheduler.step(off_hours)

        self.assertEqual(work.lane, 'stock_prehistory')
        state = self.store.get('stock_prehistory')
        self.assertIsNone(state.last_success_session)
        self.assertEqual(
            datetime.datetime.fromisoformat(state.next_attempt_at),
            off_hours + datetime.timedelta(
                minutes=maintainAll.IDLE_COMPLETE_RECHECK_MINUTES
            ),
        )
        self.assertIsNone(scheduler.step(off_hours))
        self.assertEqual(runner.call_count, 1)
        self.assertEqual(
            self.store.get('tick_latest').last_success_session, '2026-10-20'
        )

        scheduler.step(
            off_hours + datetime.timedelta(
                minutes=maintainAll.IDLE_COMPLETE_RECHECK_MINUTES
            )
        )
        self.assertEqual(runner.call_count, 2)

    def test_idle_failure_retries_with_backoff(self):
        off_hours = datetime.datetime(2026, 10, 21, 12, 0, tzinfo=EASTERN)
        self._complete_timed_lanes(
            off_hours, '2026-10-20', '2026-10-20', '2026-10-16'
        )
        for lane in ('futures_backfill', 'tick_backfill'):
            self.store.record_failure(
                lane, off_hours, 'parked',
                off_hours + datetime.timedelta(days=1),
            )
        runner = Mock(side_effect=ConnectionError('idle failed'))
        connections = MagicMock()
        connections.get.return_value = MagicMock()
        scheduler = maintainAll.Scheduler(
            self.store,
            {'stock_prehistory': runner},
            connections=connections,
            clock=lambda: off_hours,
            log_dir=self.log_dir,
        )

        work = scheduler.step(off_hours)

        self.assertEqual(work.lane, 'stock_prehistory')
        state = self.store.get('stock_prehistory')
        self.assertEqual(state.attempt_count, 1)
        self.assertEqual(
            datetime.datetime.fromisoformat(state.next_attempt_at),
            off_hours + datetime.timedelta(minutes=5),
        )
        self.assertIn('idle failed', state.last_error)
        connections.invalidate.assert_called_once()
        self.assertIsNone(scheduler.step(off_hours))
        scheduler.step(off_hours + datetime.timedelta(minutes=5))
        self.assertEqual(runner.call_count, 2)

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


class TestConnectionManager(unittest.TestCase):
    def test_get_reuses_and_refreshes_after_thirty_minutes(self):
        first = MagicMock()
        second = MagicMock()
        with patch.object(
            maintainAll.interface_ibkr,
            'connect_or_raise',
            side_effect=[first, second],
        ) as connect, patch.object(
            maintainAll.time,
            'monotonic',
            side_effect=[100.0, 1100.0, 2800.0, 2800.0],
        ):
            manager = maintainAll.ConnectionManager(client_id=10)
            self.assertIs(manager.get(), first)
            self.assertIs(manager.get(), first)
            self.assertIs(manager.get(), second)

        first.disconnect.assert_called_once()
        connect.assert_called_with(clientId=10)

    def test_invalidate_disconnects_and_next_get_reconnects(self):
        first = MagicMock()
        second = MagicMock()
        with patch.object(
            maintainAll.interface_ibkr,
            'connect_or_raise',
            side_effect=[first, second],
        ):
            manager = maintainAll.ConnectionManager()
            self.assertIs(manager.get(), first)
            manager.invalidate()
            first.disconnect.assert_called_once()
            self.assertIs(manager.get(), second)
            manager.close()
            second.disconnect.assert_called_once()


class TestCli(unittest.TestCase):
    def setUp(self):
        self._dir = tempfile.TemporaryDirectory()
        self.addCleanup(self._dir.cleanup)
        self.state_path = os.path.join(self._dir.name, 'state.db')
        self.log_dir = os.path.join(self._dir.name, 'logs')

    def _run_main(self, argv):
        stderr = io.StringIO()
        with contextlib.redirect_stderr(stderr):
            rc = maintainAll.main(argv)
        return rc, stderr.getvalue()

    def _records(self):
        path = os.path.join(self.log_dir, 'maintain_all.log')
        with open(path, encoding='utf-8') as handle:
            return [
                json.loads(line) for line in handle if line.strip()
            ]

    def _events(self, records, event):
        return [
            record for record in records if record['event'] == event
        ]

    def _stderr_records(self, stderr):
        return [
            json.loads(line)
            for line in stderr.splitlines()
            if line.strip()
        ]

    def test_status_is_read_only_and_does_not_connect_or_lock(self):
        missing = os.path.join(self._dir.name, 'missing.db')
        output = io.StringIO()
        with patch.object(maintainAll, 'LOG_DIR', self.log_dir), \
             patch.object(
                 maintainAll.app_logging,
                 'configure',
                 side_effect=AssertionError,
             ), patch.object(
                 maintainAll, 'process_lock', side_effect=AssertionError
             ), patch.object(
                 maintainAll, 'default_runners', side_effect=AssertionError
             ), patch.object(
                 maintainAll, 'Scheduler', side_effect=AssertionError
             ), contextlib.redirect_stdout(output):
            rc = maintainAll.main(['--status', '--state-db', missing])

        self.assertEqual(rc, 0)
        self.assertIn('tick_latest', output.getvalue())
        self.assertIn('last_success_session=', output.getvalue())
        self.assertFalse(output.getvalue().lstrip().startswith('{'))
        self.assertFalse(os.path.exists(missing))
        self.assertFalse(os.path.exists(missing + '.lock'))
        self.assertFalse(os.path.exists(self.log_dir))

    def test_status_prints_stored_state(self):
        store = StateStore(self.state_path)
        store.initialize()
        store.record_success('tick_latest', NOW, session='2026-10-21')
        store.close()
        output = io.StringIO()
        with patch.object(maintainAll, 'LOG_DIR', self.log_dir), \
             patch.object(
                 maintainAll.app_logging,
                 'configure',
                 side_effect=AssertionError,
             ), contextlib.redirect_stdout(output):
            rc = maintainAll.main(
                ['--status', '--state-db', self.state_path]
            )
        self.assertEqual(rc, 0)
        self.assertIn('2026-10-21', output.getvalue())
        self.assertFalse(os.path.exists(self.state_path + '.lock'))
        self.assertFalse(os.path.exists(self.log_dir))

    def test_once_emits_lifecycle_records_to_file_and_stderr(self):
        clock = {'monotonic': 100.0}

        def fake_lane(work, ibkr, should_yield):
            clock['monotonic'] += 0.25
            return LaneResult('tick_latest', 'done')

        with patch.object(maintainAll, 'eastern_now', return_value=NOW), \
             patch.object(maintainAll, 'LOG_DIR', self.log_dir), \
             patch.object(
                 maintainAll,
                 'default_runners',
                 return_value={'tick_latest': fake_lane},
             ), patch.object(
                 maintainAll.time,
                 'monotonic',
                 side_effect=lambda: clock['monotonic'],
             ):
            rc, stderr = self._run_main(
                ['--once', 'tick_latest', '--state-db', self.state_path]
            )

        self.assertEqual(rc, 0)
        records = self._records()
        started = self._events(records, 'scheduler.started')
        self.assertEqual(len(started), 1)
        self.assertEqual(started[0]['level'], 'INFO')
        self.assertEqual(started[0]['command'], 'once')
        self.assertEqual(started[0]['lane'], 'tick_latest')
        self.assertEqual(started[0]['state_db'], self.state_path)
        self.assertEqual(started[0]['pid'], os.getpid())

        stopped = self._events(records, 'scheduler.stopped')
        self.assertEqual(len(stopped), 1)
        self.assertEqual(stopped[0]['level'], 'INFO')
        self.assertEqual(stopped[0]['command'], 'once')
        self.assertEqual(stopped[0]['stop_reason'], 'completed')
        self.assertAlmostEqual(stopped[0]['uptime_ms'], 250.0, places=3)

        stderr_records = self._stderr_records(stderr)
        self.assertEqual(
            [record['event'] for record in stderr_records],
            [record['event'] for record in records],
        )

    def test_once_emits_attempt_and_success_with_duration(self):
        clock = {'monotonic': 100.0}

        def fake_lane(work, ibkr, should_yield):
            clock['monotonic'] += 0.25
            return LaneResult('tick_latest', 'done')

        with patch.object(maintainAll, 'eastern_now', return_value=NOW), \
             patch.object(maintainAll, 'LOG_DIR', self.log_dir), \
             patch.object(
                 maintainAll,
                 'default_runners',
                 return_value={'tick_latest': fake_lane},
             ), patch.object(
                 maintainAll.time,
                 'monotonic',
                 side_effect=lambda: clock['monotonic'],
             ):
            rc, _ = self._run_main(
                ['--once', 'tick_latest', '--state-db', self.state_path]
            )

        self.assertEqual(rc, 0)
        records = self._records()
        self.assertEqual(
            [record['event'] for record in records],
            [
                'scheduler.started',
                'scheduler.attempt',
                'scheduler.success',
                'scheduler.stopped',
            ],
        )
        attempt = records[1]
        self.assertEqual(attempt['level'], 'INFO')
        self.assertEqual(attempt['lane'], 'tick_latest')
        self.assertEqual(attempt['session'], '2026-10-21')
        success = records[2]
        self.assertEqual(success['level'], 'INFO')
        self.assertEqual(success['lane'], 'tick_latest')
        self.assertEqual(success['session'], '2026-10-21')
        self.assertAlmostEqual(success['duration_ms'], 250.0, places=3)
        self.assertNotIn('traceback', success)

    def test_once_progress_emits_progress_with_duration(self):
        clock = {'monotonic': 100.0}

        def fake_lane(work, ibkr, should_yield):
            clock['monotonic'] += 0.125
            return LaneResult('tick_latest', 'progress')

        with patch.object(maintainAll, 'eastern_now', return_value=NOW), \
             patch.object(maintainAll, 'LOG_DIR', self.log_dir), \
             patch.object(
                 maintainAll,
                 'default_runners',
                 return_value={'tick_latest': fake_lane},
             ), patch.object(
                 maintainAll.time,
                 'monotonic',
                 side_effect=lambda: clock['monotonic'],
             ):
            rc, _ = self._run_main(
                ['--once', 'tick_latest', '--state-db', self.state_path]
            )

        self.assertEqual(rc, 0)
        records = self._records()
        self.assertEqual(
            [record['event'] for record in records],
            [
                'scheduler.started',
                'scheduler.attempt',
                'scheduler.progress',
                'scheduler.stopped',
            ],
        )
        progress = records[2]
        self.assertEqual(progress['level'], 'INFO')
        self.assertEqual(progress['lane'], 'tick_latest')
        self.assertAlmostEqual(progress['duration_ms'], 125.0, places=3)
        self.assertNotIn('session', progress)
        self.assertNotIn('traceback', progress)

    def test_once_retry_status_emits_warn_retry_with_fields(self):
        clock = {'monotonic': 100.0}

        def fake_lane(work, ibkr, should_yield):
            clock['monotonic'] += 0.5
            return LaneResult(
                'tick_latest', 'retry', error='partial tick data'
            )

        with patch.object(maintainAll, 'eastern_now', return_value=NOW), \
             patch.object(maintainAll, 'LOG_DIR', self.log_dir), \
             patch.object(
                 maintainAll,
                 'default_runners',
                 return_value={'tick_latest': fake_lane},
             ), patch.object(
                 maintainAll.time,
                 'monotonic',
                 side_effect=lambda: clock['monotonic'],
             ):
            rc, _ = self._run_main(
                ['--once', 'tick_latest', '--state-db', self.state_path]
            )

        self.assertEqual(rc, 0)
        records = self._records()
        self.assertEqual(
            [record['event'] for record in records],
            [
                'scheduler.started',
                'scheduler.attempt',
                'scheduler.retry',
                'scheduler.stopped',
            ],
        )
        retry = records[2]
        self.assertEqual(retry['level'], 'WARN')
        self.assertEqual(retry['lane'], 'tick_latest')
        self.assertEqual(retry['session'], '2026-10-21')
        self.assertEqual(
            retry['next_attempt_at'],
            (NOW + datetime.timedelta(minutes=5)).isoformat(),
        )
        self.assertEqual(retry['error_type'], 'LaneResult')
        self.assertEqual(retry['error'], 'partial tick data')
        self.assertAlmostEqual(retry['duration_ms'], 500.0, places=3)
        self.assertNotIn('traceback', retry)

    def test_once_exception_emits_warn_retry_with_exception_type(self):
        clock = {'monotonic': 100.0}

        def fake_lane(work, ibkr, should_yield):
            clock['monotonic'] += 0.2
            raise ConnectionError('TWS down')

        with patch.object(maintainAll, 'eastern_now', return_value=NOW), \
             patch.object(maintainAll, 'LOG_DIR', self.log_dir), \
             patch.object(
                 maintainAll,
                 'default_runners',
                 return_value={'tick_latest': fake_lane},
             ), patch.object(
                 maintainAll.time,
                 'monotonic',
                 side_effect=lambda: clock['monotonic'],
             ):
            rc, _ = self._run_main(
                ['--once', 'tick_latest', '--state-db', self.state_path]
            )

        self.assertEqual(rc, 0)
        records = self._records()
        retry = self._events(records, 'scheduler.retry')
        self.assertEqual(len(retry), 1)
        retry = retry[0]
        self.assertEqual(retry['level'], 'WARN')
        self.assertEqual(retry['lane'], 'tick_latest')
        self.assertEqual(retry['session'], '2026-10-21')
        self.assertEqual(
            retry['next_attempt_at'],
            (NOW + datetime.timedelta(minutes=5)).isoformat(),
        )
        self.assertEqual(retry['error_type'], 'ConnectionError')
        self.assertEqual(retry['error'], 'TWS down')
        self.assertAlmostEqual(retry['duration_ms'], 200.0, places=3)
        self.assertNotIn('traceback', retry)

    def test_once_unknown_status_emits_warn_retry_with_result_error_type(
        self,
    ):
        def fake_lane(work, ibkr, should_yield):
            return LaneResult('tick_latest', 'mystery')

        with patch.object(maintainAll, 'eastern_now', return_value=NOW), \
             patch.object(maintainAll, 'LOG_DIR', self.log_dir), \
             patch.object(
                 maintainAll,
                 'default_runners',
                 return_value={'tick_latest': fake_lane},
             ):
            rc, _ = self._run_main(
                ['--once', 'tick_latest', '--state-db', self.state_path]
            )

        self.assertEqual(rc, 0)
        retry = self._events(self._records(), 'scheduler.retry')
        self.assertEqual(len(retry), 1)
        self.assertEqual(retry[0]['level'], 'WARN')
        self.assertEqual(retry[0]['error_type'], 'LaneResult')
        self.assertEqual(
            retry[0]['error'], 'unknown lane status: mystery'
        )
        self.assertGreaterEqual(retry[0]['duration_ms'], 0)
        self.assertNotIn('traceback', retry[0])

    def test_once_configures_both_component_loggers_to_scheduler_log(
        self,
    ):
        def fake_lane(work, ibkr, should_yield):
            app_logging.info(
                'spx_ticks',
                'tick.run_completed',
                'tick run completed',
                command='daily',
                processed=3,
            )
            return LaneResult('tick_latest', 'done')

        with patch.object(maintainAll, 'eastern_now', return_value=NOW), \
             patch.object(maintainAll, 'LOG_DIR', self.log_dir), \
             patch.object(
                 maintainAll,
                 'default_runners',
                 return_value={'tick_latest': fake_lane},
             ):
            rc, _ = self._run_main(
                ['--once', 'tick_latest', '--state-db', self.state_path]
            )

        self.assertEqual(rc, 0)
        tick = self._events(self._records(), 'tick.run_completed')
        self.assertEqual(len(tick), 1)
        self.assertEqual(tick[0]['level'], 'INFO')
        self.assertEqual(tick[0]['command'], 'daily')
        self.assertEqual(tick[0]['processed'], 3)

    def test_once_logs_disconnect_failed_warn_when_disconnect_raises(
        self,
    ):
        shared = MagicMock()
        shared.disconnect.side_effect = OSError('socket closed')

        def fake_lane(work, ibkr, should_yield):
            return LaneResult('stock_latest', 'done')

        with patch.object(maintainAll, 'eastern_now', return_value=NOW), \
             patch.object(maintainAll, 'LOG_DIR', self.log_dir), \
             patch.object(
                 maintainAll,
                 'default_runners',
                 return_value={'stock_latest': fake_lane},
             ), patch.object(
                 maintainAll.interface_ibkr,
                 'connect_or_raise',
                 return_value=shared,
             ):
            rc, _ = self._run_main(
                ['--once', 'stock_latest', '--state-db', self.state_path]
            )

        self.assertEqual(rc, 0)
        failures = self._events(
            self._records(), 'scheduler.disconnect_failed'
        )
        self.assertEqual(len(failures), 1)
        self.assertEqual(failures[0]['level'], 'WARN')
        self.assertEqual(failures[0]['error_type'], 'OSError')
        self.assertEqual(failures[0]['error'], 'socket closed')
        self.assertNotIn('traceback', failures[0])

    def test_once_captures_printed_lane_output_in_dated_lane_file(self):
        def fake_lane(work, ibkr, should_yield):
            print('hello from tick latest')
            return LaneResult('tick_latest', 'done')

        with patch.object(maintainAll, 'eastern_now', return_value=NOW), \
             patch.object(maintainAll, 'LOG_DIR', self.log_dir), \
             patch.object(
                 maintainAll,
                 'default_runners',
                 return_value={'tick_latest': fake_lane},
             ):
            rc, _ = self._run_main(
                ['--once', 'tick_latest', '--state-db', self.state_path]
            )

        self.assertEqual(rc, 0)
        lane_log = os.path.join(
            self.log_dir, 'tick_latest_20261021.log'
        )
        self.assertTrue(os.path.exists(lane_log))
        with open(lane_log, encoding='utf-8') as handle:
            self.assertIn('hello from tick latest', handle.read())
        self.assertTrue(
            os.path.exists(os.path.join(self.log_dir, 'maintain_all.log'))
        )

    def test_once_returns_zero_and_logs_keyboard_interrupt(self):
        def fake_lane(work, ibkr, should_yield):
            raise KeyboardInterrupt()

        with patch.object(maintainAll, 'eastern_now', return_value=NOW), \
             patch.object(maintainAll, 'LOG_DIR', self.log_dir), \
             patch.object(
                 maintainAll,
                 'default_runners',
                 return_value={'tick_latest': fake_lane},
             ):
            rc, _ = self._run_main(
                ['--once', 'tick_latest', '--state-db', self.state_path]
            )

        self.assertEqual(rc, 0)
        self.assertFalse(os.path.exists(self.state_path + '.lock'))
        records = self._records()
        self.assertEqual(
            [record['event'] for record in records],
            [
                'scheduler.started',
                'scheduler.attempt',
                'scheduler.stopped',
            ],
        )
        stopped = records[-1]
        self.assertEqual(stopped['command'], 'once')
        self.assertEqual(stopped['stop_reason'], 'keyboard_interrupt')

    def test_run_installs_signal_handler_and_logs_signal_stop(self):
        captured = {}
        original_handler = signal.getsignal(signal.SIGINT)

        class FakeScheduler:
            def __init__(
                self, store, runners, connections=None, clock=None,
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
             patch.object(maintainAll, 'default_runners', return_value={}):
            rc, stderr = self._run_main(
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
        records = self._records()
        started = self._events(records, 'scheduler.started')
        self.assertEqual(len(started), 1)
        self.assertEqual(started[0]['command'], 'run')
        self.assertNotIn('lane', started[0])
        self.assertEqual(started[0]['state_db'], self.state_path)
        self.assertEqual(started[0]['pid'], os.getpid())
        stopped = self._events(records, 'scheduler.stopped')
        self.assertEqual(len(stopped), 1)
        self.assertEqual(stopped[0]['command'], 'run')
        self.assertEqual(stopped[0]['stop_reason'], 'signal')
        self.assertGreaterEqual(stopped[0]['uptime_ms'], 0)

    def test_run_returns_one_when_a_second_instance_holds_the_lock(self):
        with patch.object(maintainAll, 'LOG_DIR', self.log_dir), \
             patch.object(maintainAll, 'default_runners', return_value={}):
            with process_lock(self.state_path + '.lock'):
                rc, stderr = self._run_main(
                    ['run', '--state-db', self.state_path]
                )
        self.assertEqual(rc, 1)
        records = self._records()
        failed = self._events(records, 'scheduler.startup_failed')
        self.assertEqual(len(failed), 1)
        self.assertEqual(failed[0]['level'], 'ERROR')
        self.assertEqual(failed[0]['command'], 'run')
        self.assertEqual(failed[0]['error_type'], 'RuntimeError')
        self.assertIn('lock', failed[0]['error'])
        self.assertIn('Traceback', failed[0]['traceback'])
        self.assertEqual(self._events(records, 'scheduler.started'), [])
        stderr_records = self._stderr_records(stderr)
        self.assertEqual(
            [record['event'] for record in stderr_records],
            ['scheduler.startup_failed'],
        )

    def test_once_logs_startup_failed_for_state_db_error(self):
        with patch.object(maintainAll, 'LOG_DIR', self.log_dir), \
             patch.object(
                 maintainAll.StateStore,
                 'initialize',
                 side_effect=sqlite3.OperationalError('state db unavailable'),
             ), patch.object(
                 maintainAll,
                 'default_runners',
                 side_effect=AssertionError,
             ):
            rc, stderr = self._run_main(
                ['--once', 'tick_latest', '--state-db', self.state_path]
            )

        self.assertEqual(rc, 1)
        self.assertFalse(os.path.exists(self.state_path + '.lock'))
        records = self._records()
        self.assertEqual(len(records), 1)
        failed = records[0]
        self.assertEqual(failed['event'], 'scheduler.startup_failed')
        self.assertEqual(failed['level'], 'ERROR')
        self.assertEqual(failed['command'], 'once')
        self.assertEqual(failed['error_type'], 'OperationalError')
        self.assertEqual(failed['error'], 'state db unavailable')
        self.assertIn('Traceback', failed['traceback'])
        self.assertIn('OperationalError', failed['traceback'])
        stderr_records = self._stderr_records(stderr)
        self.assertEqual(
            [record['event'] for record in stderr_records],
            ['scheduler.startup_failed'],
        )

    def test_once_logs_run_failed_when_failure_happens_after_start(self):
        class FailingScheduler:
            def __init__(self, *args, **kwargs):
                pass

            def run_once(self, lane):
                raise RuntimeError('mid-run boom')

        with patch.object(maintainAll, 'eastern_now', return_value=NOW), \
             patch.object(maintainAll, 'LOG_DIR', self.log_dir), \
             patch.object(maintainAll, 'Scheduler', FailingScheduler), \
             patch.object(maintainAll, 'default_runners', return_value={}):
            rc, stderr = self._run_main(
                ['--once', 'tick_latest', '--state-db', self.state_path]
            )

        self.assertEqual(rc, 1)
        self.assertFalse(os.path.exists(self.state_path + '.lock'))
        records = self._records()
        self.assertEqual(
            [record['event'] for record in records],
            ['scheduler.started', 'scheduler.run_failed'],
        )
        failed = records[1]
        self.assertEqual(failed['level'], 'ERROR')
        self.assertEqual(failed['command'], 'once')
        self.assertEqual(failed['error_type'], 'RuntimeError')
        self.assertEqual(failed['error'], 'mid-run boom')
        self.assertIn('Traceback', failed['traceback'])
        self.assertIn('RuntimeError: mid-run boom', failed['traceback'])
        self.assertEqual(
            self._events(records, 'scheduler.startup_failed'), []
        )
        self.assertEqual(self._events(records, 'scheduler.stopped'), [])
        stderr_records = self._stderr_records(stderr)
        self.assertEqual(
            [record['event'] for record in stderr_records],
            ['scheduler.started', 'scheduler.run_failed'],
        )

    def test_run_logs_run_failed_for_database_error_after_start(self):
        class FailingScheduler:
            def __init__(self, *args, **kwargs):
                pass

            def run_forever(self):
                raise sqlite3.OperationalError('state db unreadable')

        with patch.object(maintainAll, 'LOG_DIR', self.log_dir), \
             patch.object(maintainAll, 'Scheduler', FailingScheduler), \
             patch.object(maintainAll, 'default_runners', return_value={}):
            rc, stderr = self._run_main(
                ['run', '--state-db', self.state_path]
            )

        self.assertEqual(rc, 1)
        self.assertFalse(os.path.exists(self.state_path + '.lock'))
        records = self._records()
        self.assertEqual(
            [record['event'] for record in records],
            ['scheduler.started', 'scheduler.run_failed'],
        )
        failed = records[1]
        self.assertEqual(failed['level'], 'ERROR')
        self.assertEqual(failed['command'], 'run')
        self.assertEqual(failed['error_type'], 'OperationalError')
        self.assertEqual(failed['error'], 'state db unreadable')
        self.assertIn(
            'OperationalError: state db unreadable', failed['traceback']
        )
        self.assertEqual(
            self._events(records, 'scheduler.startup_failed'), []
        )

    def test_run_returns_zero_and_logs_keyboard_interrupt(self):
        class InterruptingScheduler:
            def __init__(self, *args, **kwargs):
                pass

            def run_forever(self):
                raise KeyboardInterrupt()

        with patch.object(maintainAll, 'LOG_DIR', self.log_dir), \
             patch.object(maintainAll, 'Scheduler', InterruptingScheduler), \
             patch.object(maintainAll, 'default_runners', return_value={}):
            rc, stderr = self._run_main(
                ['run', '--state-db', self.state_path]
            )

        self.assertEqual(rc, 0)
        self.assertFalse(os.path.exists(self.state_path + '.lock'))
        records = self._records()
        self.assertEqual(
            [record['event'] for record in records],
            ['scheduler.started', 'scheduler.stopped'],
        )
        stopped = records[1]
        self.assertEqual(stopped['level'], 'INFO')
        self.assertEqual(stopped['command'], 'run')
        self.assertEqual(stopped['stop_reason'], 'keyboard_interrupt')
        self.assertGreaterEqual(stopped['uptime_ms'], 0)

    def test_repeated_invocations_do_not_duplicate_records_or_leak_handlers(
        self,
    ):
        clock = {'monotonic': 100.0}

        def fake_lane(work, ibkr, should_yield):
            clock['monotonic'] += 0.1
            return LaneResult('tick_latest', 'done')

        logger = logging.getLogger('maintain_all')
        ticks_logger = logging.getLogger('spx_ticks')
        before = list(logger.handlers)
        ticks_before = list(ticks_logger.handlers)
        with patch.object(maintainAll, 'eastern_now', return_value=NOW), \
             patch.object(maintainAll, 'LOG_DIR', self.log_dir), \
             patch.object(
                 maintainAll,
                 'default_runners',
                 return_value={'tick_latest': fake_lane},
             ), patch.object(
                 maintainAll.time,
                 'monotonic',
                 side_effect=lambda: clock['monotonic'],
             ):
            rc, _ = self._run_main(
                ['--once', 'tick_latest', '--state-db', self.state_path]
            )
            self.assertEqual(rc, 0)
            self.assertEqual(list(logger.handlers), before)
            self.assertEqual(list(ticks_logger.handlers), ticks_before)
            rc, _ = self._run_main(
                ['--once', 'tick_latest', '--state-db', self.state_path]
            )
            self.assertEqual(rc, 0)
            self.assertEqual(list(logger.handlers), before)
            self.assertEqual(list(ticks_logger.handlers), ticks_before)

        records = self._records()
        self.assertEqual(len(self._events(records, 'scheduler.started')), 2)
        self.assertEqual(len(self._events(records, 'scheduler.attempt')), 2)
        self.assertEqual(len(self._events(records, 'scheduler.success')), 2)
        self.assertEqual(len(self._events(records, 'scheduler.stopped')), 2)
        self.assertEqual(len(records), 8)
        self.assertEqual([record['event'] for record in records], [
            'scheduler.started',
            'scheduler.attempt',
            'scheduler.success',
            'scheduler.stopped',
            'scheduler.started',
            'scheduler.attempt',
            'scheduler.success',
            'scheduler.stopped',
        ])

    def test_once_preserves_unrelated_handlers_added_during_run(self):
        unrelated = logging.NullHandler()

        def fake_lane(work, ibkr, should_yield):
            logging.getLogger('maintain_all').addHandler(unrelated)
            return LaneResult('tick_latest', 'done')

        logger = logging.getLogger('maintain_all')
        self.addCleanup(logger.removeHandler, unrelated)
        with patch.object(maintainAll, 'eastern_now', return_value=NOW), \
             patch.object(maintainAll, 'LOG_DIR', self.log_dir), \
             patch.object(
                 maintainAll,
                 'default_runners',
                 return_value={'tick_latest': fake_lane},
             ):
            rc, _ = self._run_main(
                ['--once', 'tick_latest', '--state-db', self.state_path]
            )

        self.assertEqual(rc, 0)
        self.assertIn(unrelated, logger.handlers)

    def test_once_closes_log_handlers_so_log_file_is_not_locked(self):
        def fake_lane(work, ibkr, should_yield):
            return LaneResult('tick_latest', 'done')

        with patch.object(maintainAll, 'eastern_now', return_value=NOW), \
             patch.object(maintainAll, 'LOG_DIR', self.log_dir), \
             patch.object(
                 maintainAll,
                 'default_runners',
                 return_value={'tick_latest': fake_lane},
             ):
            rc, _ = self._run_main(
                ['--once', 'tick_latest', '--state-db', self.state_path]
            )

        self.assertEqual(rc, 0)
        log_path = os.path.join(self.log_dir, 'maintain_all.log')
        os.remove(log_path)
        self.assertFalse(os.path.exists(log_path))

    def test_once_stock_latest_uses_shared_connection(self):
        called = {}

        def fake_stock_runner(work, ibkr, should_yield):
            called['session'] = work.session
            called['ibkr'] = ibkr
            return LaneResult('stock_latest', 'done')

        shared = MagicMock()
        fake_connections = MagicMock()
        fake_connections.get.return_value = shared

        with patch.object(maintainAll, 'eastern_now', return_value=NOW), \
             patch.object(maintainAll, 'LOG_DIR', self.log_dir), \
             patch.object(
                 maintainAll,
                 'ConnectionManager',
                 return_value=fake_connections,
             ) as manager_cls, \
             patch.object(
                 maintainAll,
                 'default_runners',
                 return_value={'stock_latest': fake_stock_runner},
             ):
            rc, _ = self._run_main(
                ['--once', 'stock_latest', '--state-db', self.state_path]
            )

        self.assertEqual(rc, 0)
        manager_cls.assert_called_once()
        self.assertEqual(called['session'], '2026-10-21')
        self.assertIs(called['ibkr'], shared)
        fake_connections.get.assert_called_once()
        fake_connections.close.assert_called_once()

    def test_once_executes_named_lane_under_lock(self):
        called = []

        def fake_lane(work, ibkr, should_yield):
            called.append(work.session)
            return LaneResult('tick_latest', 'done')

        with patch.object(maintainAll, 'eastern_now', return_value=NOW), \
             patch.object(maintainAll, 'LOG_DIR', self.log_dir), \
             patch.object(
                 maintainAll, 'default_runners', return_value={'tick_latest': fake_lane}
             ):
            rc, _ = self._run_main(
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
