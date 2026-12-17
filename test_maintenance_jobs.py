import contextlib
import datetime
import unittest
from unittest.mock import MagicMock, patch
from zoneinfo import ZoneInfo

import config
import maintenance_jobs as jobs

EASTERN = ZoneInfo('America/New_York')
NOW = datetime.datetime(2026, 10, 21, 17, 15, tzinfo=EASTERN)


@contextlib.contextmanager
def tick_resources():
    resource = MagicMock()
    resource.__enter__.return_value = (MagicMock(), MagicMock(), MagicMock())
    resource.__exit__.return_value = False
    with patch.object(
        jobs.tick, '_write_resources', return_value=resource
    ) as resources:
        yield resources


class TestTickJobs(unittest.TestCase):
    def test_tick_latest_is_done_when_target_session_is_complete(self):
        with tick_resources() as resources, \
             patch.object(jobs.tick, 'run_daily', return_value={'processed': 1}), \
             patch.object(jobs, '_tick_session_status', return_value='complete'):
            result = jobs.run_tick_latest(NOW)

        self.assertEqual(result.lane, 'tick_latest')
        self.assertEqual(result.status, 'done')
        resources.assert_called_once_with(config.dbname_ticks)

    def test_tick_latest_retries_when_target_session_is_partial(self):
        with tick_resources(), \
             patch.object(jobs.tick, 'run_daily', return_value={'processed': 1}), \
             patch.object(jobs, '_tick_session_status', return_value='partial'):
            result = jobs.run_tick_latest(NOW)

        self.assertEqual(result.status, 'retry')
        self.assertIn('partial', result.error)

    def test_tick_latest_unavailable_counts_as_done(self):
        with tick_resources(), \
             patch.object(jobs.tick, 'run_daily', return_value={'processed': 0}), \
             patch.object(jobs, '_tick_session_status', return_value='unavailable'):
            result = jobs.run_tick_latest(NOW)

        self.assertEqual(result.status, 'done')

    def test_tick_latest_retries_without_running_without_a_session(self):
        with patch.object(jobs, 'latest_nyse_session', return_value=None), \
             patch.object(jobs.tick, '_write_resources') as resources:
            result = jobs.run_tick_latest(NOW)

        self.assertEqual(result.status, 'retry')
        resources.assert_not_called()

    def test_tick_latest_uses_supplied_session_and_naive_eastern_now(self):
        captured = {}

        def fake_daily(tick_ib, conn, contract, now_et=None):
            captured['now_et'] = now_et
            return {'processed': 1}

        with tick_resources() as resources, \
             patch.object(jobs.tick, 'run_daily', side_effect=fake_daily), \
             patch.object(
                 jobs, '_tick_session_status', return_value='complete'
             ) as status:
            result = jobs.run_tick_latest(NOW, session='2026-10-20')

        self.assertEqual(result.status, 'done')
        self.assertEqual(
            captured['now_et'], datetime.datetime(2026, 10, 21, 17, 15)
        )
        self.assertIsNone(captured['now_et'].tzinfo)
        self.assertEqual(status.call_args.args[1], '2026-10-20')
        resources.assert_called_once_with(config.dbname_ticks)

    def test_tick_session_status_reads_stored_session(self):
        conn = MagicMock()
        with patch.object(
            jobs.interface_ticks,
            'get_session',
            return_value={'status': 'complete'},
        ) as get_session:
            status = jobs._tick_session_status(conn, '2026-10-21')

        self.assertEqual(status, 'complete')
        get_session.assert_called_once_with(conn, config.tick_symbol, '2026-10-21')

    def test_tick_session_status_is_none_when_missing(self):
        with patch.object(jobs.interface_ticks, 'get_session', return_value=None):
            self.assertIsNone(jobs._tick_session_status(MagicMock(), '2026-10-21'))


if __name__ == '__main__':
    unittest.main()
