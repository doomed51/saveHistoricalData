import contextlib
import datetime
import os
import sqlite3
import tempfile
import unittest
from unittest.mock import MagicMock, patch
from zoneinfo import ZoneInfo

import pandas as pd

import config
import getHistoricalData as historical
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


class TestStockJobs(unittest.TestCase):
    def test_stock_latest_is_done_when_benchmark_has_session(self):
        fake_conn = MagicMock()
        fake_conn.__enter__.return_value = fake_conn
        fake_ib = MagicMock()

        with patch.object(jobs.historical, 'updateRecords') as update, \
             patch.object(jobs.db, 'sqlite_connection', return_value=fake_conn), \
             patch.object(
                 jobs, '_benchmark_latest_date', return_value='2026-10-21'
             ), \
             patch.object(jobs.historical, '_maybe_sync_splits') as splits:
            result = jobs.run_stock_latest(fake_ib, '2026-10-21')

        self.assertEqual(result.lane, 'stock_latest')
        self.assertEqual(result.status, 'done')
        update.assert_called_once_with(ibkr=fake_ib)
        splits.assert_called_once()

    def test_stock_latest_retries_when_benchmark_is_behind(self):
        fake_conn = MagicMock()
        fake_conn.__enter__.return_value = fake_conn

        with patch.object(jobs.historical, 'updateRecords'), \
             patch.object(jobs.db, 'sqlite_connection', return_value=fake_conn), \
             patch.object(
                 jobs, '_benchmark_latest_date', return_value='2026-10-20'
             ), \
             patch.object(jobs.historical, '_maybe_sync_splits') as splits:
            result = jobs.run_stock_latest(MagicMock(), '2026-10-21')

        self.assertEqual(result.status, 'retry')
        self.assertIn('SPX', result.error)
        self.assertIn('2026-10-21', result.error)
        splits.assert_not_called()

    def test_stock_latest_retries_when_benchmark_is_missing(self):
        fake_conn = MagicMock()
        fake_conn.__enter__.return_value = fake_conn

        with patch.object(jobs.historical, 'updateRecords'), \
             patch.object(jobs.db, 'sqlite_connection', return_value=fake_conn), \
             patch.object(jobs, '_benchmark_latest_date', return_value=None), \
             patch.object(jobs.historical, '_maybe_sync_splits') as splits:
            result = jobs.run_stock_latest(MagicMock(), '2026-10-21')

        self.assertEqual(result.status, 'retry')
        splits.assert_not_called()

    def test_benchmark_latest_date_reads_max_date_from_index_table(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, 'stock.db')
            conn = sqlite3.connect(path)
            try:
                conn.execute(
                    'CREATE TABLE "SPX_index_1day" (date TEXT, close REAL)'
                )
                conn.executemany(
                    'INSERT INTO "SPX_index_1day" VALUES (?, ?)',
                    [
                        ('2026-10-20 00:00:00', 1.0),
                        ('2026-10-21 00:00:00', 2.0),
                    ],
                )
                conn.commit()
                self.assertEqual(
                    jobs._benchmark_latest_date(conn), '2026-10-21'
                )
                self.assertIsNone(
                    jobs._benchmark_latest_date(conn, symbol='MISSING')
                )
            finally:
                conn.close()


class TestUpdateRecordsConnection(unittest.TestCase):
    def _stale_equity_setup(self):
        records = pd.DataFrame([{'symbol': 'SPX', 'daysSinceLastUpdate': 2}])
        watchlist = pd.DataFrame({'symbol': ['SPX']})
        conn = MagicMock()
        conn.__enter__.return_value = conn
        return records, watchlist, conn

    def test_update_records_uses_supplied_connection_without_disconnect(self):
        records, watchlist, conn = self._stale_equity_setup()
        fake = MagicMock()

        with patch.object(
            historical.pd, 'read_csv', return_value=watchlist
        ), patch.object(
            historical.db, 'sqlite_connection', return_value=conn
        ), patch.object(
            historical.db, 'getRecords', return_value=records
        ), patch.object(
            historical.ib, 'setupConnection'
        ) as setup, patch.object(
            historical, 'updateRecordHistory'
        ) as update:
            historical.updateRecords(ibkr=fake)

        setup.assert_not_called()
        fake.disconnect.assert_not_called()
        update.assert_called_once()

    def test_update_records_connects_and_disconnects_when_none(self):
        records, watchlist, conn = self._stale_equity_setup()
        fake = MagicMock()

        with patch.object(
            historical.pd, 'read_csv', return_value=watchlist
        ), patch.object(
            historical.db, 'sqlite_connection', return_value=conn
        ), patch.object(
            historical.db, 'getRecords', return_value=records
        ), patch.object(
            historical.ib, 'setupConnection', return_value=fake
        ) as setup, patch.object(
            historical, 'updateRecordHistory'
        ):
            historical.updateRecords()

        setup.assert_called_once()
        fake.disconnect.assert_called_once()


if __name__ == '__main__':
    unittest.main()
