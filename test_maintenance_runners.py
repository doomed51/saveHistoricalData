import contextlib
import datetime
import json
import logging
import os
import sqlite3
import tempfile
import unittest
from unittest.mock import MagicMock, patch
from zoneinfo import ZoneInfo

import pandas as pd

import app_logging
import config
import getHistoricalData as historical
import maintenance_runners as runners

EASTERN = ZoneInfo('America/New_York')
NOW = datetime.datetime(2026, 10, 21, 17, 15, tzinfo=EASTERN)


class TickLoggingMixin:
    def setUp(self):
        super().setUp()
        self._log_dir = tempfile.TemporaryDirectory()
        self.addCleanup(self._log_dir.cleanup)
        self.log_directory = os.path.join(self._log_dir.name, 'logs')
        self.log_path = os.path.join(self.log_directory, 'spx_ticks.log')
        directory = patch.object(
            runners.tick, 'LOG_DIRECTORY', self.log_directory
        )
        directory.start()
        self.addCleanup(directory.stop)
        self.addCleanup(self._reset_tick_logging)
        app_logging.configure(self.log_path, runners.tick.LOGGER_NAME)

    @staticmethod
    def _reset_tick_logging():
        logger = logging.getLogger(runners.tick.LOGGER_NAME)
        for handler in list(logger.handlers):
            handler.close()
            logger.removeHandler(handler)
        logger.setLevel(logging.NOTSET)
        logger.propagate = True

    def _records(self):
        if not os.path.exists(self.log_path):
            return []
        with open(self.log_path, encoding='utf-8') as handle:
            return [json.loads(line) for line in handle if line.strip()]

    def _tick_handlers(self):
        return list(logging.getLogger(runners.tick.LOGGER_NAME).handlers)


@contextlib.contextmanager
def tick_resources():
    resource = MagicMock()
    resource.__enter__.return_value = (MagicMock(), MagicMock(), MagicMock())
    resource.__exit__.return_value = False
    with patch.object(
        runners.tick, '_write_resources', return_value=resource
    ) as resources:
        yield resources


class TestTickLatest(TickLoggingMixin, unittest.TestCase):
    def test_tick_latest_is_done_when_target_session_is_complete(self):
        with tick_resources() as resources, \
             patch.object(runners.tick, 'run_daily', return_value={'processed': 1}), \
             patch.object(runners, '_tick_session_status', return_value='complete'):
            result = runners.run_tick_latest(NOW)

        self.assertEqual(result.lane, 'tick_latest')
        self.assertEqual(result.status, 'done')
        resources.assert_called_once_with(config.dbname_ticks)

    def test_tick_latest_retries_when_target_session_is_partial(self):
        with tick_resources(), \
             patch.object(runners.tick, 'run_daily', return_value={'processed': 1}), \
             patch.object(runners, '_tick_session_status', return_value='partial'):
            result = runners.run_tick_latest(NOW)

        self.assertEqual(result.status, 'retry')
        self.assertIn('partial', result.error)

    def test_tick_latest_unavailable_counts_as_done(self):
        with tick_resources(), \
             patch.object(runners.tick, 'run_daily', return_value={'processed': 0}), \
             patch.object(runners, '_tick_session_status', return_value='unavailable'):
            result = runners.run_tick_latest(NOW)

        self.assertEqual(result.status, 'done')

    def test_tick_latest_retries_without_running_without_a_session(self):
        with patch.object(runners, 'latest_nyse_session', return_value=None), \
             patch.object(runners.tick, '_write_resources') as resources:
            result = runners.run_tick_latest(NOW)

        self.assertEqual(result.status, 'retry')
        resources.assert_not_called()

    def test_tick_latest_uses_supplied_session_and_naive_eastern_now(self):
        captured = {}

        def fake_daily(tick_ib, conn, contract, now_et=None, should_yield=None):
            captured['now_et'] = now_et
            return {'processed': 1}

        with tick_resources() as resources, \
             patch.object(runners.tick, 'run_daily', side_effect=fake_daily), \
             patch.object(
                 runners, '_tick_session_status', return_value='complete'
             ) as status:
            result = runners.run_tick_latest(NOW, session='2026-10-20')

        self.assertEqual(result.status, 'done')
        self.assertEqual(
            captured['now_et'], datetime.datetime(2026, 10, 21, 17, 15)
        )
        self.assertIsNone(captured['now_et'].tzinfo)
        self.assertEqual(status.call_args.args[1], '2026-10-20')
        resources.assert_called_once_with(config.dbname_ticks)

    def test_tick_latest_emits_run_completed_with_summary_fields(self):
        summary = {
            'job': 'daily',
            'start_date': '2026-10-15',
            'end_date': '2026-10-21',
            'processed': 3,
            'skipped': 1,
            'stopped_early': False,
            'status_counts': {'complete': 3},
        }
        with tick_resources(), \
             patch.object(runners.tick, 'run_daily', return_value=summary), \
             patch.object(runners, '_tick_session_status', return_value='complete'):
            result = runners.run_tick_latest(NOW)

        self.assertEqual(result.status, 'done')
        records = [
            record
            for record in self._records()
            if record['event'] == 'tick.run_completed'
        ]
        self.assertEqual(len(records), 1)
        record = records[0]
        self.assertEqual(record['level'], 'INFO')
        self.assertEqual(record['command'], 'daily')
        for key in (
            'start_date', 'end_date', 'processed', 'skipped',
            'stopped_early', 'status_counts',
        ):
            self.assertEqual(record[key], summary[key])

    def test_tick_latest_does_not_reconfigure_tick_logging(self):
        handlers = self._tick_handlers()
        with tick_resources(), \
             patch.object(
                 runners.tick, 'run_daily', return_value={'processed': 1}
             ), \
             patch.object(runners, '_tick_session_status', return_value='complete'):
            result = runners.run_tick_latest(NOW)

        self.assertEqual(result.status, 'done')
        self.assertEqual(self._tick_handlers(), handlers)
        self.assertEqual(os.listdir(self.log_directory), ['spx_ticks.log'])
        records = [
            record
            for record in self._records()
            if record['event'] == 'tick.run_completed'
        ]
        self.assertEqual(len(records), 1)
        record = records[0]
        self.assertEqual(record['command'], 'daily')
        self.assertEqual(record['processed'], 1)
        self.assertEqual(record['skipped'], 0)
        self.assertFalse(record['stopped_early'])
        self.assertEqual(record['status_counts'], {})
        self.assertIn('start_date', record)
        self.assertIn('end_date', record)

    def test_tick_latest_tolerates_missing_summary(self):
        with tick_resources(), \
             patch.object(runners.tick, 'run_daily', return_value=None), \
             patch.object(runners, '_tick_session_status', return_value='partial'):
            result = runners.run_tick_latest(NOW)

        self.assertEqual(result.status, 'retry')
        self.assertEqual(
            result.error, 'tick session 2026-10-21 is partial'
        )
        records = [
            record
            for record in self._records()
            if record['event'] == 'tick.run_completed'
        ]
        self.assertEqual(len(records), 1)
        self.assertEqual(records[0]['command'], 'daily')
        self.assertEqual(records[0]['processed'], 0)
        self.assertEqual(records[0]['status_counts'], {})

    def test_tick_latest_reports_progress_when_yielded(self):
        should_yield = lambda: True
        with tick_resources(), \
             patch.object(
                 runners.tick,
                 'run_daily',
                 return_value={'processed': 0, 'stopped_early': True},
             ) as daily, \
             patch.object(runners, '_tick_session_status', return_value='partial'):
            result = runners.run_tick_latest(NOW, should_yield=should_yield)

        self.assertEqual(result.status, 'progress')
        self.assertIs(daily.call_args.kwargs['should_yield'], should_yield)

    def test_tick_session_status_reads_stored_session(self):
        conn = MagicMock()
        with patch.object(
            runners.interface_ticks,
            'get_session',
            return_value={'status': 'complete'},
        ) as get_session:
            status = runners._tick_session_status(conn, '2026-10-21')

        self.assertEqual(status, 'complete')
        get_session.assert_called_once_with(conn, config.tick_symbol, '2026-10-21')

    def test_tick_session_status_is_none_when_missing(self):
        with patch.object(runners.interface_ticks, 'get_session', return_value=None):
            self.assertIsNone(runners._tick_session_status(MagicMock(), '2026-10-21'))


class TestStockLatest(unittest.TestCase):
    def test_stock_latest_is_done_when_benchmark_has_session(self):
        fake_conn = MagicMock()
        fake_conn.__enter__.return_value = fake_conn
        fake_ib = MagicMock()

        with patch.object(runners.historical, 'updateRecords') as update, \
             patch.object(runners.db, 'sqlite_connection', return_value=fake_conn), \
             patch.object(
                 runners, '_benchmark_latest_date', return_value='2026-10-21'
             ), \
             patch.object(runners.historical, '_maybe_sync_splits') as splits:
            result = runners.run_stock_latest(fake_ib, '2026-10-21')

        self.assertEqual(result.lane, 'stock_latest')
        self.assertEqual(result.status, 'done')
        update.assert_called_once_with(ibkr=fake_ib, should_yield=None)
        splits.assert_called_once()

    def test_stock_latest_retries_when_benchmark_is_behind(self):
        fake_conn = MagicMock()
        fake_conn.__enter__.return_value = fake_conn

        with patch.object(runners.historical, 'updateRecords'), \
             patch.object(runners.db, 'sqlite_connection', return_value=fake_conn), \
             patch.object(
                 runners, '_benchmark_latest_date', return_value='2026-10-20'
             ), \
             patch.object(runners.historical, '_maybe_sync_splits') as splits:
            result = runners.run_stock_latest(MagicMock(), '2026-10-21')

        self.assertEqual(result.status, 'retry')
        self.assertIn('SPX', result.error)
        self.assertIn('2026-10-21', result.error)
        splits.assert_not_called()

    def test_stock_latest_retries_when_benchmark_is_missing(self):
        fake_conn = MagicMock()
        fake_conn.__enter__.return_value = fake_conn

        with patch.object(runners.historical, 'updateRecords'), \
             patch.object(runners.db, 'sqlite_connection', return_value=fake_conn), \
             patch.object(runners, '_benchmark_latest_date', return_value=None), \
             patch.object(runners.historical, '_maybe_sync_splits') as splits:
            result = runners.run_stock_latest(MagicMock(), '2026-10-21')

        self.assertEqual(result.status, 'retry')
        splits.assert_not_called()

    def test_stock_latest_passes_yield_to_update_records(self):
        should_yield = lambda: True
        fake_ib = MagicMock()
        with patch.object(
            runners.historical, 'updateRecords'
        ) as update, patch.object(
            runners.db, 'sqlite_connection'
        ) as connect, patch.object(
            runners, '_benchmark_latest_date'
        ) as benchmark, patch.object(
            runners.historical, '_maybe_sync_splits'
        ) as splits:
            result = runners.run_stock_latest(
                fake_ib, '2026-10-21', should_yield=should_yield
            )

        self.assertEqual(result.status, 'progress')
        update.assert_called_once_with(ibkr=fake_ib, should_yield=should_yield)
        connect.assert_not_called()
        benchmark.assert_not_called()
        splits.assert_not_called()

    def test_stock_prehistory_maps_interrupted_to_progress(self):
        should_yield = lambda: False
        fake_ib = MagicMock()
        with patch.object(
            runners.historical,
            'updatePreHistoricData',
            return_value=True,
        ) as update:
            result = runners.run_stock_prehistory_unit(fake_ib, should_yield)

        self.assertEqual(result.lane, 'stock_prehistory')
        self.assertEqual(result.status, 'progress')
        update.assert_called_once_with(
            fake_ib, should_yield=should_yield, refresh_connection=False
        )

    def test_stock_prehistory_maps_completion_to_done(self):
        with patch.object(
            runners.historical, 'updatePreHistoricData', return_value=False
        ):
            result = runners.run_stock_prehistory_unit(
                MagicMock(), lambda: False
            )
        self.assertEqual(result.status, 'done')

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
                    runners._benchmark_latest_date(conn), '2026-10-21'
                )
                self.assertIsNone(
                    runners._benchmark_latest_date(conn, symbol='MISSING')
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
        should_yield = lambda: False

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
            historical.updateRecords(ibkr=fake, should_yield=should_yield)

        setup.assert_not_called()
        fake.disconnect.assert_not_called()
        update.assert_called_once()
        self.assertIs(update.call_args.kwargs['refresh_connection'], False)
        self.assertIs(update.call_args.kwargs['should_yield'], should_yield)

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
        ) as update:
            historical.updateRecords()

        setup.assert_called_once()
        fake.disconnect.assert_called_once()
        self.assertIs(update.call_args.kwargs['refresh_connection'], True)

    def _run_update_history(self, refresh_connection, should_yield=None):
        rows = pd.DataFrame(
            [
                {
                    'symbol': 'SPX',
                    'daysSinceLastUpdate': 2,
                    'interval': '1 day',
                    'lastUpdateDate': '2026-10-20',
                }
            ]
        )
        chunk = pd.DataFrame(
            {'date': [pd.Timestamp('2026-10-20')], 'close': [1.0]}
        )
        fake_ib = MagicMock()
        with patch.object(
            historical, 'getMissingIntervals', return_value=pd.DataFrame()
        ), patch.object(
            historical.ib,
            'getEarliestTimeStamp',
            return_value=pd.Timestamp('2020-01-01'),
        ), patch.object(
            historical, 'get_contract', return_value=object()
        ), patch.object(
            historical.ib, 'getBars', return_value=chunk
        ) as get_bars, patch.object(
            historical.ib, 'refreshConnection', return_value=fake_ib
        ) as refresh, patch.object(
            historical.db, 'saveHistoryToDB_legacy'
        ), patch.object(
            historical.config, 'ibkr_max_consecutive_calls', 1
        ):
            historical.updateRecordHistory(
                fake_ib,
                pd.DataFrame(),
                symbolsWithOutdatedData=rows,
                newlyAddedIndices=pd.DataFrame(columns=['symbol']),
                refresh_connection=refresh_connection,
                should_yield=should_yield,
            )
        return refresh, get_bars

    def test_update_record_history_refreshes_only_owned_connection(self):
        refresh, _ = self._run_update_history(refresh_connection=True)
        refresh.assert_called_once()

    def test_update_record_history_leaves_supplied_connection_alone(self):
        refresh, get_bars = self._run_update_history(refresh_connection=False)
        refresh.assert_not_called()
        get_bars.assert_called_once()

    def test_update_record_history_yields_before_next_request(self):
        refresh, get_bars = self._run_update_history(
            refresh_connection=False, should_yield=lambda: True
        )
        refresh.assert_not_called()
        get_bars.assert_not_called()


class TestFuturesWeeklyAndTermStructure(TickLoggingMixin, unittest.TestCase):
    def setUp(self):
        super().setUp()
        runners.reset_runner_cache()
        self.addCleanup(runners.reset_runner_cache)
        self.conn_ctx = MagicMock()
        self.conn = self.conn_ctx.__enter__.return_value
        self.conn_ctx.__exit__.return_value = False
        self.no_work = {
            'did_work': False,
            'interrupted': False,
            'tablename': None,
            'phase': None,
            'api_calls': 0,
        }

    def test_prepare_runs_once_per_week_and_again_for_a_new_week(self):
        with patch.object(runners.futures_v2, 'prepare') as prepare, \
             patch.object(
                 runners.futures_v2,
                 'run_work_unit',
                 return_value=self.no_work,
             ) as unit, \
             patch.object(
                 runners.futures_v2, 'is_complete', return_value=False
             ), \
             patch.object(
                 runners.db, 'sqlite_connection', return_value=self.conn_ctx
             ):
            first = runners.run_futures_weekly_unit(
                MagicMock(), '2026-10-23', lambda: False
            )
            second = runners.run_futures_weekly_unit(
                MagicMock(), '2026-10-23', lambda: False
            )
            third = runners.run_futures_weekly_unit(
                MagicMock(), '2026-10-30', lambda: False
            )

        self.assertEqual(first.status, 'retry')
        self.assertEqual(second.status, 'retry')
        self.assertEqual(third.status, 'retry')
        self.assertEqual(prepare.call_count, 2)
        self.assertEqual(unit.call_count, 3)

    def test_futures_weekly_is_done_when_active_queue_is_complete(self):
        should_yield = lambda: False
        ibkr = MagicMock()
        with patch.object(runners.futures_v2, 'prepare'), \
             patch.object(
                 runners.futures_v2,
                 'run_work_unit',
                 return_value=self.no_work,
             ) as unit, \
             patch.object(
                 runners.futures_v2, 'is_complete', return_value=True
             ) as complete, \
             patch.object(
                 runners.db, 'sqlite_connection', return_value=self.conn_ctx
             ):
            result = runners.run_futures_weekly_unit(
                ibkr, '2026-10-23', should_yield
            )

        self.assertEqual(result.lane, 'futures_weekly')
        self.assertEqual(result.status, 'done')
        unit.assert_called_once_with(
            self.conn, ibkr, active_only=True, should_yield=should_yield
        )
        complete.assert_called_once_with(self.conn, active_only=True)

    def test_futures_weekly_reports_progress_when_work_was_done(self):
        worked = {
            'did_work': True,
            'interrupted': False,
            'tablename': 'ES_209912_1day',
            'phase': 'forward',
            'api_calls': 1,
        }
        with patch.object(runners.futures_v2, 'prepare'), \
             patch.object(
                 runners.futures_v2, 'run_work_unit', return_value=worked
             ), \
             patch.object(
                 runners.futures_v2, 'is_complete', return_value=False
             ) as complete, \
             patch.object(
                 runners.db, 'sqlite_connection', return_value=self.conn_ctx
             ):
            result = runners.run_futures_weekly_unit(
                MagicMock(), '2026-10-23', lambda: False
            )

        self.assertEqual(result.status, 'progress')
        complete.assert_called_once_with(self.conn, active_only=True)

    def test_futures_weekly_reports_done_when_work_completes_queue(self):
        worked = {
            'did_work': True,
            'interrupted': False,
            'tablename': 'ES_209912_1day',
            'phase': 'forward',
            'api_calls': 1,
        }
        with patch.object(runners.futures_v2, 'prepare'), \
             patch.object(
                 runners.futures_v2, 'run_work_unit', return_value=worked
             ), \
             patch.object(
                 runners.futures_v2, 'is_complete', return_value=True
             ), \
             patch.object(
                 runners.db, 'sqlite_connection', return_value=self.conn_ctx
             ):
            result = runners.run_futures_weekly_unit(
                MagicMock(), '2026-10-23', lambda: False
            )

        self.assertEqual(result.status, 'done')

    def test_futures_backfill_prepares_once_and_uses_expired_queue(self):
        worked = {
            'did_work': True,
            'interrupted': False,
            'tablename': 'ES_202001_1day',
            'phase': 'forward',
            'api_calls': 1,
        }
        should_yield = lambda: False
        ibkr = MagicMock()
        with patch.object(
            runners.futures_v2, 'prepare_backfill', return_value=False
        ) as prepare, \
             patch.object(
                 runners.futures_v2, 'run_work_unit', return_value=worked
             ) as unit, \
             patch.object(
                 runners.futures_v2, 'is_complete', return_value=False
             ) as complete, \
             patch.object(
                 runners.db, 'sqlite_connection', return_value=self.conn_ctx
             ):
            first = runners.run_futures_backfill_unit(ibkr, should_yield)
            second = runners.run_futures_backfill_unit(ibkr, should_yield)

        self.assertEqual(first.lane, 'futures_backfill')
        self.assertEqual(first.status, 'progress')
        self.assertEqual(second.status, 'progress')
        prepare.assert_called_once_with(
            self.conn, ibkr, should_yield=should_yield
        )
        self.assertEqual(unit.call_count, 2)
        unit.assert_called_with(
            self.conn, ibkr, active_only=False, should_yield=should_yield
        )
        self.assertEqual(complete.call_count, 2)
        complete.assert_called_with(self.conn, active_only=False)

    def test_futures_backfill_empty_queue_is_done(self):
        with patch.object(
            runners.futures_v2, 'prepare_backfill', return_value=False
        ), patch.object(
            runners.futures_v2,
            'run_work_unit',
            return_value=self.no_work,
        ) as unit, patch.object(
            runners.futures_v2, 'is_complete', return_value=True
        ) as complete, patch.object(
            runners.db, 'sqlite_connection', return_value=self.conn_ctx
        ):
            result = runners.run_futures_backfill_unit(
                MagicMock(), lambda: False
            )

        self.assertEqual(result.lane, 'futures_backfill')
        self.assertEqual(result.status, 'done')
        unit.assert_called_once()
        self.assertIs(unit.call_args.kwargs['active_only'], False)
        complete.assert_called_once_with(self.conn, active_only=False)

    def test_futures_backfill_no_work_incomplete_reports_retry(self):
        with patch.object(
            runners.futures_v2, 'prepare_backfill', return_value=False
        ), patch.object(
            runners.futures_v2,
            'run_work_unit',
            return_value=self.no_work,
        ), patch.object(
            runners.futures_v2, 'is_complete', return_value=False
        ), patch.object(
            runners.db, 'sqlite_connection', return_value=self.conn_ctx
        ):
            result = runners.run_futures_backfill_unit(
                MagicMock(), lambda: False
            )

        self.assertEqual(result.status, 'retry')
        self.assertTrue(result.error)

    def test_tick_backfill_passes_runtime_budget_and_range(self):
        with patch.object(
            runners.tick, '_write_resources'
        ) as resources, patch.object(
            runners.tick, 'run_backfill', return_value={'processed': 2}
        ) as backfill:
            resource = MagicMock()
            resource.__enter__.return_value = (
                MagicMock(), MagicMock(), MagicMock()
            )
            resource.__exit__.return_value = False
            resources.return_value = resource

            result = runners.run_tick_backfill_unit(15.0, NOW)

        self.assertEqual(result.lane, 'tick_backfill')
        self.assertEqual(result.status, 'progress')
        resources.assert_called_once_with(config.dbname_ticks)
        self.assertEqual(backfill.call_args.args[3], '2023-10-21')
        self.assertEqual(backfill.call_args.args[4], '2026-10-21')
        self.assertEqual(backfill.call_args.kwargs['max_runtime_minutes'], 15.0)
        self.assertIsNone(backfill.call_args.kwargs['should_yield'])

    def test_tick_backfill_emits_run_completed_with_summary_fields(self):
        summary = {
            'job': 'backfill',
            'start_date': '2023-10-21',
            'end_date': '2026-10-21',
            'processed': 2,
            'skipped': 4,
            'stopped_early': True,
            'status_counts': {'complete': 1, 'failed': 1},
        }
        resource = MagicMock()
        resource.__enter__.return_value = (MagicMock(), MagicMock(), MagicMock())
        resource.__exit__.return_value = False
        with patch.object(
            runners.tick, '_write_resources', return_value=resource
        ), patch.object(
            runners.tick, 'run_backfill', return_value=summary
        ):
            result = runners.run_tick_backfill_unit(15.0, NOW)

        self.assertEqual(result.lane, 'tick_backfill')
        self.assertEqual(result.status, 'retry')
        records = [
            record
            for record in self._records()
            if record['event'] == 'tick.run_completed'
        ]
        self.assertEqual(len(records), 1)
        record = records[0]
        self.assertEqual(record['level'], 'INFO')
        self.assertEqual(record['command'], 'backfill')
        for key in (
            'start_date', 'end_date', 'processed', 'skipped',
            'stopped_early', 'status_counts',
        ):
            self.assertEqual(record[key], summary[key])

    def test_tick_backfill_does_not_reconfigure_tick_logging(self):
        handlers = self._tick_handlers()
        with tick_resources(), \
             patch.object(
                 runners.tick, 'run_backfill', return_value={'processed': 0}
             ):
            result = runners.run_tick_backfill_unit(15.0, NOW)

        self.assertEqual(result.status, 'done')
        self.assertEqual(self._tick_handlers(), handlers)
        self.assertEqual(os.listdir(self.log_directory), ['spx_ticks.log'])
        records = [
            record
            for record in self._records()
            if record['event'] == 'tick.run_completed'
        ]
        self.assertEqual(len(records), 1)
        record = records[0]
        self.assertEqual(record['command'], 'backfill')
        self.assertEqual(record['processed'], 0)
        self.assertEqual(record['skipped'], 0)
        self.assertFalse(record['stopped_early'])
        self.assertEqual(record['status_counts'], {})
        self.assertEqual(record['start_date'], '2023-10-21')
        self.assertEqual(record['end_date'], '2026-10-21')

    def test_tick_backfill_reports_done_when_no_sessions_processed(self):
        resource = MagicMock()
        resource.__enter__.return_value = (MagicMock(), MagicMock(), MagicMock())
        resource.__exit__.return_value = False
        with patch.object(
            runners.tick, '_write_resources', return_value=resource
        ), patch.object(
            runners.tick, 'run_backfill', return_value={'processed': 0}
        ):
            result = runners.run_tick_backfill_unit(15.0, NOW)

        self.assertEqual(result.status, 'done')

    def test_tick_backfill_stopped_early_without_sessions_is_progress(self):
        resource = MagicMock()
        resource.__enter__.return_value = (MagicMock(), MagicMock(), MagicMock())
        resource.__exit__.return_value = False
        with patch.object(
            runners.tick, '_write_resources', return_value=resource
        ), patch.object(
            runners.tick,
            'run_backfill',
            return_value={'processed': 0, 'stopped_early': True},
        ):
            result = runners.run_tick_backfill_unit(15.0, NOW)

        self.assertEqual(result.status, 'progress')

    def test_tick_backfill_failed_sessions_report_retry(self):
        resource = MagicMock()
        resource.__enter__.return_value = (MagicMock(), MagicMock(), MagicMock())
        resource.__exit__.return_value = False
        with patch.object(
            runners.tick, '_write_resources', return_value=resource
        ), patch.object(
            runners.tick,
            'run_backfill',
            return_value={
                'processed': 1,
                'stopped_early': False,
                'status_counts': {'failed': 1},
            },
        ):
            result = runners.run_tick_backfill_unit(15.0, NOW)

        self.assertEqual(result.status, 'retry')
        self.assertIn('failed', result.error)

    def test_tick_backfill_does_not_mask_missing_summary(self):
        resource = MagicMock()
        resource.__enter__.return_value = (MagicMock(), MagicMock(), MagicMock())
        resource.__exit__.return_value = False
        with patch.object(
            runners.tick, '_write_resources', return_value=resource
        ), patch.object(runners.tick, 'run_backfill', return_value=None):
            with self.assertRaises(AttributeError):
                runners.run_tick_backfill_unit(15.0, NOW)

    def test_tick_backfill_does_not_default_missing_processed_count(self):
        resource = MagicMock()
        resource.__enter__.return_value = (MagicMock(), MagicMock(), MagicMock())
        resource.__exit__.return_value = False
        with patch.object(
            runners.tick, '_write_resources', return_value=resource
        ), patch.object(
            runners.tick, 'run_backfill', return_value={'stopped_early': False}
        ):
            with self.assertRaises(KeyError):
                runners.run_tick_backfill_unit(15.0, NOW)

    def test_tick_backfill_forwards_yield_callback(self):
        should_yield = lambda: False
        resource = MagicMock()
        resource.__enter__.return_value = (MagicMock(), MagicMock(), MagicMock())
        resource.__exit__.return_value = False
        with patch.object(
            runners.tick, '_write_resources', return_value=resource
        ), patch.object(
            runners.tick, 'run_backfill', return_value={'processed': 1}
        ) as backfill:
            runners.run_tick_backfill_unit(
                15.0, NOW, should_yield=should_yield
            )

        self.assertIs(backfill.call_args.kwargs['should_yield'], should_yield)

    def test_term_structure_calls_the_builder(self):
        with patch.object(
            runners.term, 'update_term_structure_data'
        ) as update:
            result = runners.run_term_structure()

        self.assertEqual(result.lane, 'term_structure')
        self.assertEqual(result.status, 'done')
        update.assert_called_once()


if __name__ == '__main__':
    unittest.main()
