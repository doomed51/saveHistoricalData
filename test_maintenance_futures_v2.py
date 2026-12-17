import os
import sqlite3
import tempfile
import unittest
from unittest.mock import MagicMock, patch

import pandas as pd

import config
import interface_localDB as db
import maintainHistoricalData_futures_v2 as v2


EMPTY_RESULT = {
    'did_work': False,
    'interrupted': False,
    'tablename': None,
    'phase': None,
    'api_calls': 0,
}


class FuturesV2TestCase(unittest.TestCase):
    def setUp(self):
        self._dir = tempfile.TemporaryDirectory()
        self.addCleanup(self._dir.cleanup)
        self.conn = sqlite3.connect(os.path.join(self._dir.name, 'futures.db'))
        self.addCleanup(self.conn.close)
        db.create_progress_tracker_table(self.conn)

    def insert_row(
        self,
        tablename,
        symbol,
        expiry,
        interval,
        status,
        earliest_timestamp=None,
        last_fetched_end_date=None,
        target_end_date=None,
        updated_at=None,
    ):
        now = pd.Timestamp.now().floor('s')
        db.upsert_progress_tracker_row(
            self.conn,
            {
                'tablename': tablename,
                'symbol': symbol,
                'interval': interval,
                'expiry': expiry,
                'status': status,
                'earliest_timestamp': earliest_timestamp,
                'last_fetched_end_date': last_fetched_end_date,
                'target_end_date': target_end_date or now,
                'created_at': now - pd.Timedelta(days=1),
                'updated_at': updated_at or (now - pd.Timedelta(minutes=10)),
            },
            v2.PROGRESS_TABLE,
        )

    def tracker_row(self, tablename):
        tracker = db.get_progress_tracker(self.conn, v2.PROGRESS_TABLE)
        return tracker.loc[tracker['tablename'] == tablename].iloc[0]

    def row_for(
        self,
        tablename='ES_209912_1day',
        *,
        symbol='ES',
        expiry='209912',
        interval='1 day',
        status='not_started',
        earliest_timestamp=pd.NaT,
        last_fetched_end_date=pd.NaT,
        target_end_date=pd.Timestamp('2026-10-31'),
        updated_at=None,
    ):
        now = pd.Timestamp.now().floor('s')
        return pd.Series(
            {
                'tablename': tablename,
                'symbol': symbol,
                'interval': interval,
                'expiry': expiry,
                'status': status,
                'earliest_timestamp': earliest_timestamp,
                'last_fetched_end_date': last_fetched_end_date,
                'target_end_date': target_end_date,
                'created_at': now - pd.Timedelta(days=1),
                'updated_at': updated_at or (now - pd.Timedelta(minutes=10)),
                'expiry_dt': v2._parse_expiry_to_datetime(expiry),
            }
        )


class TestQueuePartition(FuturesV2TestCase):
    def test_active_filter_partitions_by_expiry(self):
        self.insert_row('ES_209912_1day', 'ES', '209912', '1 day', 'not_started')
        self.insert_row('ES_202001_1day', 'ES', '202001', '1 day', 'not_started')

        active = v2._get_work_queue(self.conn, '1 day', active_only=True)
        expired = v2._get_work_queue(self.conn, '1 day', active_only=False)
        all_rows = v2._get_work_queue(self.conn, '1 day', active_only=None)

        self.assertEqual(active['tablename'].tolist(), ['ES_209912_1day'])
        self.assertEqual(expired['tablename'].tolist(), ['ES_202001_1day'])
        self.assertEqual(
            set(all_rows['tablename'].tolist()),
            {'ES_209912_1day', 'ES_202001_1day'},
        )

    def test_is_complete_respects_the_filter(self):
        self.insert_row('ES_209912_1day', 'ES', '209912', '1 day', 'complete')
        self.insert_row('ES_202001_1day', 'ES', '202001', '1 day', 'not_started')

        self.assertTrue(v2.is_complete(self.conn, active_only=True))
        self.assertFalse(v2.is_complete(self.conn, active_only=False))
        self.assertFalse(v2.is_complete(self.conn, active_only=None))

    def test_prepare_initializes_tracker_and_marks_active_contracts(self):
        fake_conn = MagicMock()
        fake_ib = MagicMock()
        with patch.object(v2, '_initialize_progress_tracker') as initialize, \
             patch.object(v2, '_set_active_contracts_in_progress_tracker') as active:
            v2.prepare(fake_conn, fake_ib)

        initialize.assert_called_once_with(fake_conn, fake_ib)
        active.assert_called_once_with(fake_conn, fake_ib)

    def test_prepare_stops_before_active_reset_when_yielded(self):
        fake_conn = MagicMock()
        fake_ib = MagicMock()
        should_yield = lambda: True
        with patch.object(
            v2, '_initialize_progress_tracker', return_value=True
        ) as initialize, \
             patch.object(v2, '_set_active_contracts_in_progress_tracker') as active:
            interrupted = v2.prepare(
                fake_conn, fake_ib, should_yield=should_yield
            )

        self.assertTrue(interrupted)
        initialize.assert_called_once_with(
            fake_conn, fake_ib, should_yield=should_yield
        )
        active.assert_not_called()

    def test_prepare_backfill_only_initializes_tracker(self):
        fake_conn = MagicMock()
        fake_ib = MagicMock()
        should_yield = lambda: False
        with patch.object(
            v2, '_initialize_progress_tracker', return_value=False
        ) as initialize, \
             patch.object(v2, '_set_active_contracts_in_progress_tracker') as active:
            interrupted = v2.prepare_backfill(
                fake_conn, fake_ib, should_yield=should_yield
            )

        self.assertFalse(interrupted)
        initialize.assert_called_once_with(
            fake_conn, fake_ib, should_yield=should_yield
        )
        active.assert_not_called()


class TestYieldHooks(FuturesV2TestCase):
    def test_forward_fetch_yields_before_earliest_timestamp_request(self):
        self.insert_row(
            'ES_209912_1day', 'ES', '209912', '1 day', 'not_started',
            target_end_date=pd.Timestamp('2026-10-31'),
        )
        row = self.row_for(
            last_fetched_end_date=pd.Timestamp('2026-10-01'),
            target_end_date=pd.Timestamp('2026-10-31'),
        )

        with patch.object(v2.ibkr, 'getEarliestTimeStamp') as earliest, \
             patch.object(v2.ibkr, 'getBars_futures') as bars, \
             patch.object(v2.db, 'saveHistoryToDB'):
            calls, interrupted = v2._forward_fetch_contract(
                self.conn, MagicMock(), row, should_yield=lambda: True,
            )

        self.assertEqual(calls, 0)
        self.assertTrue(interrupted)
        earliest.assert_not_called()
        bars.assert_not_called()
        saved = self.tracker_row('ES_209912_1day')
        self.assertEqual(saved['status'], 'not_started')
        self.assertTrue(pd.isna(saved['earliest_timestamp']))
        self.assertTrue(pd.isna(saved['last_fetched_end_date']))

    def test_forward_fetch_returns_interrupted_at_a_chunk_boundary(self):
        self.insert_row(
            'ES_209912_1min', 'ES', '209912', '1 min', 'forward_fetch_in_progress',
            earliest_timestamp=pd.Timestamp('2020-01-01'),
            last_fetched_end_date=pd.Timestamp('2026-10-01'),
            target_end_date=pd.Timestamp('2026-10-12'),
        )
        row = self.row_for(
            'ES_209912_1min', interval='1 min', status='forward_fetch_in_progress',
            earliest_timestamp=pd.Timestamp('2020-01-01'),
            last_fetched_end_date=pd.Timestamp('2026-10-01'),
            target_end_date=pd.Timestamp('2026-10-12'),
        )
        decisions = iter([False, False, True])

        with patch.object(
            v2.ibkr, 'getBars_futures', return_value=pd.DataFrame(),
        ) as bars, patch.object(v2.db, 'saveHistoryToDB'), \
             patch.object(v2.time, 'sleep'):
            calls, interrupted = v2._forward_fetch_contract(
                self.conn, MagicMock(), row,
                should_yield=lambda: next(decisions),
            )

        self.assertEqual(calls, 1)
        self.assertTrue(interrupted)
        bars.assert_called_once()
        saved = self.tracker_row('ES_209912_1min')
        self.assertEqual(saved['status'], 'forward_fetch_in_progress')
        self.assertEqual(
            pd.Timestamp(saved['last_fetched_end_date']),
            pd.Timestamp('2026-10-06'),
        )

    def test_forward_fetch_completes_a_chunk_and_reports_not_interrupted(self):
        self.insert_row(
            'ES_209912_1day', 'ES', '209912', '1 day', 'not_started',
            earliest_timestamp=pd.Timestamp('2020-01-01'),
            target_end_date=pd.Timestamp('2026-10-02'),
        )
        row = self.row_for(
            earliest_timestamp=pd.Timestamp('2020-01-01'),
            last_fetched_end_date=pd.Timestamp('2026-10-01'),
            target_end_date=pd.Timestamp('2026-10-02'),
        )

        with patch.object(
            v2.ibkr, 'getBars_futures', return_value=pd.DataFrame(),
        ) as bars, patch.object(v2.time, 'sleep') as sleep:
            calls, interrupted = v2._forward_fetch_contract(
                self.conn, MagicMock(), row, should_yield=lambda: False,
            )

        self.assertEqual(calls, 1)
        self.assertFalse(interrupted)
        bars.assert_called_once()
        sleep.assert_called_once_with(v2.DEFAULT_SLEEP_SECONDS)
        saved = self.tracker_row('ES_209912_1day')
        self.assertEqual(saved['status'], 'gap_fill_in_progress')
        self.assertEqual(pd.Timestamp(saved['last_fetched_end_date']), pd.Timestamp('2026-10-02'))

    def test_verify_and_fill_gaps_yields_before_marking_complete(self):
        row = self.row_for(
            'ES_209912_1day', status='gap_fill_in_progress',
            earliest_timestamp=pd.Timestamp('2020-01-01'),
            last_fetched_end_date=pd.Timestamp('2026-10-01'),
        )

        with patch.object(v2, 'find_next_gap_date_in_table') as find_gap, \
             patch.object(v2.db, 'update_progress_tracker_fields') as update:
            calls, interrupted = v2._verify_and_fill_gaps(
                self.conn, MagicMock(), row, None, should_yield=lambda: True,
            )

        self.assertEqual(calls, 0)
        self.assertTrue(interrupted)
        find_gap.assert_not_called()
        update.assert_not_called()


class TestRunWorkUnit(FuturesV2TestCase):
    def test_run_work_unit_processes_one_forward_row(self):
        self.insert_row('ES_209912_1day', 'ES', '209912', '1 day', 'not_started')
        should_yield = lambda: False

        with patch.object(v2, '_forward_fetch_contract', return_value=(1, False)) as forward, \
             patch.object(v2, '_verify_and_fill_gaps') as gaps:
            result = v2.run_work_unit(
                self.conn, MagicMock(), active_only=True, should_yield=should_yield,
            )

        self.assertEqual(
            result,
            {
                'did_work': True,
                'interrupted': False,
                'tablename': 'ES_209912_1day',
                'phase': 'forward',
                'api_calls': 1,
            },
        )
        forward.assert_called_once()
        self.assertIs(forward.call_args.kwargs['should_yield'], should_yield)
        gaps.assert_not_called()

    def test_run_work_unit_processes_gap_row_with_saved_cursor(self):
        self.insert_row('ES_209912_1day', 'ES', '209912', '1 day', 'gap_fill_in_progress')
        self.conn.execute(
            'CREATE TABLE "%s" (tablename TEXT, date_of_last_gap_date_polled TEXT, update_date TEXT)'
            % v2.GAP_DATES_TABLE
        )
        self.conn.execute(
            'INSERT INTO "%s" VALUES (?, ?, ?)' % v2.GAP_DATES_TABLE,
            ('ES_209912_1day', '2026-10-15 00:00:00', '2026-10-16 00:00:00'),
        )
        self.conn.commit()
        should_yield = lambda: False

        with patch.object(v2, '_forward_fetch_contract') as forward, \
             patch.object(v2, '_verify_and_fill_gaps', return_value=(2, False)) as gaps:
            result = v2.run_work_unit(
                self.conn, MagicMock(), active_only=True, should_yield=should_yield,
            )

        self.assertEqual(
            result,
            {
                'did_work': True,
                'interrupted': False,
                'tablename': 'ES_209912_1day',
                'phase': 'gap',
                'api_calls': 2,
            },
        )
        forward.assert_not_called()
        gaps.assert_called_once()
        self.assertEqual(pd.Timestamp(gaps.call_args.args[3]), pd.Timestamp('2026-10-15'))
        self.assertIs(gaps.call_args.kwargs['should_yield'], should_yield)

    def test_run_work_unit_uses_none_cursor_when_gap_metadata_is_missing(self):
        self.insert_row('ES_209912_1day', 'ES', '209912', '1 day', 'gap_fill_in_progress')

        with patch.object(v2, '_verify_and_fill_gaps', return_value=(1, False)) as gaps:
            v2.run_work_unit(self.conn, MagicMock(), active_only=True)

        self.assertIsNone(gaps.call_args.args[3])

    def test_run_work_unit_returns_no_work_for_empty_queue(self):
        with patch.object(v2, '_forward_fetch_contract') as forward, \
             patch.object(v2, '_verify_and_fill_gaps') as gaps:
            result = v2.run_work_unit(self.conn, MagicMock(), active_only=None)

        self.assertEqual(result, EMPTY_RESULT)
        forward.assert_not_called()
        gaps.assert_not_called()

    def test_run_work_unit_skips_rows_updated_within_five_minutes(self):
        self.insert_row(
            'ES_209912_1day', 'ES', '209912', '1 day', 'not_started',
            updated_at=pd.Timestamp.now().floor('s'),
        )

        with patch.object(v2, '_forward_fetch_contract') as forward, \
             patch.object(v2, '_verify_and_fill_gaps') as gaps:
            result = v2.run_work_unit(self.conn, MagicMock(), active_only=True)

        self.assertEqual(result, EMPTY_RESULT)
        forward.assert_not_called()
        gaps.assert_not_called()


class TestMain(FuturesV2TestCase):
    def test_main_prepares_once_and_stops_after_first_empty_unit(self):
        conn = MagicMock()
        conn_ctx = MagicMock()
        conn_ctx.__enter__.return_value = conn
        conn_ctx.__exit__.return_value = False
        fake_ib = MagicMock()

        with patch.object(v2.ibkr, 'setupConnection', return_value=fake_ib), \
             patch.object(v2.db, 'sqlite_connection', return_value=conn_ctx), \
             patch.object(v2, 'prepare') as prepare, \
             patch.object(v2, 'run_work_unit', return_value=EMPTY_RESULT) as unit:
            v2.main()

        prepare.assert_called_once_with(conn, fake_ib)
        unit.assert_called_once_with(conn, fake_ib, active_only=None)

    def test_main_refreshes_connection_after_consecutive_call_threshold(self):
        conn = MagicMock()
        conn_ctx = MagicMock()
        conn_ctx.__enter__.return_value = conn
        conn_ctx.__exit__.return_value = False
        fake_ib = MagicMock()
        refreshed_ib = MagicMock()
        max_calls = int(getattr(config, 'ibkr_max_consecutive_calls', 50))
        worked = {
            'did_work': True,
            'interrupted': False,
            'tablename': 'ES_209912_1day',
            'phase': 'forward',
            'api_calls': max_calls,
        }

        with patch.object(v2.ibkr, 'setupConnection', return_value=fake_ib), \
             patch.object(v2.db, 'sqlite_connection', return_value=conn_ctx), \
             patch.object(v2, 'prepare'), \
             patch.object(v2, 'run_work_unit', side_effect=[worked, EMPTY_RESULT]) as unit, \
             patch.object(v2.ibkr, 'refreshConnection', return_value=refreshed_ib) as refresh:
            v2.main()

        self.assertEqual(unit.call_count, 2)
        refresh.assert_called_once_with(fake_ib)


if __name__ == '__main__':
    unittest.main()
