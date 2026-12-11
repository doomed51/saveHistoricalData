import sqlite3
import unittest
from datetime import date

import pandas as pd

from maintainHistoricalData_futures import (
    _expiry_to_date,
    _extract_last_trade_date_from_tablename,
    find_next_gap_date_in_table,
)


class TestExpiryToDate(unittest.TestCase):
    def test_six_digit_expiry_resolves_to_month_end(self):
        self.assertEqual(_expiry_to_date('202401'), date(2024, 1, 31))
        self.assertEqual(_expiry_to_date('202402'), date(2024, 2, 29))

    def test_eight_digit_expiry_resolves_to_exact_date(self):
        self.assertEqual(_expiry_to_date('20240422'), date(2024, 4, 22))

    def test_other_parseable_values_resolve_to_date(self):
        self.assertEqual(_expiry_to_date('2024-04-22'), date(2024, 4, 22))
        self.assertEqual(
            _expiry_to_date(pd.Timestamp('2024-04-22')), date(2024, 4, 22)
        )

    def test_invalid_expiry_returns_none(self):
        for value in ('', '202413', '2024011', 'ABCDEF', 'not-a-date', None, pd.NaT):
            with self.subTest(value=value):
                self.assertIsNone(_expiry_to_date(value))


class TestExtractLastTradeDateFromTableName(unittest.TestCase):
    def test_extracts_six_digit_futures_expiry_as_month_end(self):
        self.assertEqual(
            _extract_last_trade_date_from_tablename('VIX_202401_1day'),
            date(2024, 1, 31),
        )

    def test_extracts_eight_digit_futures_expiry(self):
        self.assertEqual(
            _extract_last_trade_date_from_tablename('CL_20240422_1day'),
            date(2024, 4, 22),
        )

    def test_non_futures_tables_keep_fallback_behavior(self):
        self.assertEqual(
            _extract_last_trade_date_from_tablename(
                'SPY_corrupt_20260101', fallback_date='2020-01-02'
            ),
            date(2026, 1, 1),
        )
        self.assertEqual(
            _extract_last_trade_date_from_tablename(
                'VIX_index_1day', fallback_date='2020-01-02'
            ),
            date(2020, 1, 2),
        )


class TestFindNextGapDateInTable(unittest.TestCase):
    def test_six_digit_expiry_contract_month_is_checked_for_gaps(self):
        conn = sqlite3.connect(':memory:')
        try:
            conn.execute('CREATE TABLE "TEST_202403_1day" (date TEXT, close REAL)')
            sessions = [
                '2024-03-01',
                '2024-03-04', '2024-03-05', '2024-03-06',
                '2024-03-07', '2024-03-08',
                '2024-03-11', '2024-03-13', '2024-03-14', '2024-03-15',
                '2024-03-18', '2024-03-19', '2024-03-20',
                '2024-03-21', '2024-03-22',
                '2024-03-25', '2024-03-26', '2024-03-27', '2024-03-28',
            ]
            conn.executemany(
                'INSERT INTO "TEST_202403_1day" (date, close) VALUES (?, ?)',
                [(session, 1.0) for session in sessions],
            )

            gap = find_next_gap_date_in_table(
                conn, 'TEST_202403_1day', '1day', 'ARCA'
            )

            self.assertEqual(gap, pd.Timestamp('2024-03-12'))
        finally:
            conn.close()
