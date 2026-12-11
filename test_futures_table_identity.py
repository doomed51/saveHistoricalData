import unittest
from datetime import date

from maintainHistoricalData_futures import _extract_last_trade_date_from_tablename


class TestExtractLastTradeDateFromTableName(unittest.TestCase):
    def test_extracts_six_digit_futures_expiry_as_first_of_month(self):
        self.assertEqual(
            _extract_last_trade_date_from_tablename('VIX_202401_1day'),
            date(2024, 1, 1),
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
