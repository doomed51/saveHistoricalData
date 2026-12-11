import unittest

from table_identity import classify_symbol, futures_table, price_history_table, tick_table


class TestSpotTableIdentity(unittest.TestCase):
    def test_classify_symbol_is_case_insensitive(self):
        self.assertEqual(classify_symbol('spx'), 'index')
        self.assertEqual(classify_symbol('SPY'), 'stock')

    def test_price_history_table_normalizes_and_classifies(self):
        self.assertEqual(price_history_table(' spy ', '1 day'), 'SPY_stock_1day')
        self.assertEqual(price_history_table('vix', '1 min'), 'VIX_index_1min')

    def test_price_history_table_rejects_empty_values(self):
        with self.assertRaises(ValueError):
            price_history_table('SPY', '   ')
        with self.assertRaises(ValueError):
            price_history_table('   ', '1day')


class TestFuturesAndTickIdentity(unittest.TestCase):
    def test_vix_spot_and_futures_names_coexist(self):
        self.assertEqual(price_history_table('VIX', '1day'), 'VIX_index_1day')
        self.assertEqual(futures_table('vix', '202401', '1 day'), 'VIX_202401_1day')
        self.assertEqual(futures_table('VIX', '20240422', '1min'), 'VIX_20240422_1min')

    def test_futures_table_rejects_bad_expiry(self):
        for expiry in ('2024-01', '2024011', '202401011', 'ABCDEF', ''):
            with self.subTest(expiry=expiry), self.assertRaises(ValueError):
                futures_table('VIX', expiry, '1day')

    def test_tick_table_normalizes_symbol(self):
        self.assertEqual(tick_table('spx'), 'SPX_index_ticks')
