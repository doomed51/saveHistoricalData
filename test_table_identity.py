import unittest

from table_identity import classify_symbol, price_history_table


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
