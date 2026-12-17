import unittest

from table_identity import (
    TableIdentity,
    classify_symbol,
    futures_table,
    parse_table,
    price_history_table,
    tick_table,
)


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


class TestParseTable(unittest.TestCase):
    def test_parses_spot_price_history(self):
        self.assertEqual(
            parse_table('AAL_stock_1min'),
            TableIdentity('AAL_stock_1min', 'price_history', 'AAL', '1min', 'stock', None),
        )
        self.assertEqual(
            parse_table('SPX_index_1day'),
            TableIdentity('SPX_index_1day', 'price_history', 'SPX', '1day', 'index', None),
        )

    def test_parses_futures_with_six_and_eight_digit_expiries(self):
        self.assertEqual(
            parse_table('VIX_202401_1day'),
            TableIdentity('VIX_202401_1day', 'price_history', 'VIX', '1day', 'future', '202401'),
        )
        self.assertEqual(
            parse_table('CL_20240422_1day'),
            TableIdentity('CL_20240422_1day', 'price_history', 'CL', '1day', 'future', '20240422'),
        )

    def test_parses_tick_table(self):
        self.assertEqual(
            parse_table('SPX_index_ticks'),
            TableIdentity('SPX_index_ticks', 'ticks', 'SPX', 'ticks', 'index', None),
        )

    def test_returns_none_for_foreign_or_malformed_tables(self):
        for name in (
            '00-lookup_symbolRecords',
            '00-tick_sessions',
            'vix_1day',
            'SPY_stock_1day_corrupt_20260101120000',
            'SPY_corrupt_20260101',
            'SPX_stock_ticks',
            'SPY_abc_1day',
        ):
            with self.subTest(name=name):
                self.assertIsNone(parse_table(name))

    def test_representative_names_round_trip(self):
        names = (
            'AAL_stock_1min',
            'SPX_index_1day',
            'VIX_202401_1day',
            'CL_20240422_1day',
            'SPX_index_ticks',
        )
        for name in names:
            with self.subTest(name=name):
                identity = parse_table(name)
                self.assertIsNotNone(identity)
                if identity.family == 'ticks':
                    rebuilt = tick_table(identity.symbol)
                elif identity.instrument_type == 'future':
                    rebuilt = futures_table(identity.symbol, identity.expiry, identity.interval)
                else:
                    rebuilt = price_history_table(identity.symbol, identity.interval)
                self.assertEqual(rebuilt, name)
