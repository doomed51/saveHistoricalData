"""Focused tests for db_utils table-identity helpers."""

import os
import sqlite3
import tempfile
import unittest

import db_utils


class TestDropTablesWithMalformedExpiry(unittest.TestCase):
    def test_drops_only_invalid_numeric_expiries(self):
        conn = sqlite3.connect(':memory:')
        try:
            surviving = (
                'VIX_202401_1day',
                'CL_20240422_1day',
                'SPY_stock_1day',
                'SPX_index_ticks',
                'vix_1day',
            )
            dropped = (
                'CL_2024_1day',
                'CL_2024011_1day',
                'CL_202401011_1day',
            )
            for table in surviving + dropped:
                conn.execute('CREATE TABLE "%s" (date TEXT)' % table)

            db_utils.drop_tables_with_malformed_expiry(conn)

            remaining = {
                row[0]
                for row in conn.execute(
                    "SELECT name FROM sqlite_master WHERE type='table'"
                )
            }
            self.assertEqual(remaining, set(surviving))
        finally:
            conn.close()


class TestRestoreName(unittest.TestCase):
    def test_restores_spot_and_futures_names(self):
        conn = sqlite3.connect(':memory:')
        try:
            conn.execute(
                'CREATE TABLE "00-lookup_symbolRecords" ('
                'name TEXT, symbol TEXT, type TEXT, interval TEXT, '
                'lastTradeDate TEXT, numMissingBusinessDays INTEGER, firstRecordDate TEXT)'
            )
            conn.executemany(
                'INSERT INTO "00-lookup_symbolRecords" '
                '(name, symbol, type, interval, lastTradeDate, numMissingBusinessDays, firstRecordDate) '
                'VALUES (?, ?, ?, ?, ?, ?, ?)',
                [
                    ('', 'SPY', 'stock', '1day', None, 5, '2024-01-01'),
                    ('', 'CL', 'future', '1day', '202401', 3, '2024-01-01'),
                    ('', 'VIX', 'future', '1day', '202403', 2, '2024-01-01'),
                ],
            )

            db_utils.restoreName(conn)

            rows = conn.execute(
                'SELECT name, symbol, type, interval, lastTradeDate '
                'FROM "00-lookup_symbolRecords" ORDER BY name'
            ).fetchall()
            self.assertEqual(
                rows,
                [
                    ('CL_202401_1day', 'CL', 'future', '1day', '202401'),
                    ('SPY_stock_1day', 'SPY', 'stock', '1day', None),
                    ('VIX_202403_1day', 'VIX', 'future', '1day', '202403'),
                ],
            )
        finally:
            conn.close()

    def test_restores_legacy_expiry_stored_in_type_column(self):
        conn = sqlite3.connect(':memory:')
        try:
            conn.execute(
                'CREATE TABLE "00-lookup_symbolRecords" ('
                'name TEXT, symbol TEXT, type TEXT, interval TEXT, '
                'numMissingBusinessDays INTEGER, firstRecordDate TEXT)'
            )
            conn.execute(
                'INSERT INTO "00-lookup_symbolRecords" '
                '(name, symbol, type, interval, numMissingBusinessDays, firstRecordDate) '
                'VALUES (?, ?, ?, ?, ?, ?)',
                ('', 'CL', '202401', '1day', 3, '2024-01-01'),
            )

            db_utils.restoreName(conn)

            name = conn.execute(
                'SELECT name FROM "00-lookup_symbolRecords"'
            ).fetchone()[0]
            self.assertEqual(name, 'CL_202401_1day')
        finally:
            conn.close()


class TestGenerateSubsetOfDb(unittest.TestCase):
    def test_lookup_uses_identity_and_skips_unparseable_tables(self):
        conn = sqlite3.connect(':memory:')
        try:
            for table in ('SPY_stock_1day', 'SPY_stock_1min', 'vix_1day'):
                conn.execute('CREATE TABLE "%s" (date TEXT, close REAL)' % table)

            with tempfile.TemporaryDirectory() as temp_dir:
                subset_path = os.path.join(temp_dir, 'subset.db')
                db_utils.generate_subset_of_db(conn, subset_path, '1min', '1day')

                subset = sqlite3.connect(subset_path)
                try:
                    lookup = subset.execute(
                        'SELECT name, symbol, type, interval '
                        'FROM "00-lookup_symbolRecords" ORDER BY name'
                    ).fetchall()
                    self.assertEqual(
                        lookup,
                        [
                            ('SPY_stock_1day', 'SPY', 'stock', '1day'),
                            ('SPY_stock_1min', 'SPY', 'stock', '1min'),
                        ],
                    )
                finally:
                    subset.close()
        finally:
            conn.close()


if __name__ == '__main__':
    unittest.main()
