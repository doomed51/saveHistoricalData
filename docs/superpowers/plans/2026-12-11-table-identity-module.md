# Table Identity Module Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Replace duplicated instrument-table naming and parsing with one deep `table_identity` module and one canonical index-symbol registry.

**Architecture:** A pure module owns the three table grammars, normalization, index/stock classification, and parsing. Spot price-history names auto-classify from `config.index_symbols`; futures names require an explicit six- or eight-digit expiry. Production call sites migrate in a second change after the module and registry are proven.

**Tech Stack:** Python 3.12, `unittest`, SQLite, pandas.

**Spec:** `docs/superpowers/specs/2026-12-11-table-identity-module-design.md`

## Global Constraints

- Work from `F:\workbench\historicalData\saveHistoricalData`.
- Run tests with `..\venv\Scripts\python.exe -m unittest <module> -v`.
- Follow test-driven development: write or run the focused test first, then change code.
- Do not run scripts that contact IBKR or write `X:/data/ibkr`; tests use in-memory or temporary SQLite.
- Inspect `git status` before each task. Do not revert unrelated working-tree changes, especially in `config.py` and `getHistoricalData.py`.
- `test_getHistoricalData.py` and `after_hours_update_test.py` are stale and out of scope; do not repair them in this plan.
- Every commit stages only the files named in its task.

## Review Focus

- **VIX dual identity:** `VIX_index_1day` and `VIX_202401_1day` must both be representable. Tested in Task 2.
- **Expiry shapes:** six-digit `YYYYMM` and eight-digit `YYYYMMDD` are valid; anything else raises. Tested in Task 2.
- **Tick ambiguity:** `SPX_index_ticks` parses as a tick table, not price history with interval `ticks`; `SPX_stock_ticks` is foreign. Tested in Task 3.
- **Foreign tables:** `00-` tables, `_corrupt_` backups, and two-token term-structure names return `None`. Tested in Task 3.
- **Normalization:** mixed case and spaces must not create a second table name. Tested in Task 1.

---

## Change 1 — Add the module and registry; no production call sites

### Task 1: Canonical registry and spot table identity

**Files:**
- Modify: `config.py` (add `index_symbols`; leave `_index` and `_indexList` untouched)
- Create: `table_identity.py`
- Test: `test_table_identity.py`

**Interfaces:**
- Consumes: nothing.
- Produces: `config.index_symbols: list[str]`; `TableIdentity`; `classify_symbol(symbol: str) -> Literal['index', 'stock']`; `price_history_table(symbol: str, interval: str) -> str`.

- [ ] **Step 1: Write the failing tests**

```python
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
```

- [ ] **Step 2: Run the tests to verify they fail**

Run: `..\venv\Scripts\python.exe -m unittest test_table_identity -v`

Expected: FAIL with `ModuleNotFoundError: No module named 'table_identity'`.

- [ ] **Step 3: Implement the registry and module**

In `config.py`, add one list next to the existing registries, de-duplicating the repeated `NDX`:

```python
index_symbols = ['GVZ', 'INDU', 'NDX', 'VIX', 'VIX3M', 'VVIX', 'SPX', 'VIX1D', 'TSX', 'LONGVOL']
```

In `table_identity.py`, define a frozen `TableIdentity` dataclass with fields `name`, `family`, `symbol`, `interval`, `instrument_type`, `expiry=None`; `classify_symbol` checks `symbol.strip().upper()` against `config.index_symbols`; `price_history_table` normalizes the symbol to uppercase, the interval to lower-case with all whitespace removed, and emits `<symbol>_<index|stock>_<interval>`. Both an empty symbol and an empty interval raise `ValueError`.

- [ ] **Step 4: Run the tests to verify they pass**

Run: `..\venv\Scripts\python.exe -m unittest test_table_identity -v`

Expected: PASS (3 tests).

- [ ] **Step 5: Commit**

```bash
git add config.py table_identity.py test_table_identity.py
git commit -m "feat: add table identity module and canonical index registry"
```

---

### Task 2: Futures and tick constructors

**Files:**
- Modify: `table_identity.py`
- Test: `test_table_identity.py`

**Interfaces:**
- Consumes: `TableIdentity`, `classify_symbol`, `price_history_table` from Task 1.
- Produces: `futures_table(symbol: str, expiry: str, interval: str) -> str`; `tick_table(symbol: str) -> str`.

- [ ] **Step 1: Add the failing tests**

```python
from table_identity import futures_table, price_history_table, tick_table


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
```

- [ ] **Step 2: Run the tests to verify they fail**

Run: `..\venv\Scripts\python.exe -m unittest test_table_identity -v`

Expected: FAIL because `futures_table` and `tick_table` are not defined.

- [ ] **Step 3: Implement the constructors**

Add a private expiry normalizer that accepts exactly six or eight digits and raises `ValueError` otherwise. `futures_table` emits `<symbol>_<expiry>_<interval>`; `tick_table` emits `<symbol>_index_ticks`. Both reuse the symbol and interval normalization from Task 1.

- [ ] **Step 4: Run the tests to verify they pass**

Run: `..\venv\Scripts\python.exe -m unittest test_table_identity -v`

Expected: PASS (6 tests).

- [ ] **Step 5: Commit**

```bash
git add table_identity.py test_table_identity.py
git commit -m "feat: add futures and tick table constructors"
```

---

### Task 3: Parser, round-trip, and live audit

**Files:**
- Modify: `table_identity.py`
- Test: `test_table_identity.py`

**Interfaces:**
- Consumes: all constructors from Tasks 1–2.
- Produces: `parse_table(name: str) -> Optional[TableIdentity]`.

- [ ] **Step 1: Add the failing tests**

```python
from table_identity import (
    TableIdentity,
    futures_table,
    parse_table,
    price_history_table,
    tick_table,
)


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
```

- [ ] **Step 2: Run the tests to verify they fail**

Run: `..\venv\Scripts\python.exe -m unittest test_table_identity -v`

Expected: FAIL because `parse_table` is not defined.

- [ ] **Step 3: Implement the parser**

Split on `_` and require exactly three tokens. Return a tick identity only for `<symbol>_index_ticks`; return `None` for any other `_ticks` middle token. Return a spot identity for `index`/`stock` middle tokens, a futures identity for a six- or eight-digit expiry, and `None` otherwise.

- [ ] **Step 4: Run the tests to verify they pass**

Run: `..\venv\Scripts\python.exe -m unittest test_table_identity -v`

Expected: PASS (11 tests).

- [ ] **Step 5: Audit the live databases read-only**

Run this from the repo directory. It must print `failures: 0` for both databases.

```powershell
@'
import sqlite3
from table_identity import futures_table, parse_table, price_history_table, tick_table

for path in (r'X:/data/ibkr/historicalData_index.db', r'X:/data/ibkr/historicalData_futures.db'):
    con = sqlite3.connect('file:%s?mode=ro' % path, uri=True)
    names = [r[0] for r in con.execute("select name from sqlite_master where type='table'")]
    con.close()
    instrument_names = [n for n in names if not n.startswith('00-') and '_corrupt' not in n]
    failures = []
    for name in instrument_names:
        identity = parse_table(name)
        if identity is None:
            failures.append(name)
            continue
        if identity.family == 'ticks':
            rebuilt = tick_table(identity.symbol)
        elif identity.instrument_type == 'future':
            rebuilt = futures_table(identity.symbol, identity.expiry, identity.interval)
        else:
            rebuilt = price_history_table(identity.symbol, identity.interval)
        if rebuilt != name:
            failures.append(name)
    print(path, 'instrument tables:', len(instrument_names), 'failures:', len(failures))
    if failures:
        print('  examples:', failures[:10])
'@ | & '..\venv\Scripts\python.exe' -
```

- [ ] **Step 6: Commit**

```bash
git add table_identity.py test_table_identity.py
git commit -m "feat: parse instrument table identities"
```

**Change 1 checkpoint:** `table_identity` and `config.index_symbols` exist, no production module imports them yet, and `_index`/`_indexList` are still present. Get review before starting Change 2.

---

## Change 2 — Migrate call sites, delete duplicates, update docs

### Task 4: Migrate the SQLite interface and legacy shim

**Files:**
- Modify: `interface_localDB.py`
- Modify: `interface_localDb_old.py`
- Test: `test_local_db_migration.py`, `test_local_db_shared.py`

**Interfaces:**
- Consumes: `classify_symbol`, `futures_table`, `parse_table`, `price_history_table`.
- Produces: unchanged public functions in both DB modules; `_constructTableName` in the legacy shim delegates to the new module.

- [ ] **Step 1: Establish the green baseline**

Run: `..\venv\Scripts\python.exe -m unittest test_local_db_migration test_local_db_shared -v`

Expected: PASS. This is a behavior-preserving refactor; these tests are the characterization suite.

- [ ] **Step 2: Migrate naming and parsing in `interface_localDB.py`**

- Delete `_constructTableName` and `construct_legacy_table_name`.
- `getPriceHistory`, `getPriceHistory_legacy`, `saveHistoryToDB_legacy`, and `saveHistoryToDB` call `futures_table` when an expiry/last-trade month is present, otherwise `price_history_table`.
- `_update_symbol_metadata`, `_update_symbol_metadata_old`, and `insert_new_record_metadata` read symbol, interval, and expiry from `parse_table(table_name)`; if parsing returns `None`, raise `ValueError` naming the table.
- `getRecords_legacy` parses each table name, skips `None`, and builds `symbol`, `type/expiry`, and `interval` from the identity. Keep the `_addspace` formatting on the interval.
- Leave `getTable(..., is_pxhistory=True)` unchanged; it serves term-structure names and is out of scope.

- [ ] **Step 3: Point the legacy shim at the new module**

`interface_localDb_old._constructTableName(symbol, interval, lastTradeDate='')` calls `futures_table(symbol, lastTradeDate, interval)` when `lastTradeDate` is non-empty, otherwise `price_history_table(symbol, interval)`. Every other shim function keeps its current delegation.

- [ ] **Step 4: Run the tests to verify behavior is unchanged**

Run: `..\venv\Scripts\python.exe -m unittest test_local_db_migration test_local_db_shared -v`

Expected: PASS.

- [ ] **Step 5: Verify the old constructors are gone**

Run: `rg "_constructTableName|construct_legacy_table_name" interface_localDB.py interface_localDb_old.py`

Expected: only the legacy shim's `_constructTableName` definition remains in `interface_localDb_old.py`; no match in `interface_localDB.py`.

- [ ] **Step 6: Commit**

```bash
git add interface_localDB.py interface_localDb_old.py
git commit -m "refactor: route sqlite table naming through table_identity"
```

---

### Task 5: Migrate the equities collector and daily cleanup

**Files:**
- Modify: `getHistoricalData.py`
- Modify: `cleanupDailyOHLCV.py`

**Interfaces:**
- Consumes: `classify_symbol`, `futures_table`, `price_history_table`.
- Produces: unchanged script behavior; no raw table-name concatenation for price history.

- [ ] **Step 1: Replace the VIX futures construction**

At `getHistoricalData.py:217`, replace `'VIX_%s_1day' % expiry.replace('-', '')` with `futures_table('VIX', expiry.replace('-', ''), '1day')`.

- [ ] **Step 2: Replace the lookup refresh construction**

At `getHistoricalData.py:784–785`, replace the type assignment and string concatenation with `table_name = price_history_table(symbol, interval_no_space)` and `type = classify_symbol(symbol)`; pass `type` and `table_name` to `refresh_lookup_from_history`.

- [ ] **Step 3: Replace the three cleanup constructions**

At `cleanupDailyOHLCV.py:122–123`, `:218–219`, and `:394–395`, replace the `type_` assignment plus `'%s_%s_1day'` with `price_history_table(symbol, '1day')`. Keep the contract-selection check at `:321` for Task 7.

- [ ] **Step 4: Verify the raw patterns are gone**

Run: `rg "%s_%s_1day|symbol\+'_'\+type" getHistoricalData.py cleanupDailyOHLCV.py`

Expected: no matches.

- [ ] **Step 5: Run the safe verification**

Run: `..\venv\Scripts\python.exe -m unittest test_prehistory_tracking -v`
Run: `..\venv\Scripts\python.exe -m compileall getHistoricalData.py cleanupDailyOHLCV.py`

Expected: PASS and successful byte-compilation.

- [ ] **Step 6: Commit**

```bash
git add getHistoricalData.py cleanupDailyOHLCV.py
git commit -m "refactor: use table_identity in equities and cleanup flows"
```

---

### Task 6: Migrate futures maintenance

**Files:**
- Modify: `maintainHistoricalData_futures.py`
- Modify: `maintainHistoricalData_futures_v2.py`
- Test: `test_maintainHistoricalData_futures.py`

**Interfaces:**
- Consumes: `futures_table`, `parse_table`.
- Produces: unchanged futures table names and lookup metadata.

- [ ] **Step 1: Run the existing futures tests as a baseline**

Run: `..\venv\Scripts\python.exe -m unittest test_maintainHistoricalData_futures -v`

Expected: PASS.

- [ ] **Step 2: Replace futures name construction**

At `maintainHistoricalData_futures.py:169`, replace `symbol+'_'+expiry+'_'+interval.replace(' ', '')` with `futures_table(symbol, expiry, interval)`.

At `maintainHistoricalData_futures_v2.py:148` and `:190`, replace `'%s_%s_%s' % (symbol, expiry, interval.replace(' ', ''))` with `futures_table(symbol, expiry, interval)`.

- [ ] **Step 3: Replace futures name parsing**

At `maintainHistoricalData_futures.py:213`, derive `type/expiry` from `parse_table(name)`; leave the value empty when parsing returns `None`.

At `:545`, `_extract_last_trade_date_from_tablename` parses the identity and returns `identity.expiry` when the family is futures; otherwise use the existing fallback.

At `:969–972`, parse the table identity once and use `identity.symbol`, `identity.expiry`, and `identity.interval`. If parsing returns `None`, log the table name and skip it.

- [ ] **Step 4: Run the tests to verify behavior is unchanged**

Run: `..\venv\Scripts\python.exe -m unittest test_maintainHistoricalData_futures -v`

Expected: PASS.

- [ ] **Step 5: Verify no raw futures concatenation remains**

Run: `rg "symbol\+'_'\+expiry|'%s_%s_%s' % \(symbol, expiry" maintainHistoricalData_futures.py maintainHistoricalData_futures_v2.py`

Expected: no matches.

- [ ] **Step 6: Commit**

```bash
git add maintainHistoricalData_futures.py maintainHistoricalData_futures_v2.py
git commit -m "refactor: use table_identity in futures maintenance"
```

---

### Task 7: Migrate ticks and split sync; remove the duplicate registries

**Files:**
- Modify: `interface_ticks.py`
- Modify: `stock_split_sync.py`
- Modify: `config.py`
- Modify: `interface_ibkr.py`
- Modify: `getHistoricalData.py`
- Modify: `cleanupDailyOHLCV.py`
- Modify: `utils/utils_termStructureObject.py`
- Modify: `scrap.py`
- Test: `test_spx_tick_store.py`, `test_stock_split_sync.py`, `test_local_db_migration.py`, `test_local_db_shared.py`

**Interfaces:**
- Consumes: `classify_symbol`, `parse_table`, `tick_table`.
- Produces: `config.index_symbols` is the only index registry; `interface_ticks.tick_table` remains importable as the module-level name.

- [ ] **Step 1: Run the affected tests as a baseline**

Run: `..\venv\Scripts\python.exe -m unittest test_spx_tick_store test_stock_split_sync test_local_db_migration test_local_db_shared -v`

Expected: PASS.

- [ ] **Step 2: Move tick naming into the shared module**

Delete the local `tick_table` definition in `interface_ticks.py` and import `tick_table` from `table_identity`. Leave every internal call and `maintainSPXTicks.py`'s import unchanged.

- [ ] **Step 3: Replace split-sync parsing and registry use**

In `stock_split_sync.py`, replace the `name.split("_")` stock check with `parse_table(name)`; include a symbol only when `identity.family == 'price_history'` and `identity.instrument_type == 'stock'`. Replace `config._index` with `config.index_symbols`.

- [ ] **Step 4: Migrate the remaining registry consumers**

- `interface_ibkr.py`: remove `_index = config._index`; use `classify_symbol(symbol) == 'index'` at the three membership checks while preserving the `not lastTradeDate` and `type != 'future'` guards.
- `getHistoricalData.py`: remove `_index = config._index`; use `classify_symbol` at the index/stock decisions around `:364`, `:461`, `:655`, `:784`, and `:973`.
- `cleanupDailyOHLCV.py`: use `classify_symbol(symbol) == 'index'` for the IBKR contract choice at `:321`.
- `utils/utils_termStructureObject.py`: use `classify_symbol(self.symbol_underlying) == 'index'` at `:32`.
- `scrap.py`: use `config.index_symbols` for membership checks.

- [ ] **Step 5: Delete the duplicate registries**

Remove `_indexList` and `_index` from `config.py`. Run `rg "_indexList|config\._index\b" --glob "*.py"` and fix any remaining import or reference.

Expected: no matches.

- [ ] **Step 6: Run the affected tests**

Run: `..\venv\Scripts\python.exe -m unittest test_spx_tick_store test_stock_split_sync test_local_db_migration test_local_db_shared -v`

Expected: PASS.

- [ ] **Step 7: Commit**

```bash
git add interface_ticks.py stock_split_sync.py config.py interface_ibkr.py getHistoricalData.py cleanupDailyOHLCV.py utils/utils_termStructureObject.py scrap.py
git commit -m "refactor: finish table_identity migration and remove duplicate index registries"
```

---

### Task 8: Update architecture docs and run final verification

**Files:**
- Modify: `docs/architecture.md`

**Interfaces:**
- Consumes: the completed migration.
- Produces: documentation that matches the new dependency.

- [ ] **Step 1: Update the component diagram and text**

In `docs/architecture.md`, add `table_identity.py` as a shared module connected to the equities collector, futures maintenance, SQLite interface, and tick interface. Update the price-history naming paragraph at line 46 to say that `table_identity.py` constructs and parses names and that `config.index_symbols` is the only index registry. Update the tick naming sentence at line 57 to attribute `<symbol>_index_ticks` to `table_identity.py`.

- [ ] **Step 2: Run the full safe suite**

Run:

```powershell
..\venv\Scripts\python.exe -m unittest test_table_identity test_local_db_migration test_local_db_shared test_stock_split_sync test_spx_tick_store test_spx_tick_audit test_spx_tick_ingest test_spx_tick_jobs test_spx_tick_ibkr test_prehistory_tracking test_maintainHistoricalData_futures test_yfinance_splits -v
```

Expected: PASS. Do not include `test_getHistoricalData.py` or `after_hours_update_test.py`; both are known stale and out of scope.

- [ ] **Step 3: Verify the acceptance greps**

Run: `rg "_indexList|config\._index\b" --glob "*.py"`

Expected: no matches.

Run: `rg "symbol\+'_'\+.*interval|'%s_%s_%s'" getHistoricalData.py cleanupDailyOHLCV.py maintainHistoricalData_futures.py maintainHistoricalData_futures_v2.py interface_localDB.py interface_ticks.py`

Expected: no matches.

- [ ] **Step 4: Commit**

```bash
git add docs/architecture.md
git commit -m "docs: document table identity module"
```

---

## Completion Checklist

- [ ] `test_table_identity` passes with spot, futures, tick, parser, foreign-table, and round-trip coverage.
- [ ] The live read-only audit reports `failures: 0` for both equity and futures databases.
- [ ] `_index` and `_indexList` no longer exist.
- [ ] `_constructTableName` and `construct_legacy_table_name` no longer exist in `interface_localDB.py`.
- [ ] VIX spot and futures names are both produced correctly.
- [ ] The safe test suite passes.
- [ ] `docs/architecture.md` shows `table_identity.py` and the single registry.
