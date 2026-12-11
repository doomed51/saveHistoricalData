# Table identity module — design

Date: 2026-12-11
Status: approved 2026-12-11
Scope: consolidate instrument-table naming and parsing into one deep module. No change to storage, lookup reconciliation, or collection behavior.

## 1. Intent

Instrument table names are formatted and parsed in at least nine files using two index registries. This design puts the naming convention in one module with a small interface, so readers and writers cannot disagree and a convention change has one home.

## 2. Vocabulary

Terms follow `GLOSSARY.md`: instrument table, price-history table, tick table, table identity, instrument type, futures expiry, index symbol.

The spot/futures split is recorded in `docs/adr/0001-spot-auto-classification-futures-explicit.md`.

## 3. Grammar

- Price-history, spot: `<SYMBOL>_<index|stock>_<interval>`
- Price-history, futures: `<SYMBOL>_<expiry>_<interval>`
- Tick: `<SYMBOL>_index_ticks`
- `expiry` is `YYYYMM` or `YYYYMMDD`; `interval` is lower-case with whitespace removed.
- `00-` auxiliary tables, `_corrupt_` backups, and term-structure tables (`vix_1day`) are not instrument tables.

## 4. Interface

```python
@dataclass(frozen=True)
class TableIdentity:
    name: str
    family: Literal['price_history', 'ticks']
    symbol: str
    interval: str
    instrument_type: Literal['index', 'stock', 'future']
    expiry: Optional[str] = None

def classify_symbol(symbol: str) -> Literal['index', 'stock']: ...
def price_history_table(symbol: str, interval: str) -> str: ...
def futures_table(symbol: str, expiry: str, interval: str) -> str: ...
def tick_table(symbol: str) -> str: ...
def parse_table(name: str) -> Optional[TableIdentity]: ...
```

- `classify_symbol` is case-insensitive against `config.index_symbols`; it never returns `future`.
- `price_history_table` auto-classifies spot symbols.
- `futures_table` is the only way to construct a futures name and requires an expiry.
- Constructors normalize the symbol to uppercase and the interval to lower-case without whitespace. They raise `ValueError` for an empty symbol or interval, or an expiry that is not six or eight digits.
- `parse_table` returns `None` for anything outside the grammar. For tick tables it returns `family='ticks'`, `instrument_type='index'`, `interval='ticks'`; for futures it returns `instrument_type='future'` and the expiry.
- Formatting then parsing then formatting is identity for representative names.

## 5. Registry

`config.index_symbols` becomes the only index-symbol registry. `_index` and `_indexList` are deleted after consumers migrate.

## 6. Migration

1. Add the module, `config.index_symbols`, and tests. No production consumer changes.
2. Migrate every instrument-table format and parse site, delete `_constructTableName`, `construct_legacy_table_name`, `_index`, and `_indexList`, point `interface_localDb_old` at the new module, and update `docs/architecture.md`.

## 7. Non-goals

- Collapsing `saveHistoryToDB` and `saveHistoryToDB_legacy` (a separate candidate).
- Term-structure naming, `00-` auxiliary tables, and IBKR connection handling.
- `backtest.py` is a legacy research script and is not migrated.
- No changes to lookup reconciliation, schema, or stored data.

## 8. Acceptance

- All new unit tests pass under `..\venv\Scripts\python.exe -m unittest test_table_identity -v`.
- Every non-`00-`, non-`_corrupt` instrument table in the live equity and futures databases parses and re-formats to the same name.
- `test_local_db_migration`, `test_local_db_shared`, `test_stock_split_sync`, `test_spx_tick_store`, and `test_prehistory_tracking` pass.
- No production code outside `table_identity.py` and `backtest.py` constructs a price-history or tick table name with string concatenation.
