# Spot price-history tables auto-classify; futures require an explicit expiry

Instrument table names encode either a spot instrument type or a futures expiry. We decided that `price_history_table(symbol, interval)` classifies a spot symbol as `index` or `stock` from `config.index_symbols`, while `futures_table(symbol, expiry, interval)` always takes an explicit six- or eight-digit expiry; `parse_table` recognizes futures from that token. A symbol alone cannot choose the family: VIX legitimately has both `VIX_index_1day` and `VIX_20231018_1min`, so expiry-aware symbol classification would make one of them unrepresentable.

## Considered Options

- **Expiry-aware `classify_symbol`**: rejected because it makes futures a property of the symbol and lets a caller construct a futures table without a contract.
- **Explicit instrument type at every call site**: rejected because it repeats the registry decision and lets callers disagree with `config.index_symbols`.

## Consequences

- Futures callers must supply a `YYYYMM` or `YYYYMMDD` expiry; the module raises `ValueError` otherwise.
- `classify_symbol` returns only `index` or `stock`; no code path infers `future` from a symbol.
- `parse_table` returns `None` for non-instrument tables such as `00-` auxiliaries and term-structure tables.
