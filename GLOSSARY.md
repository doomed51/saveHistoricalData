# Historical Market Data

This context collects historical market data from IBKR and stores it in SQLite so instrument history is queryable by table.

## Language

**Instrument table**:
A SQLite table whose name identifies one market instrument and the granularity of its history.
_Avoid_: data table, symbol table

**Price-history table**:
An **instrument table** holding OHLCV bars for one symbol. Its name carries either the symbol's spot **instrument type** or the contract's **futures expiry**, plus the interval.
_Avoid_: bars table, history table

**Instrument type**:
The classification of an instrument's history as an index, a stock, or a futures contract. Futures are identified by **futures expiry**, not by the symbol.
_Avoid_: security type, asset class

**Futures expiry**:
The six-digit `YYYYMM` or eight-digit `YYYYMMDD` last-trade-date token that distinguishes a futures **price-history table** from its spot counterpart.
_Avoid_: expiry date, contract month

**Tick table**:
An **instrument table** holding raw tick prices for one symbol.
_Avoid_: tick data, ticks

**Table identity**:
The structured meaning encoded in an **instrument table** name: its family, symbol, instrument type or futures expiry, and interval.
_Avoid_: table name, table key

**Index symbol**:
A market symbol the project classifies as an index rather than a stock.
_Avoid_: index, ticker
**Lane**:
One scheduled stream of maintenance work with its own due rule and recorded success state.
_Avoid_: job, task, pipeline

**Backfill**:
Backward historical fill of data older than the latest update: stock prehistory, expired futures contracts, and tick history.
_Avoid_: pre-historic data, historical load, initial load

**Prehistory**:
The existing stock collector's name for stock **backfill**; not used as a general term for **backfill**.
_Avoid_: pre-historic data
