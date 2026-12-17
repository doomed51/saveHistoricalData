# Historical Market Data

This context collects historical market data from IBKR and stores it in SQLite so instrument history is queryable by table.

## Language

**Lane**:
One scheduled stream of maintenance work with its own due rule and recorded success state.
_Avoid_: job, task, pipeline

**Backfill**:
Backward historical fill of data older than the latest update: stock prehistory, expired futures contracts, and tick history.
_Avoid_: pre-historic data, historical load, initial load

**Prehistory**:
The existing stock collector's name for stock **backfill**; not used as a general term for **backfill**.
_Avoid_: pre-historic data
