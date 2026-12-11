"""Canonical instrument-table naming for SQLite history tables."""

from dataclasses import dataclass
from typing import Literal, Optional

import config


@dataclass(frozen=True)
class TableIdentity:
    name: str
    family: Literal['price_history', 'ticks']
    symbol: str
    interval: str
    instrument_type: Literal['index', 'stock', 'future']
    expiry: Optional[str] = None


def classify_symbol(symbol: str) -> Literal['index', 'stock']:
    normalized = symbol.strip().upper()
    if normalized in config.index_symbols:
        return 'index'
    return 'stock'


def price_history_table(symbol: str, interval: str) -> str:
    normalized_symbol = symbol.strip().upper()
    normalized_interval = ''.join(interval.split()).lower()
    if not normalized_symbol:
        raise ValueError('symbol must not be empty')
    if not normalized_interval:
        raise ValueError('interval must not be empty')
    return f'{normalized_symbol}_{classify_symbol(normalized_symbol)}_{normalized_interval}'
