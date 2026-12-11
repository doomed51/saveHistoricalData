"""Canonical instrument-table naming for SQLite history tables."""

import re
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


def _normalize_symbol(symbol: str) -> str:
    normalized = symbol.strip().upper()
    if not normalized:
        raise ValueError('symbol must not be empty')
    return normalized


def _normalize_interval(interval: str) -> str:
    normalized = ''.join(interval.split()).lower()
    if not normalized:
        raise ValueError('interval must not be empty')
    return normalized


def _normalize_expiry(expiry: str) -> str:
    if re.fullmatch(r'[0-9]{6}(?:[0-9]{2})?', expiry) is None:
        raise ValueError('expiry must be six or eight digits (YYYYMM or YYYYMMDD)')
    return expiry


def price_history_table(symbol: str, interval: str) -> str:
    normalized_symbol = _normalize_symbol(symbol)
    normalized_interval = _normalize_interval(interval)
    return f'{normalized_symbol}_{classify_symbol(normalized_symbol)}_{normalized_interval}'


def futures_table(symbol: str, expiry: str, interval: str) -> str:
    normalized_symbol = _normalize_symbol(symbol)
    normalized_expiry = _normalize_expiry(expiry)
    normalized_interval = _normalize_interval(interval)
    return f'{normalized_symbol}_{normalized_expiry}_{normalized_interval}'


def tick_table(symbol: str) -> str:
    return f'{_normalize_symbol(symbol)}_index_ticks'


def parse_table(name: str) -> Optional[TableIdentity]:
    parts = name.split('_')
    if len(parts) != 3:
        return None
    symbol, middle, interval = parts
    if not symbol or not interval:
        return None
    if interval == 'ticks':
        if middle != 'index':
            return None
        return TableIdentity(name, 'ticks', symbol, interval, 'index', None)
    if middle in ('index', 'stock'):
        return TableIdentity(name, 'price_history', symbol, interval, middle, None)
    if re.fullmatch(r'[0-9]{6}(?:[0-9]{2})?', middle):
        return TableIdentity(name, 'price_history', symbol, interval, 'future', middle)
    return None
