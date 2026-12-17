"""SQLite-backed lane state for the resident maintenance scheduler."""

import dataclasses
import datetime
import json
import os
import sqlite3
import urllib.parse

LANES = (
    'tick_latest',
    'stock_latest',
    'futures_weekly',
    'term_structure',
    'stock_prehistory',
    'futures_backfill',
    'tick_backfill',
)

TABLE_NAME = 'maintenance_state'
_COLUMNS = (
    'lane',
    'last_success_session',
    'last_attempt_session',
    'last_success_at',
    'last_attempt_at',
    'next_attempt_at',
    'attempt_count',
    'last_error',
    'details',
)


@dataclasses.dataclass
class LaneState:
    lane: str
    last_success_session: str | None = None
    last_attempt_session: str | None = None
    last_success_at: str | None = None
    last_attempt_at: str | None = None
    next_attempt_at: str | None = None
    attempt_count: int = 0
    last_error: str | None = None
    details: dict | None = None


def _iso(value):
    if value is None:
        return None
    if isinstance(value, datetime.datetime):
        return value.isoformat()
    return str(value)


def _state_from_row(row):
    if row is None:
        return None
    details = row['details']
    if details:
        try:
            details = json.loads(details)
        except (TypeError, ValueError):
            details = None
    else:
        details = None
    return LaneState(
        lane=row['lane'],
        last_success_session=row['last_success_session'],
        last_attempt_session=row['last_attempt_session'],
        last_success_at=row['last_success_at'],
        last_attempt_at=row['last_attempt_at'],
        next_attempt_at=row['next_attempt_at'],
        attempt_count=row['attempt_count'] or 0,
        last_error=row['last_error'],
        details=details,
    )


class StateStore:
    def __init__(self, path):
        self.path = path
        self._conn = None

    def initialize(self):
        if self._conn is None:
            if self.path != ':memory:':
                directory = os.path.dirname(os.path.abspath(self.path))
                if directory:
                    os.makedirs(directory, exist_ok=True)
            self._conn = sqlite3.connect(self.path)
            self._conn.row_factory = sqlite3.Row
        self._conn.execute(
            'CREATE TABLE IF NOT EXISTS %s ('
            'lane TEXT PRIMARY KEY, '
            'last_success_session TEXT, '
            'last_attempt_session TEXT, '
            'last_success_at TEXT, '
            'last_attempt_at TEXT, '
            'next_attempt_at TEXT, '
            'attempt_count INTEGER NOT NULL DEFAULT 0, '
            'last_error TEXT, '
            'details TEXT'
            ')' % TABLE_NAME
        )
        self._conn.commit()
        return self

    def close(self):
        if self._conn is not None:
            self._conn.close()
            self._conn = None

    def _connection(self):
        if self._conn is None:
            self.initialize()
        return self._conn

    def _ensure_row(self, lane):
        conn = self._connection()
        conn.execute(
            'INSERT OR IGNORE INTO %s (lane, attempt_count) VALUES (?, 0)'
            % TABLE_NAME,
            (lane,),
        )
        conn.commit()

    def get(self, lane):
        conn = self._connection()
        row = conn.execute(
            'SELECT %s FROM %s WHERE lane = ?' % (', '.join(_COLUMNS), TABLE_NAME),
            (lane,),
        ).fetchone()
        if row is None:
            return LaneState(lane=lane)
        return _state_from_row(row)

    def all(self):
        return {lane: self.get(lane) for lane in LANES}

    def record_attempt(self, lane, now, session=None):
        self._ensure_row(lane)
        fields = ['last_attempt_at = ?']
        values = [_iso(now)]
        if session is not None:
            fields.append('last_attempt_session = ?')
            values.append(session)
        values.append(lane)
        conn = self._connection()
        conn.execute(
            'UPDATE %s SET %s WHERE lane = ?' % (TABLE_NAME, ', '.join(fields)),
            values,
        )
        conn.commit()

    def record_success(
        self, lane, now, session=None, details=None, next_attempt_at=None
    ):
        self._ensure_row(lane)
        fields = [
            'last_success_at = ?',
            'attempt_count = 0',
            'last_error = NULL',
        ]
        values = [_iso(now)]
        if next_attempt_at is None:
            fields.append('next_attempt_at = NULL')
        else:
            fields.append('next_attempt_at = ?')
            values.append(_iso(next_attempt_at))
        if session is not None:
            fields.append('last_success_session = ?')
            values.append(session)
        if details is not None:
            fields.append('details = ?')
            values.append(json.dumps(details))
        values.append(lane)
        conn = self._connection()
        conn.execute(
            'UPDATE %s SET %s WHERE lane = ?' % (TABLE_NAME, ', '.join(fields)),
            values,
        )
        conn.commit()

    def record_failure(self, lane, now, error, next_attempt_at, session=None):
        self._ensure_row(lane)
        state = self.get(lane)
        fields = [
            'last_attempt_at = ?',
            'next_attempt_at = ?',
            'attempt_count = ?',
            'last_error = ?',
        ]
        values = [
            _iso(now),
            _iso(next_attempt_at),
            state.attempt_count + 1,
            None if error is None else str(error),
        ]
        if session is not None:
            fields.append('last_attempt_session = ?')
            values.append(session)
        values.append(lane)
        conn = self._connection()
        conn.execute(
            'UPDATE %s SET %s WHERE lane = ?' % (TABLE_NAME, ', '.join(fields)),
            values,
        )
        conn.commit()


def read_states_readonly(path):
    """Read every lane's state without creating the database or writing."""
    defaults = {lane: LaneState(lane=lane) for lane in LANES}
    if path == ':memory:' or not os.path.exists(path):
        return defaults
    encoded = urllib.parse.quote(
        os.path.abspath(path).replace('\\', '/'), safe='/:'
    )
    conn = None
    try:
        conn = sqlite3.connect('file:%s?mode=ro' % encoded, uri=True)
        conn.row_factory = sqlite3.Row
        exists = conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?",
            (TABLE_NAME,),
        ).fetchone()
        if exists is None:
            return defaults
        rows = conn.execute(
            'SELECT %s FROM %s' % (', '.join(_COLUMNS), TABLE_NAME)
        ).fetchall()
    except sqlite3.Error:
        return defaults
    finally:
        if conn is not None:
            conn.close()
    states = dict(defaults)
    for row in rows:
        state = _state_from_row(row)
        if state.lane in states:
            states[state.lane] = state
    return states
