"""Bounded lane runners for the maintenance scheduler."""

import dataclasses

import config
import getHistoricalData as historical
import interface_localDB as db
import interface_ticks
import maintainSPXTicks as tick
from maintenance_schedule import EASTERN, latest_nyse_session


@dataclasses.dataclass
class LaneResult:
    lane: str
    status: str
    detail: dict = dataclasses.field(default_factory=dict)
    error: str | None = None


def _tick_session_status(conn, session):
    stored = interface_ticks.get_session(conn, config.tick_symbol, session)
    if stored is None:
        return None
    return stored.get('status')


def _benchmark_latest_date(conn, symbol='SPX', interval='1day'):
    tablename = '%s_index_%s' % (symbol, interval)
    quoted = tablename.replace('"', '""')
    try:
        row = conn.execute(
            'SELECT MAX(date) FROM "%s"' % quoted
        ).fetchone()
    except Exception:
        return None
    if row is None or row[0] is None:
        return None
    value = str(row[0])
    return value[:10] or None


def _yield_requested(should_yield):
    return should_yield is not None and should_yield()


def run_stock_latest(ibkr, session, now=None, should_yield=None):
    historical.updateRecords(ibkr=ibkr, should_yield=should_yield)
    if _yield_requested(should_yield):
        return LaneResult(
            lane='stock_latest',
            status='progress',
            detail={'session': session, 'interrupted': True},
        )
    with db.sqlite_connection(config.dbname_stock) as conn:
        latest = _benchmark_latest_date(conn)
    if latest is None or latest < session:
        return LaneResult(
            lane='stock_latest',
            status='retry',
            error='SPX daily bar missing for %s' % session,
        )
    if _yield_requested(should_yield):
        return LaneResult(
            lane='stock_latest',
            status='progress',
            detail={'session': session, 'interrupted': True},
        )
    historical._maybe_sync_splits()
    return LaneResult(
        lane='stock_latest',
        status='done',
        detail={'session': session, 'benchmark_date': latest},
    )


def run_tick_latest(now, session=None, should_yield=None):
    target = session or latest_nyse_session(now)
    if target is None:
        return LaneResult(
            lane='tick_latest',
            status='retry',
            error='no completed NYSE session',
        )

    if now.tzinfo is None:
        now_et = now.replace(tzinfo=EASTERN).replace(tzinfo=None)
    else:
        now_et = now.astimezone(EASTERN).replace(tzinfo=None)

    tick.configure_logging(now_et=now_et)
    with tick._write_resources(config.dbname_ticks) as (tick_ib, conn, contract):
        summary = tick.run_daily(
            tick_ib, conn, contract, now_et=now_et,
            should_yield=should_yield,
        )
        status = _tick_session_status(conn, target)

    if status in ('complete', 'unavailable'):
        return LaneResult(
            lane='tick_latest',
            status='done',
            detail={'session': target, 'status': status},
        )
    if (
        (summary or {}).get('stopped_early')
        or _yield_requested(should_yield)
    ):
        return LaneResult(
            lane='tick_latest',
            status='progress',
            detail={
                'session': target,
                'status': status,
                'interrupted': True,
            },
        )
    return LaneResult(
        lane='tick_latest',
        status='retry',
        error='tick session %s is %s' % (target, status),
    )
