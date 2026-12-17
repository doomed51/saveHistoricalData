"""Bounded lane runners for the maintenance scheduler."""

import dataclasses

import app_logging
import config
import getHistoricalData as historical
import interface_localDB as db
import interface_ticks
import maintainHistoricalData_futures_v2 as futures_v2
import maintainSPXTicks as tick
import maintainTermStructure as term
from maintenance_schedule import EASTERN, latest_nyse_session

_PREPARED_WEEK = None
_PREPARED_BACKFILL = False


def reset_runner_cache():
    global _PREPARED_WEEK, _PREPARED_BACKFILL
    _PREPARED_WEEK = None
    _PREPARED_BACKFILL = False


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


def run_stock_prehistory_unit(ibkr, should_yield):
    interrupted = historical.updatePreHistoricData(
        ibkr, should_yield=should_yield, refresh_connection=False
    )
    return LaneResult(
        lane='stock_prehistory',
        status='progress' if interrupted else 'done',
    )


def run_futures_weekly_unit(ibkr, week_session, should_yield):
    global _PREPARED_WEEK
    with db.sqlite_connection(config.dbname_futures) as conn:
        if _PREPARED_WEEK != week_session:
            interrupted = futures_v2.prepare(
                conn, ibkr, should_yield=should_yield
            )
            if interrupted is True:
                return LaneResult(
                    lane='futures_weekly',
                    status='progress',
                    detail={
                        'week_session': week_session,
                        'interrupted': True,
                    },
                )
            _PREPARED_WEEK = week_session
        result = futures_v2.run_work_unit(
            conn, ibkr, active_only=True, should_yield=should_yield
        )
        if futures_v2.is_complete(conn, active_only=True):
            return LaneResult(
                lane='futures_weekly',
                status='done',
                detail={'week_session': week_session},
            )
        if result['did_work']:
            return LaneResult(
                lane='futures_weekly',
                status='progress',
                detail={
                    'week_session': week_session,
                    'tablename': result.get('tablename'),
                    'phase': result.get('phase'),
                    'interrupted': result.get('interrupted', False),
                },
            )
    return LaneResult(
        lane='futures_weekly',
        status='retry',
        error='futures active queue is not complete yet',
        detail={'week_session': week_session},
    )


def run_futures_backfill_unit(ibkr, should_yield):
    global _PREPARED_BACKFILL
    with db.sqlite_connection(config.dbname_futures) as conn:
        if not _PREPARED_BACKFILL:
            interrupted = futures_v2.prepare_backfill(
                conn, ibkr, should_yield=should_yield
            )
            if interrupted is True:
                return LaneResult(
                    lane='futures_backfill',
                    status='progress',
                    detail={'interrupted': True},
                )
            _PREPARED_BACKFILL = True
        result = futures_v2.run_work_unit(
            conn, ibkr, active_only=False, should_yield=should_yield
        )
        if futures_v2.is_complete(conn, active_only=False):
            return LaneResult(lane='futures_backfill', status='done')
        if result['did_work']:
            return LaneResult(
                lane='futures_backfill',
                status='progress',
                detail={
                    'tablename': result.get('tablename'),
                    'phase': result.get('phase'),
                    'interrupted': result.get('interrupted', False),
                },
            )
    return LaneResult(
        lane='futures_backfill',
        status='retry',
        error='expired futures queue is not complete yet',
    )


def run_term_structure():
    term.update_term_structure_data()
    return LaneResult(lane='term_structure', status='done')


def _log_tick_run_completed(command, summary, start_date=None, end_date=None):
    summary = summary or {}
    app_logging.info(
        tick.LOGGER_NAME,
        'tick.run_completed',
        'tick run completed',
        command=command,
        start_date=summary.get('start_date', start_date),
        end_date=summary.get('end_date', end_date),
        processed=summary.get('processed', 0),
        skipped=summary.get('skipped', 0),
        stopped_early=summary.get('stopped_early', False),
        status_counts=summary.get('status_counts', {}),
    )


def run_tick_backfill_unit(max_runtime_minutes, now, should_yield=None):
    if now.tzinfo is None:
        now_et = now.replace(tzinfo=EASTERN).replace(tzinfo=None)
    else:
        now_et = now.astimezone(EASTERN).replace(tzinfo=None)
    try:
        start_date, end_date = tick.default_backfill_range(now_et)
    except RuntimeError as exc:
        return LaneResult(
            lane='tick_backfill',
            status='retry',
            error=str(exc),
        )
    with tick._write_resources(config.dbname_ticks) as (tick_ib, conn, contract):
        summary = tick.run_backfill(
            tick_ib,
            conn,
            contract,
            start_date,
            end_date,
            max_runtime_minutes=max_runtime_minutes,
            should_yield=should_yield,
        ) or {}
    _log_tick_run_completed('backfill', summary, start_date, end_date)
    status_counts = summary.get('status_counts', {})
    processed = summary.get('processed', 0)
    detail = {
        'start_date': start_date,
        'end_date': end_date,
        'processed': processed,
        'stopped_early': summary.get('stopped_early', False),
        'status_counts': status_counts,
    }
    if status_counts.get('failed', 0) > 0:
        return LaneResult(
            lane='tick_backfill',
            status='retry',
            error='tick backfill failed %d session(s)' % status_counts['failed'],
            detail=detail,
        )
    if summary.get('stopped_early') or processed > 0:
        status = 'progress'
    else:
        status = 'done'
    return LaneResult(
        lane='tick_backfill',
        status=status,
        detail=detail,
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

    with tick._write_resources(config.dbname_ticks) as (tick_ib, conn, contract):
        summary = tick.run_daily(
            tick_ib, conn, contract, now_et=now_et,
            should_yield=should_yield,
        )
        status = _tick_session_status(conn, target)
    _log_tick_run_completed('daily', summary)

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
