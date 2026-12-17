"""Bounded job wrappers for the maintenance scheduler."""

import dataclasses

import config
import interface_ticks
import maintainSPXTicks as tick
from maintenance_schedule import EASTERN, latest_nyse_session


@dataclasses.dataclass
class JobResult:
    lane: str
    status: str
    detail: dict = dataclasses.field(default_factory=dict)
    error: str | None = None


def _tick_session_status(conn, session):
    stored = interface_ticks.get_session(conn, config.tick_symbol, session)
    if stored is None:
        return None
    return stored.get('status')


def run_tick_latest(now, session=None):
    target = session or latest_nyse_session(now)
    if target is None:
        return JobResult(
            lane='tick_latest',
            status='retry',
            error='no completed NYSE session',
        )

    if now.tzinfo is None:
        now_et = now.replace(tzinfo=EASTERN).replace(tzinfo=None)
    else:
        now_et = now.astimezone(EASTERN).replace(tzinfo=None)

    with tick._write_resources(config.dbname_ticks) as (tick_ib, conn, contract):
        tick.run_daily(tick_ib, conn, contract, now_et=now_et)
        status = _tick_session_status(conn, target)

    if status in ('complete', 'unavailable'):
        return JobResult(
            lane='tick_latest',
            status='done',
            detail={'session': target, 'status': status},
        )
    return JobResult(
        lane='tick_latest',
        status='retry',
        error='tick session %s is %s' % (target, status),
    )
