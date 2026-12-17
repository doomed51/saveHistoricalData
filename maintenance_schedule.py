"""Pure due-time and selection logic for the maintenance scheduler."""

import dataclasses
import datetime
from zoneinfo import ZoneInfo

import pandas_market_calendars

EASTERN = ZoneInfo('America/New_York')
_NYSE = pandas_market_calendars.get_calendar('NYSE')
_CMES = pandas_market_calendars.get_calendar('CMES')
_DUE_TIME = datetime.time(17, 15)
_FUTURES_DUE_TIME = datetime.time(17, 30)
_LOOKBACK_DAYS = 21
BACKOFF_MINUTES = (5, 10, 20, 40, 60)
IDLE_LANES = ('stock_prehistory', 'futures_backfill', 'tick_backfill')


@dataclasses.dataclass(frozen=True)
class WorkItem:
    lane: str
    kind: str
    session: str | None
    requires_shared_ibkr: bool


def _as_eastern(now):
    if now.tzinfo is None:
        return now.replace(tzinfo=EASTERN)
    return now.astimezone(EASTERN)


def latest_nyse_session(now):
    now = _as_eastern(now)
    start = (now.date() - datetime.timedelta(days=_LOOKBACK_DAYS)).isoformat()
    end = (now.date() + datetime.timedelta(days=1)).isoformat()
    sessions = _NYSE.valid_days(start_date=start, end_date=end)
    latest = None
    for session in sessions:
        session_date = session.date()
        due = datetime.datetime.combine(
            session_date, _DUE_TIME, tzinfo=EASTERN
        )
        if due <= now:
            latest = session_date.isoformat()
    return latest


def latest_cmes_week_session(now):
    now = _as_eastern(now)
    start = (now.date() - datetime.timedelta(days=_LOOKBACK_DAYS)).isoformat()
    end = (now.date() + datetime.timedelta(days=1)).isoformat()
    sessions = _CMES.valid_days(start_date=start, end_date=end)
    sessions_by_week = {}
    for session in sessions:
        session_date = session.date()
        if session_date.weekday() >= 5:
            continue
        iso = session_date.isocalendar()
        key = (iso.year, iso.week)
        if key not in sessions_by_week or session_date > sessions_by_week[key]:
            sessions_by_week[key] = session_date
    latest = None
    for key in sorted(sessions_by_week):
        session_date = sessions_by_week[key]
        due = datetime.datetime.combine(
            session_date, _FUTURES_DUE_TIME, tzinfo=EASTERN
        )
        if due <= now:
            latest = session_date.isoformat()
    return latest


def retry_ready(state, now):
    if not state.next_attempt_at:
        return True
    try:
        retry_at = datetime.datetime.fromisoformat(state.next_attempt_at)
    except (TypeError, ValueError):
        return True
    retry_at = _as_eastern(retry_at)
    now = _as_eastern(now)
    return now >= retry_at


def retry_delay(attempt_count):
    index = max(0, int(attempt_count or 0))
    index = min(index, len(BACKOFF_MINUTES) - 1)
    return datetime.timedelta(minutes=BACKOFF_MINUTES[index])


def _daily_lane_due(state, now):
    session = latest_nyse_session(now)
    if session is None:
        return False
    if not retry_ready(state, now):
        return False
    return (
        state.last_success_session is None
        or state.last_success_session < session
    )


def tick_lane_due(state, now):
    return _daily_lane_due(state, now)


def stock_lane_due(state, now):
    return _daily_lane_due(state, now)


def futures_lane_due(state, now):
    session = latest_cmes_week_session(now)
    if session is None:
        return False
    if not retry_ready(state, now):
        return False
    return (
        state.last_success_session is None
        or state.last_success_session < session
    )


def term_structure_due(futures_state, term_state, now):
    session = latest_cmes_week_session(now)
    if session is None:
        return False
    if (
        futures_state is None
        or futures_state.last_success_session is None
        or futures_state.last_success_session < session
    ):
        return False
    if not retry_ready(term_state, now):
        return False
    return (
        term_state.last_success_session is None
        or term_state.last_success_session < session
    )


def select_next_work(states, now, idle_cursor=0):
    from maintenance_state import LaneState

    tick_state = states.get('tick_latest') or LaneState(lane='tick_latest')
    if tick_lane_due(tick_state, now):
        session = latest_nyse_session(now)
        if session is not None:
            return (
                WorkItem(
                    lane='tick_latest',
                    kind='timed',
                    session=session,
                    requires_shared_ibkr=False,
                ),
                idle_cursor,
            )

    stock_state = states.get('stock_latest') or LaneState(lane='stock_latest')
    if stock_lane_due(stock_state, now):
        session = latest_nyse_session(now)
        if session is not None:
            return (
                WorkItem(
                    lane='stock_latest',
                    kind='timed',
                    session=session,
                    requires_shared_ibkr=True,
                ),
                idle_cursor,
            )

    futures_state = states.get('futures_weekly') or LaneState(
        lane='futures_weekly'
    )
    if futures_lane_due(futures_state, now):
        week_session = latest_cmes_week_session(now)
        if week_session is not None:
            return (
                WorkItem(
                    lane='futures_weekly',
                    kind='weekly',
                    session=week_session,
                    requires_shared_ibkr=True,
                ),
                idle_cursor,
            )

    term_state = states.get('term_structure') or LaneState(
        lane='term_structure'
    )
    if term_structure_due(futures_state, term_state, now):
        week_session = latest_cmes_week_session(now)
        if week_session is not None:
            return (
                WorkItem(
                    lane='term_structure',
                    kind='derived',
                    session=week_session,
                    requires_shared_ibkr=False,
                ),
                idle_cursor,
            )

    for offset in range(len(IDLE_LANES)):
        lane = IDLE_LANES[(idle_cursor + offset) % len(IDLE_LANES)]
        idle_state = states.get(lane) or LaneState(lane=lane)
        if not retry_ready(idle_state, now):
            continue
        next_cursor = (idle_cursor + offset + 1) % len(IDLE_LANES)
        return (
            WorkItem(
                lane=lane,
                kind='idle',
                session=None,
                requires_shared_ibkr=lane in (
                    'stock_prehistory', 'futures_backfill'
                ),
            ),
            next_cursor,
        )
    return None, idle_cursor
