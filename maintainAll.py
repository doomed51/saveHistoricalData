"""Resident maintenance scheduler entry point."""

import argparse
import contextlib
import datetime
import logging
import os
import signal
import sqlite3
import sys
import threading
import time
from zoneinfo import ZoneInfo

os.environ['NO_COLOR'] = '1'

import app_logging
import config
import interface_ibkr
from maintenance_runners import (
    run_futures_backfill_unit,
    run_futures_weekly_unit,
    run_stock_latest,
    run_stock_prehistory_unit,
    run_term_structure,
    run_tick_backfill_unit,
    run_tick_latest,
)
from maintenance_schedule import (
    EASTERN,
    IDLE_LANES,
    WorkItem,
    futures_lane_due,
    latest_cmes_week_session,
    latest_nyse_session,
    retry_delay,
    select_next_work,
    stock_lane_due,
    term_structure_due,
    tick_lane_due,
)
from maintenance_state import (
    LANES,
    LaneState,
    StateStore,
    read_states_readonly,
)
from process_lock import process_lock

POLL_SECONDS = 30
UNIT_BUDGET_MINUTES = 15
IDLE_COMPLETE_RECHECK_MINUTES = 60
CONNECTION_REFRESH_SECONDS = 30 * 60
LOG_DIR = 'logs'
_FALLBACK_STATE_DB = 'X:/data/ibkr/maintenance_state.db'
LOGGER_NAME = 'maintain_all'
_SPX_LOGGER_NAME = 'spx_ticks'
_CONFIGURED_LOGGERS = (LOGGER_NAME, _SPX_LOGGER_NAME)


def eastern_now():
    return datetime.datetime.now(EASTERN)


def _elapsed_ms(started_at):
    elapsed = (time.monotonic() - started_at) * 1000.0
    return round(max(0.0, elapsed), 3)


class ConnectionManager:
    def __init__(self, client_id=10):
        self.client_id = client_id
        self._ibkr = None
        self._connected_at = None

    def _connect(self):
        client = interface_ibkr.connect_or_raise(clientId=self.client_id)
        self._ibkr = client
        self._connected_at = time.monotonic()
        return client

    def get(self):
        if self._ibkr is None:
            return self._connect()
        if (
            self._connected_at is None
            or (time.monotonic() - self._connected_at)
            >= CONNECTION_REFRESH_SECONDS
        ):
            return self.refresh()
        return self._ibkr

    def refresh(self):
        self.invalidate()
        return self._connect()

    def invalidate(self):
        client = self._ibkr
        self._ibkr = None
        self._connected_at = None
        if client is not None:
            try:
                client.disconnect()
            except Exception as exc:
                app_logging.warn(
                    LOGGER_NAME,
                    'scheduler.disconnect_failed',
                    'IBKR disconnect failed during invalidation',
                    error_type=type(exc).__name__,
                    error=str(exc) or type(exc).__name__,
                )

    def close(self):
        self.invalidate()


def default_state_db_path():
    configured = getattr(config, 'dbname_scheduler_state', None)
    return configured or _FALLBACK_STATE_DB


def format_status(states):
    lines = []
    for lane in LANES:
        state = states.get(lane) or LaneState(lane=lane)
        lines.append(
            '%s: last_success_session=%s last_success_at=%s '
            'last_attempt_session=%s last_attempt_at=%s '
            'next_attempt_at=%s attempt_count=%d last_error=%s'
            % (
                lane,
                state.last_success_session,
                state.last_success_at,
                state.last_attempt_session,
                state.last_attempt_at,
                state.next_attempt_at,
                state.attempt_count,
                state.last_error,
            )
        )
    return '\n'.join(lines)


def default_runners(clock=eastern_now):
    return {
        'tick_latest': lambda work, ibkr, should_yield: run_tick_latest(
            clock(), work.session, should_yield=should_yield
        ),
        'stock_latest': lambda work, ibkr, should_yield: run_stock_latest(
            ibkr, work.session, should_yield=should_yield
        ),
        'futures_weekly': lambda work, ibkr, should_yield: (
            run_futures_weekly_unit(ibkr, work.session, should_yield)
        ),
        'term_structure': lambda work, ibkr, should_yield: (
            run_term_structure()
        ),
        'stock_prehistory': lambda work, ibkr, should_yield: (
            run_stock_prehistory_unit(ibkr, should_yield)
        ),
        'futures_backfill': lambda work, ibkr, should_yield: (
            run_futures_backfill_unit(ibkr, should_yield)
        ),
        'tick_backfill': lambda work, ibkr, should_yield: (
            run_tick_backfill_unit(
                UNIT_BUDGET_MINUTES, clock(), should_yield=should_yield
            )
        ),
    }


class Scheduler:
    def __init__(
        self,
        state_store,
        runners,
        connections=None,
        clock=eastern_now,
        stop=None,
        log_dir='logs',
    ):
        self.store = state_store
        self.runners = runners
        self.connections = connections
        self.clock = clock
        self.stop = stop if stop is not None else threading.Event()
        self.log_dir = log_dir
        self.idle_cursor = 0

    def step(self, now=None):
        if now is None:
            now = self.clock()
        states = self.store.all()
        work, self.idle_cursor = select_next_work(
            states, now, self.idle_cursor
        )
        if work is None:
            return None
        self._execute_work(work, now)
        return work

    def run_once(self, lane):
        now = self.clock()
        kind, requires_shared = self._lane_descriptor(lane)
        if lane in ('tick_latest', 'stock_latest'):
            session = latest_nyse_session(now)
        elif lane in ('futures_weekly', 'term_structure'):
            session = latest_cmes_week_session(now)
        else:
            session = None
        work = WorkItem(
            lane=lane,
            kind=kind,
            session=session,
            requires_shared_ibkr=requires_shared,
        )
        self._execute_work(work, now)
        return work

    def run_forever(self):
        while not self.stop.is_set():
            work = self.step()
            if work is None:
                self.stop.wait(POLL_SECONDS)

    def status_text(self):
        return format_status(self.store.all())

    @staticmethod
    def _lane_descriptor(lane):
        if lane == 'tick_latest':
            return 'timed', False
        if lane == 'stock_latest':
            return 'timed', True
        if lane == 'futures_weekly':
            return 'weekly', True
        if lane == 'term_structure':
            return 'derived', False
        if lane in IDLE_LANES:
            return 'idle', lane in ('stock_prehistory', 'futures_backfill')
        raise ValueError('unknown lane: %s' % lane)

    def _higher_priority_due(self, lane, now):
        states = self.store.all()
        tick_state = states.get('tick_latest') or LaneState(
            lane='tick_latest'
        )
        stock_state = states.get('stock_latest') or LaneState(
            lane='stock_latest'
        )
        if lane in IDLE_LANES:
            futures_state = states.get('futures_weekly') or LaneState(
                lane='futures_weekly'
            )
            term_state = states.get('term_structure') or LaneState(
                lane='term_structure'
            )
            return (
                tick_lane_due(tick_state, now)
                or stock_lane_due(stock_state, now)
                or futures_lane_due(futures_state, now)
                or term_structure_due(futures_state, term_state, now)
            )
        if lane == 'futures_weekly':
            return tick_lane_due(tick_state, now) or stock_lane_due(
                stock_state, now
            )
        return False

    def _build_should_yield(self, work, now):
        deadline = None
        if work.kind in ('idle', 'weekly'):
            deadline = now + datetime.timedelta(minutes=UNIT_BUDGET_MINUTES)

        def should_yield():
            if self.stop.is_set():
                return True
            current = self.clock()
            if self._higher_priority_due(work.lane, current):
                return True
            if deadline is not None and current >= deadline:
                return True
            return False

        return should_yield

    def _lane_log_path(self, lane, now):
        eastern = now
        if now.tzinfo is None:
            eastern = now.replace(tzinfo=EASTERN)
        else:
            eastern = now.astimezone(EASTERN)
        return os.path.join(
            self.log_dir, '%s_%s.log' % (lane, eastern.strftime('%Y%m%d'))
        )

    def _record_failure(
        self, work, now, error, *, error_type, duration_ms
    ):
        state = self.store.get(work.lane)
        next_attempt_at = now + retry_delay(state.attempt_count)
        self.store.record_failure(
            work.lane,
            now,
            error,
            next_attempt_at,
            session=work.session,
        )
        app_logging.warn(
            LOGGER_NAME,
            'scheduler.retry',
            'lane attempt failed; retry scheduled',
            lane=work.lane,
            session=work.session,
            next_attempt_at=next_attempt_at.isoformat(),
            error_type=error_type,
            error=error,
            duration_ms=duration_ms,
        )

    def _execute_work(self, work, now):
        self.store.record_attempt(work.lane, now, session=work.session)
        app_logging.info(
            LOGGER_NAME,
            'scheduler.attempt',
            'lane attempt started',
            lane=work.lane,
            session=work.session,
        )
        should_yield = self._build_should_yield(work, now)
        used_shared_connection = False
        ibkr = None
        os.makedirs(self.log_dir, exist_ok=True)
        lane_log_path = self._lane_log_path(work.lane, now)
        duration_ms = 0.0

        try:
            if work.requires_shared_ibkr:
                if self.connections is None:
                    raise RuntimeError('shared IBKR connection required')
                ibkr = self.connections.get()
                used_shared_connection = True
            with open(lane_log_path, 'a', encoding='utf-8') as lane_log, \
                    contextlib.redirect_stdout(lane_log):
                started_at = time.monotonic()
                try:
                    result = self.runners[work.lane](
                        work, ibkr, should_yield
                    )
                finally:
                    duration_ms = _elapsed_ms(started_at)
        except KeyboardInterrupt:
            raise
        except BaseException as exc:
            completed_at = self.clock()
            if used_shared_connection and self.connections is not None:
                self.connections.invalidate()
            self._record_failure(
                work,
                completed_at,
                str(exc) or exc.__class__.__name__,
                error_type=type(exc).__name__,
                duration_ms=duration_ms,
            )
            return

        completed_at = self.clock()
        details = result.detail or None
        if result.status == 'done':
            next_attempt_at = None
            if work.kind == 'idle':
                next_attempt_at = completed_at + datetime.timedelta(
                    minutes=IDLE_COMPLETE_RECHECK_MINUTES
                )
            self.store.record_success(
                work.lane,
                completed_at,
                session=work.session,
                details=details,
                next_attempt_at=next_attempt_at,
            )
            app_logging.info(
                LOGGER_NAME,
                'scheduler.success',
                'lane succeeded',
                lane=work.lane,
                session=work.session,
                duration_ms=duration_ms,
            )
        elif result.status == 'progress':
            self.store.record_success(
                work.lane, completed_at, session=None, details=details
            )
            app_logging.info(
                LOGGER_NAME,
                'scheduler.progress',
                'lane made progress',
                lane=work.lane,
                duration_ms=duration_ms,
            )
        elif result.status == 'retry':
            if used_shared_connection and self.connections is not None:
                self.connections.invalidate()
            self._record_failure(
                work,
                completed_at,
                result.error or 'retry',
                error_type='retry',
                duration_ms=duration_ms,
            )
        else:
            if used_shared_connection and self.connections is not None:
                self.connections.invalidate()
            self._record_failure(
                work,
                completed_at,
                'unknown lane status: %s' % result.status,
                error_type='unknown_status',
                duration_ms=duration_ms,
            )


@contextlib.contextmanager
def _scheduler_logging():
    loggers = [
        logging.getLogger(name) for name in _CONFIGURED_LOGGERS
    ]
    previous_handlers = {
        id(logger): list(logger.handlers) for logger in loggers
    }
    app_logging.configure(
        os.path.join(LOG_DIR, 'maintain_all.log'),
        *_CONFIGURED_LOGGERS,
    )
    try:
        yield
    finally:
        installed = []
        for logger in loggers:
            old_handlers = previous_handlers[id(logger)]
            for handler in list(logger.handlers):
                if any(handler is old for old in old_handlers):
                    continue
                logger.removeHandler(handler)
                if not any(handler is seen for seen in installed):
                    installed.append(handler)
        for handler in installed:
            try:
                handler.close()
            except Exception:
                pass


def _emit_started(command, lane, state_path):
    fields = {
        'command': command,
        'state_db': state_path,
        'pid': os.getpid(),
    }
    if lane is not None:
        fields['lane'] = lane
    app_logging.info(
        LOGGER_NAME,
        'scheduler.started',
        'scheduler started',
        **fields,
    )


def _emit_stopped(command, stop_reason, started_at):
    app_logging.info(
        LOGGER_NAME,
        'scheduler.stopped',
        'scheduler stopped',
        command=command,
        stop_reason=stop_reason,
        uptime_ms=_elapsed_ms(started_at),
    )


def _install_stop_handlers(stop):
    previous = {}

    def _handler(signum, frame):
        stop.set()

    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            previous[sig] = signal.getsignal(sig)
            signal.signal(sig, _handler)
        except (ValueError, OSError, AttributeError):
            pass
    return previous


def _restore_stop_handlers(previous):
    for sig, handler in previous.items():
        try:
            signal.signal(sig, handler)
        except (ValueError, OSError, AttributeError):
            pass


def _build_parser():
    parser = argparse.ArgumentParser(description='Maintenance scheduler')
    parser.add_argument(
        'command', nargs='?', choices=('run',), default='run'
    )
    group = parser.add_mutually_exclusive_group()
    group.add_argument('--once', choices=LANES, metavar='LANE')
    group.add_argument('--status', action='store_true')
    parser.add_argument('--state-db', default=None)
    return parser


def main(argv=None):
    args = _build_parser().parse_args(argv)
    state_path = args.state_db or default_state_db_path()

    if args.status:
        print(format_status(read_states_readonly(state_path)))
        return 0

    command = 'once' if args.once else 'run'
    clock = eastern_now
    stop = threading.Event()
    started = False
    started_at = None
    try:
        with _scheduler_logging():
            try:
                with process_lock(state_path + '.lock'):
                    store = StateStore(state_path)
                    connections = ConnectionManager()
                    try:
                        store.initialize()
                        scheduler = Scheduler(
                            store,
                            default_runners(clock),
                            connections=connections,
                            clock=clock,
                            stop=stop,
                            log_dir=LOG_DIR,
                        )
                        started_at = time.monotonic()
                        _emit_started(command, args.once, state_path)
                        started = True
                        if args.once:
                            scheduler.run_once(args.once)
                            stop_reason = 'completed'
                        else:
                            previous = _install_stop_handlers(stop)
                            try:
                                scheduler.run_forever()
                            finally:
                                _restore_stop_handlers(previous)
                            stop_reason = (
                                'signal' if stop.is_set() else 'completed'
                            )
                        _emit_stopped(command, stop_reason, started_at)
                    finally:
                        connections.close()
                        store.close()
            except KeyboardInterrupt:
                if started:
                    _emit_stopped(
                        command, 'keyboard_interrupt', started_at
                    )
                return 0
            except (RuntimeError, OSError, sqlite3.Error) as exc:
                app_logging.error(
                    LOGGER_NAME,
                    'scheduler.startup_failed',
                    'scheduler startup failed',
                    exception=exc,
                    command=command,
                )
                return 1
    except KeyboardInterrupt:
        return 0
    except (RuntimeError, OSError, sqlite3.Error) as exc:
        app_logging.error(
            LOGGER_NAME,
            'scheduler.startup_failed',
            'scheduler startup failed',
            exception=exc,
            command=command,
        )
        return 1
    return 0


if __name__ == '__main__':
    sys.exit(main())
