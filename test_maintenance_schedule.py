import datetime
import unittest
from zoneinfo import ZoneInfo

from maintenance_state import LaneState
from maintenance_schedule import (
    EASTERN,
    futures_lane_due,
    latest_cmes_week_session,
    latest_nyse_session,
    retry_delay,
    retry_ready,
    select_next_work,
    stock_lane_due,
    term_structure_due,
    tick_lane_due,
)


class TestSessionPrimitives(unittest.TestCase):
    def test_nyse_session_is_not_due_until_1715(self):
        self.assertEqual(
            latest_nyse_session(datetime.datetime(2026, 10, 21, 17, 14, tzinfo=EASTERN)),
            '2026-10-20',
        )
        self.assertEqual(
            latest_nyse_session(datetime.datetime(2026, 10, 21, 17, 15, tzinfo=EASTERN)),
            '2026-10-21',
        )

    def test_nyse_holiday_falls_back_to_prior_session(self):
        self.assertEqual(
            latest_nyse_session(datetime.datetime(2026, 11, 26, 17, 30, tzinfo=EASTERN)),
            '2026-11-25',
        )

    def test_weekend_uses_friday(self):
        self.assertEqual(
            latest_nyse_session(datetime.datetime(2026, 11, 28, 10, 0, tzinfo=EASTERN)),
            '2026-11-27',
        )

    def test_before_the_close_on_monday_uses_friday(self):
        self.assertEqual(
            latest_nyse_session(datetime.datetime(2026, 10, 19, 16, 0, tzinfo=EASTERN)),
            '2026-10-16',
        )

    def test_early_close_session_follows_the_same_1715_due_rule(self):
        self.assertEqual(
            latest_nyse_session(datetime.datetime(2026, 11, 27, 17, 14, tzinfo=EASTERN)),
            '2026-11-25',
        )
        self.assertEqual(
            latest_nyse_session(datetime.datetime(2026, 11, 27, 17, 15, tzinfo=EASTERN)),
            '2026-11-27',
        )

    def test_dst_does_not_change_wall_clock_due(self):
        winter = datetime.datetime(2026, 1, 12, 17, 15, tzinfo=EASTERN)
        summer = datetime.datetime(2026, 7, 13, 17, 15, tzinfo=EASTERN)
        self.assertEqual(latest_nyse_session(winter), '2026-01-12')
        self.assertEqual(latest_nyse_session(summer), '2026-07-13')


class TestFuturesWeek(unittest.TestCase):
    def test_futures_week_key_is_friday_after_1730(self):
        self.assertEqual(
            latest_cmes_week_session(
                datetime.datetime(2026, 10, 23, 17, 29, tzinfo=EASTERN)
            ),
            '2026-10-16',
        )
        self.assertEqual(
            latest_cmes_week_session(
                datetime.datetime(2026, 10, 23, 17, 30, tzinfo=EASTERN)
            ),
            '2026-10-23',
        )

    def test_futures_week_key_uses_thursday_before_good_friday(self):
        self.assertEqual(
            latest_cmes_week_session(
                datetime.datetime(2026, 4, 3, 17, 30, tzinfo=EASTERN)
            ),
            '2026-04-02',
        )

    def test_futures_week_key_holds_over_the_weekend(self):
        self.assertEqual(
            latest_cmes_week_session(
                datetime.datetime(2026, 10, 24, 10, 0, tzinfo=EASTERN)
            ),
            '2026-10-23',
        )

    def test_futures_week_key_respects_dst_wall_clock(self):
        self.assertEqual(
            latest_cmes_week_session(
                datetime.datetime(2026, 7, 17, 17, 29, tzinfo=EASTERN)
            ),
            '2026-07-10',
        )
        self.assertEqual(
            latest_cmes_week_session(
                datetime.datetime(2026, 7, 17, 17, 30, tzinfo=EASTERN)
            ),
            '2026-07-17',
        )


class TestDuePredicates(unittest.TestCase):
    def test_retry_ready_checks_next_attempt_time(self):
        now = datetime.datetime(2026, 10, 21, 17, 15, tzinfo=EASTERN)
        self.assertTrue(retry_ready(LaneState(lane='tick_latest'), now))
        self.assertFalse(
            retry_ready(
                LaneState(
                    lane='tick_latest',
                    next_attempt_at=(now + datetime.timedelta(minutes=5)).isoformat(),
                ),
                now,
            )
        )
        self.assertTrue(
            retry_ready(
                LaneState(
                    lane='tick_latest',
                    next_attempt_at=(now - datetime.timedelta(seconds=1)).isoformat(),
                ),
                now,
            )
        )

    def test_retry_delay_follows_five_step_backoff(self):
        minutes = [retry_delay(count).total_seconds() / 60 for count in range(7)]
        self.assertEqual(minutes, [5, 10, 20, 40, 60, 60, 60])

    def test_tick_due_when_latest_session_has_no_success(self):
        now = datetime.datetime(2026, 10, 21, 17, 15, tzinfo=EASTERN)
        state = LaneState(lane='tick_latest', last_success_session='2026-10-20')
        self.assertTrue(tick_lane_due(state, now))

    def test_tick_not_due_before_first_attempt_time_for_session(self):
        now = datetime.datetime(2026, 10, 21, 17, 14, tzinfo=EASTERN)
        state = LaneState(lane='tick_latest', last_success_session='2026-10-20')
        self.assertFalse(tick_lane_due(state, now))

    def test_tick_not_due_after_success_for_session(self):
        now = datetime.datetime(2026, 10, 21, 18, 0, tzinfo=EASTERN)
        state = LaneState(lane='tick_latest', last_success_session='2026-10-21')
        self.assertFalse(tick_lane_due(state, now))

    def test_tick_backoff_blocks_due_lane(self):
        now = datetime.datetime(2026, 10, 21, 17, 15, tzinfo=EASTERN)
        state = LaneState(
            lane='tick_latest',
            next_attempt_at=(now + datetime.timedelta(minutes=5)).isoformat(),
        )
        self.assertFalse(tick_lane_due(state, now))

    def test_futures_due_when_latest_week_has_no_success(self):
        now = datetime.datetime(2026, 10, 23, 17, 30, tzinfo=EASTERN)
        state = LaneState(
            lane='futures_weekly', last_success_session='2026-10-16'
        )
        self.assertTrue(futures_lane_due(state, now))

    def test_futures_not_due_before_1730_or_after_success(self):
        before = datetime.datetime(2026, 10, 23, 17, 29, tzinfo=EASTERN)
        state = LaneState(
            lane='futures_weekly', last_success_session='2026-10-16'
        )
        self.assertFalse(futures_lane_due(state, before))

        after = datetime.datetime(2026, 10, 24, 9, 0, tzinfo=EASTERN)
        state = LaneState(
            lane='futures_weekly', last_success_session='2026-10-23'
        )
        self.assertFalse(futures_lane_due(state, after))

    def test_missed_futures_week_stays_due_until_success(self):
        now = datetime.datetime(2026, 10, 24, 9, 0, tzinfo=EASTERN)
        state = LaneState(
            lane='futures_weekly', last_success_session='2026-10-16'
        )
        self.assertTrue(futures_lane_due(state, now))

    def test_futures_backoff_blocks_due_lane(self):
        now = datetime.datetime(2026, 10, 23, 17, 30, tzinfo=EASTERN)
        state = LaneState(
            lane='futures_weekly',
            next_attempt_at=(now + datetime.timedelta(minutes=5)).isoformat(),
        )
        self.assertFalse(futures_lane_due(state, now))

    def test_term_structure_waits_for_futures_week(self):
        now = datetime.datetime(2026, 10, 24, 9, 0, tzinfo=EASTERN)
        futures = LaneState(
            lane='futures_weekly', last_success_session='2026-10-23'
        )
        term = LaneState(lane='term_structure')
        self.assertTrue(term_structure_due(futures, term, now))
        self.assertFalse(
            term_structure_due(LaneState(lane='futures_weekly'), term, now)
        )

    def test_term_structure_not_due_after_success_or_during_backoff(self):
        now = datetime.datetime(2026, 10, 24, 9, 0, tzinfo=EASTERN)
        futures = LaneState(
            lane='futures_weekly', last_success_session='2026-10-23'
        )
        succeeded = LaneState(
            lane='term_structure', last_success_session='2026-10-23'
        )
        self.assertFalse(term_structure_due(futures, succeeded, now))

        backed_off = LaneState(
            lane='term_structure',
            next_attempt_at=(now + datetime.timedelta(minutes=5)).isoformat(),
        )
        self.assertFalse(term_structure_due(futures, backed_off, now))


class TestSelection(unittest.TestCase):
    def test_stock_due_on_latest_session_after_1715(self):
        now = datetime.datetime(2026, 10, 21, 17, 15, tzinfo=EASTERN)
        state = LaneState(lane='stock_latest', last_success_session='2026-10-20')
        self.assertTrue(stock_lane_due(state, now))

    def test_stock_not_due_before_first_attempt_time_or_after_success(self):
        before = datetime.datetime(2026, 10, 21, 17, 14, tzinfo=EASTERN)
        state = LaneState(lane='stock_latest', last_success_session='2026-10-20')
        self.assertFalse(stock_lane_due(state, before))

        after = datetime.datetime(2026, 10, 21, 18, 0, tzinfo=EASTERN)
        state = LaneState(lane='stock_latest', last_success_session='2026-10-21')
        self.assertFalse(stock_lane_due(state, after))

    def test_stock_backoff_blocks_due_lane(self):
        now = datetime.datetime(2026, 10, 21, 17, 15, tzinfo=EASTERN)
        state = LaneState(
            lane='stock_latest',
            next_attempt_at=(now + datetime.timedelta(minutes=5)).isoformat(),
        )
        self.assertFalse(stock_lane_due(state, now))

    def test_selects_tick_latest_with_due_session(self):
        now = datetime.datetime(2026, 10, 21, 17, 15, tzinfo=EASTERN)
        work, cursor = select_next_work({'tick_latest': LaneState(lane='tick_latest')}, now)
        self.assertEqual(work.lane, 'tick_latest')
        self.assertEqual(work.kind, 'timed')
        self.assertEqual(work.session, '2026-10-21')
        self.assertFalse(work.requires_shared_ibkr)
        self.assertEqual(cursor, 0)

    def test_tick_latest_is_selected_before_stock_latest(self):
        now = datetime.datetime(2026, 10, 21, 17, 15, tzinfo=EASTERN)
        states = {
            'tick_latest': LaneState(lane='tick_latest'),
            'stock_latest': LaneState(lane='stock_latest'),
        }
        work, _ = select_next_work(states, now)
        self.assertEqual(work.lane, 'tick_latest')

    def test_stock_latest_is_selected_after_tick_success_for_session(self):
        now = datetime.datetime(2026, 10, 21, 17, 15, tzinfo=EASTERN)
        states = {
            'tick_latest': LaneState(
                lane='tick_latest', last_success_session='2026-10-21'
            ),
            'stock_latest': LaneState(lane='stock_latest'),
        }
        work, _ = select_next_work(states, now)
        self.assertEqual(work.lane, 'stock_latest')
        self.assertEqual(work.session, '2026-10-21')
        self.assertTrue(work.requires_shared_ibkr)

    def test_tick_backoff_skips_to_stock_latest(self):
        now = datetime.datetime(2026, 10, 21, 17, 15, tzinfo=EASTERN)
        states = {
            'tick_latest': LaneState(
                lane='tick_latest',
                next_attempt_at=(now + datetime.timedelta(minutes=5)).isoformat(),
            ),
            'stock_latest': LaneState(lane='stock_latest'),
        }
        work, _ = select_next_work(states, now)
        self.assertEqual(work.lane, 'stock_latest')

    def test_both_daily_lanes_due_are_not_gated_by_each_other(self):
        now = datetime.datetime(2026, 10, 21, 17, 15, tzinfo=EASTERN)
        self.assertTrue(tick_lane_due(LaneState(lane='tick_latest'), now))
        self.assertTrue(stock_lane_due(LaneState(lane='stock_latest'), now))

    def test_idle_selected_when_all_timed_lanes_succeeded(self):
        now = datetime.datetime(2026, 10, 21, 18, 0, tzinfo=EASTERN)
        states = {
            'tick_latest': LaneState(
                lane='tick_latest', last_success_session='2026-10-21'
            ),
            'stock_latest': LaneState(
                lane='stock_latest', last_success_session='2026-10-21'
            ),
            'futures_weekly': LaneState(
                lane='futures_weekly', last_success_session='2026-10-16'
            ),
            'term_structure': LaneState(
                lane='term_structure', last_success_session='2026-10-16'
            ),
        }
        work, _ = select_next_work(states, now)
        self.assertEqual(work.lane, 'stock_prehistory')
        self.assertEqual(work.kind, 'idle')

    def test_stock_backoff_skips_to_futures_weekly(self):
        now = datetime.datetime(2026, 10, 21, 17, 15, tzinfo=EASTERN)
        states = {
            'tick_latest': LaneState(
                lane='tick_latest', last_success_session='2026-10-21'
            ),
            'stock_latest': LaneState(
                lane='stock_latest',
                next_attempt_at=(now + datetime.timedelta(minutes=5)).isoformat(),
            ),
        }
        work, _ = select_next_work(states, now)
        self.assertEqual(work.lane, 'futures_weekly')
        self.assertEqual(work.session, '2026-10-16')

    def test_priority_order_is_tick_stock_futures_term(self):
        now = datetime.datetime(2026, 10, 23, 17, 30, tzinfo=EASTERN)

        states = {
            'tick_latest': LaneState(lane='tick_latest'),
            'stock_latest': LaneState(lane='stock_latest'),
            'futures_weekly': LaneState(lane='futures_weekly'),
            'term_structure': LaneState(lane='term_structure'),
        }
        work, _ = select_next_work(states, now)
        self.assertEqual(work.lane, 'tick_latest')

        states['tick_latest'].last_success_session = '2026-10-23'
        work, _ = select_next_work(states, now)
        self.assertEqual(work.lane, 'stock_latest')

        states['stock_latest'].last_success_session = '2026-10-23'
        work, _ = select_next_work(states, now)
        self.assertEqual(work.lane, 'futures_weekly')
        self.assertEqual(work.kind, 'weekly')
        self.assertEqual(work.session, '2026-10-23')
        self.assertTrue(work.requires_shared_ibkr)

        states['futures_weekly'].last_success_session = '2026-10-23'
        work, _ = select_next_work(states, now)
        self.assertEqual(work.lane, 'term_structure')
        self.assertEqual(work.kind, 'derived')
        self.assertEqual(work.session, '2026-10-23')
        self.assertFalse(work.requires_shared_ibkr)

        states['term_structure'].last_success_session = '2026-10-23'
        work, _ = select_next_work(states, now)
        self.assertEqual(work.lane, 'stock_prehistory')
        self.assertEqual(work.kind, 'idle')

    def test_term_structure_not_selected_before_futures_success(self):
        now = datetime.datetime(2026, 10, 24, 9, 0, tzinfo=EASTERN)
        states = {
            'tick_latest': LaneState(
                lane='tick_latest', last_success_session='2026-10-23'
            ),
            'stock_latest': LaneState(
                lane='stock_latest', last_success_session='2026-10-23'
            ),
            'futures_weekly': LaneState(lane='futures_weekly'),
            'term_structure': LaneState(lane='term_structure'),
        }
        work, _ = select_next_work(states, now)
        self.assertEqual(work.lane, 'futures_weekly')

    def _completed_states(self):
        return {
            'tick_latest': LaneState(
                lane='tick_latest', last_success_session='2026-10-20'
            ),
            'stock_latest': LaneState(
                lane='stock_latest', last_success_session='2026-10-20'
            ),
            'futures_weekly': LaneState(
                lane='futures_weekly', last_success_session='2026-10-16'
            ),
            'term_structure': LaneState(
                lane='term_structure', last_success_session='2026-10-16'
            ),
        }

    def test_idle_selected_when_no_timed_lane_is_due(self):
        now = datetime.datetime(2026, 10, 21, 12, 0, tzinfo=EASTERN)
        states = self._completed_states()

        work, cursor = select_next_work(states, now)

        self.assertEqual(work.lane, 'stock_prehistory')
        self.assertEqual(work.kind, 'idle')
        self.assertIsNone(work.session)
        self.assertTrue(work.requires_shared_ibkr)
        self.assertEqual(cursor, 1)

    def test_idle_skips_blocked_lane_and_selects_next(self):
        now = datetime.datetime(2026, 10, 21, 12, 0, tzinfo=EASTERN)
        states = self._completed_states()
        states['stock_prehistory'] = LaneState(
            lane='stock_prehistory',
            next_attempt_at=(now + datetime.timedelta(minutes=5)).isoformat(),
        )

        work, cursor = select_next_work(states, now)

        self.assertEqual(work.lane, 'futures_backfill')
        self.assertEqual(work.kind, 'idle')
        self.assertTrue(work.requires_shared_ibkr)
        self.assertEqual(cursor, 2)

    def test_idle_returns_none_when_all_idle_lanes_are_blocked(self):
        now = datetime.datetime(2026, 10, 21, 12, 0, tzinfo=EASTERN)
        states = self._completed_states()
        retry_at = (now + datetime.timedelta(minutes=5)).isoformat()
        for lane in ('stock_prehistory', 'futures_backfill', 'tick_backfill'):
            states[lane] = LaneState(lane=lane, next_attempt_at=retry_at)

        work, cursor = select_next_work(states, now)

        self.assertIsNone(work)
        self.assertEqual(cursor, 0)

    def test_idle_rotation_advances_and_wraps(self):
        now = datetime.datetime(2026, 10, 21, 12, 0, tzinfo=EASTERN)
        states = self._completed_states()

        selected = []
        cursor = 0
        for _ in range(4):
            work, cursor = select_next_work(states, now, idle_cursor=cursor)
            selected.append((work.lane, work.kind, work.requires_shared_ibkr))

        self.assertEqual(
            selected,
            [
                ('stock_prehistory', 'idle', True),
                ('futures_backfill', 'idle', True),
                ('tick_backfill', 'idle', False),
                ('stock_prehistory', 'idle', True),
            ],
        )

    def test_idle_runs_between_timed_retries_and_yields_when_retry_due(self):
        now = datetime.datetime(2026, 10, 21, 17, 15, tzinfo=EASTERN)
        states = {
            'tick_latest': LaneState(
                lane='tick_latest', last_success_session='2026-10-21'
            ),
            'stock_latest': LaneState(
                lane='stock_latest',
                last_success_session='2026-10-20',
                next_attempt_at=(now + datetime.timedelta(minutes=5)).isoformat(),
            ),
            'futures_weekly': LaneState(
                lane='futures_weekly', last_success_session='2026-10-16'
            ),
            'term_structure': LaneState(
                lane='term_structure', last_success_session='2026-10-16'
            ),
        }

        work, _ = select_next_work(states, now)
        self.assertEqual(work.lane, 'stock_prehistory')

        work, _ = select_next_work(
            states, now + datetime.timedelta(minutes=5)
        )
        self.assertEqual(work.lane, 'stock_latest')

    def test_missing_state_uses_defaults(self):
        now = datetime.datetime(2026, 10, 21, 17, 15, tzinfo=EASTERN)
        work, _ = select_next_work({}, now)
        self.assertEqual(work.lane, 'tick_latest')
        self.assertEqual(work.session, '2026-10-21')


if __name__ == '__main__':
    unittest.main()
