import datetime
import unittest
from zoneinfo import ZoneInfo

from maintenance_state import LaneState
from maintenance_schedule import (
    EASTERN,
    latest_nyse_session,
    retry_delay,
    retry_ready,
    select_next_work,
    stock_lane_due,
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

    def test_no_work_when_both_daily_lanes_succeeded(self):
        now = datetime.datetime(2026, 10, 21, 18, 0, tzinfo=EASTERN)
        states = {
            'tick_latest': LaneState(
                lane='tick_latest', last_success_session='2026-10-21'
            ),
            'stock_latest': LaneState(
                lane='stock_latest', last_success_session='2026-10-21'
            ),
        }
        work, _ = select_next_work(states, now)
        self.assertIsNone(work)

    def test_stock_backoff_skips_to_no_lower_work(self):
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
        self.assertIsNone(work)

    def test_missing_state_uses_defaults(self):
        now = datetime.datetime(2026, 10, 21, 17, 15, tzinfo=EASTERN)
        work, _ = select_next_work({}, now)
        self.assertEqual(work.lane, 'tick_latest')
        self.assertEqual(work.session, '2026-10-21')


if __name__ == '__main__':
    unittest.main()
