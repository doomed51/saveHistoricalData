import datetime
import os
import tempfile
import unittest
from zoneinfo import ZoneInfo

from maintenance_state import (
    LANES,
    LaneState,
    StateStore,
    read_states_readonly,
)

EASTERN = ZoneInfo('America/New_York')


class TestMaintenanceState(unittest.TestCase):
    def setUp(self):
        self._dir = tempfile.TemporaryDirectory()
        self.addCleanup(self._dir.cleanup)
        self.path = os.path.join(self._dir.name, 'state.db')
        self.store = StateStore(self.path)
        self.store.initialize()
        self.addCleanup(self.store.close)

    def test_missing_lane_returns_defaults(self):
        state = self.store.get('tick_latest')
        self.assertEqual(state.lane, 'tick_latest')
        self.assertIsNone(state.last_success_session)
        self.assertEqual(state.attempt_count, 0)

    def test_all_returns_every_lane(self):
        self.assertEqual(set(self.store.all()), set(LANES))

    def test_record_attempt_tracks_session_without_advancing_success(self):
        now = datetime.datetime(2026, 10, 21, 17, 15, tzinfo=EASTERN)
        self.store.record_attempt('tick_latest', now, session='2026-10-21')
        state = self.store.get('tick_latest')
        self.assertEqual(state.last_attempt_session, '2026-10-21')
        self.assertEqual(
            datetime.datetime.fromisoformat(state.last_attempt_at), now
        )
        self.assertIsNone(state.last_success_session)
        self.assertEqual(state.attempt_count, 0)

    def test_failure_increments_attempt_and_records_backoff(self):
        now = datetime.datetime(2026, 10, 21, 17, 15, tzinfo=EASTERN)
        next_attempt = now + datetime.timedelta(minutes=5)
        self.store.record_failure(
            'tick_latest', now, 'boom', next_attempt, session='2026-10-21'
        )
        state = self.store.get('tick_latest')
        self.assertEqual(state.attempt_count, 1)
        self.assertEqual(state.last_error, 'boom')
        self.assertEqual(state.last_attempt_session, '2026-10-21')
        self.assertEqual(
            datetime.datetime.fromisoformat(state.next_attempt_at), next_attempt
        )

        self.store.record_failure('tick_latest', now, 'again', next_attempt)
        self.assertEqual(self.store.get('tick_latest').attempt_count, 2)

    def test_success_resets_retry_state_and_keeps_details(self):
        now = datetime.datetime(2026, 10, 21, 18, 0, tzinfo=EASTERN)
        self.store.record_failure(
            'tick_latest', now, 'boom', now + datetime.timedelta(minutes=5),
            session='2026-10-21',
        )
        self.store.record_success(
            'tick_latest', now, session='2026-10-21',
            details={'verified': True},
        )
        state = self.store.get('tick_latest')
        self.assertEqual(state.last_success_session, '2026-10-21')
        self.assertEqual(state.attempt_count, 0)
        self.assertIsNone(state.next_attempt_at)
        self.assertIsNone(state.last_error)
        self.assertEqual(state.details, {'verified': True})

    def test_success_can_defer_next_attempt_for_idle_lanes(self):
        now = datetime.datetime(2026, 10, 21, 12, 0, tzinfo=EASTERN)
        later = now + datetime.timedelta(minutes=60)
        self.store.record_success(
            'stock_prehistory', now, next_attempt_at=later
        )
        state = self.store.get('stock_prehistory')
        self.assertEqual(
            datetime.datetime.fromisoformat(state.next_attempt_at), later
        )

    def test_state_survives_reopen(self):
        now = datetime.datetime(2026, 10, 21, 18, 0, tzinfo=EASTERN)
        self.store.record_success('tick_latest', now, session='2026-10-21')
        self.store.close()
        reopened = StateStore(self.path)
        reopened.initialize()
        self.addCleanup(reopened.close)
        self.assertEqual(
            reopened.get('tick_latest').last_success_session, '2026-10-21'
        )

    def test_read_states_readonly_returns_defaults_without_creating_file(self):
        missing = os.path.join(self._dir.name, 'missing.db')
        states = read_states_readonly(missing)
        self.assertEqual(set(states), set(LANES))
        self.assertIsNone(states['tick_latest'].last_success_session)
        self.assertFalse(os.path.exists(missing))

    def test_read_states_readonly_reads_stored_state(self):
        now = datetime.datetime(2026, 10, 21, 18, 0, tzinfo=EASTERN)
        self.store.record_success('tick_latest', now, session='2026-10-21')
        states = read_states_readonly(self.path)
        self.assertEqual(
            states['tick_latest'].last_success_session, '2026-10-21'
        )


if __name__ == '__main__':
    unittest.main()
