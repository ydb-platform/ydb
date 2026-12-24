import unittest
from types import SimpleNamespace
from unittest.mock import Mock, patch

from ydb.tests.library.common.delayed import wait_tablets_are_active
from ydb.tests.library.common.types import TabletStates


class TestWaitTabletsAreActive(unittest.TestCase):
    tablet_id = 123

    def setUp(self):
        self.now = 0.0
        self.clock = patch('ydb.tests.library.common.delayed.time.time', side_effect=lambda: self.now)
        self.sleep = patch('ydb.tests.library.common.wait_for.time.sleep', side_effect=self.advance_time)
        self.clock.start()
        self.sleep.start()
        self.addCleanup(self.clock.stop)
        self.addCleanup(self.sleep.stop)

    def advance_time(self, seconds):
        self.now += seconds

    def client(self, *states):
        return Mock(tablet_state=Mock(side_effect=[
            SimpleNamespace(TabletStateInfo=[
                SimpleNamespace(TabletId=self.tablet_id, State=state)
            ])
            for state in states
        ]))

    def test_success_does_not_query_again(self):
        client = self.client(TabletStates.Active, TabletStates.ResolveStateStorage, TabletStates.Active)

        wait_tablets_are_active(client, [self.tablet_id])

        client.tablet_state.assert_called_once_with(tablet_ids=[self.tablet_id])
        self.assertEqual(self.now, 0)

    def test_retries_until_active(self):
        client = self.client(TabletStates.ResolveStateStorage, TabletStates.ResolveStateStorage, TabletStates.Active)

        wait_tablets_are_active(client, [self.tablet_id])

        self.assertEqual(client.tablet_state.call_count, 3)
        self.assertGreater(self.now, 0)

    def test_timeout_uses_last_poll_without_fresh_query(self):
        client = self.client(TabletStates.Created, TabletStates.ResolveStateStorage, TabletStates.Active)

        with self.assertRaisesRegex(AssertionError, r'1 tablet\(s\).*\(123: 1\).*Additional info test'):
            wait_tablets_are_active(client, [self.tablet_id], timeout_seconds=0.5, details='test')

        self.assertEqual(client.tablet_state.call_count, 2)

    def test_zero_timeout_accepts_active_tablet(self):
        client = self.client(TabletStates.Active)

        wait_tablets_are_active(client, [self.tablet_id], timeout_seconds=0)

        self.assertEqual(client.tablet_state.call_count, 1)

    def test_zero_timeout_rejects_inactive_tablet(self):
        client = self.client(TabletStates.ResolveStateStorage, TabletStates.Active)

        with self.assertRaises(AssertionError):
            wait_tablets_are_active(client, [self.tablet_id], timeout_seconds=0)

        self.assertEqual(client.tablet_state.call_count, 1)

    def test_custom_active_states(self):
        client = self.client(TabletStates.Discover)

        wait_tablets_are_active(client, [self.tablet_id], timeout_seconds=0,
                                active_states=(TabletStates.Active, TabletStates.Discover))

        self.assertEqual(client.tablet_state.call_count, 1)
