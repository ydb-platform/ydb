import unittest
from types import SimpleNamespace
from unittest.mock import Mock, patch

from ydb.tests.fq.streaming_common import common
from ydb.tests.tools.datastreams_helpers import data_plane


class TestMessageAcceptor(unittest.TestCase):
    def test_ordered_groups_can_interleave(self):
        acceptor = common.MessageAcceptor()
        acceptor.accept(['a', 'b'], ordered_group=1)
        acceptor.accept(['x', 'y'], ordered_group=2)
        acceptor.advance(['x', 'a', 'b', 'y'])
        self.assertEqual(len(acceptor), 0)

    def test_rejects_invalid_messages(self):
        for messages in (['b'], ['a', 'c'], ['a', 'a'], ['unknown']):
            with self.subTest(messages=messages):
                acceptor = common.MessageAcceptor()
                acceptor.accept(['a', 'b', 'c'])
                with self.assertRaises(AssertionError):
                    acceptor.advance(messages)

    def test_rejects_duplicate_expectations(self):
        acceptor = common.MessageAcceptor()
        acceptor.accept(['a'])
        with self.assertRaises(AssertionError):
            acceptor.accept(['a'], ordered_group=1)

    def test_append_without_restart(self):
        acceptor = common.MessageAcceptor()
        acceptor.accept(['a'])
        acceptor.advance(['a'])
        acceptor.accept(['b'])
        self.assertNotEqual(len(acceptor), 0)
        acceptor.advance(['b'])
        self.assertEqual(len(acceptor), 0)
        with self.assertRaises(AssertionError):
            acceptor.advance(['b'])

    def test_restart_allows_any_seen_suffix(self):
        for replay in ([], ['c'], ['b', 'c'], ['a', 'b', 'c']):
            with self.subTest(replay=replay):
                acceptor = common.MessageAcceptor()
                acceptor.accept(['a', 'b', 'c'])
                acceptor.advance(['a', 'b', 'c'])
                acceptor.reset()
                acceptor.accept(['d'])
                acceptor.advance(replay + ['d'])
                self.assertEqual(len(acceptor), 0)

    def test_restart_cannot_skip_unseen_messages(self):
        acceptor = common.MessageAcceptor()
        acceptor.accept(['a', 'b', 'c'])
        acceptor.advance(['a'])
        acceptor.reset()
        with self.assertRaises(AssertionError):
            acceptor.advance(['c'])

    def test_restart_cannot_move_backwards(self):
        acceptor = common.MessageAcceptor()
        acceptor.accept(['a', 'b', 'c'])
        acceptor.advance(['a', 'b', 'c'])
        acceptor.reset()
        acceptor.advance(['b', 'c'])
        acceptor.reset()
        with self.assertRaises(AssertionError):
            acceptor.advance(['a'])

    def test_replay_must_finish_even_when_other_groups_are_ready(self):
        acceptor = common.MessageAcceptor()
        acceptor.accept(['a', 'b'], ordered_group=1)
        acceptor.advance(['a', 'b'])
        acceptor.reset()
        acceptor.accept(['x'], ordered_group=2)
        acceptor.advance(['a', 'x'])
        self.assertEqual(len(acceptor), 1)
        acceptor.advance(['b'])
        self.assertEqual(len(acceptor), 0)

    def test_group_without_replay_does_not_block_completion(self):
        acceptor = common.MessageAcceptor()
        acceptor.accept(['a', 'b'], ordered_group=1)
        acceptor.advance(['a', 'b'])
        acceptor.reset()
        acceptor.accept(['x'], ordered_group=2)
        acceptor.advance(['x'])
        self.assertEqual(len(acceptor), 0)

    def test_reader_waits_for_replay_suffix(self):
        acceptor = common.MessageAcceptor()
        acceptor.accept(['a', 'b'], ordered_group=1)
        acceptor.advance(['a', 'b'])
        acceptor.reset()
        acceptor.accept(['x'], ordered_group=2)
        with patch.object(common, 'read_stream', side_effect=[['a'], ['x'], ['b']]) as reader:
            common.read_and_check_data(None, '/query', acceptor, 'endpoint', '/Root', 'consumer', 'topic')
        self.assertEqual([call.kwargs['messages_count'] for call in reader.call_args_list], [1, 2, 1])
        self.assertEqual(len(acceptor), 0)

    def test_node_exit_during_output_wait(self):
        node = Mock(pid=456)
        node.is_alive.return_value = True
        node.daemon.returncode = -9
        context = SimpleNamespace(cluster=SimpleNamespace(nodes={7: node}))
        acceptor = common.MessageAcceptor()
        acceptor.accept(['first', 'second'])

        def messages():
            yield SimpleNamespace(data=b'first')
            node.is_alive.return_value = False
            yield TimeoutError()
            yield SimpleNamespace(data=b'second')

        with patch.object(data_plane.ydb, 'Driver') as driver:
            reader = driver.return_value.topic_client.reader.return_value.__enter__.return_value
            reader.receive_message.side_effect = messages()
            with self.assertRaisesRegex(RuntimeError, r'/query.*node 7.*456.*-9'):
                common.read_and_check_data(context, '/query', acceptor, 'endpoint', '/Root', 'consumer', 'topic')
        self.assertEqual(len(acceptor), 1)

    def test_idle_reader_keeps_session_while_nodes_are_alive(self):
        node = Mock()
        node.is_alive.return_value = True
        context = SimpleNamespace(cluster=SimpleNamespace(nodes={1: node}))
        acceptor = common.MessageAcceptor()
        acceptor.accept(['first'])
        with patch.object(data_plane.ydb, 'Driver') as driver:
            reader = driver.return_value.topic_client.reader.return_value.__enter__.return_value
            reader.receive_message.side_effect = [TimeoutError(), SimpleNamespace(data=b'first')]
            common.read_and_check_data(context, '/query', acceptor, 'endpoint', '/Root', 'consumer', 'topic')
        self.assertEqual(len(acceptor), 0)
        driver.return_value.topic_client.reader.assert_called_once()
        self.assertLessEqual(reader.receive_message.call_args_list[0].kwargs['timeout'], 5)
