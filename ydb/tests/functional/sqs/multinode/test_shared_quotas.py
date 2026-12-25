#!/usr/bin/env python
# -*- coding: utf-8 -*-
import logging
import threading
import time

import pytest
from hamcrest import assert_that, greater_than_or_equal_to, less_than_or_equal_to

from ydb.tests.library.common.types import Erasure

from ydb.tests.library.sqs.test_base import KikimrSqsTestBase, IS_FIFO_PARAMS


class TestSqsSharedQueueQuotas(KikimrSqsTestBase):
    erasure = Erasure.BLOCK_4_2
    send_message_rate = 20
    min_sent_by_node = 3

    @classmethod
    def _setup_config_generator(cls):
        config_generator = super(TestSqsSharedQueueQuotas, cls)._setup_config_generator()
        # every node processes its requests by itself, so the quotas of queues are shared between the nodes
        config_generator.yaml_config['sqs_config']['enable_queue_master'] = False
        config_generator.yaml_config['sqs_config']['quoting_config'] = {
            'enable_quoting': True,
            'quota_deadline_ms': 150,
            'local_rate_limiter_config': {
                'rates': {
                    'std_send_message_rate': cls.send_message_rate,
                    'std_receive_message_rate': 1000,
                    'std_delete_message_rate': 1000,
                    'std_change_message_visibility_rate': 1000,
                    'fifo_send_message_rate': cls.send_message_rate,
                    'fifo_receive_message_rate': 1000,
                    'fifo_delete_message_rate': 1000,
                    'fifo_change_message_visibility_rate': 1000,
                    'create_objects_rate': 1000,
                    'delete_objects_rate': 1000,
                    'other_requests_rate': 1000,
                }
            }
        }
        return config_generator

    def _send_from_nodes(self, is_fifo, nodes, duration):
        sent = [0] * self.cluster_nodes_count
        unexpected_errors = []
        finish_time = time.time() + duration

        def send(node_index):
            i = 0
            while time.time() < finish_time:
                i += 1
                params = {}
                if is_fifo:
                    params = {
                        'group_id': 'group_{}'.format(node_index),
                        'deduplication_id': '{}_{}_{}'.format(node_index, i, finish_time),
                    }
                try:
                    self._sqs_apis[node_index].send_message(self.queue_url, 'data', **params)
                    sent[node_index] += 1
                except RuntimeError as err:
                    if 'ThrottlingException' not in str(err):
                        unexpected_errors.append(str(err))
                        return

        threads = [threading.Thread(target=send, args=(i,)) for i in nodes]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        assert not unexpected_errors, unexpected_errors
        logging.info('Sent by nodes: {}'.format(sent))
        return sent

    @pytest.mark.parametrize(**IS_FIFO_PARAMS)
    def test_rate_is_shared_between_nodes(self, is_fifo):
        self._init_with_params(is_fifo, tables_format=1)
        self._create_queue_and_assert(self.queue_name, is_fifo=is_fifo)
        nodes = range(self.cluster_nodes_count)
        # every node gets to know about the queue
        for i in nodes:
            self._sqs_apis[i].get_queue_attributes(self.queue_url)

        duration = 10
        sent = self._send_from_nodes(is_fifo, nodes, duration)
        # the burst of one second and the last requests
        assert_that(sum(sent), less_than_or_equal_to(self.send_message_rate * (duration + 2)))
        assert_that(sum(sent), greater_than_or_equal_to(self.send_message_rate * duration * 0.7))
        # nobody is left without quota
        assert_that(min(sent), greater_than_or_equal_to(self.min_sent_by_node), sent)

        # one node can use the whole quota
        sent = self._send_from_nodes(is_fifo, [0], duration)
        assert_that(sum(sent), less_than_or_equal_to(self.send_message_rate * (duration + 2)))
        assert_that(sum(sent), greater_than_or_equal_to(self.send_message_rate * duration * 0.7))


class TestSqsSharedQueueQuotasLowRate(TestSqsSharedQueueQuotas):
    # The rate is less than the number of nodes, so quota must not stay on a node that does not need it.
    send_message_rate = 2
    min_sent_by_node = 0  # about 3 messages per node, it is too few to check the shares
