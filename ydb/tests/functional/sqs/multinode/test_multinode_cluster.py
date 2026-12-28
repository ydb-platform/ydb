#!/usr/bin/env python
# -*- coding: utf-8 -*-
import logging
import time

import pytest
from hamcrest import assert_that, equal_to, not_none

from ydb.tests.library.common.types import Erasure

from ydb.tests.library.sqs.matchers import ReadResponseMatcher

from ydb.tests.library.sqs.test_base import (
    KikimrSqsTestBase,
    STOP_NODE_PARAMS,
    IS_FIFO_PARAMS,
    TABLES_FORMAT_PARAMS,
)


class TestSqsMultinodeCluster(KikimrSqsTestBase):
    erasure = Erasure.BLOCK_4_2
    use_in_memory_pdisks = False

    @classmethod
    def _setup_config_generator(cls):
        config_generator = super(TestSqsMultinodeCluster, cls)._setup_config_generator()
        config_generator.yaml_config['sqs_config']['masters_describer_update_time_ms'] = 1000
        config_generator.yaml_config['sqs_config']['background_metrics_update_time_ms'] = 1000
        return config_generator

    @pytest.mark.parametrize(**IS_FIFO_PARAMS)
    @pytest.mark.parametrize(**TABLES_FORMAT_PARAMS)
    def test_sqs_writes_through_each_node(self, is_fifo, tables_format):
        self._init_with_params(is_fifo, tables_format)
        self._create_queue_and_assert(self.queue_name, is_fifo=is_fifo)
        message_ids = []
        for i in range(self.cluster_nodes_count * 3):
            if is_fifo:
                group_id = str(i)
                seq_no = self.seq_no
                self.seq_no += 1
            else:
                group_id = None
                seq_no = None
            if i:
                time.sleep(0.3)
            node_index = i % self.cluster_nodes_count
            result = self._sqs_apis[node_index].send_message(self.queue_url, self._msg_body_template.format(next(self.counter)), deduplication_id=seq_no, group_id=group_id)
            assert_that(
                result, not_none()
            )
            logging.info('Message with id {} is sent to queue through node {}:{}'.format(result, self.server_fqdn, self.sqs_ports[node_index]))
            message_ids.append(result)

        self._read_messages_and_assert(
            self.queue_url, 50,
            ReadResponseMatcher().with_message_ids(message_ids),
            wait_timeout=1,
            visibility_timeout=1000
        )

    @pytest.mark.parametrize(**STOP_NODE_PARAMS)
    def test_works_after_node_loss(self, stop_node):
        self._init_with_params(tables_format=0)
        self._create_queue_and_assert(self.queue_name)
        lost_node_index = 1

        def send(node_index):
            result = self._sqs_apis[node_index].send_message(self.queue_url, self._msg_body_template.format(next(self.counter)))
            assert_that(result, not_none())

        for node_index in range(self.cluster_nodes_count):
            send(node_index)

        if stop_node:
            self.cluster.nodes[lost_node_index + 1].stop()  # nodes indices are one-based
            logging.debug('Killed node {}'.format(lost_node_index + 1))
        else:
            self._kick_tablets_from_node(lost_node_index)

        for node_index in range(self.cluster_nodes_count):
            if stop_node and node_index == lost_node_index:
                continue
            retries = 50  # the tablets of the topic may be moving from the lost node
            while True:
                retries -= 1
                try:
                    send(node_index)
                    break
                except RuntimeError:
                    if not retries:
                        raise
                    time.sleep(0.5)

    def test_tags_are_changed_through_different_nodes(self):
        self._init_with_params(tables_format=1)
        self._create_queue_and_assert(self.queue_name)

        # every node has the tags in its cache
        expected = {'key': 'value'}
        self._sqs_apis[0].tag_queue(self.queue_url, expected)
        for api in self._sqs_apis:
            assert_that(api.list_queue_tags(self.queue_url), equal_to(expected))

        for node_index in range(self.cluster_nodes_count):
            key = 'key{}'.format(node_index)
            self._sqs_apis[node_index].tag_queue(self.queue_url, {key: 'value'})
            expected[key] = 'value'
            other_node_index = (node_index + 1) % self.cluster_nodes_count
            assert_that(self._sqs_apis[other_node_index].list_queue_tags(self.queue_url), equal_to(expected))

        self._sqs_apis[0].untag_queue(self.queue_url, ['key1'])
        del expected['key1']
        assert_that(self._sqs_apis[1].list_queue_tags(self.queue_url), equal_to(expected))
