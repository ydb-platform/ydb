#!/usr/bin/env python
# -*- coding: utf-8 -*-

import uuid

import pytest

from ydb.tests.fq.yds.test_base import YdbTopics
from ydb.tests.fq.streaming_common.common import Kikimr, get_ydb_config


@pytest.fixture(scope='module')
def ydb_cluster(request):
    param = getattr(request, 'param', {})
    with pytest.MonkeyPatch.context() as environment:
        if 'rebalancing_timeout_ms' in param:
            environment.setenv('YDB_TEST_ROW_DISPATCHER_REBALANCING_TIMEOUT_MS', str(param['rebalancing_timeout_ms']))
        config = get_ydb_config(request)
        config.yaml_config["feature_flags"]["enable_secure_script_executions"] = False
        config.yaml_config['feature_flags']['enable_streaming_query_disposition'] = True
        if 'aggregation_compute_threads' in param:
            config.yaml_config['table_service_config'].setdefault('aggregation_config', {})[
                'aggregation_compute_threads'
            ] = param['aggregation_compute_threads']
        if param.get('distributed_compute'):
            # Match the distributed aggregation setup in KQP's unit tests.
            # Small recovery queries must have workers outside the coordinator node.
            resources = config.yaml_config['table_service_config'].setdefault('resource_manager', {})
            resources['max_non_parallel_tasks_execution_limit'] = 0
            resources['max_non_parallel_top_stage_execution_limit'] = 0
        compute_nodes = getattr(request, 'param', {}).get('compute_nodes', 2)
        cluster = Kikimr(config)
        # Negative SQL tests must expose the original error, even if it retires
        # the session. Retrying INTERNAL_ERROR can mask it with BAD_SESSION.
        cluster.ydb_client.retry_settings.retry_internal_error = False
        try:
            if compute_nodes > 2:
                cluster.cluster.register_and_start_slots(database=cluster.get_database_name(), count=compute_nodes - 2)
            cluster.wait_kqp_node_count(compute_nodes)
            yield cluster
        finally:
            cluster.stop()


@pytest.fixture
def ydb_topics(ydb_cluster):
    topics = []

    def create(name, *, partitions=1, shared=False):
        io = YdbTopics(ydb_cluster, name + '_' + uuid.uuid4().hex, partitions=partitions, shared=shared)
        topics.append(io)
        return io

    try:
        yield create
    finally:
        for io in reversed(topics):
            io.close()
