# -*- coding: utf-8 -*-
import os
import pytest
import yatest

from ydb.tests.library.common.types import Erasure
from ydb.tests.library.stress.fixtures import StressFixture
from ydb.tests.library.harness.util import LogLevels
import logging

logger = logging.getLogger(__name__)


class TestYdbWorkload(StressFixture):
    @pytest.fixture(autouse=True, scope="function")
    def setup(self):
        yield from self.setup_cluster(
            erasure=Erasure.MIRROR_3_DC,
            extra_feature_flags={
                "enable_external_data_sources": True,
                "enable_streaming_queries": True,
                "enable_streaming_queries_counters": True,
                "enable_topics_sql_io_operations": True,
                "enable_dq_source_stream_lookup_join_fullscan": True,
                "enable_dq_source_stream_lookup_join_shuffle_mode": True,
                "enable_dq_source_stream_lookup_join_local_lookups": True,
            },
            additional_log_configs={
                'KQP_COMPUTE': LogLevels.DEBUG,
                'STREAMS_CHECKPOINT_COORDINATOR': LogLevels.DEBUG,
                'STREAMS_STORAGE_SERVICE': LogLevels.DEBUG,
                'FQ_ROW_DISPATCHER': LogLevels.DEBUG,
                'KQP_PROXY': LogLevels.DEBUG,
                'KQP_EXECUTER': LogLevels.DEBUG,
            },
            table_service_config={
                "enable_dq_source_stream_lookup_join": True,
                "enable_watermarks": True,
                "enable_watermarks_advanced": True,
            },
        )

    def test(self):
        logger.info("TestYdbWorkload::start test")
        cmd = [
            yatest.common.binary_path(os.getenv("YDB_TEST_PATH")),
            "--streamlookup",
            "--endpoint",
            f"localhost:{self.cluster.nodes[1].port}",
            "--database",
            self.database,
            "--duration",
            self.base_duration,
            "--partitions-count",
            "10",
            "--prefix",
            "streaming_stress",
        ]
        nodes = self.cluster.slots or self.cluster.nodes
        for node in nodes.values():
            cmd.extend(["--monitoring-endpoint", f"http://localhost:{node.mon_port}"])
        yatest.common.execute(cmd, wait=True)
