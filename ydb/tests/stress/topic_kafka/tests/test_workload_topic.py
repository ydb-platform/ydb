# -*- coding: utf-8 -*-
import os
import re

import pytest
import yatest

from ydb.tests.library.common.types import Erasure
from ydb.tests.library.stress.fixtures import StressFixture


def check_interconnect_logs(nodes):
    # A write can be retried successfully after Interconnect drops the session.
    # Check every sender, even when the workload exits with code zero.
    oversized = re.compile(rb"\bICS31\b")
    for node_id, node in nodes.items():
        path = node.ydbd_log_file_path
        with open(path, "rb") as log:
            for number, line in enumerate(log, 1):
                if oversized.search(line):
                    pytest.fail(f"Interconnect rejected an oversized event on node {node_id} "
                                f"at {path}:{number}: {line[:1024].decode(errors='replace')}")
            assert log.tell(), f"Empty ydbd log on node {node_id}: {path}"


class TestYdbTopicWorkload(StressFixture):
    @pytest.fixture(autouse=True, scope="function")
    def setup(self):
        yield from self.setup_cluster(
            # The default single-node cluster bypasses Interconnect for TabletPipe.
            nodes=3 if self.base_erasure == Erasure.NONE else None,
            use_log_files=True,
            extra_feature_flags=[
                "enable_topic_compactification_by_key",
            ],
        )

    def test(self):
        yatest.common.execute([
            yatest.common.binary_path(os.environ["YDB_WORKLOAD_PATH"]),
            "--endpoint", self.endpoint,
            "--database", self.database,
            "--duration", self.base_duration,
            "--consumers", "2",
            "--consumer-threads", "2",
            "--restart-interval", "15s",
            "--partitions", "4",
            "--write-workload", "0.01", "9000000", "2", "big_record", "1",
            "--write-workload", "8000", "45",   "1000", "small_record", "10",
            "--write-workload", "800", "4096",       "1", "medium_record", "10",
            # MESSAGE_RATE:float MESSAGE_SIZE:int KEYS_COUNT:int KEY_PREFIX:str PRODUCERS:int
        ])
        check_interconnect_logs(self.cluster.nodes)
