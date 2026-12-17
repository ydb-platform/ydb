import os

import pytest
import yatest.common

from ydb.tests.library.replication.checksum import FEATURE_FLAGS
from ydb.tests.library.stress.fixtures import StressFixture


class TestReplicationChecksumWorkload(StressFixture):
    @pytest.fixture(autouse=True)
    def setup(self):
        yield from self.setup_cluster(
            extra_feature_flags=FEATURE_FLAGS + ["enable_async_replication_schema_changes"],
            extra_grpc_services=["replication"],
        )

    def test_workload(self):
        yatest.common.execute([
            yatest.common.binary_path(os.environ["YDB_TEST_PATH"]),
            "--endpoint", self.endpoint,
            "--database", self.database,
            "--duration", self.base_duration,
        ])
