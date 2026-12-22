import os
import uuid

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

    def test_workload(self, monkeypatch):
        path = f"replication_checksum_node.example.org_{uuid.uuid4().hex[:8]}"
        command = [
            yatest.common.binary_path(os.environ["YDB_TEST_PATH"]),
            "--endpoint", self.endpoint,
            "--database", self.database,
            "--path", path,
        ]
        yatest.common.execute([*command, "--duration", self.base_duration])

        # Nemesis runs the workload again on the same tables during recovery.
        monkeypatch.setenv("YDB_STRESS_EXTENDED_RETRIES", "1")
        # Each run needs time for both ADD and DROP and their follow-up checksums.
        for phase in ("prepare", "run", "run", "clean"):
            result = yatest.common.execute([*command, "--phase", phase, "--duration", "30"])
            assert not result.stderr, result.stderr

        entries = self.driver.scheme_client.list_directory(self.database).children
        assert not any(entry.name.startswith(path) for entry in entries)
