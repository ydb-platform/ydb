import os
from types import SimpleNamespace
from unittest.mock import patch

import pytest
import yatest.common
import ydb

from ydb.tests.library.replication.checksum import FEATURE_FLAGS
from ydb.tests.library.stress.fixtures import StressFixture
from ydb.tests.stress.replication_checksum.workload import Workload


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

    def test_nemesis_phases(self, monkeypatch):
        monkeypatch.setenv("YDB_STRESS_EXTENDED_RETRIES", "1")
        path = "replication_checksum_node.example.org_abcd1234"

        def phase(name):
            result = yatest.common.execute([
                yatest.common.binary_path(os.environ["YDB_TEST_PATH"]),
                "--endpoint", self.endpoint, "--database", self.database,
                "--path", path, "--phase", name, "--duration", "5",
            ])
            assert not result.stderr, result.stderr

        phase("prepare")
        with ydb.QuerySessionPool(self.driver) as pool:
            client = SimpleNamespace(driver=self.driver, database=self.database, session_pool=pool)
            workload = Workload(client, client, self.endpoint, path)
            workload.target.wait_ready(self.driver)
            publish_checksum = workload.target.publish_checksum

            def lose_response(*args):
                publish_checksum(*args)
                raise ydb.ConnectionLost("Response lost after publication")

            with patch.object(workload.target, "publish_checksum", side_effect=lose_response) as request:
                assert workload.stable_check().matches
                request.assert_called_once()

            # Simulate a previous run interrupted between ADD and DROP.
            pool.execute_with_retries(f"ALTER TABLE `{workload.target.source}` ADD COLUMN extra Uint64")

        phase("run")
        phase("run")  # The recovery pass reuses the prepared tables.
        phase("clean")
        entries = self.driver.scheme_client.list_directory(self.database).children
        assert not any(entry.name.startswith(path) for entry in entries)
