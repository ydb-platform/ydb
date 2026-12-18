import os
import threading
import time
from types import SimpleNamespace
from unittest.mock import Mock, patch

import pytest
import yatest.common
import ydb

from ydb.tests.library.replication.checksum import FEATURE_FLAGS, StatusIds
from ydb.tests.library.stress.fixtures import StressFixture
from ydb.tests.stress.replication_checksum import workload as workload_module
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

            with (
                patch.object(pool, "acquire", side_effect=[ydb.ConnectionLost("No connection"), pool.acquire(5)]),
                patch.object(workload.target, "publish_checksum", wraps=publish_checksum) as request,
            ):
                assert workload.stable_check().matches
                request.assert_called_once()

            def lose_response(*args, **kwargs):
                publish_checksum(*args, **kwargs)
                raise ydb.ConnectionLost("Response lost after publication")

            with patch.object(workload.target, "publish_checksum", side_effect=lose_response) as request:
                assert workload.stable_check().matches
                request.assert_called_once()

            # Interrupt a run between ADD and DROP without waiting for its last comparison.
            pool.execute_with_retries(f"ALTER TABLE `{workload.target.source}` ADD COLUMN extra Uint64")
            with pool.checkout(timeout=5) as session:
                publish_checksum(session, "Sha256")

        phase("run")
        phase("run")  # The recovery pass reuses the prepared tables.
        phase("clean")
        # A partial prepare can leave only the source. Cleanup can also be retried.
        with ydb.QuerySessionPool(self.driver) as pool:
            pool.execute_with_retries(f"CREATE TABLE `{self.database}/{path}_source` (id Uint64, PRIMARY KEY (id))")
        phase("clean")
        phase("clean")
        entries = self.driver.scheme_client.list_directory(self.database).children
        assert not any(entry.name.startswith(path) for entry in entries)


@pytest.fixture
def workload():
    return Workload(Mock(database="/Source"), Mock(database="/Destination"), "localhost:2135", "test")


def test_resume_drains_checkpoint_still_in_cdc(workload, monkeypatch):
    monkeypatch.setattr(workload_module.uuid, "uuid4", lambda: SimpleNamespace(hex="new"))
    pending = SimpleNamespace(status=StatusIds.STATUS_CODE_UNSPECIFIED)
    completed = SimpleNamespace(status=StatusIds.SUCCESS, last_results=[SimpleNamespace(matches=True)])
    workload.target.wait_ready = Mock()
    workload.target.wait_attempt = Mock(return_value=completed)
    # Until the fresh marker arrives the old process's checkpoint is invisible.
    read = workload.dst.session_pool.execute_with_retries
    read.side_effect = [(SimpleNamespace(rows=[SimpleNamespace(value=value)]),) for value in ("old", "new")]
    workload.target.status = lambda: pending if read.call_count == 2 else completed
    workload.verify = Mock()
    workload.resume()
    workload.target.wait_attempt.assert_called_once_with(pending)
    workload.verify.assert_called_once()


def test_cleanup_after_mismatch(workload):
    workload.resume = Mock(side_effect=AssertionError("mismatched comparison"))
    with pytest.raises(AssertionError, match="mismatched comparison"):
        workload.run(1, phase="clean")
    workload.dst.query.assert_called_once_with(f"DROP ASYNC REPLICATION `{workload.target.replication}` CASCADE", True)
    workload.src.drop_table.assert_called_once_with(workload.target.source)


@pytest.mark.parametrize("pending", [False, True])
def test_stop_after_race(workload, monkeypatch, pending):
    # Hold a publication open until ALTER, or let every check complete between polls.
    published = threading.Event()
    altered = threading.Event()
    previous = SimpleNamespace(status=StatusIds.SUCCESS)
    observed = SimpleNamespace(status=StatusIds.STATUS_CODE_UNSPECIFIED if pending else StatusIds.SUCCESS, new=True)
    workload.target.status = lambda **kwargs: observed if published.is_set() else previous
    workload.target.wait_result = Mock()
    workload.prepare = Mock()
    workload.verify = Mock()
    workload.writes = [1, 1]

    def publish_checksum(algorithm, deadline):
        assert 0 < deadline - time.monotonic() < 90
        published.set()
        if pending:
            assert altered.wait(5)
        return Mock()

    def execute(query, deadline):
        if "ALTER TABLE" in query:
            altered.set()
            if workload.alters == 2:
                workload.stop.set()

    def stable_check(*, deadline):
        published.clear()
        altered.clear()

    def describe_table(driver, path):
        columns = [SimpleNamespace(name="extra")] if workload.alters % 2 else []
        return SimpleNamespace(columns=columns)

    workload.stable_check = Mock(side_effect=stable_check)
    workload.publish_checksum = publish_checksum
    workload.race_query = execute
    monkeypatch.setattr(workload_module, "describe_table", describe_table)
    monkeypatch.setattr(workload_module, "run_thread_workloads", lambda *_: workload.check_loop())
    workload.run(1)
    assert workload.alters == workload.stable_check.call_count == 3
    assert workload.pending == (3 if pending else 0)
    workload.verify.assert_called_once()
