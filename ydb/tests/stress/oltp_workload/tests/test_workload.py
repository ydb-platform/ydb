# -*- coding: utf-8 -*-
import json
import os
import signal
import subprocess
import threading
import time
from contextlib import suppress

import pytest
import yatest.common

from ydb.tests.stress.oltp_workload.workload import WorkloadRunner
from ydb.tests.stress.oltp_workload.workload.type.secondary_index import WorkloadConfig, WorkloadSecondaryIndex
from ydb.tests.stress.oltp_workload.workload.type.secondary_index_schema import FIXED_SCHEMAS
from ydb.tests.stress.common.instrumented_client import InstrumentedYdbClient
from ydb.tests.library.stress.fixtures import StressFixture
from ydb.tests.library.harness.util import LogLevels


class TestYdbWorkload(StressFixture):
    @pytest.fixture
    def idx_test_path(self):
        return yatest.common.binary_path("ydb/tests/tools/idx_test/idx_test")

    @staticmethod
    def _feature_flags():
        return {
            "enable_parameterized_decimal": True,
            "enable_table_datetime64": True,
            "enable_vector_index": True,
            "enable_vector_index_ttl": True,
            "enable_fulltext_index": True,
            "enable_fulltext_index_prefix": True,
            "enable_fulltext_index_row_id": True,
            "enable_compact_fulltext_index": True,
            "enable_fulltext_index_ttl": True,
            "enable_add_unique_index": True,
            "enable_json_index": True,
            "enable_json_index_auto_select": True,
        }

    @pytest.fixture
    def expression_columns_enabled(self):
        return bool(int(yatest.common.get_param("stress_column_expressions", default="1")))

    @pytest.fixture(scope="function")
    def setup_common(self, expression_columns_enabled):
        flags = self._feature_flags()
        table_service_config = {
            "enable_hybrid_search": True,
            "enable_index_stream_write": True,
        }
        if expression_columns_enabled:
            flags.update({
                "enable_default_from_expression": True,
                "enable_generated_stored": True,
                "enable_generated_virtual": True,
                "enable_add_column_generated_virtual": True,
            })
            table_service_config["enable_compile_time_defaults"] = True
        yield from self.setup_cluster(
            extra_feature_flags=flags,
            table_service_config=table_service_config,
        )

    @pytest.fixture
    def setup_expression_columns(self, request, expression_columns_enabled):
        if not expression_columns_enabled:
            pytest.skip("Column expression stress is disabled by stress_column_expressions")
        request.getfixturevalue("setup_common")

    @pytest.fixture(scope="function")
    def setup_tli(self):
        yield from self.setup_cluster(
            additional_log_configs={
                "TLI": LogLevels.INFO,
            },
            extra_feature_flags=self._feature_flags(),
            table_service_config={
                "enable_hybrid_search": True,
                "enable_index_stream_write": True,
            },
        )

    def test(self, setup_common, idx_test_path, expression_columns_enabled):
        client = InstrumentedYdbClient(self.endpoint, self.database, True)
        client.wait_connection()
        try:
            config = WorkloadConfig(idx_test_path=idx_test_path, enable_column_expressions=expression_columns_enabled)
            with WorkloadRunner(client, 'oltp_workload', 120, secondary_index_config=config) as runner:
                runner.run(disabled_workloads={"tli"}, include_expression_columns=expression_columns_enabled)
        finally:
            client.close()

    @pytest.mark.parametrize(
        "workloads",
        [
            pytest.param(
                {"expression_defaults", "create_generated_stored", "create_generated_virtual", "add_generated_virtual"},
                id="supported",
            ),
            pytest.param(
                {"add_generated_stored"}, id="add-stored",
                marks=pytest.mark.skip(reason="ADD COLUMN STORED is tracked in #56859"),
            ),
            pytest.param(
                {"add_expression_default"}, id="add-default",
                marks=pytest.mark.skip(reason="ADD COLUMN with an expression default is tracked in #64105"),
            ),
        ],
    )
    def test_expression_columns(self, setup_expression_columns, workloads):
        client = InstrumentedYdbClient(self.endpoint, self.database, True)
        try:
            client.wait_connection()
            with WorkloadRunner(client, "expression_columns", 0) as runner:
                runner.run(enabled_workloads=workloads)
                assert runner.completed_expression_tables() == dict.fromkeys(workloads, 1)
        finally:
            client.close()

        assert all(node.is_alive() for node in self.cluster.nodes.values())

    def test_secondary_indexes(self, setup_common, idx_test_path):
        client = InstrumentedYdbClient(self.endpoint, self.database, True)
        client.wait_connection()
        try:
            config = WorkloadConfig(transactions_per_table=16, idx_test_path=idx_test_path)
            with WorkloadRunner(client, "idx_integration", 0) as runner:
                workload = WorkloadSecondaryIndex(client, runner.name, threading.Event(), config, seed=42)
                # Exercise both CLI variants regardless of the random schema distribution.
                for name, probability in (("test_online", 1.0), ("test_offline", 0.0)):
                    config.online_probability = probability
                    path = workload.run_for_table(name, idx_test_path)
                    assert client.describe(path) is None
                stats = workload.stats
                assert stats["tables"] == 2
                assert stats["committed"] + stats["key_conflicts"] == stats["attempts"] == 32
                assert stats["committed"] > 0
                assert stats["online_tables"] == 1
                assert stats["built_indexes"] + stats["rejected_unique_builds"] == 2

                # Exercise every fixed DDL with the real CLI even in short runs.
                for schema in FIXED_SCHEMAS:
                    name = f"fixed_{schema}"
                    path = workload.run_for_table(name, idx_test_path, schema)
                    assert client.describe(path) is None
                assert workload.schema_runs == {"random": 2, **dict.fromkeys(FIXED_SCHEMAS, 1)}
                assert stats["tables"] == 2 + len(FIXED_SCHEMAS)

            # A launch failure in a table thread must reach the workload owner.
            missing = WorkloadConfig(tables_inflight=1, idx_test_path=idx_test_path + ".missing")
            with pytest.raises(FileNotFoundError):
                with WorkloadRunner(client, "idx_failure", 30, secondary_index_config=missing) as runner:
                    runner.run(enabled_workloads={"secondary_index"})
        finally:
            client.close()

    @staticmethod
    def _check_index_expression_values(client, path):
        table = f"`{path}`"
        # idx_test uses keys below 100. Reserve a separate key for committed
        # writes whose exact base and index values we can check.
        sentinel = "1000ul"
        returned = client.query(f"""
            INSERT INTO {table} (id) VALUES ({sentinel})
            RETURNING expression_default, stored_value;
        """, is_ddl=False)[0].rows
        assert len(returned) == 1
        before = returned[0].expression_default
        assert before in range(100, 200)
        assert returned[0].stored_value == before * 2 + 1

        def read(view="", predicate=""):
            rows = client.query(f"""
                SELECT expression_default, stored_value FROM {table} {view}
                WHERE id = {sentinel} {predicate};
            """, is_ddl=False)[0].rows
            return [(row.expression_default, row.stored_value) for row in rows]

        client.query(f"""
            ALTER TABLE {table} ADD INDEX idx_stored_online GLOBAL SYNC
            ON (stored_value) COVER (expression_default, a);
        """, is_ddl=True)

        first = len(FIXED_SCHEMAS["indexed_defaults"].indexes)
        indexes = {
            f"idx{first}": "expression_default",
            f"idx{first + 1}": "stored_value",
            "idx_stored_online": "stored_value",
        }

        def index_values(default):
            return {"expression_default": default, "stored_value": default * 2 + 1}

        actual = index_values(before)
        assert read() == [(before, actual["stored_value"])]
        for index, key in indexes.items():
            assert read(f"VIEW {index}", f"AND {key} = {actual[key]}ul") == [(before, actual["stored_value"])]

        after = 211
        returned = client.query(f"""
            UPDATE {table} SET expression_default = {after}ul WHERE id = {sentinel}
            RETURNING expression_default, stored_value;
        """, is_ddl=False)[0].rows
        updated = index_values(after)
        expected = [(after, updated["stored_value"])]
        assert [(row.expression_default, row.stored_value) for row in returned] == expected
        assert read() == expected
        for index, key in indexes.items():
            assert read(f"VIEW {index}", f"AND {key} = {actual[key]}ul") == []
            assert read(f"VIEW {index}", f"AND {key} = {updated[key]}ul") == expected

    @pytest.mark.parametrize("disable_unique", [False, True], ids=["unique-enabled", "unique-disabled"])
    def test_secondary_index_column_expressions(self, setup_expression_columns, idx_test_path, disable_unique):
        client = InstrumentedYdbClient(self.endpoint, self.database, True)
        try:
            client.wait_connection()
            config = WorkloadConfig(
                idx_test_path=idx_test_path,
                transactions_per_table=32,
                enable_column_expressions=True,
                disable_unique=disable_unique,
                online_probability=1.0,
            )
            with WorkloadRunner(client, "idx_expressions", 0) as runner:
                workload = WorkloadSecondaryIndex(client, runner.name, threading.Event(), config, seed=42)
                online = workload.run_for_table("test_online", idx_test_path, "indexed_defaults")
                assert client.describe(online) is None

                config.online_probability = 0.0
                offline = workload.run_for_table("test_offline", idx_test_path, "indexed_defaults", keep_table=True)
                self._check_index_expression_values(client, offline)
                workload.drop_remaining_tables()
                assert client.describe(offline) is None

                stats = workload.stats
                assert stats["expression_default_tables"] == stats["generated_stored_tables"] == 2
                assert stats["omitted_expression_default_cells"] > 0
                assert stats["committed"] > 0
                assert stats["committed"] + stats["key_conflicts"] == stats["attempts"] == 64
                assert stats["built_indexes"] + stats["rejected_unique_builds"] == (1 if disable_unique else 2)
        finally:
            client.close()

    def test_idx_test_checks_cover_after_stop(self, setup_common, idx_test_path, tmp_path):
        client = InstrumentedYdbClient(self.endpoint, self.database, True)
        try:
            client.wait_connection()
            with WorkloadRunner(client, "idx_stopped", 0) as runner:
                path = f"{runner.tables_prefix}/t"
                client.query(f"""
                    CREATE TABLE `{path}` (
                        k Int32 NOT NULL, v Int32, payload Int32,
                        PRIMARY KEY (k),
                        INDEX by_v GLOBAL SYNC ON (v) COVER (payload)
                    );
                """, is_ddl=True)
                client.query(f"UPSERT INTO `{path}` (k, v, payload) VALUES (1, 2, 3);", is_ddl=False)

                # Stop before the first transaction so the checker must read the pre-existing row.
                stop_file = tmp_path / "stop"
                stop_file.touch()
                report = tmp_path / "report.json"
                result = subprocess.run([
                    idx_test_path, "-e", self.endpoint, "-d", self.database, "-p", runner.name, "-t", "t",
                    "--infly", "1", "--stop-file", str(stop_file), "--json", str(report), "stress",
                ], capture_output=True, text=True, timeout=60)
                assert result.returncode == 0, result.stderr
                counters = json.loads(report.read_text())
                assert counters["stopped_early"] == 1
                assert counters["attempts"] == counters["committed"] == counters["key_conflicts"] == 0
                assert counters["aborted_attempts"] == counters["unknown_commit_attempts"] == 0
                assert counters["dml"] == counters["successful_dml"] == 0
                # The JSON is written before the checker, so it cannot prove the index was read.
                _, index_read, progress = result.stderr.partition(f"Reading {path}/by_v/indexImplTable...")
                assert index_read and "Done." in progress, result.stderr
        finally:
            client.close()

    def test_bundled_idx_test_sigterm(self, setup_common, tmp_path):
        prefix = "idx_bundled"
        # A long batch cannot finish before SIGTERM reaches the parent. The
        # child must stop issuing work and return a checked partial report.
        command = [
            yatest.common.binary_path("ydb/tests/stress/oltp_workload/oltp_workload"),
            "--endpoint", self.endpoint, "--database", self.database, "--path", prefix,
            "--only-secondary-index", "--idx-tables", "1", "--idx-transactions", "1000000", "--seed", "42",
        ]
        log = tmp_path / "workload.log"
        with log.open("wb") as output:
            process = subprocess.Popen(
                command, cwd=tmp_path, env=dict(os.environ, LOG_LEVEL="INFO"),
                stdout=output, stderr=subprocess.STDOUT, start_new_session=True,
            )
            try:
                deadline = time.monotonic() + 60
                while "Started idx_test pid=" not in log.read_text(errors="replace"):
                    if process.poll() is not None or time.monotonic() >= deadline:
                        pytest.fail(f"Bundled idx_test did not start: {log.read_text(errors='replace')}")
                    time.sleep(0.05)
                # Signal only the parent. It must finish the checker and reap its child.
                process.terminate()
                assert process.wait(timeout=100) == 0, log.read_text(errors="replace")
                with pytest.raises(ProcessLookupError):
                    os.killpg(process.pid, 0)
            finally:
                with suppress(ProcessLookupError):
                    os.killpg(process.pid, signal.SIGKILL)
                process.wait()
        output = log.read_text(errors="replace")
        assert "'tables': 1" in output and "'stopped_early': 1" in output, output
        assert not list(tmp_path.glob("secondary_index_*"))
        client = InstrumentedYdbClient(self.endpoint, self.database, True)
        try:
            client.wait_connection()
            assert client.describe(f"{self.database}/{prefix}") is None
        finally:
            client.close()

    def test_tli(self, setup_tli):
        client = InstrumentedYdbClient(self.endpoint, self.database, True)
        client.wait_connection()
        try:
            with WorkloadRunner(client, 'oltp_workload', 120) as runner:
                runner.run(enabled_workloads={"tli"})
        finally:
            client.close()
