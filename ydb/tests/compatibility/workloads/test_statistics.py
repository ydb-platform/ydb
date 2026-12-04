# -*- coding: utf-8 -*-
import faulthandler
import json
import logging
import pytest
import random
import threading
import time

import requests

from ydb.tests.library.harness.util import LogLevels
from ydb.tests.library.compatibility.fixtures import RestartToAnotherVersionFixture, RollingUpgradeAndDowngradeFixture
from ydb.tests.library.common.wait_for import wait_for
from ydb.tests.oss.ydb_sdk_import import ydb

TABLE_NAME = "table"

logger = logging.getLogger(__name__)


class TestStatisticsTLI(RestartToAnotherVersionFixture):
    @pytest.fixture(autouse=True, scope="function")
    def setup(self):
        yield from self.setup_cluster(
            tenant_db="mydb",
        )

    def write_data(self):
        with ydb.QuerySessionPool(self.driver) as session_pool:
            for _ in range(10):
                random_key = random.randint(1, 1000)

                def operation(session, key=random_key):
                    session.transaction().execute(
                        f"""
                        UPSERT INTO {TABLE_NAME} (key, value) VALUES ({key}, 'Hello, YDB {key}!')
                        """,
                        commit_tx=True
                    )
                session_pool.retry_operation_sync(operation)

    def read_data(self):
        queries = [
            f"SELECT value FROM {TABLE_NAME} WHERE key > 1 AND key <= 200;",
            f"UPSERT INTO {TABLE_NAME} (key, value) SELECT key, value FROM {TABLE_NAME} WHERE key > 1 AND key <= 200;",
            f"UPSERT INTO {TABLE_NAME} (key, value) SELECT key, value FROM {TABLE_NAME} WHERE key > 200 AND key <= 400;",
            f"SELECT value FROM {TABLE_NAME} WHERE key > 200 AND key <= 400;",
            f"UPSERT INTO {TABLE_NAME} (key, value) SELECT key, value FROM {TABLE_NAME} WHERE key > 200 AND key <= 400;",
            f"UPSERT INTO {TABLE_NAME} (key, value) SELECT key, value FROM {TABLE_NAME} WHERE key > 400 AND key <= 600;",
            f"SELECT value FROM {TABLE_NAME} WHERE key > 400 AND key <= 600;",
            f"UPSERT INTO {TABLE_NAME} (key, value) SELECT key, value FROM {TABLE_NAME} WHERE key > 400 AND key <= 600;",
            f"UPSERT INTO {TABLE_NAME} (key, value) SELECT key, value FROM {TABLE_NAME} WHERE key > 600 AND key <= 800;",
            f"SELECT value FROM {TABLE_NAME} WHERE key > 600 AND key <= 800;",
            f"UPSERT INTO {TABLE_NAME} (key, value) SELECT key, value FROM {TABLE_NAME} WHERE key > 600 AND key <= 800;",
            f"UPSERT INTO {TABLE_NAME} (key, value) SELECT key, value FROM {TABLE_NAME} WHERE key > 800 AND key <= 1000;",
            f"SELECT value FROM {TABLE_NAME} WHERE key > 800 AND key <= 1000;",
        ]

        with ydb.QuerySessionPool(self.driver) as session_pool:
            for _ in range(10):
                for query in queries:
                    def operation(session, q=query):
                        session.transaction().execute(q, commit_tx=True)
                    session_pool.retry_operation_sync(operation)

    def generate_tli(self):
        errors = []

        def run_with_error_capture(target):
            try:
                target()
            except Exception as exc:
                errors.append((threading.current_thread().name, exc))

        # Create threads for write and read operations
        threads = [
            threading.Thread(target=run_with_error_capture, args=(self.write_data,), name="write_data"),
            threading.Thread(target=run_with_error_capture, args=(self.read_data,), name="read_data"),
        ]

        # Start threads
        for thread in threads:
            thread.start()

        # Wait for all threads to complete with a timeout
        for thread in threads:
            thread.join(timeout=600)
            assert not thread.is_alive(), f"{thread.name} thread timed out after 600s"

        if errors:
            name, error = errors[0]
            raise AssertionError(f"{name} worker thread failed") from error

    def check_partition_stats(self):
        with ydb.QuerySessionPool(self.driver) as session_pool:
            query = """SELECT * FROM `.sys/partition_stats`;"""
            result_sets = session_pool.execute_with_retries(query)

            assert len(result_sets[0].rows) > 0

    def create_table(self):
        with ydb.QuerySessionPool(self.driver) as session_pool:
            query = f"""
                    CREATE TABLE {TABLE_NAME} (
                    key Int64 NOT NULL,
                    value Utf8 NOT NULL,
                    PRIMARY KEY (key)
                )
                WITH (
                    PARTITION_AT_KEYS=(0, 300, 600, 900)
                )
                """
            session_pool.execute_with_retries(query)

    def test_statistics_tli(self):
        self.create_table()

        self.generate_tli()
        self.check_partition_stats()

        self.change_cluster_version()

        self.generate_tli()
        self.check_partition_stats()


class TestStatisticsFollowersRollingUpdate(RollingUpgradeAndDowngradeFixture):
    @pytest.fixture(autouse=True, scope="function")
    def setup(self):
        if min(self.versions) < (25, 1):
            pytest.skip("Only available since 25-1")

        yield from self.setup_cluster(
            extra_feature_flags=["enable_follower_stats"]
        )

    def write_data(self, session_pool):
        def operation(session):
            for _ in range(100):
                random_key = random.randint(1, 1000)
                session.transaction().execute(
                    f"""
                    UPSERT INTO {TABLE_NAME} (key, value) VALUES ({random_key}, 'Hello, YDB {random_key}!')
                    """,
                    commit_tx=True
                )

        session_pool.retry_operation_sync(operation)

    def check_statistics(self, session_pool):
        result_sets = session_pool.execute_with_retries("SELECT * FROM `.sys/partition_stats`")
        assert len(result_sets[0].rows) > 0

    def create_table(self):
        with ydb.QuerySessionPool(self.driver) as session_pool:
            query = f"""
                CREATE TABLE {TABLE_NAME} (
                    key Int64 NOT NULL,
                    value Utf8 NOT NULL,
                    PRIMARY KEY (key)
                )
                WITH (
                    AUTO_PARTITIONING_BY_SIZE = ENABLED,
                    AUTO_PARTITIONING_PARTITION_SIZE_MB = 1,
                    READ_REPLICAS_SETTINGS = "ANY_AZ:1"
                );
            """
            session_pool.execute_with_retries(query)

    def test_example(self):
        self.create_table()

        for step, _ in enumerate(self.roll(), start=1):
            # Capture all threads before the chunk timeout, including during pool shutdown.
            watchdog = threading.Timer(300, faulthandler.dump_traceback)
            watchdog.start()
            try:
                with ydb.QuerySessionPool(self.driver) as session_pool:
                    logger.info("Rolling step %d: writing data", step)
                    self.write_data(session_pool)
                    logger.info("Rolling step %d: checking partition statistics", step)
                    self.check_statistics(session_pool)
                    logger.info("Rolling step %d: closing the query session pool", step)
            finally:
                watchdog.cancel()
                watchdog.join()


class TestBaseStatisticsRollingUpdate(RollingUpgradeAndDowngradeFixture):
    @pytest.fixture(autouse=True, scope="function")
    def setup(self):
        self.row_count = 0
        yield from self.setup_cluster(
            tenant_db="mydb",
            additional_log_configs={
                'STATISTICS': LogLevels.DEBUG,
            },
        )

    def create_table(self):
        with ydb.QuerySessionPool(self.driver) as session_pool:
            query = f"""
                    CREATE TABLE {TABLE_NAME} (
                    key Int64 NOT NULL,
                    value Utf8 NOT NULL,
                    PRIMARY KEY (key)
                )
                """
            session_pool.execute_with_retries(query)

    def write_data(self, count):
        next_row_count = self.row_count + count

        values_str = ", ".join(f"({k}, 'Hello, YDB {k}!')"
                               for k in range(self.row_count, next_row_count))

        with ydb.QuerySessionPool(self.driver) as session_pool:
            session_pool.execute_with_retries(
                f"UPSERT INTO {TABLE_NAME} (key, value) VALUES {values_str}")
        self.row_count = next_row_count

    def get_planner_row_count_estimate(self):
        with ydb.QuerySessionPool(self.driver) as session_pool:
            res = session_pool.explain_with_retries(f"SELECT count(*) FROM {TABLE_NAME}")
            logger.debug(f"SELECT count explain: {res}")
            explain = json.loads(res)

        def get_estimate(plan_node):
            if plan_node.get("Name") == "TableFullScan" and plan_node.get("Table") == TABLE_NAME:
                rc = plan_node.get("E-Rows")
                return int(rc) if rc is not None else None
            for p in plan_node.get("Plans", []) + plan_node.get("Operators", []):
                rc = get_estimate(p)
                if rc is not None:
                    return rc

        rc = get_estimate(explain["Plan"])
        logger.debug(f"planner row count estimate: {rc}")
        return rc

    def test(self):
        BATCH_SIZE = 100
        self.create_table()
        self.write_data(BATCH_SIZE)

        assert wait_for(
            lambda: self.get_planner_row_count_estimate() == self.row_count, timeout_seconds=300), \
            "base stats not ready before node roll"

        for _ in self.roll():
            self.write_data(BATCH_SIZE)
            rc_estimate = self.get_planner_row_count_estimate()
            assert rc_estimate <= self.row_count
            assert rc_estimate >= BATCH_SIZE

        assert wait_for(
            lambda: self.get_planner_row_count_estimate() == self.row_count, timeout_seconds=300), \
            "base stats not ready after node roll"


class TestAnalyzeRollingUpdate(RollingUpgradeAndDowngradeFixture):
    @pytest.fixture(autouse=True, scope="function")
    def setup(self):
        if min(self.versions) < (26, 3):
            pytest.skip("Only available since 26-3")

        yield from self.setup_cluster(
            tenant_db="mydb",
            extra_feature_flags=[
                "enable_column_statistics",
                "enable_analyze_long_running_operation",
            ],
            additional_log_configs={
                'STATISTICS': LogLevels.DEBUG,
            },
            column_shard_config={
                "statistics": {
                    "report_base_statistics_period_ms": 1000,
                    "report_executor_statistics_period_ms": 1000,
                },
            },
        )

    def create_tables(self):
        def query(table_name, is_column):
            ret = f"""
                    CREATE TABLE {table_name} (
                    key Int64 NOT NULL,
                    str_val Utf8 NOT NULL,
                    int_val Int64 NOT NULL,
                    PRIMARY KEY (key),
                    STATISTICS cms_multi ON (str_val, int_val) WITH (COUNT_MIN_SKETCH)
                )"""
            if is_column:
                ret += "WITH (STORE=COLUMN)"
            return ret

        with ydb.QuerySessionPool(self.driver) as session_pool:
            session_pool.execute_with_retries(query('ds_table', False))
            session_pool.execute_with_retries(query('cs_table', True))

        self.tables = ['ds_table', 'cs_table']

    def write_data(self, count):
        values_str = ", ".join(f"({k}, 'Hello, YDB {int(k / 10)}!', {int(k / 10)})"
                               for k in range(count))

        def query(table_name):
            return f"UPSERT INTO {table_name} (key, str_val, int_val) VALUES {values_str}"

        with ydb.QuerySessionPool(self.driver) as session_pool:
            for table in self.tables:
                session_pool.execute_with_retries(query(table))

    def get_planner_selectivity_estimate(self, table_name):
        with ydb.QuerySessionPool(self.driver) as session_pool:
            res = session_pool.explain_with_retries(f"SELECT count(*) FROM {table_name} WHERE int_val < 10")
            logger.debug(f"SELECT count explain: {res}")
            explain = json.loads(res)

        def get_estimate(plan_node):
            if plan_node.get("Name") == "Filter" and 'int_val' in plan_node.get("Predicate"):
                rc = plan_node.get("E-Rows")
                return int(rc) if rc is not None else None
            for p in plan_node.get("Plans", []) + plan_node.get("Operators", []):
                rc = get_estimate(p)
                if rc is not None:
                    return rc

        rc = get_estimate(explain["Plan"])
        logger.debug(f"{table_name} planner selectivity estimate: {rc}")
        return rc

    def multi_column_stats_present(self):
        # Multi-column stats live in the unified statistics_v2 table; their column_tags key holds the
        # comma-joined tuple, so a comma distinguishes them from single-column / tag-less rows.
        query = "SELECT count(*) FROM `.metadata/statistics_v2` WHERE column_tags LIKE '%,%'"
        count = self.driver.table_client.scan_query(query).next().result_set.rows[0][0]
        logger.debug(f"multi-column statistics row count: {count}")
        return count > 0

    def test(self):
        ROW_COUNT = 1000
        self.create_tables()
        self.write_data(ROW_COUNT)

        def base_stats_ready(table_name):
            mon_port = list(self.cluster.slots.values())[0].mon_port
            try:
                response = requests.get(
                    f"http://localhost:{mon_port}/actors/statservice",
                    params={
                        "action": "probe_base_stats",
                        "path": f"{self.database_path}/{table_name}",
                        "json": 1,
                    })
            except requests.exceptions.RequestException:
                return False

            logger.debug(f"{table_name} table base stats: {response.json()}")
            if response.status_code == 200:
                return response.json()["row_count"] > 0
            return False

        assert wait_for(
            lambda: all(base_stats_ready(t) for t in self.tables), timeout_seconds=150), \
            "base stats not ready"

        def try_analyze(session_pool, table_name):
            try:
                session_pool.execute_with_retries(f"ANALYZE {table_name}")
            except ydb.issues.Error as e:
                logger.warning(f'ANALYZE {table_name} error: {e}, ignoring')
            else:
                logger.info(f'ANALYZE {table_name} successful')

        def check_background_operations():
            """Check for background ANALYZE operations using operation client."""
            # Try to list operations - this tests the background operation functionality
            request = ydb._apis.ydb_operation.ListOperationsRequest(kind="analyze")
            list_result = self.driver(request, ydb._apis.OperationService.Stub, "ListOperations")
            operations = getattr(list_result, "operations", [])
            logger.info(f"Found {len(operations)} background operations")

            # Check if any analyze operations are present - they should be in the list
            analyze_operations_found = False
            for op in operations:
                if hasattr(op, 'metadata') and op.metadata.type_url:
                    metadata = ydb._apis.ydb_table.AnalyzeMetadata()
                    op.metadata.Unpack(metadata)
                    state = ydb._apis.ydb_table.AnalyzeState.State.Name(metadata.state) if metadata.HasField('state') else "UNKNOWN"
                    logger.info(f"Operation {op.id}: state={state}, progress={metadata.progress}")
                    if metadata.paths or metadata.done_paths:
                        analyze_operations_found = True
                        logger.info(f"Found ANALYZE operation {op.id} with state={state}")

            # Assert that ANALYZE operations are present in the background operations list
            assert analyze_operations_found, \
                "ANALYZE operation must be present in background operations list after ANALYZE command"
            logger.info("✓ ANALYZE operation successfully found in background operations list")

        supports_analyze_lro = max(self.versions) >= (26, 3)
        new_binary_path = self.all_binary_paths[1]

        def all_nodes_on_binary(binary_path):
            all_units = list(self.cluster.nodes.values()) + list(self.cluster.slots.values())
            return all(unit.binary_path == binary_path for unit in all_units)

        for _ in self.roll():
            with ydb.QuerySessionPool(self.driver) as session_pool:
                for table in self.tables:
                    try_analyze(session_pool, table)
                    if not supports_analyze_lro or not all_nodes_on_binary(new_binary_path):
                        continue
                    # Check for background operations after each ANALYZE
                    max_retries = 5
                    retry_delay = 2  # seconds
                    for attempt in range(max_retries):
                        try:
                            check_background_operations()
                            break
                        except AssertionError:
                            if attempt == max_retries - 1:
                                # Last attempt failed, re-raise the error
                                raise
                            logger.warning(f"Background operations check failed (attempt {attempt + 1}/{max_retries}), retrying...")
                            time.sleep(retry_delay)
                    # Give some time for background operations to progress
                    time.sleep(1)

        # check that ANALYZE was successful at least once
        expected_count = len([i for i in range(ROW_COUNT) if int(i / 10) < 10])
        for table in self.tables:
            estimate = self.get_planner_selectivity_estimate(table)
            assert estimate <= expected_count * 1.5
            assert estimate >= expected_count * 0.5

        assert self.multi_column_stats_present(), "multi-column statistics not found after ANALYZE"
