# -*- coding: utf-8 -*-
import ydb
from ydb.tests.stress.common.instrumented_pools import InstrumentedSessionPool, InstrumentedQuerySessionPool
import json
import logging
import time
import os
import random
import string
from ydb.tests.library.clients.kikimr_client import kikimr_client_factory
from ydb.tests.library.common.protobuf_ss import SchemeDescribeRequest
from ydb.core.protos.statistics_pb2 import TTableSummaryStatistics

ydb.interceptor.monkey_patch_event_handler()


logger = logging.getLogger("StatisticsWorkload")


def table_name_with_prefix(table_prefix):
    table_suffix = ''.join(random.choices(string.ascii_uppercase + string.digits, k=5))
    return os.path.join(table_prefix + "_" + table_suffix)


def random_string(length):
    letters = string.ascii_lowercase
    return ''.join(random.choice(letters) for i in range(length))


def random_type():
    return random.choice([ydb.PrimitiveType.Int64, ydb.PrimitiveType.String])


def random_value(type):
    if isinstance(type, ydb.OptionalType):
        return random_value(type.item)
    if type == ydb.PrimitiveType.Int64:
        return random.randint(0, 1 << 31)
    if type == ydb.PrimitiveType.String:
        return bytes(random_string(random.randint(1, 32)), encoding='utf8')


class Workload(object):
    def __init__(self, host, port, database, duration, batch_size, batch_count, prefix):
        self.database = database
        self.driver = ydb.Driver(ydb.DriverConfig(f"{host}:{port}", database))
        self.kikimr_client = kikimr_client_factory(host, port)
        self.pool = InstrumentedSessionPool(self.driver, size=200)
        self.duration = duration
        self.batch_size = batch_size
        self.batch_count = batch_count
        self.table_prefix = prefix

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self.pool.stop()
        self.driver.stop()

    def run_query_ignore_errors(self, callee):
        try:
            self.pool.retry_operation_sync(callee)
        except Exception as e:
            logger.error(f'{type(e)}, {e}')

    def generate_batch(self, schema):
        data = []
        for i in range(self.batch_size):
            data.append({c.name: random_value(c.type) for c in schema})
        return data

    def create_table(self, table_name):
        def callee(session):
            session.execute_scheme(f"""
                CREATE TABLE `{table_name}` (
                id    Int64 NOT NULL,
                value Int64,
                PRIMARY KEY(id),
                STATISTICS cms_multi ON (id, value) WITH (COUNT_MIN_SKETCH)
                )
                PARTITION BY HASH(id)
                WITH (
                    STORE = COLUMN
                )
            """)
        self.run_query_ignore_errors(callee)

    def enable_statistics(self, table_name):
        def callee(session):
            session.execute_scheme(f"""
            ALTER OBJECT `{table_name}` (TYPE TABLE) SET (ACTION=UPSERT_INDEX, NAME=cms_key, TYPE=COUNT_MIN_SKETCH, FEATURES=`{'column_names': ['id']}`);
            """)
            session.execute_scheme(f"""
            ALTER OBJECT `{table_name}` (TYPE TABLE) SET (ACTION=UPSERT_INDEX, NAME=cms_value, TYPE=COUNT_MIN_SKETCH, FEATURES=`{'column_names': ['value']}`);
            """)
        self.run_query_ignore_errors(callee)

    def drop_table(self, table_name):
        def callee(session):
            session.drop_table(table_name)
        self.run_query_ignore_errors(callee)

    def list_columns(self, table_path):
        def callee(session):
            return session.describe_table(table_path).columns
        return self.pool.retry_operation_sync(callee)

    def add_data(self, table_path, trace_id):
        logger.info(f"[{trace_id}] insert {self.batch_count} batches of {self.batch_size} bytes each")
        schema = self.list_columns(table_path)
        column_types = ydb.BulkUpsertColumns()

        for c in schema:
            column_types.add_column(c.name, c.type)

        for i in range(self.batch_count):
            logger.info(f"[{trace_id}] add batch #{i}")
            batch = self.generate_batch(schema)
            self.driver.table_client.bulk_upsert(table_path, batch, column_types)

    def rows_count(self, table_name):
        return self.driver.table_client.scan_query(f"SELECT count(*) FROM `{table_name}`").next().result_set.rows[0][0]

    def statistics_count(self, table_statistics, path_id):
        # The traversal fence also has an empty column_tags key, with Uint32::Max as its reserved type.
        query = (f"SELECT count(*) FROM `{table_statistics}` WHERE local_path_id = {path_id} "
                 "AND stat_type != 4294967295u AND column_tags NOT LIKE '%,%'")
        return self.driver.table_client.scan_query(query).next().result_set.rows[0][0]

    def statistics_multi_count(self, table_statistics, path_id):
        query = f"SELECT count(*) FROM `{table_statistics}` WHERE local_path_id = {path_id} AND column_tags LIKE '%,%'"
        return self.driver.table_client.scan_query(query).next().result_set.rows[0][0]

    def analyze(self, table_path):
        def callee(session):
            session.execute_scheme(f"ANALYZE `{table_path}`")
        self.run_query_ignore_errors(callee)

        # Check for background operations after ANALYZE
        max_retries = 5
        retry_delay = 2  # seconds
        for attempt in range(max_retries):
            try:
                self.check_background_operations(table_path)
                break
            except AssertionError:
                if attempt == max_retries - 1:
                    # Last attempt failed, re-raise the error
                    raise
                logger.warning(f"[{table_path}] Background operations check failed (attempt {attempt + 1}/{max_retries}), retrying...")
                time.sleep(retry_delay)

    def check_background_operations(self, table_path):
        """Check for background ANALYZE operations using operation client."""
        # Try to list operations - this tests the background operation functionality
        request = ydb._apis.ydb_operation.ListOperationsRequest(kind="analyze")
        list_result = self.driver(request, ydb._apis.OperationService.Stub, "ListOperations")
        operations = getattr(list_result, "operations", [])
        logger.info(f"[{table_path}] Found {len(operations)} background operations")

        # Check if any analyze operations are present - they should be in the list
        analyze_operations_found = False
        for op in operations:
            if hasattr(op, 'metadata') and op.metadata.type_url:
                metadata = ydb._apis.ydb_table.AnalyzeMetadata()
                op.metadata.Unpack(metadata)
                state = ydb._apis.ydb_table.AnalyzeState.State.Name(metadata.state) if metadata.HasField('state') else "UNKNOWN"
                logger.info(f"[{table_path}] Operation {op.id}: state={state}, progress={metadata.progress}")
                if metadata.paths or metadata.done_paths:
                    analyze_operations_found = True
                    logger.info(f"[{table_path}] Found ANALYZE operation {op.id} with state={state}")

        # Assert that ANALYZE operations are present in the background operations list
        assert analyze_operations_found, \
            f"[{table_path}] ANALYZE operation must be present in background operations list after ANALYZE command"
        logger.info(f"[{table_path}] ✓ ANALYZE operation successfully found in background operations list")

    def analyzed_row_count(self, table_statistics, owner_id, path_id):
        # EStatType::TABLE_SUMMARY = 4. ANALYZE saves the full scan's exact
        # count in data; sampled_data and the planner's SIMPLE stats may differ.
        query = (f"SELECT data FROM `{table_statistics}` "
                 f"WHERE owner_id = {owner_id}ul AND local_path_id = {path_id}ul "
                 "AND stat_type = 4u AND column_tags = ''")
        for part in self.driver.table_client.scan_query(query):
            for row in part.result_set.rows:
                if row[0] is not None:
                    summary = TTableSummaryStatistics()
                    summary.ParseFromString(row[0])
                    if summary.HasField("RowCount"):
                        return summary.RowCount
        return None

    def wait_for_analyzed_row_count(self, table_statistics, owner_id, path_id,
                                    expected_count, trace_id, timeout=120, poll_interval=5):
        deadline = time.monotonic() + timeout
        actual = None
        while time.monotonic() < deadline:
            actual = self.analyzed_row_count(table_statistics, owner_id, path_id)
            if actual == expected_count:
                return actual
            logger.info(f"[{trace_id}] ANALYZE row count is not ready yet: {actual}, expected={expected_count}")
            time.sleep(poll_interval)
        raise Exception(f"[{trace_id}] ANALYZE row count for '{owner_id}:{path_id}' "
                        f"did not become {expected_count} within {timeout} seconds; last count: {actual}")

    def get_planner_row_count_estimate(self, table_name):
        with InstrumentedQuerySessionPool(self.driver) as session_pool:
            res = session_pool.explain_with_retries(f"SELECT count(*) FROM `{table_name}`")
            logger.debug(f"SELECT count explain: {res}")
            explain = json.loads(res)

        def get_estimate(plan_node):
            if plan_node.get("Name") == "TableFullScan" and plan_node.get("Table") == table_name:
                rc = plan_node.get("E-Rows")
                return int(rc) if rc is not None else None
            for p in plan_node.get("Plans", []) + plan_node.get("Operators", []):
                rc = get_estimate(p)
                if rc is not None:
                    return rc

        rc = get_estimate(explain["Plan"])
        logger.info(f"planner row count estimate: {rc}")
        return rc

    def execute(self):
        table_name = table_name_with_prefix(self.table_prefix)
        table_path = self.database + "/" + table_name
        table_statistics = ".metadata/statistics_v2"
        trace_id = random_string(5)

        try:
            logger.info(f"[{trace_id}] start new round")

            self.pool.acquire()

            logger.info(f"[{trace_id}] create table '{table_name}'")
            self.create_table(table_name)

            scheme = self.kikimr_client.send(
                SchemeDescribeRequest(table_path).protobuf,
                method='SchemeDescribe'
            )
            owner_id = scheme.PathDescription.Self.SchemeshardId
            path_id = scheme.PathDescription.Self.PathId
            logger.info(f"[{trace_id}] table '{table_name}' path id: {path_id}")

            self.add_data(table_path, trace_id)
            count = self.rows_count(table_name)
            logger.info(f"[{trace_id}] number of rows in table '{table_name}' {count}")
            if count != self.batch_count * self.batch_size:
                raise Exception(f"[{trace_id}] the number of rows in the '{table_name}' does not match the expected")

            logger.info(f"[{trace_id}] analyze '{table_name}'")
            self.analyze(table_path)

            count = self.statistics_count(table_statistics, path_id)
            logger.info(f"[{trace_id}] number of single-column (and tag-less) rows in statistics table '{table_statistics}' {count}")
            if count == 0:
                raise Exception(f"[{trace_id}] statistics table '{table_statistics}' has no single-column (or tag-less) stats")

            multi_count = self.statistics_multi_count(table_statistics, path_id)
            logger.info(f"[{trace_id}] number of multi-column rows in statistics table '{table_statistics}' {multi_count}")
            if multi_count == 0:
                raise Exception(f"[{trace_id}] statistics table '{table_statistics}' has no multi-column stats")

            expected_count = self.batch_count * self.batch_size
            self.wait_for_analyzed_row_count(table_statistics, owner_id, path_id, expected_count, trace_id)
            # The planner reads asynchronously propagated SIMPLE statistics,
            # which count physical column-store rows during compaction. They
            # are estimates, not ANALYZE's exact logical row count.
            planner_count = self.get_planner_row_count_estimate(table_name)
            logger.info(f"[{trace_id}] ANALYZE row count: {expected_count}; planner estimate: {planner_count}")
        except Exception as e:
            logger.error(f"[{trace_id}] {type(e)}, {e}")
            raise

        finally:
            logger.info(f"[{trace_id}] drop table '{table_name}'")
            self.drop_table(table_path)

    def run(self):
        started_at = time.time()

        while time.time() - started_at < self.duration:
            self.execute()
