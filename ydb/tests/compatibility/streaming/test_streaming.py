# -*- coding: utf-8 -*-
import json
import logging
import os
import pytest
import time
from contextlib import contextmanager
from datetime import datetime, timezone

from ydb.tests.fq.streaming_common.common import (
    MessageAcceptor,
    read_and_check_data,
    wait_completed_checkpoints,
    wait_zero_checkpoint,
)
from ydb.tests.library.common.wait_for import wait_for
from ydb.tests.library.compatibility.fixtures import (
    MixedClusterFixture,
    RestartToAnotherVersionFixture,
    RollingUpgradeAndDowngradeFixture,
)
from ydb.tests.library.harness.util import LogLevels
from ydb.tests.library.test_meta import link_test_case
from ydb.tests.oss.ydb_sdk_import import ydb
from ydb.tests.tools.datastreams_helpers.data_plane import write_stream

logger = logging.getLogger(__name__)


class StreamingTestBase:
    def setup_cluster(self, extra_feature_flags=(), **kwargs):
        logger.debug(f"setup_cluster, versions {self.versions}")

        extra_feature_flags = [
            "enable_external_data_sources",
            "enable_streaming_queries",
            "enable_streaming_queries_counters",
            *extra_feature_flags,
        ]

        if min(self.versions) >= (26, 1) and min(self.versions) < (26, 2):
            # Feature was explicitly enabled in 26-1, and enabled by default in 26-2
            extra_feature_flags.append("enable_topics_sql_io_operations")

        os.environ["YDB_TEST_DEFAULT_CHECKPOINTING_PERIOD_MS"] = "200"
        os.environ["YDB_TEST_LEASE_DURATION_SEC"] = "15"
        yield from super().setup_cluster(
            # 26.4 DataShards omit CreatedOn, which 27.1 KQP requires with WriteSeqNums.
            # Keep this protocol disabled while checking streaming compatibility.
            disabled_feature_flags=[
                "enable_drain_on_shutdown",
            ],
            extra_feature_flags=extra_feature_flags,
            additional_log_configs={
                'KQP_COMPUTE': LogLevels.TRACE,
                'STREAMS_CHECKPOINT_COORDINATOR': LogLevels.TRACE,
                'STREAMS_STORAGE_SERVICE': LogLevels.TRACE,
                'FQ_ROW_DISPATCHER': LogLevels.TRACE,
                'KQP_PROXY': LogLevels.DEBUG,
                'KQP_EXECUTER': LogLevels.DEBUG,
            },
            **kwargs,
        )

    def execute(self, query):
        # Version changes replace the driver, so sessions cannot span two steps.
        with ydb.QuerySessionPool(self.driver) as pool:
            return pool.execute_with_retries(query)

    def create_objects(self, external: bool, with_precompute: bool = True):
        if not external and min(self.versions) < (26, 1):
            logger.debug("skip local topics, only available since 26-1")
            pytest.skip("Local topics only available since 26-1")

        logger.debug("create_objects")
        self.input_topic = 'streaming_recipe/input_topic'
        self.output_topic = 'streaming_recipe/output_topic'
        self.consumer_name = 'consumer_name'
        self.test_precompute_queries = with_precompute and min(self.versions) >= (26, 1)
        with ydb.QuerySessionPool(self.driver) as session_pool:
            query = f"""
                CREATE TOPIC `{self.input_topic}`;
                CREATE TOPIC `{self.output_topic}` (CONSUMER {self.consumer_name});
            """
            session_pool.execute_with_retries(query)

            if self.test_precompute_queries:
                create_query = """
                    CREATE TABLE table_name (
                        key Utf8,
                        value Utf8,
                        PRIMARY KEY (key)
                    );
                """
                session_pool.execute_with_retries(create_query)

                write_query = """
                    UPSERT INTO table_name (key, value) VALUES ('key1', 'value1');
                """
                session_pool.execute_with_retries(write_query)

        if external:
            self.create_external_data_source()
            self.input_object = f"`source_name`.`{self.input_topic}`"
            self.output_object = f"`source_name`.`{self.output_topic}`"
        else:
            self.input_object = f"`{self.input_topic}`"
            self.output_object = f"`{self.output_topic}`"

    def create_external_data_source(self):
        logger.debug("create_external_data_source")
        endpoint = f"localhost:{self.cluster.nodes[1].port}"
        with ydb.QuerySessionPool(self.driver) as session_pool:
            query = f"""
                CREATE EXTERNAL DATA SOURCE source_name WITH (
                    SOURCE_TYPE="Ydb",
                    LOCATION="{endpoint}",
                    DATABASE_NAME="{self.database_path}",
                    AUTH_METHOD="NONE");
            """
            session_pool.execute_with_retries(query)

    def create_streaming_query(self):
        logger.debug("create_streaming_query")
        self.query_name = "my_queries/query_name"
        with ydb.QuerySessionPool(self.driver) as session_pool:
            query = f"""
                CREATE STREAMING QUERY IF NOT EXISTS `{self.query_name}` AS DO BEGIN
                {'$precompute_data = SELECT value FROM table_name LIMIT 1;' if self.test_precompute_queries else ''}

                $input = (
                    SELECT * FROM
                        {self.input_object} WITH (
                            FORMAT = 'json_each_row',
                            SCHEMA (time String NOT NULL, level String NOT NULL, host String NOT NULL)
                        )
                );
                $filtered = (SELECT * FROM $input WHERE level == 'error');

                $number_errors = (
                    SELECT host, COUNT(*) AS error_count, CAST(HOP_START() AS String) AS ts
                    FROM $filtered
                    GROUP BY
                        HOP(CAST(time AS Timestamp), 'PT600S', 'PT600S', 'PT0S'),
                        host
                );

                $json = (SELECT ToBytes(Unwrap(Yson::SerializeJson(Yson::From(TableRow())))){' || Unwrap($precompute_data)' if self.test_precompute_queries else ''}
                    FROM $number_errors
                );

                INSERT INTO {self.output_object}
                SELECT * FROM $json;
                END DO;

            """
            session_pool.execute_with_retries(query)
        wait_zero_checkpoint(self.cluster, f"{self.database_path}/{self.query_name}")

    def create_simple_streaming_query(self):
        logger.debug("create_simple_streaming_query")
        self.query_name = "my_queries/query_name"
        with ydb.QuerySessionPool(self.driver) as session_pool:
            query = f"""
                CREATE STREAMING QUERY IF NOT EXISTS `{self.query_name}` AS DO BEGIN
                {'$precompute_data = SELECT value FROM table_name LIMIT 1;' if self.test_precompute_queries else ''}

                $input = (
                    SELECT
                        *
                    FROM
                        {self.input_object} WITH (
                            FORMAT = 'json_each_row',
                            SCHEMA (time String NOT NULL, level String NOT NULL, host String NOT NULL)
                        )
                );

                $json = (SELECT ToBytes(Unwrap(Yson::SerializeJson(Yson::From(TableRow())))){' || Unwrap($precompute_data)' if self.test_precompute_queries else ''}
                    FROM $input
                );

                INSERT INTO {self.output_object}
                SELECT * FROM $json;
                END DO;

            """
            session_pool.execute_with_retries(query)
        wait_zero_checkpoint(self.cluster, f"{self.database_path}/{self.query_name}")

    def create_join_objects(self):
        if min(self.versions) < (26, 1):
            logger.debug("skip local table join, only available since 26-1")
            pytest.skip("Streaming query with local table JOIN only available since 26-1")

        logger.debug("create_join_objects")
        with ydb.QuerySessionPool(self.driver) as session_pool:
            session_pool.execute_with_retries("""
                CREATE TABLE join_row_table (
                    id Utf8,
                    value Utf8,
                    PRIMARY KEY (id)
                );
            """)
            session_pool.execute_with_retries("""
                CREATE TABLE join_column_table (
                    id Utf8 NOT NULL,
                    value Utf8,
                    PRIMARY KEY (id)
                ) WITH (
                    STORE = COLUMN
                );
            """)
            session_pool.execute_with_retries("""
                UPSERT INTO join_row_table (id, value) VALUES ('id1', '-row');
            """)
            session_pool.execute_with_retries("""
                UPSERT INTO join_column_table (id, value) VALUES ('id1', '-col');
            """)

    def create_streaming_query_with_join(self):
        logger.debug("create_streaming_query_with_join")
        self.query_name = "my_queries/query_name"
        with ydb.QuerySessionPool(self.driver) as session_pool:
            query = f"""
                CREATE STREAMING QUERY IF NOT EXISTS `{self.query_name}` AS DO BEGIN

                $input = (
                    SELECT * FROM
                        {self.input_object} WITH (
                            FORMAT = 'json_each_row',
                            SCHEMA (time String NOT NULL, level String NOT NULL, host String NOT NULL)
                        )
                );
                $filtered = (SELECT * FROM $input WHERE level == 'error');

                $number_errors = (
                    SELECT host, COUNT(*) AS error_count, CAST(HOP_START() AS String) AS ts, CAST("id1" AS Utf8) AS jk
                    FROM $filtered
                    GROUP BY
                        HOP(CAST(time AS Timestamp), 'PT600S', 'PT600S', 'PT0S'),
                        host
                );

                $joined = (
                    SELECT n.host AS host, n.error_count AS error_count, n.ts AS ts, r.value AS rv, c.value AS cv
                    FROM $number_errors AS n
                    LEFT JOIN join_row_table AS r ON n.jk = r.id
                    CROSS JOIN join_column_table AS c
                );

                $json = (SELECT ToBytes(Unwrap(Yson::SerializeJson(Yson::From(AsStruct(host AS host, error_count AS error_count, ts AS ts))))) || Unwrap(rv) || Unwrap(cv)
                    FROM $joined
                );

                INSERT INTO {self.output_object}
                SELECT * FROM $json;
                END DO;

            """
            session_pool.execute_with_retries(query)
        wait_zero_checkpoint(self.cluster, f"{self.database_path}/{self.query_name}")

    def create_simple_streaming_query_with_join(self):
        logger.debug("create_simple_streaming_query_with_join")
        self.query_name = "my_queries/query_name"
        with ydb.QuerySessionPool(self.driver) as session_pool:
            query = f"""
                CREATE STREAMING QUERY IF NOT EXISTS `{self.query_name}` AS DO BEGIN

                $input = (
                    SELECT
                        i.*, CAST("id1" AS Utf8) AS jk
                    FROM
                        {self.input_object} WITH (
                            FORMAT = 'json_each_row',
                            SCHEMA (time String NOT NULL, level String NOT NULL, host String NOT NULL)
                        )
                    AS i
                );

                $joined = (
                    SELECT i.*, r.value AS rv, c.value AS cv
                    FROM $input AS i
                    LEFT JOIN join_row_table AS r ON i.jk = r.id
                    CROSS JOIN join_column_table AS c
                );

                $json = (SELECT ToBytes(Unwrap(Yson::SerializeJson(Yson::From(AsStruct(host AS host, level AS level, time AS time))))) || Unwrap(rv) || Unwrap(cv)
                    FROM $joined
                );

                INSERT INTO {self.output_object}
                SELECT * FROM $json;
                END DO;

            """
            session_pool.execute_with_retries(query)
        wait_zero_checkpoint(self.cluster, f"{self.database_path}/{self.query_name}")

    def create_multi_output_objects(self, external):
        if min(self.versions) < (26, 1):
            logger.debug("skip multi output into YDB table, only available since 26-1")
            pytest.skip("Streaming query output into YDB table only available since 26-1")

        logger.debug("create_multi_output_objects")
        self.create_objects(external, with_precompute=False)
        with ydb.QuerySessionPool(self.driver) as session_pool:
            session_pool.execute_with_retries("""
                CREATE TABLE multi_output_table (
                    data String NOT NULL,
                    PRIMARY KEY (data)
                );
            """)

    def create_streaming_query_with_multi_output(self):
        logger.debug("create_streaming_query_with_multi_output")
        self.query_name = "my_queries/query_name"
        with ydb.QuerySessionPool(self.driver) as session_pool:
            query = f"""
                CREATE STREAMING QUERY IF NOT EXISTS `{self.query_name}` AS DO BEGIN
                $input = (
                    SELECT * FROM
                        {self.input_object} WITH (
                            FORMAT = 'json_each_row',
                            SCHEMA (time String NOT NULL, level String NOT NULL, host String NOT NULL)
                        )
                );
                $filtered = (SELECT * FROM $input WHERE level == 'error');

                $number_errors = (
                    SELECT host, COUNT(*) AS error_count, CAST(HOP_START() AS String) AS ts
                    FROM $filtered
                    GROUP BY
                        HOP(CAST(time AS Timestamp), 'PT600S', 'PT600S', 'PT0S'),
                        host
                );

                $json = (SELECT ToBytes(Unwrap(Yson::SerializeJson(Yson::From(TableRow())))) AS data
                    FROM $number_errors
                );

                INSERT INTO {self.output_object}
                SELECT data FROM $json;

                UPSERT INTO multi_output_table
                SELECT data FROM $json;
                END DO;

            """
            session_pool.execute_with_retries(query)
        wait_zero_checkpoint(self.cluster, f"{self.database_path}/{self.query_name}")

    def create_simple_streaming_query_with_multi_output(self):
        logger.debug("create_simple_streaming_query_with_multi_output")
        self.query_name = "my_queries/query_name"
        with ydb.QuerySessionPool(self.driver) as session_pool:
            query = f"""
                CREATE STREAMING QUERY IF NOT EXISTS `{self.query_name}` AS DO BEGIN
                $input = (
                    SELECT
                        *
                    FROM
                        {self.input_object} WITH (
                            FORMAT = 'json_each_row',
                            SCHEMA (time String NOT NULL, level String NOT NULL, host String NOT NULL)
                        )
                );

                $json = (SELECT ToBytes(Unwrap(Yson::SerializeJson(Yson::From(TableRow())))) AS data
                    FROM $input
                );

                INSERT INTO {self.output_object}
                SELECT data FROM $json;

                UPSERT INTO multi_output_table
                SELECT data FROM $json;
                END DO;

            """
            session_pool.execute_with_retries(query)
        wait_zero_checkpoint(self.cluster, f"{self.database_path}/{self.query_name}")

    def check_multi_output_table(self, expected_count):
        logger.debug("check_multi_output_table")
        # The table sink may commit slightly after the topic output is read, so poll until consistent
        deadline = time.time() + 30
        count = None
        while True:
            with ydb.QuerySessionPool(self.driver) as session_pool:
                result_sets = session_pool.execute_with_retries("SELECT COUNT(*) AS cnt FROM multi_output_table")
                count = result_sets[0].rows[0].cnt
            if count == expected_count:
                return
            assert time.time() < deadline, f"multi_output_table expected {expected_count} rows, got {count}"
            time.sleep(1)

    def do_write_read(self, input, acceptor: MessageAcceptor):
        logger.debug("do_write_read")
        endpoint = f"localhost:{self.cluster.nodes[1].port}"
        time.sleep(2)
        logger.debug("write data to stream")
        write_stream(path=self.input_topic, data=input, database=self.database_path, endpoint=endpoint)
        read_and_check_data(
            self,
            f"/Root/{self.query_name}",
            acceptor,
            endpoint,
            self.database_path,
            self.consumer_name,
            self.output_topic,
        )

    def do_test_part1(self, extra_suffix='') -> MessageAcceptor:
        suffix = ('value1' if self.test_precompute_queries else '') + extra_suffix
        input = [
            '{"time": "2025-01-01T00:00:00.000000Z", "level": "error", "host": "host-1"}',
            '{"time": "2025-01-01T00:04:00.000000Z", "level": "error", "host": "host-2"}',
            '{"time": "2025-01-01T00:08:00.000000Z", "level": "error", "host": "host-1"}',
            '{"time": "2025-01-01T00:12:00.000000Z", "level": "error", "host": "host-2"}',
            '{"time": "2025-01-01T00:12:00.000000Z", "level": "error", "host": "host-1"}',
        ]
        acceptor = MessageAcceptor()
        acceptor.accept(['{"error_count":1,"host":"host-2","ts":"2025-01-01T00:00:00Z"}' + suffix], ordered_group=2)
        acceptor.accept(['{"error_count":2,"host":"host-1","ts":"2025-01-01T00:00:00Z"}' + suffix], ordered_group=1)
        self.do_write_read(input, acceptor)
        return acceptor

    def do_test_part2(self, acceptor: MessageAcceptor, extra_suffix=''):
        suffix = ('value1' if self.test_precompute_queries else '') + extra_suffix
        input = [
            '{"time": "2025-01-01T00:15:00.000000Z", "level": "error", "host": "host-2"}',
            '{"time": "2025-01-01T00:22:00.000000Z", "level": "error", "host": "host-1"}',
            '{"time": "2025-01-01T00:22:00.000000Z", "level": "error", "host": "host-2"}',
        ]
        acceptor.accept(['{"error_count":2,"host":"host-2","ts":"2025-01-01T00:10:00Z"}' + suffix], ordered_group=2)
        acceptor.accept(['{"error_count":1,"host":"host-1","ts":"2025-01-01T00:10:00Z"}' + suffix], ordered_group=1)
        self.do_write_read(input, acceptor)


class TestStreamingMixedCluster(StreamingTestBase, MixedClusterFixture):
    @pytest.fixture(autouse=True, scope="function")
    def setup(self):
        yield from self.setup_cluster()

    @link_test_case("#27924")
    @pytest.mark.parametrize("external", [True, False])
    def test_mixed_cluster(self, external):
        self.create_objects(external)
        self.create_streaming_query()
        acceptor = self.do_test_part1()
        self.do_test_part2(acceptor)

    @link_test_case("#46772")
    @pytest.mark.parametrize("external", [True, False])
    def test_mixed_cluster_join(self, external):
        self.create_objects(external, with_precompute=False)
        self.create_join_objects()
        self.create_streaming_query_with_join()
        acceptor = self.do_test_part1(extra_suffix='-row-col')
        self.do_test_part2(acceptor, extra_suffix='-row-col')

    @link_test_case("#48465")
    @pytest.mark.parametrize("external", [True, False])
    def test_mixed_cluster_multi_output(self, external):
        self.create_multi_output_objects(external)
        self.create_streaming_query_with_multi_output()
        acceptor = self.do_test_part1()
        self.check_multi_output_table(2)
        self.do_test_part2(acceptor)
        self.check_multi_output_table(4)


class TestStreamingRestartToAnotherVersion(StreamingTestBase, RestartToAnotherVersionFixture):
    @pytest.fixture(autouse=True, scope="function")
    def setup(self):
        yield from self.setup_cluster()

    @link_test_case("#27924")
    @pytest.mark.parametrize("external", [True, False])
    def test_restart_to_another_version(self, external):
        self.create_objects(external)
        self.create_streaming_query()
        acceptor = self.do_test_part1()
        self.change_cluster_version()
        acceptor.reset()
        self.do_test_part2(acceptor)

    @link_test_case("#46772")
    @pytest.mark.parametrize("external", [True, False])
    def test_restart_to_another_version_join(self, external):
        self.create_objects(external, with_precompute=False)
        self.create_join_objects()
        self.create_streaming_query_with_join()
        acceptor = self.do_test_part1(extra_suffix='-row-col')
        self.change_cluster_version()
        acceptor.reset()
        self.do_test_part2(acceptor, extra_suffix='-row-col')

    @link_test_case("#48465")
    @pytest.mark.parametrize("external", [True, False])
    def test_restart_to_another_version_multi_output(self, external):
        self.create_multi_output_objects(external)
        self.create_streaming_query_with_multi_output()
        acceptor = self.do_test_part1()
        self.check_multi_output_table(2)
        self.change_cluster_version()
        acceptor.reset()
        self.do_test_part2(acceptor)
        self.check_multi_output_table(4)


class TestStreamingRollingUpgradeAndDowngrade(StreamingTestBase, RollingUpgradeAndDowngradeFixture):
    @pytest.fixture(autouse=True, scope="function")
    def setup(self):
        yield from self.setup_cluster()

    @link_test_case("#27924")
    @pytest.mark.parametrize("external", [True, False])
    def test_rolling_upgrade(self, external):
        self.create_objects(external)
        self.create_simple_streaming_query()
        suffix = 'value1' if self.test_precompute_queries else ''
        acceptor = MessageAcceptor()

        for i, _ in enumerate(self.roll()):  # every iteration is a step in rolling upgrade process
            #
            # 2. check written data is correct during rolling upgrade
            #
            input = [f'{{"time": "2025-01-01T00:15:00.000000Z", "level": "error", "host": "host-{i}"}}']
            acceptor.reset()
            acceptor.accept([f'{{"host":"host-{i}","level":"error","time":"2025-01-01T00:15:00.000000Z"}}{suffix}'])
            self.do_write_read(input, acceptor)
            time.sleep(0.5)

    @link_test_case("#46772")
    @pytest.mark.parametrize("external", [True, False])
    def test_rolling_upgrade_join(self, external):
        self.create_objects(external, with_precompute=False)
        self.create_join_objects()
        self.create_simple_streaming_query_with_join()
        suffix = '-row-col'
        acceptor = MessageAcceptor()

        for i, _ in enumerate(self.roll()):  # every iteration is a step in rolling upgrade process
            #
            # 2. check written data is correct during rolling upgrade
            #
            input = [f'{{"time": "2025-01-01T00:15:00.000000Z", "level": "error", "host": "host-{i}"}}']
            acceptor.reset()
            acceptor.accept([f'{{"host":"host-{i}","level":"error","time":"2025-01-01T00:15:00.000000Z"}}{suffix}'])
            self.do_write_read(input, acceptor)
            time.sleep(0.5)

    @link_test_case("#48465")
    @pytest.mark.parametrize("external", [True, False])
    def test_rolling_upgrade_multi_output(self, external):
        self.create_multi_output_objects(external)
        self.create_simple_streaming_query_with_multi_output()
        acceptor = MessageAcceptor()

        for i, _ in enumerate(self.roll()):  # every iteration is a step in rolling upgrade process
            #
            # 2. check written data is correct in both outputs during rolling upgrade
            #
            input = [f'{{"time": "2025-01-01T00:15:00.000000Z", "level": "error", "host": "host-{i}"}}']
            acceptor.reset()
            acceptor.accept([f'{{"host":"host-{i}","level":"error","time":"2025-01-01T00:15:00.000000Z"}}'])
            self.do_write_read(input, acceptor)
            self.check_multi_output_table(i + 1)
            time.sleep(0.5)


class TestStreamingPartitionGrowthCompatibility(StreamingTestBase, RollingUpgradeAndDowngradeFixture):
    @pytest.fixture(autouse=True, scope="function")
    def setup(self):
        if min(self.versions) < (26, 4):
            pytest.skip("Refreshing partitions in a saved streaming graph is available since 26.4")
        yield from self.setup_cluster(extra_feature_flags=["enable_updating_partitions_on_streaming_query_restart"])

    @pytest.mark.parametrize("external", [True, False])
    def test_partition_growth_during_rolling_upgrade_and_downgrade(self, external):
        self.create_objects(external, with_precompute=False)
        self.create_simple_streaming_query()
        wait_completed_checkpoints(
            self.cluster, f"{self.database_path}/{self.query_name}", checkpoints_count=1, wait_delta=False
        )
        try:
            for step, _ in enumerate(self.roll()):
                # Each step changes the topic while the saved query keeps running.
                count = len(self.driver.topic_client.describe_topic(self.input_topic).partitions) + 1
                self.driver.topic_client.alter_topic(self.input_topic, set_min_active_partitions=count)
                expected = {f"step-{step}-partition-{partition}" for partition in range(count)}
                for partition in range(count):
                    message = json.dumps(
                        {
                            "time": "2026-01-01T00:00:00.000000Z",
                            "level": "error",
                            "host": f"step-{step}-partition-{partition}",
                        }
                    )
                    writer = self.driver.topic_client.writer(self.input_topic, partition_id=partition)
                    try:
                        writer.write_with_ack(message, timeout=60)
                    finally:
                        writer.close(flush=False, timeout=30)

                received = set()
                deadline = time.monotonic() + 120
                reader = self.driver.topic_client.reader(self.output_topic, consumer=self.consumer_name)
                try:
                    while not expected.issubset(received):
                        assert (
                            time.monotonic() < deadline
                        ), f"Missing messages after rolling step {step}: {expected - received}"
                        try:
                            batch = reader.receive_batch(timeout=min(1, max(0.01, deadline - time.monotonic())))
                        except TimeoutError:
                            continue
                        if batch is None:
                            continue
                        received.update(json.loads(message.data)["host"] for message in batch.messages)
                        reader.commit(batch)
                finally:
                    reader.close(timeout=30)
                # New partitions must be included in the restored checkpoint graph as well.
                wait_completed_checkpoints(self.cluster, f"{self.database_path}/{self.query_name}")
        finally:
            with ydb.QuerySessionPool(self.driver) as session_pool:
                session_pool.execute_with_retries(f"DROP STREAMING QUERY `{self.query_name}`;")


class ReadFromTestBase(StreamingTestBase):
    query_name = "my_queries/read_from"
    input_consumer = "replay_reader"

    @pytest.fixture(autouse=True, scope="function")
    def setup(self):
        if min(self.versions) < (26, 4):
            pytest.skip("Streaming query READ_FROM is available since 26.4")
        yield from self.setup_cluster(extra_feature_flags=["enable_streaming_query_read_from"])

    def write(self, message):
        with self.driver.topic_client.writer(self.input_topic, partition_id=0) as writer:
            writer.write_with_ack(message, timeout=60)
        self.history.append(message)

    def write_and_expect(self, message):
        self.write(message)
        self.expect([message])

    def wait_for_consumer(self, offset, active):
        def stats():
            description = self.driver.topic_client.describe_consumer(
                self.input_topic, self.input_consumer, include_stats=True
            )
            return description.partitions[0].partition_consumer_stats

        def ready():
            current = stats()
            return current and current.committed_offset == offset and bool(current.read_session_id) == active

        assert wait_for(ready, timeout_seconds=60, step_seconds=0.5), (offset, active, stats())

    def expect(self, messages):
        # Start a new expectation for each replay. An earlier delivery of the
        # same payload must not satisfy the current READ_FROM.
        acceptor = MessageAcceptor()
        acceptor.accept(messages)
        read_and_check_data(
            self,
            self.query_path,
            acceptor,
            f"localhost:{self.cluster.nodes[1].port}",
            self.database_path,
            self.consumer_name,
            self.output_topic,
        )
        wait_completed_checkpoints(self.cluster, self.query_path)
        if self.with_consumer:
            self.wait_for_consumer(offset=len(self.history), active=True)
        # read_and_check_data commits exactly the expected output. Check for
        # extra replay even when this is the last assertion before teardown.
        output = self.driver.topic_client.describe_consumer(self.output_topic, self.consumer_name, include_stats=True)
        partition = output.partitions[0]
        assert partition.partition_consumer_stats.committed_offset == partition.partition_stats.partition_end, output

    @contextmanager
    def running_query(self, external, with_consumer):
        self.create_objects(external, with_precompute=False)
        self.query_path = f"{self.database_path}/{self.query_name}"
        self.with_consumer = with_consumer
        self.history = []
        pragma = ""
        if with_consumer:
            self.execute(f"ALTER TOPIC `{self.input_topic}` ADD CONSUMER {self.input_consumer};")
            pragma = f'PRAGMA pq.Consumer = "{self.input_consumer}";'

        self.write(message="before-cutoff")
        # Topic write times have millisecond precision. Keep the two writes
        # on opposite sides of the cutoff even on a fast local cluster.
        time.sleep(0.01)
        cutoff = datetime.now(tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")
        self.read_from = f'Timestamp("{cutoff}")'
        self.write(message="after-cutoff")

        if with_consumer:
            self.driver.topic_client.commit_offset(
                self.input_topic, self.input_consumer, partition_id=0, offset=len(self.history)
            )
            self.wait_for_consumer(offset=len(self.history), active=False)

        self.execute(f"""
            CREATE STREAMING QUERY IF NOT EXISTS `{self.query_name}` WITH (READ_FROM = {self.read_from}) AS DO BEGIN
                {pragma}
                INSERT INTO {self.output_object} SELECT Data FROM {self.input_object};
            END DO;
        """)
        try:
            self.expect(self.history[1:])
            yield
        finally:
            if self.driver is not None:
                self.execute(f"DROP STREAMING QUERY IF EXISTS `{self.query_name}`;")


class TestReadFromMixedCluster(ReadFromTestBase, MixedClusterFixture):
    @pytest.mark.parametrize("external", [False, True], ids=["local", "external"])
    def test_latest_then_rewind_past_consumer_commit(self, external):
        with self.running_query(external, with_consumer=True):
            self.execute(f"ALTER STREAMING QUERY `{self.query_name}` SET (RUN = FALSE);")
            self.wait_for_consumer(offset=len(self.history), active=False)
            self.write(message="skip-on-latest")
            self.execute(f"ALTER STREAMING QUERY `{self.query_name}` SET (RUN = TRUE, READ_FROM = LATEST);")
            self.wait_for_consumer(offset=len(self.history) - 1, active=True)
            self.write_and_expect(message="live")

            self.execute(f"ALTER STREAMING QUERY `{self.query_name}` SET (READ_FROM = EARLIEST);")
            self.expect(self.history)


class TestReadFromRestart(ReadFromTestBase, RestartToAnotherVersionFixture):
    @pytest.mark.parametrize("external", [False, True], ids=["local", "external"])
    def test_restore_then_override_checkpoint(self, external):
        with self.running_query(external, with_consumer=True):
            self.change_cluster_version()
            self.write_and_expect(message="after-version-change")

            self.execute(f"""
                ALTER STREAMING QUERY `{self.query_name}`
                SET (READ_FROM = CurrentUtcTimestamp() - Interval("PT1H"));
            """)
            self.expect(self.history)
            self.execute(f"ALTER STREAMING QUERY `{self.query_name}` SET (RUN = FALSE);")
            self.wait_for_consumer(offset=len(self.history), active=False)
            self.write(message="while-stopped")
            self.execute(f"ALTER STREAMING QUERY `{self.query_name}` SET (RUN = TRUE);")
            self.expect([self.history[-1]])


class TestReadFromRolling(ReadFromTestBase, RollingUpgradeAndDowngradeFixture):
    @pytest.mark.parametrize(
        "external, with_consumer",
        [(False, False), (False, True), (True, True)],
        ids=["local-no-consumer", "local-consumer", "external-consumer"],
    )
    def test_read_from_during_upgrade_and_downgrade(self, external, with_consumer):
        # With no consumer, only the saved checkpoint can prevent a replay.
        with self.running_query(external, with_consumer):
            nodes = len(self.cluster.nodes) + len(self.cluster.slots)
            for step, _ in enumerate(self.roll()):
                self.write_and_expect(f"rolling-step-{step}")

                # roll() yields once before changing any node. Exercise ALTER
                # on the first mixed cluster in each direction.
                if step == 1:
                    self.execute(f"ALTER STREAMING QUERY `{self.query_name}` SET (READ_FROM = EARLIEST);")
                    self.expect(self.history)
                elif step == nodes + 1:
                    self.execute(f"ALTER STREAMING QUERY `{self.query_name}` SET (READ_FROM = {self.read_from});")
                    self.expect(self.history[1:])


class ExactlyOnceTestBase(StreamingTestBase):
    query_name = "my_queries/exactly_once"

    @pytest.fixture(autouse=True)
    def setup(self):
        if min(self.versions) < (26, 4):
            pytest.skip("Exactly-once topic writes are available since 26.4")
        yield from self.setup_cluster(
            default_clusteradmin="root@builtin",
            extra_feature_flags=["enable_exactly_once_topics_writing", "enable_topic_deferred_publish"],
        )

    def create_driver(self):
        # Deferred publications require an authenticated writer after every driver recreation.
        config = ydb.DriverConfig(endpoint=self.endpoint, database=self.database_path, auth_token="root@builtin")
        driver = ydb.Driver(config)
        driver.wait(timeout=60)
        return driver

    @contextmanager
    def running_query(self):
        self.create_objects(external=False, with_precompute=False)
        self.query_path = f"{self.database_path}/{self.query_name}"
        self.next_offset = 0
        self.execute(f"""
            CREATE STREAMING QUERY IF NOT EXISTS `{self.query_name}` AS DO BEGIN
                INSERT INTO {self.output_object} WITH (DELIVERY_GUARANTEE = "exactly_once")
                SELECT Data FROM {self.input_object};
            END DO;
        """)
        try:
            wait_zero_checkpoint(self.cluster, self.query_path)
            yield
        finally:
            if self.driver is not None:
                self.execute(f"DROP STREAMING QUERY IF EXISTS `{self.query_name}`;")

    def write(self, message):
        with self.driver.topic_client.writer(self.input_topic, partition_id=0) as writer:
            writer.write_with_ack(message, timeout=60)

    def check_output_end(self):
        output = self.driver.topic_client.describe_topic(self.output_topic, include_stats=True)
        (partition,) = output.partitions
        assert partition.partition_stats.partition_end == self.next_offset, (self.next_offset, output)

    def expect(self, *messages):
        with self.driver.topic_client.reader(self.output_topic, consumer=self.consumer_name) as reader:
            for expected in messages:
                message = reader.receive_message(timeout=120)
                assert (message.offset, message.data) == (self.next_offset, expected.encode())
                reader.commit_with_ack(message, timeout=60)
                self.next_offset += 1
        # Catch a replay appended after the last expected record, including at the final rolling step.
        wait_completed_checkpoints(self.cluster, self.query_path)
        self.check_output_end()

    def wait_for_deferred_write(self, previous=None):
        def destinations():
            result = self.execute("SELECT int_publication_id FROM `.metadata/topic_deferred_publication_destinations`;")
            return {row["int_publication_id"] for row in result[0].rows}

        assert wait_for(lambda: bool(destinations() - {previous}), timeout_seconds=90), (previous, destinations())
        self.check_output_end()
        (publication,) = destinations()
        return publication

    def defer_write(self):
        self.write(message="committed")
        self.expect("committed")
        # Leave one registered write outside the saved checkpoint without racing a periodic commit.
        self.execute(f'ALTER STREAMING QUERY `{self.query_name}` SET (CHECKPOINT_INTERVAL = "PT1H");')
        self.write(message="pending")
        return self.wait_for_deferred_write()

    def resume_publication(self):
        self.execute(f'ALTER STREAMING QUERY `{self.query_name}` SET (RUN = TRUE, CHECKPOINT_INTERVAL = "PT1S");')


class TestExactlyOnceMixedCluster(ExactlyOnceTestBase, MixedClusterFixture):
    def test_exactly_once_query_restart(self):
        with self.running_query():
            self.defer_write()
            self.execute(f"ALTER STREAMING QUERY `{self.query_name}` SET (RUN = FALSE);")
            self.write(message="while-stopped")
            self.check_output_end()
            self.resume_publication()
            self.expect("pending", "while-stopped")


class TestExactlyOnceRestart(ExactlyOnceTestBase, RestartToAnotherVersionFixture):
    def test_exactly_once_pending_write_across_restart(self):
        with self.running_query():
            publication = self.defer_write()
            self.change_cluster_version()
            # The restored sink must cancel the old publication and replay the pending input.
            self.wait_for_deferred_write(previous=publication)
            self.resume_publication()
            self.write(message="after-restart")
            self.expect("pending", "after-restart")


class TestExactlyOnceRolling(ExactlyOnceTestBase, RollingUpgradeAndDowngradeFixture):
    def test_exactly_once_rolling_upgrade_and_downgrade(self):
        with self.running_query():
            for step, _ in enumerate(self.roll()):
                message = f"rolling-step-{step}"
                self.write(message)
                self.expect(message)
