# -*- coding: utf-8 -*-
import os
import pytest
import yatest

from ydb.tests.fq.streaming_common.common import get_completed_checkpoints, wait_completed_checkpoints
from ydb.tests.library.common.types import Erasure
from ydb.tests.library.common.wait_for import wait_for
from ydb.tests.library.stress.fixtures import StressFixture
from ydb.tests.library.harness.util import LogLevels
from ydb.tests.oss.ydb_sdk_import import ydb
from ydb.tests.stress.streaming.workload import Workload
from ydb.tests.stress.streaming.workload.partition_growth import PartitionGrowthTraffic
import logging

logger = logging.getLogger(__name__)


class TestYdbWorkload(StressFixture):
    @pytest.fixture(autouse=True, scope="function")
    def setup(self, request):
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
                "enable_updating_partitions_on_streaming_query_restart": True,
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
                **getattr(request, "param", {}),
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
            "--path",
            "streaming_stress",
        ]
        nodes = self.cluster.slots or self.cluster.nodes
        for node in nodes.values():
            cmd.extend(["--mon-endpoint", f"http://localhost:{node.mon_port}"])
        yatest.common.execute(cmd, wait=True)

    @pytest.mark.parametrize("setup", [{"enable_htap_tx": False}], indirect=True, ids=["htap_disabled"])
    def test_row_only_cleanup_after_lost_create_response(self, setup, monkeypatch):
        prefix = "streaming_stress/attempt"
        with pytest.raises(TimeoutError, match="lost CREATE response"), Workload(
            endpoint=f"localhost:{self.cluster.nodes[1].port}",
            database=self.database,
            duration=60,
            partitions_count=1,
            prefix=prefix,
            monitoring_endpoints=[self.mon_endpoint],
            streamlookup=True,
            row_only_joins=True,
            cleanup_prefix=True,
            runner_grace_seconds=180,
        ) as workload:
            execute = workload.execute

            def lose_response(sql):
                result = execute(sql)
                # The two windowed queries are running and YDB has committed the SLJ topic.
                if sql.startswith(f"CREATE TOPIC `{prefix}/slj_output`"):
                    raise TimeoutError("lost CREATE response")
                return result

            monkeypatch.setattr(workload, "execute", lose_response)
            workload.loop()

        parent = self.driver.scheme_client.list_directory(f"{self.database}/streaming_stress")
        assert "attempt" not in {child.name for child in parent.children}

    def test_partition_growth_under_load(self):
        input_topic = "partition_growth/input"
        consumer = "partition_growth_consumer"
        output_topics = [f"partition_growth/output_{index}" for index in range(4)]
        query_names = []
        with ydb.QuerySessionPool(self.driver) as pool:
            pool.execute_with_retries(f"""
                CREATE TOPIC `{input_topic}` WITH (MIN_ACTIVE_PARTITIONS = 1, MAX_ACTIVE_PARTITIONS = 32);
                CREATE EXTERNAL DATA SOURCE partition_growth_source WITH (
                    SOURCE_TYPE = "Ydb", LOCATION = "localhost:{self.cluster.nodes[1].port}",
                    DATABASE_NAME = "{self.database}", AUTH_METHOD = "NONE"
                );
            """)
            try:
                for index, output_topic in enumerate(output_topics):
                    query_name = f"partition_growth/query_{index}"
                    source = f"`partition_growth_source`.`{input_topic}`" if index % 2 else f"`{input_topic}`"
                    # Resolve the sink only after its schema operation has completed.
                    pool.execute_with_retries(f"CREATE TOPIC `{output_topic}` (CONSUMER {consumer});")
                    # Keep the saved plan at one reader task as the topic grows.
                    pool.execute_with_retries(f"""
                        CREATE STREAMING QUERY `{query_name}` AS DO BEGIN
                            PRAGMA ydb.MaxTasksPerStage = "1";
                            INSERT INTO `{output_topic}` SELECT Data FROM {source};
                        END DO;
                    """)
                    query_names.append(query_name)
                    wait_completed_checkpoints(
                        self.cluster, f"{self.database}/{query_name}", checkpoints_count=1, wait_delta=False
                    )

                query_paths = {name: f"{self.database}/{name}" for name in query_names}
                with PartitionGrowthTraffic(self.driver.topic_client, input_topic, output_topics, consumer) as traffic:
                    traffic.wait_for_partitions(1)
                    for count in (4, 16, 32):
                        self.driver.topic_client.alter_topic(input_topic, set_min_active_partitions=count)
                        traffic.set_partitions_count(count)
                        traffic.wait_for_partitions(count)
                        before = {
                            name: get_completed_checkpoints(self.cluster, path, expect_counters_exist=True)
                            for name, path in query_paths.items()
                        }
                        traffic.sample(seconds=max(1, int(self.base_duration) // 3))
                        completed = {}

                        def checkpoints_advanced():
                            completed.update(
                                {
                                    name: get_completed_checkpoints(self.cluster, path, expect_counters_exist=True)
                                    for name, path in query_paths.items()
                                }
                            )
                            return all(completed[name] > before[name] for name in query_names)

                        # Wait for all queries together while the producer is still running.
                        assert wait_for(
                            checkpoints_advanced, timeout_seconds=120, step_seconds=0.5, multiply=1
                        ), f"No checkpoint progress with {count} partitions: before={before}, completed={completed}"
                logger.info(
                    "Acknowledged messages: %s; duplicates by query: %s", len(traffic.expected), traffic.duplicates
                )
                states = pool.execute_with_retries(
                    f"SELECT Status FROM `.sys/streaming_queries` WHERE Path LIKE '{self.database}/partition_growth/query_%'"
                )[0].rows
                assert len(states) == len(query_names), states
                assert all(row.Status == "RUNNING" for row in states), states
            finally:
                for query_name in query_names:
                    pool.execute_with_retries(f"DROP STREAMING QUERY `{query_name}`;")
