import logging
from contextlib import ExitStack

import pytest

from ydb.tests.fq.streaming_common.common import get_completed_checkpoints
from ydb.tests.library.common.types import Erasure
from ydb.tests.library.common.wait_for import wait_for
from ydb.tests.library.stress.fixtures import StressFixture
from ydb.tests.oss.ydb_sdk_import import ydb
from ydb.tests.stress.streaming.workload.read_from import ReadFromTraffic

logger = logging.getLogger(__name__)


class TestReadFrom(StressFixture):
    @pytest.fixture(autouse=True)
    def setup(self):
        yield from self.setup_cluster(
            erasure=Erasure.MIRROR_3_DC,
            extra_feature_flags=[
                "enable_external_data_sources",
                "enable_shared_reading_in_streaming_queries",
                "enable_streaming_queries",
                "enable_streaming_queries_counters",
                "enable_streaming_query_read_from",
                "enable_topics_sql_io_operations",
            ],
            disabled_feature_flags=["enable_streaming_query_disposition"],
        )

    def wait_for_checkpoints(self, queries):
        def counts():
            return {
                name: get_completed_checkpoints(self.cluster, f"{self.database}/{name}", expect_counters_exist=True)
                for name in queries
            }

        before = counts()

        def completed():
            current = counts()
            return all(current[name] >= before[name] + 2 for name in queries)

        # A checkpoint already in flight may predate the last verified output.
        assert wait_for(completed, timeout_seconds=120, step_seconds=0.5, multiply=1), (before, counts())

    def test_read_from_under_load(self):
        partitions = 4
        input_topic = "replay/input"
        queries = {
            "replay/direct": (f"`{input_topic}`", "direct_reader"),
            "replay/shared": (f"`replay_source`.`{input_topic}`", "shared_reader"),
            "replay/anonymous": (f"`{input_topic}`", None),
        }
        consumers = [consumer for _, consumer in queries.values() if consumer]
        outputs = {name: f"{name}_out" for name in queries}
        with ydb.QuerySessionPool(self.driver) as pool, ExitStack() as cleanup:
            execute = pool.execute_with_retries
            execute(f"""
                CREATE TOPIC `{input_topic}` (CONSUMER direct_reader, CONSUMER shared_reader)
                    WITH (MIN_ACTIVE_PARTITIONS = {partitions}, MAX_ACTIVE_PARTITIONS = {partitions});
                CREATE EXTERNAL DATA SOURCE replay_source WITH (
                    SOURCE_TYPE = "Ydb", LOCATION = "localhost:{self.cluster.nodes[1].port}",
                    DATABASE_NAME = "{self.database}", AUTH_METHOD = "NONE", SHARED_READING = "TRUE"
                );
            """)
            for topic in outputs.values():
                execute(f"CREATE TOPIC `{topic}` (CONSUMER validator);")

            def verify(first=None, previous=None):
                traffic.wait_for_partitions(partitions)
                traffic.wait_for_sessions(consumers, active=True)
                # LATEST starts independently on each reader while writes continue.
                if first is None:
                    first = traffic.acknowledged()
                traffic.sample(seconds=max(1, int(self.base_duration) // 4))
                end = traffic.acknowledged()
                traffic.wait_for_delivery(first, end, previous)
                self.wait_for_checkpoints(queries)
                return end

            def stop(phase, excluded, end):
                for name in queries:
                    execute(f"ALTER STREAMING QUERY `{name}` SET (RUN = FALSE);")
                traffic.wait_for_sessions(consumers, active=False)
                return traffic.finish_phase(phase, excluded, end)

            with ReadFromTraffic(
                self.driver.topic_client,
                input_topic,
                list(outputs.values()),
                consumer="validator",
                partitions_count=partitions,
            ) as traffic:
                timestamp, replay_start = traffic.timestamp_boundary()
                traffic.commit_backlog(consumers)
                # Leave uncommitted history, too. LATEST must skip both kinds.
                backlog_end = traffic.wait_for_backlog()
                for name, (source, consumer) in queries.items():
                    pragma = f'PRAGMA pq.Consumer = "{consumer}";' if consumer else ""
                    execute(f"""
                        CREATE STREAMING QUERY `{name}` WITH (
                            READ_FROM = LATEST, CHECKPOINT_INTERVAL = "PT2S"
                        ) AS DO BEGIN
                            {pragma}
                            INSERT INTO `{outputs[name]}` SELECT Data FROM {source};
                        END DO;
                    """)
                    cleanup.callback(execute, f"DROP STREAMING QUERY IF EXISTS `{name}`;")

                live_end = verify()
                stop(phase="LATEST", excluded=backlog_end, end=live_end)

                traffic.commit_backlog(consumers)
                for name in queries:
                    execute(f'ALTER STREAMING QUERY `{name}` SET (RUN = TRUE, READ_FROM = Timestamp("{timestamp}"));')
                checkpointed = verify(first=replay_start)
                tail = stop(phase="timestamp", excluded=replay_start, end=checkpointed)

                # Each query can checkpoint a different tail while stopping.
                # Require the union across the restart, including all writes during downtime.
                traffic.wait_for_backlog()
                for name in queries:
                    execute(f"ALTER STREAMING QUERY `{name}` SET (RUN = TRUE);")
                resumed_end = verify(first=checkpointed, previous=tail)
                stop(phase="checkpoint", excluded=checkpointed, end=resumed_end)

                traffic.commit_backlog(consumers)
                lookback = int(self.base_duration) + 3600
                relative = f'CurrentUtcTimestamp() - Interval("PT{lookback}S")'
                for name in queries:
                    position = relative if name == "replay/shared" else "EARLIEST"
                    execute(f"ALTER STREAMING QUERY `{name}` SET (RUN = TRUE, READ_FROM = {position});")
                verify(first=0)

            # Context exit stops the writer and checks the entire input, including the tail.
            logger.info("Replayed %d acknowledged messages, duplicates: %s", len(traffic.expected), traffic.duplicates)
