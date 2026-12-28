import logging
import time
from contextlib import ExitStack

from .read_from import ReadFromTraffic

logger = logging.getLogger(__name__)


def check_topic_size(topic_client, topic, expected):
    description = topic_client.describe_topic(topic, include_stats=True)
    ends = {}
    for partition in description.partitions:
        stats = partition.partition_stats
        assert stats is not None and stats.partition_start == 0, partition
        ends[partition.partition_id] = stats.partition_end
    assert sum(ends.values()) == expected, f"Expected {expected} records in {topic}, partition ends {ends}"


def run_exactly_once(workload, duration):
    partitions = workload.partitions_count
    input_topic = workload.input_topic
    output_topic = workload.output_topic
    query = workload.query_name
    consumer = "input_reader"
    execute = workload.pool.execute_with_retries
    topic_client = workload.driver.topic_client
    with ExitStack() as cleanup:
        for topic, reader in [(input_topic, consumer), (output_topic, "validator")]:
            execute(f"""
                CREATE TOPIC `{topic}` (CONSUMER {reader})
                    WITH (MIN_ACTIVE_PARTITIONS = {partitions}, MAX_ACTIVE_PARTITIONS = {partitions});
            """)
            cleanup.callback(execute, f"DROP TOPIC `{topic}`;")

        execute(f"""
            CREATE STREAMING QUERY `{query}` WITH (CHECKPOINT_INTERVAL = "PT2S") AS DO BEGIN
                PRAGMA pq.Consumer = "{consumer}";
                INSERT INTO `{output_topic}` WITH (DELIVERY_GUARANTEE = "exactly_once")
                SELECT Data FROM `{input_topic}`;
            END DO;
        """)
        cleanup.callback(execute, f"DROP STREAMING QUERY IF EXISTS `{query}`;")
        workload.wait_for_checkpoints([query], count=1)
        with ReadFromTraffic(
            topic_client, input_topic, [output_topic], consumer="validator", partitions_count=partitions
        ) as traffic:
            deadline = time.monotonic() + duration
            traffic.wait_for_partitions(partitions)
            first = 0
            while True:
                traffic.wait_for_sessions([consumer], active=True)
                end = traffic.wait_for_backlog()
                traffic.wait_for_delivery(first, end)
                workload.wait_for_checkpoints([query], count=1)
                logger.info("Verified delivery through input ID %d", end - 1)
                if time.monotonic() >= deadline:
                    break
                first = end
                execute(f"ALTER STREAMING QUERY `{query}` SET (RUN = FALSE);")
                traffic.wait_for_sessions([consumer], active=False)
                traffic.wait_for_backlog()
                execute(f"ALTER STREAMING QUERY `{query}` SET (RUN = TRUE);")

        # Context exit checks all IDs, including the last batch acknowledged during shutdown.
        workload.wait_for_checkpoints([query])
        path = f"{workload.database.rstrip('/')}/{query}"
        pending = execute(f"""
            SELECT int_publication_id FROM `.metadata/topic_deferred_publications`
            WHERE StartsWith(writer_identity, "__ydb_streaming:{path}:");
        """)[0].rows
        assert not pending, f"Unfinished publications for {path}: {pending}"

        # SDK redelivery reuses an offset. A duplicate publication adds a record, even past the final ID.
        expected = traffic.acknowledged()
        check_topic_size(topic_client, input_topic, expected)
        check_topic_size(topic_client, output_topic, expected)
        logger.info("Verified exactly-once publication of %d messages", expected)
