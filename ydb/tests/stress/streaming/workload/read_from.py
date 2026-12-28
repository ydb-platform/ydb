import logging
import time
from contextlib import ExitStack
from datetime import datetime, timedelta, timezone

from .partition_growth import PartitionGrowthTraffic

logger = logging.getLogger(__name__)


class ReadFromTraffic(PartitionGrowthTraffic):
    """Keep the writer running while each query changes its starting position."""

    def _wait(self, predicate, description, timeout=90):
        deadline = time.monotonic() + timeout
        while True:
            self._check_workers()
            if predicate():
                return
            assert time.monotonic() < deadline, description()
            self.stop_readers.wait(timeout=0.1)

    def acknowledged(self):
        # The producer acknowledges consecutive batches starting with ID zero.
        with self.lock:
            return len(self.expected)

    def wait_for_backlog(self):
        start = self.acknowledged()
        target = start + 4 * self.BATCH_SIZE * self.partitions_count
        self._wait(
            lambda: self.acknowledged() >= target,
            lambda: f"Input stalled at {self.acknowledged()} messages, expected at least {target}",
        )
        return self.acknowledged()

    def timestamp_boundary(self):
        # Pick the middle of the producer's pause after an acknowledged batch.
        # No partition has a write in flight there, even at millisecond precision.
        self.wait_for_backlog()
        with self.lock:
            first = len(self.expected)
            last_ack = datetime.fromtimestamp(self.last_ack_time, tz=timezone.utc)
            cutoff = last_ack + timedelta(seconds=self.BATCH_INTERVAL / 2)
        self.wait_for_backlog()
        return cutoff.strftime("%Y-%m-%dT%H:%M:%S.%fZ"), first

    def _consumer_stats(self, consumer):
        result = self.topic_client.describe_consumer(self.input_topic, consumer, include_stats=True)
        return {p.partition_id: p.partition_consumer_stats for p in result.partitions}

    def wait_for_sessions(self, consumers, active):
        def sessions():
            return {
                consumer: {
                    pid for pid, stats in self._consumer_stats(consumer).items() if stats and stats.read_session_id
                }
                for consumer in consumers
            }

        expected = set(range(self.partitions_count)) if active else set()
        self._wait(
            lambda: all(ids == expected for ids in sessions().values()),
            lambda: f"Expected active sessions on {expected}, got {sessions()}",
        )

    def commit_backlog(self, consumers):
        # Shared reading stores its progress in checkpoints. Commit explicitly
        # with no active sessions so both readers must rewind on every partition.
        description = self.topic_client.describe_topic(self.input_topic, include_stats=True)
        ends = {p.partition_id: p.partition_stats.partition_end for p in description.partitions}
        assert len(ends) == self.partitions_count and min(ends.values()) > 0, ends
        for consumer in consumers:
            for partition, offset in ends.items():
                self.topic_client.commit_offset(self.input_topic, consumer, partition_id=partition, offset=offset)

        def committed():
            return {
                consumer: {
                    pid: stats.committed_offset for pid, stats in self._consumer_stats(consumer).items() if stats
                }
                for consumer in consumers
            }

        self._wait(
            lambda: all(offsets == ends for offsets in committed().values()),
            lambda: f"Expected committed offsets {ends}, got {committed()}",
        )

    def wait_for_delivery(self, first, end, previous=None):
        required = set(range(first, end))
        assert required, (first, end)

        def missing():
            with self.lock:
                return {
                    topic: len(required.difference(rows, previous[topic] if previous else ()))
                    for topic, rows in self.received.items()
                }

        self._wait(
            lambda: not any(missing().values()),
            lambda: f"Missing acknowledged IDs in [{first}, {end}): {missing()}",
        )

    def finish_phase(self, phase, excluded, end):
        # Drain the stopped queries before counting IDs again. A delayed batch
        # from this phase must not satisfy the next replay check.
        def lag():
            result = {}
            for topic in self.output_topics:
                description = self.topic_client.describe_consumer(topic, self.consumer, include_stats=True)
                for part in description.partitions:
                    result[topic, part.partition_id] = (
                        part.partition_stats.partition_end - part.partition_consumer_stats.committed_offset
                    )
            return result

        self._wait(lambda: not any(lag().values()), lambda: f"Undrained output after {phase}: {lag()}")
        tail = {}
        with self.lock:
            for topic, rows in self.received.items():
                assert min(rows) >= excluded, f"{phase}: {topic} replayed ID {min(rows)} below {excluded}"
                assert max(rows) < len(self.expected), f"{phase}: {topic} returned unknown ID {max(rows)}"
                logger.info("%s: %s delivered %d IDs, %d duplicates", phase, topic, len(rows), self.duplicates[topic])
                tail[topic] = {message_id for message_id in rows if message_id >= end}
                rows.clear()
                self.partitions_seen[topic].clear()
                self.duplicates[topic] = 0
        return tail


def run_read_from(workload, duration):
    partitions = workload.partitions_count
    prefix = workload.prefix
    source_name = f"{prefix}/source"
    input_topic = f"{prefix}/input"
    queries = {
        f"{prefix}/direct": (f"`{input_topic}`", "direct_reader"),
        f"{prefix}/shared": (f"`{source_name}`.`{input_topic}`", "shared_reader"),
        f"{prefix}/anonymous": (f"`{input_topic}`", None),
    }
    consumers = [consumer for _, consumer in queries.values() if consumer]
    outputs = {name: f"{name}_out" for name in queries}
    with ExitStack() as cleanup:
        execute = workload.pool.execute_with_retries
        execute(f"""
            CREATE TOPIC `{input_topic}` (CONSUMER direct_reader, CONSUMER shared_reader)
                WITH (MIN_ACTIVE_PARTITIONS = {partitions}, MAX_ACTIVE_PARTITIONS = {partitions});
        """)
        cleanup.callback(execute, f"DROP TOPIC `{input_topic}`;")
        execute(f"""
            CREATE EXTERNAL DATA SOURCE `{source_name}` WITH (
                SOURCE_TYPE = "Ydb", LOCATION = "{workload.endpoint}",
                DATABASE_NAME = "{workload.database}", AUTH_METHOD = "NONE", SHARED_READING = "TRUE"
            );
        """)
        cleanup.callback(execute, f"DROP EXTERNAL DATA SOURCE `{source_name}`;")
        for topic in outputs.values():
            execute(f"CREATE TOPIC `{topic}` (CONSUMER validator);")
            cleanup.callback(execute, f"DROP TOPIC `{topic}`;")

        def verify(first=None, previous=None):
            traffic.wait_for_partitions(partitions)
            traffic.wait_for_sessions(consumers, active=True)
            # LATEST starts independently on each reader while writes continue.
            if first is None:
                first = traffic.acknowledged()
            traffic.sample(seconds=max(1, duration // 4))
            end = traffic.acknowledged()
            traffic.wait_for_delivery(first, end, previous)
            workload.wait_for_checkpoints(queries)
            return end

        def stop(phase, excluded, end):
            for name in queries:
                execute(f"ALTER STREAMING QUERY `{name}` SET (RUN = FALSE);")
            traffic.wait_for_sessions(consumers, active=False)
            return traffic.finish_phase(phase, excluded, end)

        with ReadFromTraffic(
            workload.driver.topic_client,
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
            lookback = duration + 3600
            relative = f'CurrentUtcTimestamp() - Interval("PT{lookback}S")'
            for name in queries:
                position = relative if name == f"{prefix}/shared" else "EARLIEST"
                execute(f"ALTER STREAMING QUERY `{name}` SET (RUN = TRUE, READ_FROM = {position});")
            verify(first=0)

        # Context exit stops the writer and checks the entire input, including the tail.
        logger.info("Replayed %d acknowledged messages, duplicates: %s", len(traffic.expected), traffic.duplicates)
