import datetime
import json
import logging
import time
from contextlib import ExitStack
from itertools import cycle

import pytest
import ydb

from ydb.tests.fq.streaming_common.common import StreamingTestBase, YdbClient, counter_nodes, get_sensors
from ydb.tests.library.common.wait_for import wait_for


def wait_topic_consumer(driver, cluster_name, path, consumer, timeout=60):
    deadline = time.monotonic() + timeout
    consumer_names = []
    last_error = None
    while True:
        try:
            description = driver.topic_client.describe_topic(path)
            consumer_names = [item.name for item in description.consumers]
            last_error = None
            if consumer in consumer_names:
                return
        except (ydb.SchemeError, ydb.NotFound) as error:
            last_error = error
        if time.monotonic() >= deadline:
            raise AssertionError(
                f"Consumer {consumer!r} did not appear in topic {path!r} on {cluster_name}; "
                f"last observed consumers: {consumer_names!r}"
            ) from last_error
        time.sleep(0.2)


def wait_topic_messages(logbrokers, path, expected_count, timeout=120):
    deadline = time.monotonic() + timeout
    while True:
        counts = {}
        for cluster_name, logbroker in logbrokers.items():
            description = logbroker.driver.topic_client.describe_topic(path, include_stats=True)
            # Missing statistics are not evidence that a cluster is empty.
            if any(partition.partition_stats is None for partition in description.partitions):
                counts[cluster_name] = None
                continue
            counts[cluster_name] = sum(
                partition.partition_stats.partition_end - partition.partition_stats.partition_start
                for partition in description.partitions
            )
        if all(count is not None for count in counts.values()) and sum(counts.values()) >= expected_count:
            return counts
        if time.monotonic() >= deadline:
            raise AssertionError(
                f"Expected at least {expected_count} messages in topic {path!r}; "
                f"last observed per-cluster counts: {counts!r}"
            )
        time.sleep(0.2)


@pytest.mark.parametrize("kikimr", [{"pq_read_actor_retry_policy_max_time_ms": "5000"}], indirect=["kikimr"])
class TestLogbroker(StreamingTestBase):
    ONE_CLUSTER = ("cluster_a",)
    TWO_CLUSTERS = ("cluster_a", "cluster_b")
    THREE_CLUSTERS = ("cluster_a", "cluster_b", "cluster_c")

    def init(self, kikimr, logbroker_federation, cleanup, query_name="sledge_hammer"):
        database = "/logbroker-federation/admin"
        self.input_topic = f"{query_name}-input"
        self.output_topic = f"{query_name}-output"
        self.consumer = "admin/consumer"
        self.query_name = query_name
        for cluster_name, endpoint in logbroker_federation.ydb_cluster_endpoints.items():
            with ydb.Driver(
                endpoint=f"grpc://{endpoint}",
                database=f"/Root{database}",
                auth_token="root@builtin",
            ) as driver:
                driver.wait(timeout=10, fail_fast=True)
                for topic in (self.input_topic, self.output_topic):
                    wait_topic_consumer(driver, cluster_name, f"/Root{database}/{topic}", self.consumer)

        self.logbrokers_client = {}
        for cluster_name, endpoint in logbroker_federation.ydb_cluster_endpoints.items():
            logbroker = YdbClient.from_driver_config(f"grpc://{endpoint}", f"/Root{database}")
            cleanup.callback(logbroker.stop)
            self.logbrokers_client[cluster_name] = logbroker

        kikimr.ydb_client.create_external_data_source("logbroker", logbroker_federation.discovery_endpoint, database)
        cleanup.callback(kikimr.ydb_client.query, "DROP EXTERNAL DATA SOURCE `logbroker`;")

    def init_different_partition_counts(self, kikimr, logbroker_federation, cleanup, query_name):
        partition_counts = {"cluster_a": 2, "cluster_b": 4, "cluster_c": 6}
        self.init(
            kikimr,
            logbroker_federation,
            cleanup,
            query_name=query_name,
        )
        assert self.logbrokers_client.keys() == partition_counts.keys()
        for cluster_name, partitions_count in partition_counts.items():
            topic_client = self.logbrokers_client[cluster_name].driver.topic_client
            if partitions_count != min(partition_counts.values()):
                topic_client.alter_topic(self.input_topic, set_min_active_partitions=partitions_count)
            assert wait_for(
                lambda: {
                    partition.partition_id for partition in topic_client.describe_topic(self.input_topic).partitions
                }
                == set(range(partitions_count)),
                timeout_seconds=60,
                step_seconds=0.5,
            ), f"Expected {partitions_count} partitions on {cluster_name}"
        return partition_counts

    def start_query(self, kikimr, cleanup, use_partition_balancing=False):
        logging.info("Starting streaming query %s", self.query_name)
        pragma = 'PRAGMA pq.MaxPartitionReadSkew = "10s";' if use_partition_balancing else ""
        kikimr.ydb_client.query(f"""
            CREATE STREAMING QUERY `{self.query_name}` AS DO BEGIN
                {pragma}
                INSERT INTO `logbroker`.`{self.output_topic}`
                SELECT Data FROM `logbroker`.`{self.input_topic}`;
            END DO;
        """)
        cleanup.callback(kikimr.ydb_client.query, f"DROP STREAMING QUERY `{self.query_name}`;")
        logging.info("Waiting for completed checkpoints for query %s", self.query_name)
        self.wait_completed_checkpoints(kikimr, self.query_name)
        logging.info("Streaming query %s started and completed checkpoints", self.query_name)

    def check_read_write(self, kikimr, logbroker_federation):
        with ExitStack() as cleanup:
            self.init(kikimr, logbroker_federation, cleanup)
            self.start_query(kikimr, cleanup)

            messages = []
            for cluster_name, text in zip(
                logbroker_federation.ydb_cluster_endpoints,
                cycle(("Trust me", "I know what I'm doing")),
            ):
                for partition_id in range(4):
                    message = f"{text}, {cluster_name}, partition {partition_id}"
                    self.logbrokers_client[cluster_name].topic_write(
                        self.input_topic, [message], partition_id=partition_id
                    )
                    messages.append(message)

            # The query may write to any cluster, or distribute messages across multiple clusters.
            counts = wait_topic_messages(self.logbrokers_client, self.output_topic, len(messages))
            actual = []
            for cluster_name, count in counts.items():
                if count:
                    actual.extend(
                        self.logbrokers_client[cluster_name].topic_read(self.output_topic, self.consumer, count)
                    )
            assert sorted(actual) == sorted(messages), counts

    def test_read_different_partition_counts_after_restart(self, kikimr, logbroker_federation):
        with ExitStack() as cleanup:
            partition_counts = self.init_different_partition_counts(
                kikimr,
                logbroker_federation,
                cleanup,
                query_name="different_partition_counts",
            )

            self.start_query(kikimr, cleanup)
            expected_messages = []
            actual_messages = []
            read_counts = {name: 0 for name in partition_counts}

            def write_messages(phase):
                for cluster_name, partitions_count in partition_counts.items():
                    for partition_id in range(partitions_count):
                        message = f"{phase}, {cluster_name}, partition {partition_id}"
                        self.logbrokers_client[cluster_name].topic_write(
                            self.input_topic, [message], partition_id=partition_id
                        )
                        expected_messages.append(message)

            def check_output():
                counts = wait_topic_messages(self.logbrokers_client, self.output_topic, len(expected_messages))
                for cluster_name, count in counts.items():
                    unread_count = count - read_counts[cluster_name]
                    if unread_count:
                        actual_messages.extend(
                            self.logbrokers_client[cluster_name].topic_read(
                                self.output_topic, self.consumer, unread_count
                            )
                        )
                    read_counts[cluster_name] = count
                assert sorted(actual_messages) == sorted(expected_messages), counts

            write_messages("before restart")
            check_output()
            # Persist offsets from every cluster and partition before stopping the query.
            self.wait_completed_checkpoints(kikimr, self.query_name)
            kikimr.ydb_client.query(f"ALTER STREAMING QUERY `{self.query_name}` SET (RUN = FALSE);")
            assert wait_for(
                lambda: self.get_query_state(kikimr, self.query_name).Status == "STOPPED",
                timeout_seconds=120,
                step_seconds=0.5,
            ), self.get_query_state(kikimr, self.query_name)

            # Data written while stopped must be read from the saved offsets on resume.
            write_messages("while stopped")
            kikimr.ydb_client.query(f"ALTER STREAMING QUERY `{self.query_name}` SET (RUN = TRUE);")
            self.wait_completed_checkpoints(kikimr, self.query_name)
            check_output()

    @pytest.mark.parametrize("watermark_cluster", ["cluster_a", "cluster_b", "cluster_c"])
    def test_watermark_from_last_partition_closes_windows(self, kikimr, logbroker_federation, watermark_cluster):
        with ExitStack() as cleanup:
            partition_counts = self.init_different_partition_counts(
                kikimr,
                logbroker_federation,
                cleanup,
                query_name=f"partition_watermarks_{watermark_cluster}",
            )
            idle_timeout_seconds = 5
            kikimr.ydb_client.query(f'''
                CREATE STREAMING QUERY `{self.query_name}` AS DO BEGIN
                    PRAGMA ydb.MaxTasksPerStage = '1';
                    $input = SELECT CAST(ts AS Timestamp) AS event_time, key, value
                    FROM `logbroker`.`{self.input_topic}` WITH (
                        FORMAT = json_each_row,
                        SCHEMA (ts String NOT NULL, key String NOT NULL, value Uint64 NOT NULL),
                        WATERMARK = CAST(ts AS Timestamp) - Interval('PT1S'),
                        WATERMARK_IDLE_TIMEOUT = 'PT{idle_timeout_seconds}S'
                    );
                    $windows = SELECT key, CAST(HOP_END() AS String) AS window_end,
                        COUNT(*) AS count, SUM(value) AS total
                    FROM $input
                    WHERE key != 'clock'
                    GROUP BY key, HoppingWindow(event_time, 'PT10S', 'PT20S');
                    INSERT INTO `logbroker`.`{self.output_topic}`
                    SELECT ToBytes(Unwrap(Yson::SerializeJson(Yson::From(TableRow())))) FROM $windows;
                END DO;
            ''')
            cleanup.callback(kikimr.ydb_client.query, f"DROP STREAMING QUERY `{self.query_name}`;")
            self.wait_completed_checkpoints(kikimr, self.query_name)

            # Keep both windows ahead of write-time watermarks and within the five-minute future limit.
            base = (int(time.time()) // 20) * 20 + 120

            def timestamp(seconds):
                return (
                    datetime.datetime.fromtimestamp(base + seconds, datetime.timezone.utc)
                    .isoformat()
                    .replace("+00:00", "Z")
                )

            def event(seconds, key, value):
                return json.dumps({"ts": timestamp(seconds), "key": key, "value": value})

            expected = []
            input_bytes = self.get_streaming_query_metric(kikimr, self.query_name, "streaming.query.input.bytes")
            for cluster_name, partitions_count in partition_counts.items():
                for partition_id in range(partitions_count):
                    key = f"{cluster_name}:{partition_id}"
                    messages = [event(1, key, 1), event(2, key, 2)]
                    self.logbrokers_client[cluster_name].topic_write(
                        self.input_topic, messages, partition_id=partition_id
                    )
                    input_bytes += sum(len(message.encode()) for message in messages)
                    # Both events belong to the overlapping windows ending at base + 10 and base + 20.
                    expected.extend(
                        {"key": key, "window_end": timestamp(end), "count": 2, "total": 3} for end in (10, 20)
                    )
            self.wait_streaming_query_metric(
                kikimr, self.query_name, "streaming.query.input.bytes", expected_value=input_bytes
            )
            self.wait_completed_checkpoints(kikimr, self.query_name)

            # Let all other partitions become idle before advancing only the selected partition.
            time.sleep(2 * idle_timeout_seconds)
            counts = wait_topic_messages(self.logbrokers_client, self.output_topic, 0, timeout=30)
            assert all(count == 0 for count in counts.values()), counts

            watermark_partition = partition_counts[watermark_cluster] - 1
            self.logbrokers_client[watermark_cluster].topic_write(
                self.input_topic, [event(40, "clock", 0)], partition_id=watermark_partition
            )
            self.wait_completed_checkpoints(kikimr, self.query_name)
            counts = wait_topic_messages(self.logbrokers_client, self.output_topic, len(expected), timeout=60)
            assert time.time() < base + 10, "Write-time watermarks could have closed the windows"
            assert sum(counts.values()) == len(expected), counts
            actual = []
            for cluster_name, count in counts.items():
                if count:
                    actual.extend(
                        json.loads(message)
                        for message in self.logbrokers_client[cluster_name].topic_read(
                            self.output_topic, self.consumer, count
                        )
                    )
            assert sorted(actual, key=lambda row: (row["key"], row["window_end"])) == expected, counts

    def wait_available_clusters(self, kikimr, expected_count, timeout=120):
        path = f"{kikimr.get_database_name()}/{self.query_name}"
        logging.info("Waiting for query %s AvailableClusters=%s", path, expected_count)
        deadline = time.monotonic() + timeout
        previous_values = None
        while True:
            values = {}
            for node_id in counter_nodes(kikimr.cluster):
                value = get_sensors(kikimr.cluster, node_id, "kqp").find_sensor(
                    {
                        "subsystem": "DqSourceTracker",
                        "source": "PqRead",
                        "tx_id": path,
                        "sensor": "AvailableClusters",
                    }
                )
                if value is not None:
                    values[node_id] = value
            if values != previous_values:
                logging.info("Query %s AvailableClusters per node: %s", path, values)
                previous_values = values
            if values and all(value == expected_count for value in values.values()):
                logging.info("Query %s reached AvailableClusters=%s", path, expected_count)
                return
            assert (
                time.monotonic() < deadline
            ), f"Expected AvailableClusters={expected_count}; per-node values: {values}"
            time.sleep(1)

    @pytest.mark.parametrize(
        ("logbroker_federation", "use_partition_balancing"),
        [
            (ONE_CLUSTER, False),
            (ONE_CLUSTER, True),
            (TWO_CLUSTERS, False),
            (TWO_CLUSTERS, True),
            (THREE_CLUSTERS, None),
            (THREE_CLUSTERS, False),
            (THREE_CLUSTERS, True),
        ],
        ids=[
            "one_cluster-no_partition_balancing",
            "one_cluster-partition_balancing",
            "two_clusters-no_partition_balancing",
            "two_clusters-partition_balancing",
            "three_clusters-read_write",
            "three_clusters-no_partition_balancing",
            "three_clusters-partition_balancing",
        ],
        indirect=["logbroker_federation"],
        scope="module",
    )
    def test_federation(self, kikimr, logbroker_federation, use_partition_balancing):
        if use_partition_balancing is None:
            self.check_read_write(kikimr, logbroker_federation)
            return

        with ExitStack() as cleanup:
            cluster_names = list(logbroker_federation.ydb_cluster_endpoints)
            mode = "balanced" if use_partition_balancing else "unbalanced"
            self.init(kikimr, logbroker_federation, cleanup, query_name=f"stop_cluster_{len(cluster_names)}_{mode}")
            self.start_query(kikimr, cleanup, use_partition_balancing=use_partition_balancing)
            self.wait_available_clusters(kikimr, len(cluster_names))

            initial_state = self.get_query_state(kikimr, self.query_name)
            assert initial_state.Status == "RUNNING", initial_state
            retry_count = initial_state.RetryCount
            logging.info(
                "Query %s initial status=%s, RetryCount=%s", self.query_name, initial_state.Status, retry_count
            )

            expected_messages = []
            actual_messages = []
            read_counts = {name: 0 for name in cluster_names}

            def check_read_write(available_clusters, phase):
                clients = {name: self.logbrokers_client[name] for name in available_clusters}
                expected_count = sum(read_counts[name] for name in clients)
                for cluster_name, client in clients.items():
                    for partition_id in range(4):
                        message = f"{phase}, {cluster_name}, partition {partition_id}"
                        client.topic_write(self.input_topic, [message], partition_id=partition_id)
                        expected_messages.append(message)
                        expected_count += 1

                # Output can be distributed across any of the available clusters.
                counts = wait_topic_messages(clients, self.output_topic, expected_count)
                for cluster_name, count in counts.items():
                    unread_count = count - read_counts[cluster_name]
                    if unread_count:
                        actual_messages.extend(
                            clients[cluster_name].topic_read(self.output_topic, self.consumer, unread_count)
                        )
                    read_counts[cluster_name] = count
                assert sorted(actual_messages) == sorted(expected_messages), counts

                state = self.get_query_state(kikimr, self.query_name)
                assert state.Status == "RUNNING", state
                assert state.RetryCount == retry_count, state

            check_read_write(cluster_names, "all clusters available")
            available_clusters = list(cluster_names)
            for index, cluster_name in enumerate(reversed(cluster_names[1:])):
                cleanup.callback(logbroker_federation.start_cluster, cluster_name)
                logging.info("Stopping cluster %s", cluster_name)
                logbroker_federation.stop_cluster(cluster_name)
                available_clusters.remove(cluster_name)

                if index == 0:
                    logging.info(
                        "Cluster %s stopped; checking that query %s stays running without retries for 20 seconds",
                        cluster_name,
                        self.query_name,
                    )
                    deadline = time.monotonic() + 20
                    while True:
                        state = self.get_query_state(kikimr, self.query_name)
                        assert state.RetryCount == retry_count, (
                            f"Query retried after stopping {cluster_name}: "
                            f"RetryCount {retry_count} -> {state.RetryCount}; issues: {state.Issues}"
                        )
                        assert state.Status == "RUNNING", (
                            f"Query stopped running after stopping {cluster_name}: "
                            f"status: {state.Status}; issues: {state.Issues}"
                        )
                        if time.monotonic() >= deadline:
                            break
                        time.sleep(1)

                self.wait_available_clusters(kikimr, len(available_clusters))
                check_read_write(available_clusters, f"{cluster_name} stopped")

                if index == 0:
                    logging.info("Starting cluster %s", cluster_name)
                    logbroker_federation.start_cluster(cluster_name)
                    self.wait_available_clusters(kikimr, len(cluster_names))
                    check_read_write(cluster_names, f"{cluster_name} restored")
                    logging.info("Stopping cluster %s again", cluster_name)
                    logbroker_federation.stop_cluster(cluster_name)
                    self.wait_available_clusters(kikimr, len(available_clusters))
                    check_read_write(available_clusters, f"{cluster_name} stopped again")

            last_cluster = available_clusters[0]
            cleanup.callback(logbroker_federation.start_cluster, last_cluster)
            logging.info("Stopping last available cluster %s", last_cluster)
            logbroker_federation.stop_cluster(last_cluster)
            logging.info("All %s clusters stopped; waiting for query %s to retry", len(cluster_names), self.query_name)

            deadline = time.monotonic() + 120
            while True:
                state = self.get_query_state(kikimr, self.query_name)
                logging.debug(
                    "Query %s status=%s, RetryCount=%s, issues=%s",
                    self.query_name,
                    state.Status,
                    state.RetryCount,
                    state.Issues,
                )
                if state.RetryCount > retry_count:
                    expected_issue = (
                        "Read session to topic"
                        if len(cluster_names) == 1
                        else "clusters are unavailable simultaneously"
                    )
                    assert expected_issue in str(state.Issues), state
                    logging.info(
                        "Query %s retried: RetryCount %s -> %s; issues=%s",
                        self.query_name,
                        retry_count,
                        state.RetryCount,
                        state.Issues,
                    )
                    break
                assert time.monotonic() < deadline, (
                    f"Query did not retry after stopping all {len(cluster_names)} clusters: "
                    f"RetryCount {retry_count} -> {state.RetryCount}; "
                    f"status: {state.Status}; issues: {state.Issues}"
                )
                time.sleep(1)
