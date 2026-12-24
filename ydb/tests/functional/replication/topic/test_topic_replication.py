from contextlib import contextmanager, suppress
import time

import grpc

from ydb.public.api.grpc import ydb_topic_v1_pb2_grpc
from ydb.public.api.grpc.draft import ydb_replication_v1_pb2_grpc
from ydb.public.api.protos import ydb_topic_pb2
from ydb.public.api.protos.draft import ydb_replication_pb2
from ydb.tests.library.common.types import Erasure
from ydb.tests.library.harness.kikimr_config import KikimrConfigGenerator
from ydb.tests.library.harness.kikimr_runner import KiKiMR
from ydb.tests.oss.ydb_sdk_import import ydb


DATABASE = "/Root"
TOPIC = "/Root/events"
REPLICATION = "/Root/replication"
CONSUMER = "application"
REPLICATION_USER = "root@builtin"
METADATA = (("x-ydb-database", DATABASE), ("x-ydb-auth-ticket", REPLICATION_USER))
TIMEOUT = 60
RPC_TIMEOUT = 5


@contextmanager
def database(name, *, extra_flags=()):
    config = KikimrConfigGenerator(
        nodes=1,
        erasure=Erasure.NONE,
        default_clusteradmin=REPLICATION_USER,
        extra_feature_flags=["enable_topic_replication", "enable_insecure_mirror_factory", *extra_flags],
        extra_grpc_services=["replication"],
    )
    cluster = KiKiMR(config, cluster_name=name)
    cluster.start()
    try:
        endpoint = cluster.nodes[1].endpoint
        with ydb.Driver(
            endpoint=endpoint, database=DATABASE, credentials=ydb.AccessTokenCredentials(REPLICATION_USER),
        ) as driver:
            driver.wait(timeout=TIMEOUT)
            yield endpoint, driver
    finally:
        cluster.stop()


def wait_for(description, observe, expected):
    deadline = time.monotonic() + TIMEOUT
    actual = None
    while time.monotonic() < deadline:
        try:
            actual = observe(deadline)
        except (ydb.SchemeError, ydb.NotFound, ydb.Unavailable, ydb.Overloaded, ydb.Timeout) as error:
            actual = error
        except grpc.RpcError as error:
            if error.code() not in (grpc.StatusCode.UNAVAILABLE, grpc.StatusCode.DEADLINE_EXCEEDED):
                raise
            actual = error
        if actual == expected:
            return
        time.sleep(max(0, min(0.25, deadline - time.monotonic())))
    raise AssertionError(f"Timed out waiting for {description}: expected {expected!r}, got {actual!r}")


def rpc_timeout(deadline):
    return max(0, min(RPC_TIMEOUT, deadline - time.monotonic()))


def unpack(response, result_type):
    operation = response.operation
    assert operation.ready, operation
    ydb.issues._process_response(operation)
    result = result_type()
    assert operation.result.Unpack(result), operation
    return result


def partition_offsets(stub, path, deadline):
    response = stub.DescribeConsumer(
        ydb_topic_pb2.DescribeConsumerRequest(path=path, consumer=CONSUMER, include_stats=True),
        metadata=METADATA,
        timeout=rpc_timeout(deadline),
    )
    consumer = unpack(response, ydb_topic_pb2.DescribeConsumerResult)
    result = {}
    for partition in consumer.partitions:
        if not partition.HasField("partition_stats") or not partition.HasField("partition_consumer_stats"):
            return None
        result[partition.partition_id] = (
            partition.partition_stats.partition_offsets.end,
            partition.partition_consumer_stats.committed_offset,
        )
    return result


def offsets(stub, deadline):
    result = partition_offsets(stub, TOPIC, deadline)
    if result is None:
        return None
    assert result.keys() == {0}, result
    return result[0]


def replication_state(stub, deadline):
    response = stub.DescribeReplication(
        ydb_replication_pb2.DescribeReplicationRequest(path=REPLICATION),
        metadata=METADATA,
        timeout=rpc_timeout(deadline),
    )
    result = unpack(response, ydb_replication_pb2.DescribeReplicationResult)
    state = result.WhichOneof("state")
    assert state != "error", result
    return state


def messages(prefix):
    return [f"{prefix}-{index}".encode() for index in range(128)]


def write(client, payloads, *, path=TOPIC, partition_id=0):
    with client.writer(path, partition_id=partition_id) as writer:
        try:
            writer.write_with_ack(payloads, timeout=TIMEOUT)
        except Exception:
            with suppress(Exception):
                writer.close(flush=False, timeout=TIMEOUT)
            raise


def describe_topic(stub, path, deadline):
    response = stub.DescribeTopic(
        ydb_topic_pb2.DescribeTopicRequest(path=path),
        metadata=METADATA,
        timeout=rpc_timeout(deadline),
    )
    return unpack(response, ydb_topic_pb2.DescribeTopicResult)


def partition_graph(stub, path, deadline):
    topic = describe_topic(stub, path, deadline)
    return {p.partition_id: (p.active, tuple(p.parent_partition_ids)) for p in topic.partitions}


class ReadFromStart(ydb.TopicReaderEvents.EventHandler):
    def on_partition_get_start_offset(self, event):
        return ydb.TopicReaderEvents.OnPartitionGetStartOffsetResponse(start_offset=0)


def read(client, payloads, first_offset, *, path=TOPIC, partition_id=0, consumer=CONSUMER):
    deadline = time.monotonic() + TIMEOUT
    selector = ydb.TopicReaderSelector(path=path, partitions=[partition_id])
    handler = ReadFromStart() if consumer is None else None
    with client.reader(selector, consumer=consumer, event_handler=handler) as reader:
        for index, expected in enumerate(payloads):
            remaining = deadline - time.monotonic()
            assert remaining > 0, f"Timed out reading {path} partition {partition_id} at offset {first_offset + index}"
            message = reader.receive_message(timeout=remaining)
            assert (message.partition_id, message.offset, message.data) == (partition_id, first_offset + index, expected)


def test_topic_replication_and_failover():
    with (
        database("source") as (source_endpoint, source),
        database("destination") as (destination_endpoint, destination),
        grpc.insecure_channel(source_endpoint) as source_channel,
        grpc.insecure_channel(destination_endpoint) as destination_channel,
    ):
        with ydb.QuerySessionPool(source) as queries:
            queries.execute_with_retries(f"CREATE TOPIC `{TOPIC}`;")
            queries.execute_with_retries(f"ALTER TOPIC `{TOPIC}` ADD CONSUMER `{CONSUMER}`;")

        source_topic = source.topic_client
        destination_topic = destination.topic_client
        initial = messages("initial")
        write(source_topic, initial)

        source_stats = ydb_topic_v1_pb2_grpc.TopicServiceStub(source_channel)
        destination_stats = ydb_topic_v1_pb2_grpc.TopicServiceStub(destination_channel)
        replication = ydb_replication_v1_pb2_grpc.ReplicationServiceStub(destination_channel)

        with ydb.QuerySessionPool(destination) as queries:
            queries.execute_with_retries(
                f'CREATE ASYNC REPLICATION `{REPLICATION}` FOR `{TOPIC}` AS `{TOPIC}` WITH ('
                f'CONNECTION_STRING = "grpc://{source_endpoint}/?database={DATABASE}", '
                f'TOKEN = "{REPLICATION_USER}", CONSISTENCY_LEVEL = "ROW", INITIAL_SCAN = TRUE);'
            )
            wait_for("replication to start", lambda deadline: replication_state(replication, deadline), "running")

            def destination_offsets(deadline):
                replication_state(replication, deadline)
                return offsets(destination_stats, deadline)

            initial_end = len(initial)
            wait_for("initial messages on the destination", destination_offsets, (initial_end, 0))
            read(destination_topic, initial, 0)

            source_topic.commit_offset(TOPIC, CONSUMER, 0, initial_end)
            wait_for(
                "initial consumer offset on the destination", destination_offsets,
                (initial_end, initial_end),
            )

            live = messages("live")
            write(source_topic, live)
            live_end = initial_end + len(live)
            wait_for("live messages on the destination", destination_offsets, (live_end, initial_end))
            read(destination_topic, live, initial_end)
            source_topic.commit_offset(TOPIC, CONSUMER, 0, live_end)
            wait_for(
                "live consumer offset on the destination", destination_offsets, (live_end, live_end),
            )

            queries.execute_with_retries(
                f'ALTER ASYNC REPLICATION `{REPLICATION}` SET (STATE = "DONE", FAILOVER_MODE = "FORCE");'
            )
            wait_for("failover completion", lambda deadline: replication_state(replication, deadline), "done")
            queries.execute_with_retries(f"DROP ASYNC REPLICATION `{REPLICATION}`;")

        destination_end = live_end
        for prefix in ("after-failover", "after-commit"):
            local = messages(prefix)
            write(destination_topic, local)
            read(destination_topic, local, destination_end)
            destination_end += len(local)
            destination_topic.commit_offset(TOPIC, CONSUMER, 0, destination_end)
            wait_for(
                "local consumer offset after failover", lambda deadline: offsets(destination_stats, deadline),
                (destination_end, destination_end),
            )

        assert offsets(source_stats, time.monotonic() + RPC_TIMEOUT) == (live_end, live_end)


def test_topic_directory_replication():
    src = f"{DATABASE}/src"
    dst = f"{DATABASE}/dst"
    root = {0: (True, ())}
    split = {0: (False, ()), 1: (True, (0,)), 2: (True, (0,))}
    graphs = {"split_before": root, "split_after": root, "fixed": root}
    history = {name: {} for name in graphs}

    flags = ("enable_topic_schema_replication",)
    with (
        database("source", extra_flags=flags) as (source_endpoint, source),
        database("destination", extra_flags=flags) as (destination_endpoint, destination),
        grpc.insecure_channel(source_endpoint) as source_channel,
        grpc.insecure_channel(destination_endpoint) as destination_channel,
        ydb.QuerySessionPool(source) as source_queries,
        ydb.QuerySessionPool(destination) as destination_queries,
    ):
        source_stats = ydb_topic_v1_pb2_grpc.TopicServiceStub(source_channel)
        destination_stats = ydb_topic_v1_pb2_grpc.TopicServiceStub(destination_channel)
        replication = ydb_replication_v1_pb2_grpc.ReplicationServiceStub(destination_channel)

        source.scheme_client.make_directory(src)
        for name in graphs:
            if name == "fixed":
                settings = " WITH (RETENTION_PERIOD = Interval('PT1H'))"
            else:
                settings = (
                    " WITH (MIN_ACTIVE_PARTITIONS = 1, MAX_ACTIVE_PARTITIONS = 2, "
                    "AUTO_PARTITIONING_STRATEGY = 'SCALE_UP')"
                )
            source_queries.execute_with_retries(f"CREATE TOPIC `{src}/{name}` (CONSUMER `{CONSUMER}`){settings};")

        def split_source(name):
            path = f"{src}/{name}"
            source_queries.execute_with_retries(f"ALTER TOPIC `{path}` SET (MIN_ACTIVE_PARTITIONS = 2);")
            wait_for(f"{path} to split", lambda deadline: partition_graph(source_stats, path, deadline), split)
            graphs[name] = split

        def write_and_consume(phase):
            for name, graph in graphs.items():
                path = f"{src}/{name}"
                for pid, (active, _) in graph.items():
                    if not active:
                        continue
                    previous = history[name].setdefault(pid, [])
                    batch = messages(f"{name}-{phase}-{pid}")
                    write(source.topic_client, batch, path=path, partition_id=pid)
                    read(source.topic_client, batch, len(previous), path=path, partition_id=pid)
                    previous.extend(batch)
                    source.topic_client.commit_offset(path, CONSUMER, pid, len(previous))

        def fixed_settings(stub, directory, deadline):
            topic = describe_topic(stub, f"{directory}/fixed", deadline)
            return {
                "retention_seconds": topic.retention_period.seconds,
                "write_speed": topic.partition_write_speed_bytes_per_second,
                "write_burst": topic.partition_write_burst_bytes,
                "codecs": set(topic.supported_codecs.codecs),
            }

        def audit_period(deadline):
            topic = describe_topic(destination_stats, f"{dst}/split_before", deadline)
            return next((c.availability_period.seconds for c in topic.consumers if c.name == "audit"), None)

        def check_replica(*, audit_minutes=None):
            for name, graph in graphs.items():
                path = f"{dst}/{name}"
                expected = {pid: (len(data), len(data)) for pid, data in history[name].items()}

                def observe(deadline):
                    replication_state(replication, deadline)
                    return partition_graph(destination_stats, path, deadline), partition_offsets(
                        destination_stats, path, deadline,
                    )

                wait_for(f"{path} graph, end and committed offsets", observe, (graph, expected))

            wait_for(
                f"{dst}/fixed topic settings",
                lambda deadline: fixed_settings(destination_stats, dst, deadline),
                expected_fixed,
            )
            wait_for(
                f"{dst}/split_before audit consumer availability in seconds",
                audit_period,
                audit_minutes * 60 if audit_minutes is not None else None,
            )

        # Give both future inactive parents a non-empty history.
        write_and_consume("initial")
        split_source("split_before")
        write_and_consume("before_replication")
        expected_fixed = fixed_settings(source_stats, src, time.monotonic() + RPC_TIMEOUT)
        assert expected_fixed["retention_seconds"] == 3600
        destination_queries.execute_with_retries(
            f'CREATE ASYNC REPLICATION `{REPLICATION}` FOR `{src}` AS `{dst}` WITH ('
            f'CONNECTION_STRING = "grpc://{source_endpoint}/?database={DATABASE}", '
            f'TOKEN = "{REPLICATION_USER}", CONSISTENCY_LEVEL = "ROW", INITIAL_SCAN = TRUE);'
        )
        wait_for("replication to start", lambda deadline: replication_state(replication, deadline), "running")
        check_replica()

        # Growing a fixed topic adds an independent root, unlike the two scale-up topics.
        source_queries.execute_with_retries(
            f"ALTER TOPIC `{src}/fixed` SET ("
            "MIN_ACTIVE_PARTITIONS = 2, RETENTION_PERIOD = Interval('PT2H'), "
            "PARTITION_WRITE_SPEED_BYTES_PER_SECOND = 2097152, PARTITION_WRITE_BURST_BYTES = 4194304, "
            "SUPPORTED_CODECS = 'RAW, GZIP');"
        )
        graphs["fixed"] = {0: (True, ()), 1: (True, ())}
        wait_for(
            "second fixed root on source",
            lambda deadline: partition_graph(source_stats, f"{src}/fixed", deadline),
            graphs["fixed"],
        )
        expected_fixed = {
            "retention_seconds": 7200,
            "write_speed": 2 * 1024 * 1024,
            "write_burst": 4 * 1024 * 1024,
            "codecs": {ydb_topic_pb2.CODEC_RAW, ydb_topic_pb2.CODEC_GZIP},
        }

        # Observe each consumer change before issuing the next ALTER.
        source_queries.execute_with_retries(
            f"ALTER TOPIC `{src}/split_before` ADD CONSUMER audit WITH (AVAILABILITY_PERIOD = Interval('PT10M'));"
        )
        write_and_consume("live")
        check_replica(audit_minutes=10)

        source_queries.execute_with_retries(
            f"ALTER TOPIC `{src}/split_before` ALTER CONSUMER audit SET (AVAILABILITY_PERIOD = Interval('PT20M'));"
        )
        split_source("split_after")
        write_and_consume("after_split")
        check_replica(audit_minutes=20)

        source_queries.execute_with_retries(f"ALTER TOPIC `{src}/split_before` DROP CONSUMER audit;")
        # FORCE does not wait for outstanding writes or consumer commits.
        check_replica()
        destination_queries.execute_with_retries(
            f'ALTER ASYNC REPLICATION `{REPLICATION}` SET (STATE = "DONE", FAILOVER_MODE = "FORCE");'
        )
        wait_for("failover completion", lambda deadline: replication_state(replication, deadline), "done")
        check_replica()

        # The application has committed everything. Verify the entire log independently.
        for name, partitions in history.items():
            for pid, data in partitions.items():
                read(destination.topic_client, data, 0, path=f"{dst}/{name}", partition_id=pid, consumer=None)
