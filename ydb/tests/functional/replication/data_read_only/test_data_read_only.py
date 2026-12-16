import json
import os
import unittest
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, contextmanager
from itertools import count
from threading import Event
from urllib.parse import urlparse

import boto3
import grpc
import yatest.common
import ydb

from ydb.public.api.grpc import ydb_cms_v1_pb2_grpc, ydb_operation_v1_pb2_grpc
from ydb.public.api.grpc.draft import ydb_replication_v1_pb2_grpc
from ydb.public.api.protos import ydb_cms_pb2, ydb_operation_pb2, ydb_status_codes_pb2
from ydb.public.api.protos.draft import ydb_replication_pb2
from ydb.tests.library.common.types import Erasure
from ydb.tests.library.common.wait_for import wait_for
from ydb.tests.library.harness.kikimr_config import KikimrConfigGenerator
from ydb.tests.library.harness.kikimr_runner import KiKiMR

ADMIN = "root@builtin"
AUTH = (("x-ydb-auth-ticket", ADMIN),)
SOURCE = "/Root/source"
DESTINATION = "/Root/destination"
REPLICATION = f"{DESTINATION}/replication"
TABLES = ("items", "audit")
TIMEOUT = 90
RPC_TIMEOUT = 10
LOAD_BATCH_SIZE = 64
MIN_COMMITTED_KEYS = 1024
FROZEN_WRITES = "Database is frozen for writes"
NO_RETRIES = ydb.RetrySettings(max_retries=0, max_session_acquire_timeout=RPC_TIMEOUT)


@contextmanager
def database(path):
    config = KikimrConfigGenerator(
        nodes=1,
        erasure=Erasure.NONE,
        default_clusteradmin=ADMIN,
        extra_grpc_services=["replication"],
        extra_feature_flags=[
            "enable_async_replication_schema_changes",
            "enable_topic_replication",
            "enable_insecure_mirror_factory",
        ],
    )
    cluster = KiKiMR(config, cluster_name=path.rsplit("/", 1)[-1])
    cluster.start()
    try:
        cluster.create_database(path, storage_pool_units_count={"hdd": 1}, token=ADMIN)
        cluster.register_and_start_slots(path, count=1)
        endpoint = cluster.nodes[1].endpoint
        with ydb.Driver(endpoint=endpoint, database=path, credentials=ydb.AccessTokenCredentials(ADMIN)) as driver:
            driver.wait(timeout=TIMEOUT)
            yield endpoint, driver
    finally:
        cluster.stop()


def query(pool, sql):
    return pool.execute_with_retries(
        sql, retry_settings=NO_RETRIES, settings=ydb.BaseRequestSettings().with_timeout(RPC_TIMEOUT)
    )


def expected_rows(keys):
    keys = list(keys)
    return tuple([(key, key * 10 + offset) for key in keys] for offset in range(len(TABLES)))


def upsert_rows(tx, keys, *, commit_tx):
    statements = []
    for table, data in zip(TABLES, expected_rows(keys)):
        values = ", ".join(f"({key}u, {value}u)" for key, value in data)
        statements.append(f"UPSERT INTO `{table}` (id, value) VALUES {values};")
    results = tx.execute(
        "\n".join(statements), commit_tx=commit_tx, settings=ydb.BaseRequestSettings().with_timeout(RPC_TIMEOUT)
    )
    list(results)


def write_rows(pool, keys):
    with pool.checkout(timeout=RPC_TIMEOUT) as session, session.transaction() as tx:
        upsert_rows(tx, keys, commit_tx=True)


def rows(pool):
    results = query(pool, "\n".join(f"SELECT id, value FROM `{table}` ORDER BY id;" for table in TABLES))
    return tuple([(row.id, row.value) for row in result.rows] for result in results)


def run_s3_operation(endpoint, database_path, operation, bucket, items):
    def cli(*args):
        return yatest.common.execute(
            [
                yatest.common.binary_path("ydb/apps/ydb/ydb"),
                "--endpoint",
                f"grpc://{endpoint}",
                "--database",
                database_path,
                *args,
            ],
            env={**os.environ, "YDB_TOKEN": ADMIN},
            timeout=TIMEOUT,
        ).stdout

    s3 = urlparse(os.environ["S3_ENDPOINT"])
    item_args = [
        arg for source, destination in items for arg in ("--item", f"Source={source},Destination={destination}")
    ]
    result = json.loads(
        cli(
            operation,
            "s3",
            "--s3-endpoint",
            s3.netloc,
            "--scheme",
            s3.scheme,
            "--bucket",
            bucket,
            "--access-key",
            "test",
            "--secret-key",
            "test",
            "--use-virtual-addressing",
            "false",
            *item_args,
            "--format",
            "proto-json-base64",
        )
    )
    operation_id = result["id"]

    def finished():
        nonlocal result
        result = json.loads(cli("operation", "get", operation_id, "--format", "proto-json-base64"))
        return result.get("ready", False)

    assert wait_for(finished, timeout_seconds=TIMEOUT), result
    assert result.get("status") == "SUCCESS", result
    cli("operation", "forget", operation_id)


def set_data_read_only(channel, enabled):
    request = ydb_cms_pb2.AlterDatabaseRequest(path=SOURCE, data_read_only=enabled)
    request.operation_params.operation_mode = ydb_operation_pb2.OperationParams.ASYNC
    cms = ydb_cms_v1_pb2_grpc.CmsServiceStub(channel)
    operation = cms.AlterDatabase(request, metadata=AUTH, timeout=RPC_TIMEOUT).operation
    assert operation.id, operation
    operations = ydb_operation_v1_pb2_grpc.OperationServiceStub(channel)

    def finished():
        nonlocal operation
        if not operation.ready:
            operation = operations.GetOperation(
                ydb_operation_pb2.GetOperationRequest(id=operation.id), metadata=AUTH, timeout=RPC_TIMEOUT
            ).operation
        return operation.ready

    assert wait_for(finished, timeout_seconds=TIMEOUT), operation
    assert operation.status == ydb_status_codes_pb2.StatusIds.SUCCESS, operation


def read_messages(reader, payloads, first_offset=0):
    for offset, payload in enumerate(payloads, first_offset):
        message = reader.receive_message(timeout=RPC_TIMEOUT)
        assert (message.partition_id, message.offset, message.data) == (0, offset, payload)


class TestDataReadOnlyReplication(unittest.TestCase):
    def setUp(self):
        stack = ExitStack()
        self.addCleanup(stack.close)
        source_endpoint, self.source_driver = stack.enter_context(database(SOURCE))
        destination_endpoint, self.destination_driver = stack.enter_context(database(DESTINATION))
        self.source = stack.enter_context(ydb.QuerySessionPool(self.source_driver))
        self.destination = stack.enter_context(ydb.QuerySessionPool(self.destination_driver))
        self.source_channel = stack.enter_context(grpc.insecure_channel(source_endpoint))
        destination_channel = stack.enter_context(grpc.insecure_channel(destination_endpoint))
        self.replication = ydb_replication_v1_pb2_grpc.ReplicationServiceStub(destination_channel)

        for table in TABLES:
            query(self.source, f"CREATE TABLE `{table}` (id Uint64 NOT NULL, value Uint64, PRIMARY KEY (id));")
        query(self.source, "CREATE TOPIC events (CONSUMER app);")
        write_rows(self.source, [0])
        with self.source_driver.topic_client.writer(f"{SOURCE}/events", partition_id=0) as writer:
            writer.write_with_ack(b"initial", timeout=RPC_TIMEOUT)

        connection = json.dumps(f"grpc://{source_endpoint}/?database={SOURCE}")
        # With backup bootstrap, directory discovery skips topics. Add the topic to the same controller explicitly.
        query(
            self.destination,
            f"CREATE ASYNC REPLICATION `{REPLICATION}` FOR `{SOURCE}` AS `{DESTINATION}`, "
            f"`{SOURCE}/events` AS `{DESTINATION}/events` WITH ("
            f'CONNECTION_STRING={connection}, TOKEN="{ADMIN}", CONSISTENCY_LEVEL="ROW", INITIAL_SCAN=FALSE);',
        )
        self.wait_for_state("paused", check=self.changefeeds_ready)

        bucket = "replication-bootstrap"
        boto3.client(
            "s3",
            endpoint_url=os.environ["S3_ENDPOINT"],
            aws_access_key_id="test",
            aws_secret_access_key="test",
            region_name="us-east-1",
        ).create_bucket(Bucket=bucket)
        run_s3_operation(source_endpoint, SOURCE, "export", bucket, [(f"{SOURCE}/{table}", table) for table in TABLES])
        # This transaction is absent from the backup and must arrive from the changefeeds.
        write_rows(self.source, [1])
        run_s3_operation(
            destination_endpoint, DESTINATION, "import", bucket, [(table, f"{DESTINATION}/{table}") for table in TABLES]
        )
        assert rows(self.destination) == expected_rows([0])
        query(self.destination, f'ALTER ASYNC REPLICATION `{REPLICATION}` SET (STATE="STANDBY");')
        self.wait_for_state("running")
        self.wait_for_rows(expected_rows([0, 1]))

    def changefeeds_ready(self, result):
        changefeeds = {item.source_path: item for item in result.items if item.source_changefeed_name}
        for table in TABLES:
            item = changefeeds.get(f"{SOURCE}/{table}")
            if item is None:
                return False
            try:
                topic = self.source_driver.topic_client.describe_topic(
                    f"{item.source_path}/{item.source_changefeed_name}"
                )
                self.destination_driver.scheme_client.describe_path(item.destination_path)
            except (ydb.SchemeError, ydb.NotFound):
                return False
            if not any(consumer.name == "replicationConsumer" for consumer in topic.consumers):
                return False
        return True

    def wait_for_state(self, expected, check=None):
        result = ydb_replication_pb2.DescribeReplicationResult()

        def reached_state():
            response = self.replication.DescribeReplication(
                ydb_replication_pb2.DescribeReplicationRequest(path=REPLICATION),
                metadata=AUTH + (("x-ydb-database", DESTINATION),),
                timeout=RPC_TIMEOUT,
            ).operation
            assert response.ready and response.status == ydb_status_codes_pb2.StatusIds.SUCCESS, response
            assert response.result.Unpack(result), response
            state = result.WhichOneof("state")
            assert state != "error", result
            return state == expected and (check is None or check(result))

        assert wait_for(reached_state, timeout_seconds=TIMEOUT), result

    def wait_for_rows(self, expected):
        def caught_up():
            try:
                return rows(self.destination) == expected
            except (ydb.SchemeError, ydb.NotFound):
                return False

        assert wait_for(caught_up, timeout_seconds=TIMEOUT), f"Expected {expected!r}, got {rows(self.destination)!r}"

    def freeze_under_load(self, writer, *, first_key, pending_key):
        load_ready = Event()
        stop = Event()

        def write_until_frozen():
            written = []
            payloads = []
            for first in count(first_key, LOAD_BATCH_SIZE):
                if stop.is_set():
                    break
                keys = range(first, first + LOAD_BATCH_SIZE)
                try:
                    write_rows(self.source, keys)
                except ydb.Error as error:
                    assert FROZEN_WRITES in str(error), error
                    return written, payloads
                written.extend(keys)
                batch = [f"load-{key}".encode() for key in keys]
                writer.write(batch, timeout=RPC_TIMEOUT)
                payloads.extend(batch)
                if len(written) >= MIN_COMMITTED_KEYS:
                    load_ready.set()
            raise AssertionError("The source never rejected table writes")

        with ThreadPoolExecutor(max_workers=1) as executor:
            workload = executor.submit(write_until_frozen)
            try:
                assert wait_for(
                    lambda: load_ready.is_set() or workload.done(),
                    timeout_seconds=TIMEOUT,
                    step_seconds=0.01,
                    max_step_seconds=0.05,
                ), "The workload did not commit enough rows before the freeze"
                if workload.done():
                    workload.result()
                with self.source.checkout(timeout=RPC_TIMEOUT) as session, session.transaction() as pending:
                    settings = ydb.BaseRequestSettings().with_timeout(RPC_TIMEOUT)
                    pending.begin(settings=settings)
                    upsert_rows(pending, [pending_key], commit_tx=False)
                    assert pending.tx_id, f"The transaction with key {pending_key} must be open before the freeze"
                    assert not workload.done(), "The workload stopped before the freeze request"

                    set_data_read_only(self.source_channel, True)
                    with self.assertRaisesRegex(ydb.Error, FROZEN_WRITES):
                        pending.commit(settings=settings)
                written, load_payloads = workload.result(timeout=TIMEOUT)
            finally:
                stop.set()

        writer.flush(timeout=RPC_TIMEOUT)
        return written, load_payloads

    def test_switchover_from_backup_under_load(self):
        with self.source_driver.topic_client.writer(f"{SOURCE}/events", partition_id=0) as writer:
            writer.write_with_ack(b"before-freeze", timeout=RPC_TIMEOUT)
            first_written, first_payloads = self.freeze_under_load(writer, first_key=4, pending_key=2)
            writer.write_with_ack(b"while-frozen", timeout=RPC_TIMEOUT)
            confirmed_keys = [0, 1, *first_written]
            expected = expected_rows(confirmed_keys)
            assert rows(self.source) == expected
            self.wait_for_rows(expected)

            set_data_read_only(self.source_channel, False)
            resumed_key = confirmed_keys[-1] + 1
            write_rows(self.source, [resumed_key])
            writer.write_with_ack(b"after-resume", timeout=RPC_TIMEOUT)
            confirmed_keys.append(resumed_key)
            self.wait_for_rows(expected_rows(confirmed_keys))

            second_written, second_payloads = self.freeze_under_load(writer, first_key=resumed_key + 1, pending_key=3)
            # The existing topic writer continues to send data after the row-table fence.
            writer.write_with_ack(b"source-frozen", timeout=RPC_TIMEOUT)

        confirmed_keys.extend(second_written)
        expected = expected_rows(confirmed_keys)
        assert rows(self.source) == expected
        self.wait_for_rows(expected)

        with self.destination_driver.topic_client.reader(f"{DESTINATION}/events", consumer="app") as reader:
            payloads = [
                b"initial",
                b"before-freeze",
                *first_payloads,
                b"while-frozen",
                b"after-resume",
                *second_payloads,
                b"source-frozen",
            ]
            read_messages(reader, payloads)
            query(self.destination, f'ALTER ASYNC REPLICATION `{REPLICATION}` SET (STATE="DONE");')
            self.wait_for_state("done")

            last_key = confirmed_keys[-1] + 1
            write_rows(self.destination, [last_key])
            assert rows(self.destination) == expected_rows([*confirmed_keys, last_key])
            assert rows(self.source) == expected
            with self.destination_driver.topic_client.writer(f"{DESTINATION}/events", partition_id=0) as writer:
                writer.write_with_ack(b"destination-promoted", timeout=RPC_TIMEOUT)
            read_messages(reader, [b"destination-promoted"], first_offset=len(payloads))
