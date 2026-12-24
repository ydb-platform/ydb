import json
import os
import unittest
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from itertools import count
from threading import Event

import boto3
import grpc
import ydb

from ydb.public.api.grpc import ydb_cms_v1_pb2_grpc
from ydb.public.api.protos import ydb_cms_pb2, ydb_operation_pb2, ydb_status_codes_pb2
from ydb.tests.functional.replication.migration_and_switchover.fixtures import (
    ADMIN,
    AUTH,
    DESTINATION,
    RPC_TIMEOUT,
    SOURCE,
    TIMEOUT,
    WRITES_DISABLED,
    database,
    describe_replication,
    query,
    replication_consumers,
    run_s3_operation,
    set_client_modifications,
    wait_for_cms_operation,
    wait_for_replication_commits,
)
from ydb.tests.library.common.wait_for import wait_for

REPLICATION = f"{DESTINATION}/replication"
TABLES = ("items", "audit")
LOAD_BATCH_SIZE = 64
MIN_COMMITTED_KEYS = 1024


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


class TestDataReadOnlyReplication(unittest.TestCase):
    def setUp(self):
        stack = ExitStack()
        self.addCleanup(stack.close)
        source_endpoint, self.source_driver = stack.enter_context(database(SOURCE))
        destination_endpoint, self.destination_driver = stack.enter_context(database(DESTINATION))
        self.source = stack.enter_context(ydb.QuerySessionPool(self.source_driver))
        self.destination = stack.enter_context(ydb.QuerySessionPool(self.destination_driver))
        self.source_channel = stack.enter_context(grpc.insecure_channel(source_endpoint))
        self.destination_channel = stack.enter_context(grpc.insecure_channel(destination_endpoint))

        for table in TABLES:
            query(self.source, f"CREATE TABLE `{table}` (id Uint64 NOT NULL, value Uint64, PRIMARY KEY (id));")
        query(self.source, "CREATE TOPIC events (CONSUMER app);")
        write_rows(self.source, [0])
        with self.source_driver.topic_client.writer(f"{SOURCE}/events", partition_id=0) as writer:
            writer.write_with_ack(b"initial", timeout=RPC_TIMEOUT)

        connection = json.dumps(f"grpc://{source_endpoint}/?database={SOURCE}")
        targets = ", ".join(f"`{SOURCE}/{name}` AS `{DESTINATION}/{name}`" for name in (*TABLES, "events"))
        query(
            self.destination,
            f"CREATE ASYNC REPLICATION `{REPLICATION}` FOR {targets} WITH ("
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
        paths = {item.source_path for item in result.items if item.source_changefeed_name}
        if paths != {f"{SOURCE}/{name}" for name in (*TABLES, "events")}:
            return False
        for path, consumer in replication_consumers(result.items, {f"{SOURCE}/events"}):
            try:
                topic = self.source_driver.topic_client.describe_topic(path)
            except (ydb.SchemeError, ydb.NotFound):
                return False
            if not any(item.name == consumer for item in topic.consumers):
                return False
        return True

    def wait_for_state(self, expected, check=None):
        result = None

        def reached_state():
            nonlocal result
            result = describe_replication(self.destination_channel, DESTINATION, REPLICATION)
            return result.WhichOneof("state") == expected and (check is None or check(result))

        assert wait_for(reached_state, timeout_seconds=TIMEOUT), result
        return result

    def wait_for_rows(self, expected):
        def caught_up():
            try:
                return rows(self.destination) == expected
            except (ydb.SchemeError, ydb.NotFound):
                return False

        assert wait_for(caught_up, timeout_seconds=TIMEOUT), f"Expected {expected!r}, got {rows(self.destination)!r}"

    def disable_writes_under_load(self, *, first_key, pending_key):
        load_ready = Event()
        stop = Event()
        load_payloads = [f"load-{key}".encode() for key in range(first_key, first_key + MIN_COMMITTED_KEYS)]

        def write_until_disabled():
            written = []
            for first in count(first_key, LOAD_BATCH_SIZE):
                if stop.is_set():
                    break
                keys = range(first, first + LOAD_BATCH_SIZE)
                try:
                    write_rows(self.source, keys)
                except ydb.Error as error:
                    assert WRITES_DISABLED in str(error), error
                    return written
                written.extend(keys)
                if len(written) >= MIN_COMMITTED_KEYS:
                    load_ready.set()
            raise AssertionError("The source never rejected table writes")

        with ThreadPoolExecutor(max_workers=1) as executor:
            workload = executor.submit(write_until_disabled)
            try:
                assert wait_for(
                    lambda: load_ready.is_set() or workload.done(),
                    timeout_seconds=TIMEOUT,
                    step_seconds=0.01,
                    max_step_seconds=0.05,
                ), "The workload did not commit enough rows before disabling writes"
                if workload.done():
                    workload.result()
                # Finish publishing while the source is writable and the table workload is active.
                with self.source_driver.topic_client.writer(f"{SOURCE}/events", partition_id=0) as writer:
                    writer.write_with_ack(load_payloads, timeout=RPC_TIMEOUT)

                with self.source.checkout(timeout=RPC_TIMEOUT) as session, session.transaction() as pending:
                    settings = ydb.BaseRequestSettings().with_timeout(RPC_TIMEOUT)
                    pending.begin(settings=settings)
                    upsert_rows(pending, [pending_key], commit_tx=False)
                    assert pending.tx_id, f"The transaction with key {pending_key} must be open before disabling writes"
                    assert not workload.done(), "The workload stopped before the YAML update"

                    set_client_modifications(self.source_channel, SOURCE, enabled=False)
                    # ydbcp drains transactions that started before the policy was applied.
                    try:
                        pending.commit(settings=settings)
                    except ydb.PreconditionFailed as error:
                        self.assertIn(WRITES_DISABLED, str(error))
                        pending_committed = False
                    else:
                        pending_committed = True
                written = workload.result(timeout=TIMEOUT)
            finally:
                stop.set()

        return written, pending_committed

    def test_switchover_from_backup_under_load(self):
        forward = self.wait_for_state("running")
        written, pending_committed = self.disable_writes_under_load(first_key=3, pending_key=2)
        confirmed_keys = [0, 1, *([2] if pending_committed else []), *written]
        expected = expected_rows(confirmed_keys)
        assert rows(self.source) == expected
        self.wait_for_rows(expected)
        wait_for_replication_commits(
            self.source_driver, replication_consumers(forward.items, {f"{SOURCE}/events"})
        )

        load_payloads = [f"load-{key}".encode() for key in written[:MIN_COMMITTED_KEYS]]
        payloads = [b"initial", *load_payloads]
        with self.destination_driver.topic_client.reader(f"{DESTINATION}/events", consumer="app") as reader:
            for offset, payload in enumerate(payloads):
                message = reader.receive_message(timeout=RPC_TIMEOUT)
                assert (message.partition_id, message.offset, message.data) == (0, offset, payload)

        query(
            self.destination,
            f'ALTER ASYNC REPLICATION `{REPLICATION}` SET (STATE="DONE", FAILOVER_MODE="FORCE");',
            timeout=TIMEOUT,
        )
        self.wait_for_state("done")
        query(self.destination, f"DROP ASYNC REPLICATION `{REPLICATION}` FORCE;", timeout=TIMEOUT)
        listing = self.destination_driver.scheme_client.list_directory(
            DESTINATION, settings=ydb.BaseRequestSettings().with_timeout(RPC_TIMEOUT)
        )
        self.assertNotIn("replication", {child.name for child in listing.children})

        last_key = confirmed_keys[-1] + 1
        write_rows(self.destination, [last_key])
        with self.destination_driver.topic_client.writer(f"{DESTINATION}/events", partition_id=0) as writer:
            writer.write_with_ack(b"destination-promoted", timeout=RPC_TIMEOUT)
        with self.destination_driver.topic_client.reader(f"{DESTINATION}/events", consumer="app") as reader:
            for offset, payload in enumerate([*payloads, b"destination-promoted"]):
                message = reader.receive_message(timeout=RPC_TIMEOUT)
                assert (message.partition_id, message.offset, message.data) == (0, offset, payload)

        with self.assertRaisesRegex(ydb.PreconditionFailed, WRITES_DISABLED):
            write_rows(self.source, [last_key])
        assert rows(self.source) == expected
        cms = ydb_cms_v1_pb2_grpc.CmsServiceStub(self.source_channel)
        request = ydb_cms_pb2.RemoveDatabaseRequest(path=SOURCE)
        request.operation_params.operation_mode = ydb_operation_pb2.OperationParams.ASYNC
        operation = cms.RemoveDatabase(request, metadata=AUTH, timeout=RPC_TIMEOUT).operation
        wait_for_cms_operation(self.source_channel, operation)
        status = cms.GetDatabaseStatus(
            ydb_cms_pb2.GetDatabaseStatusRequest(path=SOURCE), metadata=AUTH, timeout=RPC_TIMEOUT
        ).operation
        assert status.ready and status.status == ydb_status_codes_pb2.StatusIds.NOT_FOUND, status
        assert rows(self.destination) == expected_rows([*confirmed_keys, last_key])
