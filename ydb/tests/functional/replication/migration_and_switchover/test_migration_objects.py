import json
import logging
import os
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from threading import Event

import boto3
import grpc
import pytest
import ydb

from ydb.public.api.grpc import ydb_cms_v1_pb2_grpc
from ydb.public.api.protos import ydb_cms_pb2, ydb_operation_pb2, ydb_status_codes_pb2
from ydb.tests.functional.replication.migration_and_switchover.fixtures import (
    ADMIN,
    AUTH,
    DESTINATION,
    REPLICATION_CONSUMER,
    RPC_TIMEOUT,
    SOURCE,
    TIMEOUT,
    WRITES_DISABLED,
    database,
    describe_replication,
    query,
    run_s3_operation,
    set_client_modifications,
    wait_for_cms_operation,
    wait_for_replication_drain,
)
from ydb.tests.library.common.wait_for import wait_for

logger = logging.getLogger(__name__)

RECORDS = "records"
COLUMN_TABLE = "column_records"
LOAD_TABLES = ("load_items", "load_audit")
LOAD_BATCH_SIZE = 64
LOAD_KEYS = range(3, 3 + 1024)
PENDING_KEY = 2
REPLICATION = f"{DESTINATION}/migration"


def rows(pool, path):
    result = query(pool, f"SELECT id, value FROM `{path}` ORDER BY id;")
    return [(row.id, row.value) for row in result[0].rows]


def wait_for_rows(pool, path, expected, *, replication_state=None):
    def caught_up():
        if replication_state is not None:
            replication_state()
        try:
            return rows(pool, path) == expected
        except (ydb.SchemeError, ydb.NotFound):
            return False

    assert wait_for(caught_up, timeout_seconds=TIMEOUT), (path, expected)


def write_record(pool, key):
    query(pool, f'UPSERT INTO `{RECORDS}` (id, value) VALUES ({key}u, "record-{key}"u);')


def expected_load_rows(keys, *, value_increment=0):
    return tuple(
        [(key, key * 10 + table_number + value_increment) for key in keys]
        for table_number in range(len(LOAD_TABLES))
    )


def upsert_load_rows(tx, keys, *, commit_tx, value_increment=0):
    statements = []
    for table, records in zip(LOAD_TABLES, expected_load_rows(keys, value_increment=value_increment)):
        values = ", ".join(f"({key}u, {value}u)" for key, value in records)
        statements.append(f"UPSERT INTO `{table}` (id, value) VALUES {values};")
    list(
        tx.execute(
            "\n".join(statements),
            commit_tx=commit_tx,
            settings=ydb.BaseRequestSettings().with_timeout(RPC_TIMEOUT),
        )
    )


def write_load_rows(pool, keys, *, value_increment=0):
    with pool.checkout(timeout=RPC_TIMEOUT) as session, session.transaction() as tx:
        upsert_load_rows(tx, keys, commit_tx=True, value_increment=value_increment)


def disable_writes_under_load(pool, channel, monitor_urls):
    load_ready = Event()
    stop = Event()

    def write_until_disabled():
        for first in range(LOAD_KEYS.start, LOAD_KEYS.stop, LOAD_BATCH_SIZE):
            if stop.is_set():
                return
            write_load_rows(pool, range(first, first + LOAD_BATCH_SIZE))
        load_ready.set()
        # Update one key in both tables until the policy takes effect.
        committed_updates = 0
        while not stop.is_set():
            try:
                write_load_rows(pool, [LOAD_KEYS[-1]], value_increment=committed_updates + 1)
            except ydb.PreconditionFailed as error:
                assert WRITES_DISABLED in str(error), error
                return committed_updates
            committed_updates += 1

    with ThreadPoolExecutor(max_workers=1) as executor:
        workload = executor.submit(write_until_disabled)
        try:
            assert wait_for(
                lambda: load_ready.is_set() or workload.done(),
                timeout_seconds=TIMEOUT,
                step_seconds=0.01,
                max_step_seconds=0.05,
            ), "The workload did not seed all rows before disabling writes"
            if workload.done():
                workload.result()

            with pool.checkout(timeout=RPC_TIMEOUT) as session, session.transaction() as pending:
                settings = ydb.BaseRequestSettings().with_timeout(RPC_TIMEOUT)
                pending.begin(settings=settings)
                upsert_load_rows(pending, [PENDING_KEY], commit_tx=False)
                assert pending.tx_id, "The transaction must be open before disabling writes"
                assert not workload.done(), "The workload stopped before the YAML update"

                set_client_modifications(channel, SOURCE, monitor_urls, enabled=False)
                committed_updates = workload.result(timeout=TIMEOUT)
                # The worker has observed the write ban while this transaction is still open.
                try:
                    pending.commit(settings=settings)
                except ydb.PreconditionFailed as error:
                    assert WRITES_DISABLED in str(error), error
                    pending_committed = False
                else:
                    pending_committed = True
        finally:
            stop.set()

    return pending_committed, committed_updates


def remove_source_database(channel):
    cms = ydb_cms_v1_pb2_grpc.CmsServiceStub(channel)
    request = ydb_cms_pb2.RemoveDatabaseRequest(path=SOURCE)
    request.operation_params.operation_mode = ydb_operation_pb2.OperationParams.ASYNC
    operation = cms.RemoveDatabase(request, metadata=AUTH, timeout=RPC_TIMEOUT).operation
    wait_for_cms_operation(channel, operation)
    status = cms.GetDatabaseStatus(
        ydb_cms_pb2.GetDatabaseStatusRequest(path=SOURCE), metadata=AUTH, timeout=RPC_TIMEOUT
    ).operation
    assert status.ready and status.status == ydb_status_codes_pb2.StatusIds.NOT_FOUND, status


def test_switchover_from_backup_under_load(monkeypatch):
    monkeypatch.setenv("YDB_ENABLE_COLUMN_TABLES", "true")
    with ExitStack() as stack:
        source_endpoint, source_driver, source_monitors = stack.enter_context(database(SOURCE))
        destination_endpoint, destination_driver, _ = stack.enter_context(database(DESTINATION))
        source = stack.enter_context(ydb.QuerySessionPool(source_driver))
        destination = stack.enter_context(ydb.QuerySessionPool(destination_driver))
        source_channel = stack.enter_context(grpc.insecure_channel(source_endpoint))
        destination_channel = stack.enter_context(grpc.insecure_channel(destination_endpoint))

        query(
            source,
            f"CREATE TABLE `{RECORDS}` (id Uint64 NOT NULL, value Utf8, PRIMARY KEY (id)) "
            "WITH (KEY_BLOOM_FILTER = ENABLED);",
        )
        write_record(source, 1)
        write_record(source, 2)
        for table in LOAD_TABLES:
            query(
                source,
                f"CREATE TABLE `{table}` (id Uint64 NOT NULL, value Uint64, PRIMARY KEY (id)) "
                "WITH (PARTITION_AT_KEYS = (512), AUTO_PARTITIONING_BY_SIZE = DISABLED, "
                "AUTO_PARTITIONING_BY_LOAD = DISABLED);",
            )
        write_load_rows(source, [0])
        query(
            source,
            f"CREATE TABLE `{COLUMN_TABLE}` (id Uint64 NOT NULL, value Utf8, PRIMARY KEY (id)) "
            "PARTITION BY HASH (id) WITH (STORE = COLUMN, PARTITION_COUNT = 1);",
        )
        column_rows = [(10, "column data")]
        query(source, f'UPSERT INTO `{COLUMN_TABLE}` (id, value) VALUES (10u, "column data"u);')

        logger.info("Preparing backup replication of the entire source database")
        connection = json.dumps(f"grpc://{source_endpoint}/?database={SOURCE}")
        query(
            destination,
            f"CREATE ASYNC REPLICATION `{REPLICATION}` FOR `{SOURCE}` AS `{DESTINATION}` WITH ("
            f'CONNECTION_STRING = {connection}, TOKEN = "{ADMIN}", CONSISTENCY_LEVEL = "ROW", INITIAL_SCAN = FALSE);',
        )

        def state():
            return describe_replication(destination_channel, DESTINATION, REPLICATION)

        row_tables = (RECORDS, *LOAD_TABLES)
        # The column table is transferred by backup/restore.
        required_targets = {f"{SOURCE}/{path}": f"{DESTINATION}/{path}" for path in row_tables}

        def ready_for_backup():
            result = state()
            if result.WhichOneof("state") != "paused":
                return False
            targets = {item.source_path: item.destination_path for item in result.items}
            if not required_targets.items() <= targets.items():
                return False
            assert targets == required_targets, targets
            for item in result.items:
                if not item.source_changefeed_name:
                    return False
                stream_path = f"{item.source_path}/{item.source_changefeed_name}"
                try:
                    topic = source_driver.topic_client.describe_topic(stream_path)
                    destination_driver.scheme_client.describe_path(item.destination_path)
                except (ydb.SchemeError, ydb.NotFound):
                    return False
                if not any(consumer.name == REPLICATION_CONSUMER for consumer in topic.consumers):
                    return False
            return True

        assert wait_for(ready_for_backup, timeout_seconds=TIMEOUT), state()
        for table in row_tables:
            assert rows(destination, table) == []

        s3 = boto3.client(
            "s3", endpoint_url=os.environ["S3_ENDPOINT"], aws_access_key_id="test", aws_secret_access_key="test",
            region_name="us-east-1",
        )
        bucket = "replication-bootstrap"
        s3.create_bucket(Bucket=bucket)
        logger.info("Exporting the source database to S3")
        run_s3_operation(source_endpoint, SOURCE, "export", bucket, [(SOURCE, "snapshot")], check=state)

        # These writes are absent from the backup and must arrive through replication.
        write_record(source, 3)
        write_load_rows(source, [1])
        logger.info("Importing the backup into the destination database")
        run_s3_operation(
            destination_endpoint, DESTINATION, "import", bucket, [("snapshot", DESTINATION)],
            check=state,
        )
        assert rows(destination, RECORDS) == [(1, "record-1"), (2, "record-2")]
        assert rows(destination, COLUMN_TABLE) == column_rows
        for table, expected in zip(LOAD_TABLES, expected_load_rows([0])):
            assert rows(destination, table) == expected
        query(destination, f'ALTER ASYNC REPLICATION `{REPLICATION}` SET (STATE = "STANDBY");')
        assert wait_for(lambda: state().WhichOneof("state") == "running", timeout_seconds=TIMEOUT)

        forward = state()
        logger.info("Disabling client modifications under load")
        pending_committed, committed_updates = disable_writes_under_load(source, source_channel, source_monitors)
        wait_for_replication_drain(source_channel, source_monitors, source_driver, forward.items)
        confirmed_keys = [0, 1]
        if pending_committed:
            confirmed_keys.append(PENDING_KEY)
        confirmed_keys.extend(LOAD_KEYS[:-1])
        latest_rows = expected_load_rows([LOAD_KEYS[-1]], value_increment=committed_updates)
        expected = tuple(initial + latest for initial, latest in zip(expected_load_rows(confirmed_keys), latest_rows))
        for table, table_rows in zip(LOAD_TABLES, expected):
            assert rows(source, table) == table_rows
            wait_for_rows(destination, table, table_rows, replication_state=state)
        assert rows(source, COLUMN_TABLE) == column_rows

        record_rows = [(key, f"record-{key}") for key in (1, 2, 3)]
        wait_for_rows(destination, RECORDS, record_rows, replication_state=state)

        logger.info("Switching replication to DONE")
        query(
            destination, f'ALTER ASYNC REPLICATION `{REPLICATION}` SET (STATE = "DONE", FAILOVER_MODE = "FORCE");',
            timeout=TIMEOUT,
        )
        assert wait_for(lambda: state().WhichOneof("state") == "done", timeout_seconds=TIMEOUT)
        query(destination, f"DROP ASYNC REPLICATION `{REPLICATION}` FORCE;", timeout=TIMEOUT)
        listing = destination_driver.scheme_client.list_directory(DESTINATION)
        assert "migration" not in {entry.name for entry in listing.children}

        write_record(destination, 4)
        promoted_key = LOAD_KEYS[-1] + 1
        write_load_rows(destination, [promoted_key])
        assert rows(source, RECORDS) == record_rows

        with pytest.raises(ydb.PreconditionFailed, match=WRITES_DISABLED):
            write_load_rows(source, [promoted_key])
        remove_source_database(source_channel)
        assert rows(destination, RECORDS) == [*record_rows, (4, "record-4")]
        assert rows(destination, COLUMN_TABLE) == column_rows
        for table, replicated, promoted in zip(LOAD_TABLES, expected, expected_load_rows([promoted_key])):
            assert rows(destination, table) == replicated + promoted
