import json
import unittest
from contextlib import ExitStack

import grpc
import ydb

from ydb.core.protos import flat_scheme_op_pb2
from ydb.tests.functional.replication.migration_and_switchover.fixtures import (
    ADMIN,
    DESTINATION,
    RPC_TIMEOUT,
    SOURCE,
    TIMEOUT,
    WRITES_DISABLED,
    database,
    describe_path,
    describe_replication,
    query,
    set_client_modifications,
    wait_for_replication_drain,
)
from ydb.tests.library.common.wait_for import wait_for

TABLES = ("items", "audit")
FORWARD = f"{DESTINATION}/forward"
REVERSE = f"{SOURCE}/reverse"
REPLICATED_TABLE = "replicated table"
TABLE_REPLICATION = flat_scheme_op_pb2.TTableReplicationConfig


def path_id(description):
    return description.Self.SchemeshardId, description.Self.PathId


def create_replication(pool, path, source_endpoint, source, destination, bootstrap):
    connection = json.dumps(f"grpc://{source_endpoint}/?database={source}")
    query(
        pool,
        f"CREATE ASYNC REPLICATION `{path}` FOR `{source}` AS `{destination}` WITH ("
        f'CONNECTION_STRING = {connection}, TOKEN = "{ADMIN}", CONSISTENCY_LEVEL = "ROW", BOOTSTRAP = "{bootstrap}");',
    )


def replication_state(channel, database_path, path):
    return describe_replication(channel, database_path, path).WhichOneof("state")


def write_rows(pool, key):
    sql = "\n".join(f"UPSERT INTO `{table}` (id) VALUES ({key}u);" for table in TABLES)
    with pool.checkout(timeout=RPC_TIMEOUT) as session, session.transaction() as tx:
        list(tx.execute(sql, commit_tx=True, settings=ydb.BaseRequestSettings().with_timeout(RPC_TIMEOUT)))


def row_ids(pool, table):
    return [row.id for row in query(pool, f"SELECT id FROM `{table}` ORDER BY id;")[0].rows]


class TestRotateReplication(unittest.TestCase):
    def setUp(self):
        stack = ExitStack()
        self.addCleanup(stack.close)
        self.source_endpoint, self.source_driver, self.source_monitors = stack.enter_context(
            database(
                SOURCE,
                extra_feature_flags=("enable_async_replication_table_ownership",),
            )
        )
        self.destination_endpoint, self.destination_driver, self.destination_monitors = stack.enter_context(
            database(DESTINATION)
        )
        self.source = stack.enter_context(ydb.QuerySessionPool(self.source_driver))
        self.destination = stack.enter_context(ydb.QuerySessionPool(self.destination_driver))
        self.source_channel = stack.enter_context(grpc.insecure_channel(self.source_endpoint))
        self.destination_channel = stack.enter_context(grpc.insecure_channel(self.destination_endpoint))

        for table in TABLES:
            query(self.source, f"CREATE TABLE `{table}` (id Uint64 NOT NULL, PRIMARY KEY (id));")
        self.source_path_ids = {
            name: path_id(describe_path(self.source_channel, f"{SOURCE}/{name}")) for name in TABLES
        }

    def wait_for_rows(self, pool, expected):
        def caught_up():
            try:
                return all(row_ids(pool, table) == expected for table in TABLES)
            except (ydb.SchemeError, ydb.NotFound):
                return False

        self.assertTrue(wait_for(caught_up, timeout_seconds=TIMEOUT), f"Expected keys {expected} in {TABLES}")

    def reverse_targets_attached(self, reverse_id):
        if replication_state(self.source_channel, SOURCE, REVERSE) != "running":
            return False
        for table in TABLES:
            description = describe_path(self.source_channel, f"{SOURCE}/{table}")
            self.assertIsNotNone(description, table)
            self.assertEqual(path_id(description), self.source_path_ids[table])
            config = description.Table.ReplicationConfig
            if not (
                config.Mode == TABLE_REPLICATION.REPLICATION_MODE_READ_ONLY
                and config.ImportState == TABLE_REPLICATION.IMPORTED
                and (config.OwnerPathId.OwnerId, config.OwnerPathId.LocalId) == reverse_id
            ):
                return False

        return True

    def test_rotate_with_client_modifications_disabled(self):
        query(self.source, f"ALTER TABLE `{TABLES[0]}` SET (KEY_BLOOM_FILTER = ENABLED);")
        write_rows(self.source, 1)
        create_replication(self.destination, FORWARD, self.source_endpoint, SOURCE, DESTINATION, "SCAN")
        self.wait_for_rows(self.destination, [1])

        probe = f"UPSERT INTO `{TABLES[0]}` (id) VALUES (1u);"
        set_client_modifications(self.destination_channel, DESTINATION, self.destination_monitors, enabled=False)
        with self.assertRaisesRegex(ydb.PreconditionFailed, WRITES_DISABLED):
            query(self.destination, probe)
        set_client_modifications(self.source_channel, SOURCE, self.source_monitors, enabled=False)
        with self.assertRaisesRegex(ydb.PreconditionFailed, WRITES_DISABLED):
            query(self.source, probe)

        forward = describe_replication(self.destination_channel, DESTINATION, FORWARD)
        self.assertEqual(forward.WhichOneof("state"), "running")
        self.assertEqual(
            {(item.source_path, item.destination_path) for item in forward.items},
            {(f"{SOURCE}/{name}", f"{DESTINATION}/{name}") for name in self.source_path_ids},
        )
        wait_for_replication_drain(self.source_channel, self.source_monitors, self.source_driver, forward.items)

        query(
            self.destination,
            f'ALTER ASYNC REPLICATION `{FORWARD}` SET (STATE = "DONE", FAILOVER_MODE = "CONSISTENT");',
            timeout=TIMEOUT,
        )
        self.assertTrue(
            wait_for(
                lambda: replication_state(self.destination_channel, DESTINATION, FORWARD) == "done",
                timeout_seconds=TIMEOUT,
            ),
            "Forward replication did not reach DONE",
        )

        create_replication(self.source, REVERSE, self.destination_endpoint, DESTINATION, SOURCE, "SWITCHOVER")
        reverse = describe_path(self.source_channel, REVERSE)
        self.assertIsNotNone(reverse)
        reverse_id = path_id(reverse)
        self.assertTrue(
            wait_for(lambda: self.reverse_targets_attached(reverse_id), timeout_seconds=TIMEOUT),
            "Reverse replication did not attach existing tables while client modifications were disabled",
        )
        with self.assertRaisesRegex(ydb.PreconditionFailed, WRITES_DISABLED):
            query(self.source, probe)

        set_client_modifications(self.destination_channel, DESTINATION, self.destination_monitors, enabled=True)
        set_client_modifications(self.source_channel, SOURCE, self.source_monitors, enabled=True)
        for table in TABLES:
            with self.assertRaisesRegex(ydb.Error, REPLICATED_TABLE):
                query(self.source, f"UPSERT INTO `{table}` (id) VALUES (9u);")

        query(self.destination, f"DROP ASYNC REPLICATION `{FORWARD}` FORCE;", timeout=TIMEOUT)
        self.assertIsNone(describe_path(self.destination_channel, FORWARD))

        write_rows(self.destination, 2)
        self.wait_for_rows(self.source, [1, 2])
