import json
import time
import unittest
from contextlib import ExitStack

import grpc
import ydb

from ydb.core.protos import flat_scheme_op_pb2, grpc_pb2_grpc, msgbus_pb2
from ydb.public.api.grpc import ydb_cms_v1_pb2_grpc
from ydb.public.api.grpc.draft import ydb_replication_v1_pb2_grpc
from ydb.public.api.protos import ydb_cms_pb2
from ydb.public.api.protos.draft import ydb_replication_pb2
from ydb.tests.functional.replication.migration_and_switchover.fixtures import (
    ADMIN,
    AUTH,
    DESTINATION,
    FROZEN_WRITES,
    RPC_TIMEOUT,
    SOURCE,
    TIMEOUT,
    TTL_RUN_INTERVAL,
    create_ttl_table,
    database,
    query,
    set_data_read_only,
)
from ydb.tests.library.common.msgbus_types import SchemeStatus
from ydb.tests.library.common.wait_for import wait_for

TABLE_DIRECTORY = "tables"
TABLES = (f"{TABLE_DIRECTORY}/items", f"{TABLE_DIRECTORY}/audit")
TOPIC = "events"
CONSUMER = "app"
TTL_TABLE = "ttl_items"
FORWARD = f"{DESTINATION}/forward"
REVERSE = f"{SOURCE}/reverse"
FROZEN_SCHEMA = "Database is frozen for schema changes"
REPLICATED_TABLE = "replicated table"
TABLE_REPLICATION = flat_scheme_op_pb2.TTableReplicationConfig


def describe_path(channel, path):
    request = msgbus_pb2.TSchemeDescribe(Path=path, SecurityToken=ADMIN)
    request.Options.ReturnPartitioningInfo = False
    response = grpc_pb2_grpc.TGRpcServerStub(channel).SchemeDescribe(request, timeout=RPC_TIMEOUT)
    if response.SchemeStatus == SchemeStatus.StatusPathDoesNotExist:
        return None
    assert response.HasField("PathDescription") and response.SchemeStatus == SchemeStatus.StatusSuccess, response
    return response.PathDescription


def path_id(description):
    return description.Self.SchemeshardId, description.Self.PathId


def create_replication(pool, path, source_endpoint, source, destination, bootstrap):
    targets = (f"`{source}/{TABLE_DIRECTORY}` AS `{destination}/{TABLE_DIRECTORY}`, "
               f"`{source}/{TOPIC}` AS `{destination}/{TOPIC}`")
    connection = json.dumps(f"grpc://{source_endpoint}/?database={source}")
    query(
        pool,
        f"CREATE ASYNC REPLICATION `{path}` FOR {targets} WITH ("
        f'CONNECTION_STRING = {connection}, TOKEN = "{ADMIN}", CONSISTENCY_LEVEL = "ROW", BOOTSTRAP = "{bootstrap}");',
    )


def replication_state(channel, database_path, path):
    replica = ydb_replication_v1_pb2_grpc.ReplicationServiceStub(channel)
    operation = replica.DescribeReplication(
        ydb_replication_pb2.DescribeReplicationRequest(path=path),
        metadata=AUTH + (("x-ydb-database", database_path),),
        timeout=RPC_TIMEOUT,
    ).operation
    assert operation.ready, operation
    ydb.issues._process_response(operation)
    result = ydb_replication_pb2.DescribeReplicationResult()
    assert operation.result.Unpack(result), operation
    state = result.WhichOneof("state")
    assert state != "error", result
    return state


def write_rows(pool, key):
    sql = "\n".join(f"UPSERT INTO `{table}` (id) VALUES ({key}u);" for table in TABLES)
    with pool.checkout(timeout=RPC_TIMEOUT) as session, session.transaction() as tx:
        list(tx.execute(sql, commit_tx=True, settings=ydb.BaseRequestSettings().with_timeout(RPC_TIMEOUT)))


def row_ids(pool, table):
    return [row.id for row in query(pool, f"SELECT id FROM `{table}` ORDER BY id;")[0].rows]


def write_topic(driver, database_path, data):
    with driver.topic_client.writer(f"{database_path}/{TOPIC}", partition_id=0) as writer:
        writer.write_with_ack(data, timeout=RPC_TIMEOUT)


class TestRotateReplicationWhileFrozen(unittest.TestCase):
    def setUp(self):
        stack = ExitStack()
        self.addCleanup(stack.close)
        self.source_endpoint, self.source_driver = stack.enter_context(
            database(
                SOURCE,
                ttl_run_interval=TTL_RUN_INTERVAL,
                extra_feature_flags=("enable_async_replication_table_ownership",),
            )
        )
        self.destination_endpoint, self.destination_driver = stack.enter_context(
            database(DESTINATION, ttl_run_interval=TTL_RUN_INTERVAL)
        )
        self.source = stack.enter_context(ydb.QuerySessionPool(self.source_driver))
        self.destination = stack.enter_context(ydb.QuerySessionPool(self.destination_driver))
        self.source_channel = stack.enter_context(grpc.insecure_channel(self.source_endpoint))
        self.destination_channel = stack.enter_context(grpc.insecure_channel(self.destination_endpoint))

        self.source_driver.scheme_client.make_directory(f"{SOURCE}/{TABLE_DIRECTORY}")
        self.destination_driver.scheme_client.make_directory(f"{DESTINATION}/{TABLE_DIRECTORY}")
        for table in TABLES:
            query(self.source, f"CREATE TABLE `{table}` (id Uint64 NOT NULL, PRIMARY KEY (id));")
        query(self.source, f"CREATE TOPIC `{TOPIC}` (CONSUMER `{CONSUMER}`);")
        create_ttl_table(self.source_channel, SOURCE, TTL_TABLE)
        create_ttl_table(self.destination_channel, DESTINATION, TTL_TABLE)
        self.source_path_ids = {
            name: path_id(describe_path(self.source_channel, f"{SOURCE}/{name}")) for name in (*TABLES, TOPIC)
        }

    def assert_topic_messages(self, driver, database_path, payloads):
        with driver.topic_client.reader(f"{database_path}/{TOPIC}", consumer=CONSUMER) as reader:
            for offset, payload in enumerate(payloads):
                message = reader.receive_message(timeout=TIMEOUT)
                self.assertEqual((message.partition_id, message.offset, message.data), (0, offset, payload))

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

        description = describe_path(self.source_channel, f"{SOURCE}/{TOPIC}")
        self.assertIsNotNone(description, TOPIC)
        self.assertEqual(path_id(description), self.source_path_ids[TOPIC])
        config = description.PersQueueGroup.PQTabletConfig
        mirror = config.PartitionConfig.MirrorFrom
        return (
            mirror.Topic == f"{DESTINATION}/{TOPIC}"
            and mirror.Database == DESTINATION
            and bool(mirror.Consumer)
            and config.ReplicationSourceConsumer == mirror.Consumer
        )

    def assert_database_frozen(self):
        with self.assertRaisesRegex(ydb.Error, FROZEN_WRITES):
            query(self.source, f"UPSERT INTO `{TTL_TABLE}` (id, expires_at) VALUES (9u, 0u);")
        with self.assertRaisesRegex(ydb.Error, FROZEN_SCHEMA):
            query(self.source, f"ALTER TABLE `{TTL_TABLE}` ADD COLUMN blocked Uint64;")

    def source_database_generation(self):
        cms = ydb_cms_v1_pb2_grpc.CmsServiceStub(self.source_channel)
        operation = cms.GetDatabaseStatus(
            ydb_cms_pb2.GetDatabaseStatusRequest(path=SOURCE), metadata=AUTH, timeout=RPC_TIMEOUT
        ).operation
        self.assertTrue(operation.ready, operation)
        ydb.issues._process_response(operation)
        result = ydb_cms_pb2.GetDatabaseStatusResult()
        self.assertTrue(operation.result.Unpack(result), operation)
        self.assertGreater(result.generation, 0)
        return result.generation

    def test_rotate_attaches_reverse_replication_before_thaw(self):
        query(self.source, f"ALTER TABLE `{TABLES[0]}` SET (KEY_BLOOM_FILTER = ENABLED);")
        write_rows(self.source, 1)
        write_topic(self.source_driver, SOURCE, b"before-rotate")
        create_replication(self.destination, FORWARD, self.source_endpoint, SOURCE, DESTINATION, "SCAN")
        self.wait_for_rows(self.destination, [1])
        self.assertTrue(
            wait_for(
                lambda: describe_path(self.destination_channel, f"{DESTINATION}/{TOPIC}") is not None,
                timeout_seconds=TIMEOUT,
            ),
            "Forward topic was not created",
        )
        self.assert_topic_messages(self.destination_driver, DESTINATION, [b"before-rotate"])

        expires_at = int(time.time()) + 15
        for pool in (self.source, self.destination):
            query(pool, f"UPSERT INTO `{TTL_TABLE}` (id, expires_at) VALUES (1u, {expires_at}u);")
            self.assertEqual(row_ids(pool, TTL_TABLE), [1])
        set_data_read_only(self.source_channel, True)
        frozen_generation = self.source_database_generation()
        self.assert_database_frozen()
        with self.assertRaisesRegex(ydb.Error, FROZEN_WRITES):
            write_rows(self.source, 9)

        query(self.destination, f'ALTER ASYNC REPLICATION `{FORWARD}` SET (STATE = "DONE");')
        self.assertTrue(
            wait_for(
                lambda: replication_state(self.destination_channel, DESTINATION, FORWARD) == "done",
                timeout_seconds=TIMEOUT,
            ),
            "Forward replication did not reach DONE",
        )
        self.assert_database_frozen()

        create_replication(self.source, REVERSE, self.destination_endpoint, DESTINATION, SOURCE, "SWITCHOVER")
        reverse = describe_path(self.source_channel, REVERSE)
        self.assertIsNotNone(reverse)
        reverse_id = path_id(reverse)
        self.assertTrue(
            wait_for(lambda: self.reverse_targets_attached(reverse_id), timeout_seconds=TIMEOUT),
            "Reverse replication did not attach existing tables and topic while the database was frozen",
        )
        self.assert_database_frozen()
        with self.assertRaisesRegex(ydb.Error, FROZEN_SCHEMA):
            query(self.source, f"ALTER TABLE `{TABLES[0]}` ADD COLUMN blocked Uint64;")
        self.assertTrue(
            wait_for(lambda: not row_ids(self.destination, TTL_TABLE), timeout_seconds=TIMEOUT),
            "TTL did not erase the control row on the writable database",
        )
        self.assertEqual(row_ids(self.source, TTL_TABLE), [1])
        self.assert_database_frozen()
        self.assertEqual(self.source_database_generation(), frozen_generation)

        set_data_read_only(self.source_channel, False)
        query(self.source, f"ALTER TABLE `{TTL_TABLE}` ADD COLUMN after_thaw Uint64;")
        for table in TABLES:
            with self.assertRaisesRegex(ydb.Error, REPLICATED_TABLE):
                query(self.source, f"UPSERT INTO `{table}` (id) VALUES (9u);")
        self.assertTrue(
            wait_for(lambda: not row_ids(self.source, TTL_TABLE), timeout_seconds=TIMEOUT),
            "TTL did not resume after thaw",
        )

        write_rows(self.destination, 2)
        write_topic(self.destination_driver, DESTINATION, b"after-rotate")
        self.wait_for_rows(self.source, [1, 2])
        self.assert_topic_messages(self.source_driver, SOURCE, [b"before-rotate", b"after-rotate"])
