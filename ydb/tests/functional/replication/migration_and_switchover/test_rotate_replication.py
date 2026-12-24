import json
import time
import unittest
from contextlib import ExitStack

import grpc
import ydb

from ydb.core.protos import flat_scheme_op_pb2, grpc_pb2_grpc, msgbus_pb2
from ydb.tests.functional.replication.migration_and_switchover.fixtures import (
    ADMIN,
    DESTINATION,
    RPC_TIMEOUT,
    SOURCE,
    TIMEOUT,
    TTL_RUN_INTERVAL,
    WRITES_DISABLED,
    create_ttl_table,
    database,
    describe_replication,
    query,
    replication_consumers,
    set_client_modifications,
    wait_for_replication_commits,
    wait_for_write_policy,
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
    return describe_replication(channel, database_path, path).WhichOneof("state")


def write_rows(pool, key):
    sql = "\n".join(f"UPSERT INTO `{table}` (id) VALUES ({key}u);" for table in TABLES)
    with pool.checkout(timeout=RPC_TIMEOUT) as session, session.transaction() as tx:
        list(tx.execute(sql, commit_tx=True, settings=ydb.BaseRequestSettings().with_timeout(RPC_TIMEOUT)))


def row_ids(pool, table):
    return [row.id for row in query(pool, f"SELECT id FROM `{table}` ORDER BY id;")[0].rows]


def write_topic(driver, database_path, data):
    with driver.topic_client.writer(f"{database_path}/{TOPIC}", partition_id=0) as writer:
        writer.write_with_ack(data, timeout=RPC_TIMEOUT)


class TestRotateReplication(unittest.TestCase):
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
        query(self.source, f"CREATE TOPIC `{TOPIC}` (CONSUMER `{CONSUMER}` WITH (REPLICATE_OFFSETS = TRUE));")
        create_ttl_table(self.source_channel, SOURCE, TTL_TABLE)
        create_ttl_table(self.destination_channel, DESTINATION, TTL_TABLE)
        self.source_path_ids = {
            name: path_id(describe_path(self.source_channel, f"{SOURCE}/{name}")) for name in (*TABLES, TOPIC)
        }

    def assert_topic_messages(self, driver, database_path, payloads, *, first_offset=0):
        with driver.topic_client.reader(f"{database_path}/{TOPIC}", consumer=CONSUMER) as reader:
            for offset, payload in enumerate(payloads, start=first_offset):
                message = reader.receive_message(timeout=TIMEOUT)
                self.assertEqual((message.partition_id, message.offset, message.data), (0, offset, payload))

    def application_offsets(self, driver, path):
        consumer = driver.topic_client.describe_consumer(path, CONSUMER, include_stats=True)
        return {
            part.partition_id: part.partition_consumer_stats.committed_offset
            for part in consumer.partitions
            if part.partition_consumer_stats is not None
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

    def test_rotate_with_client_modifications_disabled(self):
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
        with self.source_driver.topic_client.reader(f"{SOURCE}/{TOPIC}", consumer=CONSUMER) as reader:
            message = reader.receive_message(timeout=RPC_TIMEOUT)
            self.assertEqual((message.partition_id, message.offset, message.data), (0, 0, b"before-rotate"))
            reader.commit_with_ack(message, timeout=RPC_TIMEOUT)

        expires_at = int(time.time()) + 30
        for pool in (self.source, self.destination):
            query(pool, f"UPSERT INTO `{TTL_TABLE}` (id, expires_at) VALUES (1u, {expires_at}u);")
            self.assertEqual(row_ids(pool, TTL_TABLE), [1])
        probe = f"DELETE FROM `{TTL_TABLE}` WHERE id = 0u;"
        set_client_modifications(self.destination_channel, DESTINATION, enabled=False)
        wait_for_write_policy(self.destination, probe, enabled=False)
        forward = describe_replication(self.destination_channel, DESTINATION, FORWARD)
        self.assertEqual(forward.WhichOneof("state"), "running")
        set_client_modifications(self.source_channel, SOURCE, enabled=False)
        wait_for_write_policy(self.source, probe, enabled=False)
        wait_for_replication_commits(
            self.source_driver, replication_consumers(forward.items, {f"{SOURCE}/{TOPIC}"})
        )

        offsets = self.application_offsets(self.source_driver, f"{SOURCE}/{TOPIC}")
        self.assertEqual(offsets, {0: 1})
        self.assertTrue(
            wait_for(
                lambda: self.application_offsets(self.destination_driver, f"{DESTINATION}/{TOPIC}") == offsets,
                timeout_seconds=TIMEOUT,
            ),
            "Application consumer offsets did not reach the replica",
        )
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
            "Reverse replication did not attach existing tables and topic while client modifications were disabled",
        )
        with self.assertRaisesRegex(ydb.PreconditionFailed, WRITES_DISABLED):
            query(self.source, probe)
        self.assertEqual(row_ids(self.source, TTL_TABLE), [1])

        set_client_modifications(self.destination_channel, DESTINATION, enabled=True)
        wait_for_write_policy(self.destination, probe, enabled=True)
        set_client_modifications(self.source_channel, SOURCE, enabled=True)
        wait_for_write_policy(self.source, probe, enabled=True)
        for table in TABLES:
            with self.assertRaisesRegex(ydb.Error, REPLICATED_TABLE):
                query(self.source, f"UPSERT INTO `{table}` (id) VALUES (9u);")

        query(self.destination, f"DROP ASYNC REPLICATION `{FORWARD}` FORCE;", timeout=TIMEOUT)
        self.assertIsNone(describe_path(self.destination_channel, FORWARD))
        (forward_topic,) = (item for item in forward.items if item.source_path == f"{SOURCE}/{TOPIC}")
        query(self.source, f"ALTER TOPIC `{TOPIC}` DROP CONSUMER `{forward_topic.source_changefeed_name}`;")
        self.assertTrue(
            wait_for(lambda: not row_ids(self.source, TTL_TABLE), timeout_seconds=TIMEOUT),
            "TTL did not resume after restoring the old source policy",
        )

        write_rows(self.destination, 2)
        write_topic(self.destination_driver, DESTINATION, b"after-rotate")
        self.wait_for_rows(self.source, [1, 2])
        self.assert_topic_messages(self.source_driver, SOURCE, [b"after-rotate"], first_offset=1)
