import json
import time
import unittest
from contextlib import ExitStack

import grpc
import ydb

from ydb.public.api.grpc import ydb_table_v1_pb2_grpc
from ydb.public.api.protos import ydb_table_pb2
from ydb.tests.functional.replication.migration_and_switchover.fixtures import (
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
from ydb.tests.library.common.wait_for import wait_for

REPLICATION = f"{DESTINATION}/replication"
REPLICATOR = "replicator@builtin"
TABLE = f"{SOURCE}/items"
TOPIC = f"{SOURCE}/events"
APP_CONSUMER = "app"
MANUAL_FEED = "manual_feed"
FROZEN_SCHEMA = "Database is frozen for schema changes"
TTL_TABLE = "ttl_items"


class TestDropReplicationWhileFrozen(unittest.TestCase):
    def setUp(self):
        stack = ExitStack()
        self.addCleanup(stack.close)
        source_endpoint, self.source_driver = stack.enter_context(database(SOURCE, ttl_run_interval=TTL_RUN_INTERVAL))
        destination_endpoint, self.destination_driver = stack.enter_context(
            database(DESTINATION, ttl_run_interval=TTL_RUN_INTERVAL)
        )
        self.source = stack.enter_context(ydb.QuerySessionPool(self.source_driver))
        self.destination = stack.enter_context(ydb.QuerySessionPool(self.destination_driver))
        self.source_channel = stack.enter_context(grpc.insecure_channel(source_endpoint))
        self.destination_channel = stack.enter_context(grpc.insecure_channel(destination_endpoint))

        query(self.source, "CREATE TABLE items (id Uint64 NOT NULL, PRIMARY KEY (id));")
        query(
            self.source,
            f"ALTER TABLE items ADD CHANGEFEED `{MANUAL_FEED}` WITH (MODE = 'UPDATES', FORMAT = 'JSON');",
        )
        query(self.source, f"CREATE TOPIC events (CONSUMER `{APP_CONSUMER}`);")
        query(self.source, "UPSERT INTO items (id) VALUES (1u);")
        self.assertEqual(self.source_changefeeds(), {MANUAL_FEED})
        self.assertEqual(self.source_consumers(), {APP_CONSUMER})

        query(
            self.source,
            f"GRANT 'ydb.database.connect', 'ydb.generic.list' ON `{SOURCE}` TO `{REPLICATOR}`;",
        )
        for path in (TABLE, TOPIC):
            query(
                self.source,
                f"GRANT 'ydb.granular.alter_schema', 'ydb.granular.select_row' ON `{path}` TO `{REPLICATOR}`;",
            )

        connection = json.dumps(f"grpc://{source_endpoint}/?database={SOURCE}")
        query(
            self.destination,
            f"CREATE ASYNC REPLICATION `{REPLICATION}` FOR "
            f"`{TABLE}` AS `{DESTINATION}/items`, `{TOPIC}` AS `{DESTINATION}/events` "
            f'WITH (CONNECTION_STRING = {connection}, TOKEN = "{REPLICATOR}", '
            'CONSISTENCY_LEVEL = "ROW", INITIAL_SCAN = TRUE);',
        )
        self.assertTrue(wait_for(self.replication_ready, timeout_seconds=TIMEOUT), "Replication did not initialize")
        (self.replication_feed,) = self.source_changefeeds() - {MANUAL_FEED}
        (self.replication_consumer,) = self.source_consumers() - {APP_CONSUMER}
        self.cdc_topic = f"{TABLE}/{self.replication_feed}"
        self.source_driver.topic_client.describe_topic(self.cdc_topic)

    def source_changefeeds(self):
        table = ydb_table_v1_pb2_grpc.TableServiceStub(self.source_channel)
        operation = table.DescribeTable(
            ydb_table_pb2.DescribeTableRequest(path=TABLE),
            metadata=AUTH + (("x-ydb-database", SOURCE),),
            timeout=RPC_TIMEOUT,
        ).operation
        self.assertTrue(operation.ready, operation)
        ydb.issues._process_response(operation)
        result = ydb_table_pb2.DescribeTableResult()
        self.assertTrue(operation.result.Unpack(result), operation)
        return {feed.name for feed in result.changefeeds}

    def source_consumers(self):
        return {consumer.name for consumer in self.source_driver.topic_client.describe_topic(TOPIC).consumers}

    def replication_ready(self):
        try:
            rows = query(self.destination, "SELECT id FROM items;")[0].rows
            self.destination_driver.topic_client.describe_topic(f"{DESTINATION}/events")
        except (ydb.SchemeError, ydb.NotFound):
            return False
        return [row.id for row in rows] == [1] and bool(self.source_consumers() - {APP_CONSUMER})

    def row_ids(self, pool, table):
        return [row.id for row in query(pool, f"SELECT id FROM `{table}` ORDER BY id;")[0].rows]

    def assert_source_read_only(self):
        with self.assertRaisesRegex(ydb.Error, FROZEN_WRITES):
            query(self.source, "UPSERT INTO items (id) VALUES (2u);")
        with self.assertRaisesRegex(ydb.Error, FROZEN_SCHEMA):
            query(self.source, "ALTER TABLE items ADD COLUMN extra Uint64;")
        self.assertEqual(self.row_ids(self.source, "items"), [1])

    def drop_replication(self, *, force=False):
        suffix = " FORCE" if force else ""
        query(self.destination, f"DROP ASYNC REPLICATION `{REPLICATION}`{suffix};", timeout=TIMEOUT)
        listing = self.destination_driver.scheme_client.list_directory(
            DESTINATION, settings=ydb.BaseRequestSettings().with_timeout(RPC_TIMEOUT)
        )
        self.assertNotIn("replication", {child.name for child in listing.children})

    def test_drop_cleans_source_while_frozen(self):
        create_ttl_table(self.source_channel, SOURCE, TTL_TABLE)
        create_ttl_table(self.destination_channel, DESTINATION, TTL_TABLE)
        expires_at = int(time.time()) + 15
        for pool in (self.source, self.destination):
            query(pool, f"UPSERT INTO `{TTL_TABLE}` (id, expires_at) VALUES (1u, {expires_at}u);")
            self.assertEqual(self.row_ids(pool, TTL_TABLE), [1])

        set_data_read_only(self.source_channel, True)
        with self.assertRaisesRegex(ydb.Error, FROZEN_SCHEMA):
            query(self.source, f"ALTER TABLE items DROP CHANGEFEED `{self.replication_feed}`;")
        with self.assertRaisesRegex(ydb.Error, FROZEN_SCHEMA):
            query(self.source, f"ALTER TOPIC events DROP CONSUMER `{self.replication_consumer}`;")
        with self.assertRaisesRegex(ydb.Error, FROZEN_SCHEMA):
            query(
                self.source,
                f"ALTER TOPIC events DROP CONSUMER `{self.replication_consumer}`, "
                f"DROP CONSUMER `{APP_CONSUMER}`, ADD CONSUMER blocked;",
            )
        self.assertEqual(self.source_changefeeds(), {MANUAL_FEED, self.replication_feed})
        self.assertEqual(self.source_consumers(), {APP_CONSUMER, self.replication_consumer})

        self.drop_replication()
        self.assertEqual(self.source_changefeeds(), {MANUAL_FEED})
        with self.assertRaises((ydb.SchemeError, ydb.NotFound)):
            self.source_driver.topic_client.describe_topic(self.cdc_topic)
        self.assertEqual(self.source_consumers(), {APP_CONSUMER})
        self.assert_source_read_only()

        # The writable database has the same TTL settings and expiration time.
        self.assertTrue(
            wait_for(lambda: not self.row_ids(self.destination, TTL_TABLE), timeout_seconds=TIMEOUT),
            "TTL did not erase the control row on the writable database",
        )
        self.assertEqual(self.row_ids(self.source, TTL_TABLE), [1])

        set_data_read_only(self.source_channel, False)
        query(self.source, "UPSERT INTO items (id) VALUES (2u);")
        query(self.source, "ALTER TABLE items ADD COLUMN extra Uint64;")
        self.assertEqual(self.row_ids(self.source, "items"), [1, 2])
        self.assertTrue(
            wait_for(lambda: not self.row_ids(self.source, TTL_TABLE), timeout_seconds=TIMEOUT),
            "TTL did not erase the source row after thaw",
        )

    def test_force_drop_preserves_source_artifacts_while_frozen(self):
        set_data_read_only(self.source_channel, True)
        self.drop_replication(force=True)

        self.assertEqual(self.source_changefeeds(), {MANUAL_FEED, self.replication_feed})
        self.source_driver.topic_client.describe_topic(self.cdc_topic)
        self.assertEqual(self.source_consumers(), {APP_CONSUMER, self.replication_consumer})
        self.assert_source_read_only()
