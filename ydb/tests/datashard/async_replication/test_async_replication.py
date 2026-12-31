import json
import os
from urllib.parse import urlparse
from urllib.request import urlopen

import boto3
import pytest
import yatest.common
import ydb

from ydb.tests.sql.lib.test_query import Query
from ydb.tests.library.common.wait_for import wait_for
from ydb.tests.datashard.lib.multicluster_test_base import MulticlusterTestBase
from ydb.tests.datashard.lib.dml_operations import DMLOperations
from ydb.tests.datashard.lib.test_pg_base import TestPgBase
from ydb.tests.datashard.lib.types_of_variables import pk_types, non_pk_types, index_first, index_second, \
    index_first_sync, index_second_sync, index_three_sync, index_four_sync, index_zero_sync, \
    pk_pg_types_mixed, non_pk_pg_types_mixed


def issue_contains(issues, text: str) -> bool:
    for issue in issues or ():
        if text in issue.message:
            return True
        if issue_contains(issue.issues, text):
            return True
    return False


class TestAsyncReplicationBase(MulticlusterTestBase):
    def do_test_async_replication(self, table_name: str, pk_types: dict[str, str], all_types: dict[str, str], index: dict[str, str], ttl: str, unique: str, sync: str):
        dml_cluster_1 = DMLOperations(Query.create(
            self.get_database(), self.get_endpoint(self.clusters[0])))
        dml_cluster_2 = DMLOperations(Query.create(
            self.get_database(), self.get_endpoint(self.clusters[1])))

        dml_cluster_1.create_table(table_name, pk_types, all_types,
                                   index, ttl, unique, sync)
        dml_cluster_1.insert(table_name, all_types, pk_types, index, ttl, batch_size=10)
        dml_cluster_2.query(f"""
                        CREATE ASYNC REPLICATION `replication_{table_name}`
                        FOR `{self.get_database()}/{table_name}` AS `{self.get_database()}/{table_name}`
                        WITH (
                        CONNECTION_STRING = 'grpc://{self.get_endpoint(self.clusters[0])}/?database={self.get_database()}'
                            )
                         """)
        assert wait_for(lambda: dml_cluster_2.table_exists(table_name), timeout_seconds=100), "Table not created"
        expected_rows = len(pk_types) + len(all_types) + len(index) + bool(ttl)
        assert wait_for(self.create_predicate(expected_rows, table_name, dml_cluster_2.query), timeout_seconds=100), "Not all rows replicated after insert"
        dml_cluster_2.select_after_insert(
            table_name, all_types, pk_types, index, ttl)
        dml_cluster_1.query(f"delete from {table_name}")
        assert wait_for(self.create_predicate(0, table_name, dml_cluster_2.query),
                        timeout_seconds=100) is True, "Expected zero rows after delete"
        dml_cluster_1.insert(table_name, all_types, pk_types, index, ttl, batch_size=10)
        assert wait_for(self.create_predicate(expected_rows, table_name,
                        dml_cluster_2.query), timeout_seconds=100), "Not all rows replicated after reinsert"
        dml_cluster_2.select_after_insert(
            table_name, all_types, pk_types, index, ttl)

    @staticmethod
    def replication_done(destination, table_name: str) -> bool:
        try:
            destination.query(
                f'ALTER ASYNC REPLICATION `replication_{table_name}` SET (STATE = "DONE")')
            return True
        except Exception:
            # The replication may still be lagging: retry until it catches up.
            return False

    @staticmethod
    def query_ok(cluster, sql: str) -> bool:
        try:
            cluster.query(sql)
            return True
        except Exception:
            return False

    def write_after_done(self, destination, table_name: str, sql: str) -> None:
        # DONE only switches the replication state: the destination table becomes writable a bit
        # later, when the replication controller clears its read-only replication config.
        def try_write():
            try:
                destination.query(sql)
            except ydb.issues.Error as ex:
                # The top-level issue is a generic "Bad request. Table: ...", the actual
                # reason is in a nested issue.
                if issue_contains(ex.issues, "Can't execute write tx at replicated table"):
                    return False
                raise
            return True
        assert wait_for(lambda: try_write(), timeout_seconds=100), \
            f"The destination table {table_name} did not become writable"

    def run_ydb_cli(self, cluster, args: list[str]) -> None:
        command = [self.ydb_cli_path, "--endpoint", f"grpc://{self.get_endpoint(cluster)}",
                   "--database", self.get_database()] + args
        result = yatest.common.execute(command, check_exit_code=False)
        assert result.exit_code == 0, \
            f"ydb {' '.join(args)} failed: {(result.std_err or b'').decode('utf-8', 'ignore')}"

    def create_predicate(self, expected_rows, table_name, dml_cluster):
        def predicate():
            rows = dml_cluster(
                f"select count(*) as count from {table_name}")
            return len(rows) == 1 and rows[0].count == expected_rows
        return predicate

    def run_cli(self, cluster, *args):
        return yatest.common.execute([
            self.ydb_cli_path,
            "--endpoint", f"grpc://{self.get_endpoint(cluster)}",
            "--database", self.get_database(),
            *args,
        ]).stdout

    def describe(self, cluster, path):
        return json.loads(self.run_cli(
            cluster, "scheme", "describe", path, "--stats", "--format", "proto-json-base64"))

    def run_backup_operation(self, cluster, operation, storage_args, source, destination, extra_args):
        result = json.loads(self.run_cli(
            cluster, operation, *storage_args,
            "--item", f"Source={source},Destination={destination}",
            "--format", "proto-json-base64", *extra_args))
        operation_id = result["id"]

        def completed():
            nonlocal result
            result = json.loads(self.run_cli(
                cluster, "operation", "get", operation_id, "--format", "proto-json-base64"))
            if not result.get("ready", False):
                return False
            assert result.get("status") == "SUCCESS", result
            return True

        assert wait_for(completed, timeout_seconds=100), f"{operation} did not finish: {result}"
        self.run_cli(cluster, "operation", "forget", operation_id)

    # The destination of a replication created with INITIAL_SCAN = FALSE is seeded with a dump of
    # the source (a backup-restore initial synchronization) and then attached. The restored table
    # brings its data, and the replication continues on top of it.
    def seed_destination_from_dump(self, table_name: str, table_path: str, source, destination,
                                   export_args=(), import_args=(), fs_path=None):
        # FIXME for the future: remove duplicate code (test_consistency.py)
        def changefeed_ready():
            description = self.describe(self.clusters[1], f"replication_{table_name}")
            assert "error" not in description, description
            if "paused" not in description:
                return False
            # Index tables are replicated as separate items next to the base table one.
            items = [item for item in description.get("items", []) if item.get("source_path") == table_path]
            if len(items) != 1:
                return False
            name = items[0].get("source_changefeed_name")
            table = self.describe(self.clusters[0], table_path)
            if not any(feed["name"] == name and feed["state"] == "STATE_ENABLED" for feed in table.get("changefeeds", [])):
                return False
            topic = self.describe(self.clusters[0], f"{table_path}/{name}")
            return any(consumer["name"] == "replicationConsumer" for consumer in topic.get("consumers", []))
        assert wait_for(changefeed_ready, timeout_seconds=100), "Source changefeed is not ready for backup"
        assert wait_for(lambda: DMLOperations(destination).table_exists(table_name), timeout_seconds=100), \
            "Destination placeholder was not created"

        self.backup_restore_table(table_name, table_path, export_args, import_args, fs_path)
        destination.query(f"ALTER ASYNC REPLICATION `replication_{table_name}` SET (STATE = 'STANDBY')")

    def backup_restore_table(self, table_name, table_path, export_args=(), import_args=(), fs_path=None):
        if fs_path is not None:
            # Both local clusters have access to the same directory.
            storage_args = ["nfs", "--fs-path", str(fs_path)]
        else:
            bucket = f"replication-{self.hash_short}"
            endpoint = urlparse(os.environ["S3_ENDPOINT"])
            boto3.client(
                "s3", endpoint_url=os.environ["S3_ENDPOINT"],
                aws_access_key_id="test", aws_secret_access_key="test", region_name="us-east-1",
            ).create_bucket(Bucket=bucket)
            storage_args = [
                "s3", "--s3-endpoint", endpoint.netloc, "--scheme", endpoint.scheme,
                "--bucket", bucket, "--access-key", "test", "--secret-key", "test",
                "--use-virtual-addressing", "false",
            ]
        self.run_backup_operation(self.clusters[0], "export", storage_args, table_path, table_name, export_args)
        self.run_backup_operation(self.clusters[1], "import", storage_args, table_name, table_path, import_args)


class TestAsyncReplication(TestAsyncReplicationBase):
    @pytest.mark.parametrize(
        "table_name, pk_types, all_types, index, ttl, unique, sync",
        [
            # ("table_index_4_UNIQUE_SYNC", pk_types, {},
            # index_four_sync, "", "UNIQUE", "SYNC"),
            # ("table_index_3_UNIQUE_SYNC", pk_types, {},
            # index_three_sync_not_Bool, "", "UNIQUE", "SYNC"),
            # ("table_index_2_UNIQUE_SYNC", pk_types, {},
            # index_second_sync, "", "UNIQUE", "SYNC"),
            # ("table_index_1_UNIQUE_SYNC", pk_types, {},
            # index_first_sync, "", "UNIQUE", "SYNC"),
            # ("table_index_0_UNIQUE_SYNC", pk_types, {},
            # index_zero_sync, "", "UNIQUE", "SYNC"),
            ("table_index_4__SYNC", pk_types, {},
             index_four_sync, "", "", "SYNC"),
            ("table_index_3__SYNC", pk_types, {},
             index_three_sync, "", "", "SYNC"),
            ("table_index_2__SYNC", pk_types, {},
             index_second_sync, "", "", "SYNC"),
            ("table_index_1__SYNC", pk_types, {},
             index_first_sync, "", "", "SYNC"),
            ("table_index_0__SYNC", pk_types, {},
             index_zero_sync, "", "", "SYNC"),
            ("table_index_1__ASYNC", pk_types, {}, index_second, "", "", "ASYNC"),
            ("table_index_0__ASYNC", pk_types, {}, index_first, "", "", "ASYNC"),
            ("table_all_types", pk_types, {
             **pk_types, **non_pk_types}, {}, "", "", ""),
            ("table_ttl_DyNumber", pk_types, {}, {}, "DyNumber", "", ""),
            ("table_ttl_Uint32", pk_types, {}, {}, "Uint32", "", ""),
            ("table_ttl_Uint64", pk_types, {}, {}, "Uint64", "", ""),
            ("table_ttl_Datetime", pk_types, {}, {}, "Datetime", "", ""),
            ("table_ttl_Timestamp", pk_types, {}, {}, "Timestamp", "", ""),
            ("table_ttl_Date", pk_types, {}, {}, "Date", "", ""),
        ]
    )
    def test_async_replication(self, table_name: str, pk_types: dict[str, str], all_types: dict[str, str], index: dict[str, str], ttl: str, unique: str, sync: str):
        self.do_test_async_replication(table_name, pk_types, all_types, index, ttl, unique, sync)


class TestColumnExpressionsBase(TestAsyncReplicationBase):
    columns = {
        "d": "d Uint64 DEFAULT RandomNumber(1) * 0ul + 42ul",
        "v": "v Uint64 GENERATED ALWAYS AS (value + 20ul) VIRTUAL",
        "s": "s Uint64 GENERATED ALWAYS AS (value + 10ul) STORED",
    }

    @classmethod
    def get_extra_feature_flags(cls):
        return super().get_extra_feature_flags() + [
            "enable_default_from_expression",
            "enable_generated_stored",
            "enable_generated_virtual",
        ]

    def create_table_with_expressions(self, cluster, table, expressions):
        definitions = ["key Uint64", "value Uint64"] + [self.columns[name] for name in expressions]
        cluster.query(f"CREATE TABLE `{table}` ({', '.join(definitions)}, PRIMARY KEY (key))")
        if "d" in expressions:
            cluster.query(f"INSERT INTO `{table}` (key, value, d) VALUES (1, 7, 77)")
        else:
            cluster.query(f"INSERT INTO `{table}` (key, value) VALUES (1, 7)")
        cluster.query(f"INSERT INTO `{table}` (key, value) VALUES (2, 8)")

    @staticmethod
    def select_rows(cluster, table, expressions):
        columns = ["key", "value", *expressions]
        rows = cluster.query(f"SELECT {', '.join(columns)} FROM `{table}` ORDER BY key")
        return [tuple(row[name] for name in columns) for row in rows]

    def check_new_row(self, cluster, table, expressions):
        generated_and_default = {"d": 42, "s": 19, "v": 29}
        expected = (3, 9, *(generated_and_default[name] for name in expressions))
        assert self.select_rows(cluster, table, expressions)[-1] == expected
        if "s" in expressions or "v" in expressions:
            generated = "s" if "s" in expressions else "v"
            with pytest.raises(ydb.issues.Error, match="(?i)generated column"):
                cluster.query(f"ALTER TABLE `{table}` ALTER COLUMN {generated} SET DEFAULT 5ul")
            with pytest.raises(ydb.issues.Error, match="(?i)used by generated column"):
                cluster.query(f"ALTER TABLE `{table}` DROP COLUMN value")


class TestAsyncReplicationSchemaChanges(TestAsyncReplicationBase):
    @classmethod
    def get_extra_feature_flags(cls):
        return super().get_extra_feature_flags() + ["enable_async_replication_schema_changes"]

    def test_add_and_drop_column(self):
        table_name = f"schema_changes_{self.hash_short}"
        table_path = f"{self.get_database()}/{table_name}"
        source = Query.create(self.get_database(), self.get_endpoint(self.clusters[0]))
        destination = Query.create(self.get_database(), self.get_endpoint(self.clusters[1]))
        destination_dml = DMLOperations(destination)

        source.query(f"CREATE TABLE `{table_name}` (key Uint32, value Utf8, PRIMARY KEY (key))")
        source.query(f'UPSERT INTO `{table_name}` (key, value) VALUES (1, "before")')
        destination.query(f"""
            CREATE ASYNC REPLICATION `replication_{table_name}`
            FOR `{table_path}` AS `{table_path}`
            WITH (CONNECTION_STRING =
                'grpc://{self.get_endpoint(self.clusters[0])}/?database={self.get_database()}')
        """)

        def destination_columns():
            description = destination.driver.table_client.session().create().describe_table(table_path)
            return {column.name for column in description.columns}

        assert wait_for(lambda: destination_dml.table_exists(table_name), timeout_seconds=100)
        assert wait_for(lambda: any(row.key == 1 and row.value == "before"
                                    for row in destination.query(f"SELECT key, value FROM `{table_name}`")),
                        timeout_seconds=100)

        source.query(f"ALTER TABLE `{table_name}` ADD COLUMN extra Uint64")
        source.query(f'UPSERT INTO `{table_name}` (key, value, extra) VALUES (2, "after", 42)')
        assert wait_for(lambda: "extra" in destination_columns(), timeout_seconds=100)
        assert wait_for(lambda: any(row.key == 2 and row.extra == 42
                                    for row in destination.query(f"SELECT key, extra FROM `{table_name}`")),
                        timeout_seconds=100)

        source.query(f"ALTER TABLE `{table_name}` DROP COLUMN value")
        assert wait_for(lambda: "value" not in destination_columns(), timeout_seconds=100)
        rows = destination.query(f"SELECT key, extra FROM `{table_name}` ORDER BY key")
        assert len(rows) == 2
        assert rows[1].key == 2 and rows[1].extra == 42


class TestAsyncReplicationSerial(TestAsyncReplicationBase):
    @classmethod
    def get_extra_grpc_services(cls):
        return ["replication"]

    def test_serial_column(self):
        table_name = f"serial_{self.hash_short}"
        table_path = f"{self.get_database()}/{table_name}"

        source = Query.create(self.get_database(), self.get_endpoint(self.clusters[0]))
        destination = Query.create(self.get_database(), self.get_endpoint(self.clusters[1]))

        # `Serial` is a column with a default from a table-local sequence.
        source.query(f"CREATE TABLE `{table_name}` (id Serial, value Utf8, PRIMARY KEY (id))")

        destination.query(f"""
            CREATE ASYNC REPLICATION `replication_{table_name}`
            FOR `{table_path}` AS `{table_path}`
            WITH (CONNECTION_STRING =
                'grpc://{self.get_endpoint(self.clusters[0])}/?database={self.get_database()}')
        """)

        destination_dml = DMLOperations(destination)
        assert wait_for(lambda: destination_dml.table_exists(table_name), timeout_seconds=100), "Table not created"

        # Rows are inserted after the destination is created, so its sequence starts below them and
        # only the replication itself can advance it past the applied values.
        source.query(f'INSERT INTO `{table_name}` (value) VALUES ("a"), ("b"), ("c")')

        source_ids = sorted(row.id for row in source.query(f"SELECT id FROM `{table_name}`"))
        assert len(source_ids) == 3, f"Unexpected number of source rows: {source_ids}"
        assert len(set(source_ids)) == 3, f"Ids are expected to be unique: {source_ids}"

        def replicated_ids():
            return sorted(row.id for row in destination.query(f"SELECT id FROM `{table_name}`"))

        assert wait_for(lambda: replicated_ids() == source_ids, timeout_seconds=100), \
            f"Replicated ids {replicated_ids()} differ from the source {source_ids}"

        # The destination owns its own sequence, and replication keeps it ahead of the applied data:
        # after the switchover generated ids continue above the replicated ones instead of colliding.
        assert wait_for(lambda: self.replication_done(destination, table_name), timeout_seconds=100), \
            "Cannot complete the replication"

        self.write_after_done(destination, table_name, f'INSERT INTO `{table_name}` (value) VALUES ("new")')
        new_ids = [row.id for row in destination.query(
            f'SELECT id FROM `{table_name}` WHERE value = "new"')]
        assert len(new_ids) == 1, f"Unexpected number of inserted rows: {new_ids}"
        assert new_ids[0] > max(source_ids), \
            f"The destination sequence was not advanced: {new_ids[0]} <= {max(source_ids)}"

    # The destination may also be seeded with a dump of the source (a backup-restore initial
    # synchronization) instead of an initial scan: the restored table brings its data and its
    # sequence position, and the replication continues on top of it.
    def test_serial_column_seeded_from_dump(self):
        table_name = f"serial_dump_{self.hash_short}"
        table_path = f"{self.get_database()}/{table_name}"

        source = Query.create(self.get_database(), self.get_endpoint(self.clusters[0]))
        destination = Query.create(self.get_database(), self.get_endpoint(self.clusters[1]))

        source.query(f"CREATE TABLE `{table_name}` (id Serial, value Utf8, PRIMARY KEY (id))")
        source.query(f'INSERT INTO `{table_name}` (value) VALUES ("a"), ("b"), ("c")')

        destination.query(f"""
            CREATE ASYNC REPLICATION `replication_{table_name}`
            FOR `{table_path}` AS `{table_path}`
            WITH (
                CONNECTION_STRING = 'grpc://{self.get_endpoint(self.clusters[0])}/?database={self.get_database()}',
                INITIAL_SCAN = FALSE
            )
        """)

        def source_ids():
            return sorted(row.id for row in source.query(f"SELECT id FROM `{table_name}`"))

        def destination_ids():
            return sorted(row.id for row in destination.query(f"SELECT id FROM `{table_name}`"))

        assert len(source_ids()) == 3

        self.seed_destination_from_dump(table_name, table_path, source, destination)

        source.query(f'INSERT INTO `{table_name}` (value) VALUES ("d")')

        assert wait_for(lambda: destination_ids() == source_ids(), timeout_seconds=100), \
            "New rows were not replicated"

        assert wait_for(lambda: self.replication_done(destination, table_name), timeout_seconds=100), \
            "Cannot complete the replication"

        # The restored position of the destination sequence is behind the replicated values, so only
        # the advance keeps a generated id free of collisions.
        self.write_after_done(destination, table_name, f'INSERT INTO `{table_name}` (value) VALUES ("e")')
        new_ids = [row.id for row in destination.query(
            f'SELECT id FROM `{table_name}` WHERE value = "e"')]
        assert len(new_ids) == 1, f"Unexpected number of inserted rows: {new_ids}"
        assert new_ids[0] > max(source_ids()), \
            f"The destination sequence was not advanced: {new_ids[0]} <= {max(source_ids())}"


class TestAsyncReplicationFulltextRowId(TestAsyncReplicationBase):
    @classmethod
    def get_extra_feature_flags(cls):
        return super().get_extra_feature_flags() + ["enable_index_materialization", "enable_local_index_as_scheme_object"]

    @classmethod
    def get_extra_grpc_services(cls):
        return ["replication"]

    def test_fulltext_relevance_rowid(self):
        table_name = f"fulltext_{self.hash_short}"
        table_path = f"{self.get_database()}/{table_name}"

        source = Query.create(self.get_database(), self.get_endpoint(self.clusters[0]))
        destination = Query.create(self.get_database(), self.get_endpoint(self.clusters[1]))

        # A String primary key cannot serve as a fulltext doc id, so the index provisions the
        # __ydb_row_id column backed by its own sequence.
        source.query(f"""
            CREATE TABLE `{table_name}` (
                `pk` String NOT NULL,
                `text` Utf8 NOT NULL,
                PRIMARY KEY (`pk`)
            )
        """)
        source.query(f"""
            ALTER TABLE `{table_name}` ADD INDEX `ft_idx`
                GLOBAL USING fulltext_relevance ON (`text`)
                WITH (tokenizer=standard, use_filter_lowercase=true)
        """)

        match_query = f"""
            SELECT `pk` FROM `{table_name}` VIEW `ft_idx`
            WHERE FulltextMatch(`text`, "unicorn") LIMIT 10
        """
        assert wait_for(lambda: self.query_ok(source, match_query), timeout_seconds=100), \
            "The fulltext index is not ready"

        source.query(f"""
            UPSERT INTO `{table_name}` (`pk`, `text`) VALUES
                ("a"u, "the unicorn is here"u),
                ("b"u, "another unicorn"u)
        """)
        assert wait_for(lambda: len(source.query(match_query)) == 2, timeout_seconds=100), \
            "The fulltext index is not filled"

        destination.query(f"""
            CREATE ASYNC REPLICATION `replication_{table_name}`
            FOR `{table_path}` AS `{table_path}`
            WITH (CONNECTION_STRING =
                'grpc://{self.get_endpoint(self.clusters[0])}/?database={self.get_database()}')
        """)

        destination_dml = DMLOperations(destination)
        assert wait_for(lambda: destination_dml.table_exists(table_name), timeout_seconds=100), "Table not created"
        assert wait_for(lambda: sorted(row.pk for row in destination.query(
            f"SELECT `pk` FROM `{table_name}`")) == [b"a", b"b"], timeout_seconds=100), "Data was not replicated"
        assert wait_for(lambda: len(destination.query(match_query)) == 2, timeout_seconds=100), \
            "The index impl tables were not replicated"

        # The destination recreated the __ydb_row_id sequence from the source describe, and
        # replication advanced it past the applied values: a new row gets a fresh doc id instead of
        # colliding with the replicated ones (the unique index over __ydb_row_id would reject it).
        assert wait_for(lambda: self.replication_done(destination, table_name), timeout_seconds=100), \
            "Cannot complete the replication"

        self.write_after_done(destination, table_name,
                              f'UPSERT INTO `{table_name}` (`pk`, `text`) VALUES ("c"u, "a new unicorn"u)')
        assert wait_for(lambda: len(destination.query(f"SELECT `pk` FROM `{table_name}`")) == 3,
                        timeout_seconds=100), "The row was not inserted"
        assert wait_for(lambda: len(destination.query(match_query)) == 3, timeout_seconds=100), \
            "The destination did not index the new row"

    # The destination is seeded with a dump of the source: the restored fulltext index and its impl
    # tables are kept and attached instead of being dropped, and new changes keep being replicated.
    @pytest.mark.parametrize("with_bloom", [False, True])
    def test_fulltext_relevance_seeded_from_dump(self, with_bloom):
        table_name = f"fulltext_dump_{self.hash_short}"
        bloom = ", INDEX ix LOCAL USING bloom_filter ON (pk)" if with_bloom else ""
        table_path = f"{self.get_database()}/{table_name}"

        source = Query.create(self.get_database(), self.get_endpoint(self.clusters[0]))
        destination = Query.create(self.get_database(), self.get_endpoint(self.clusters[1]))

        source.query(f"""
            CREATE TABLE `{table_name}` (
                `pk` String NOT NULL,
                `text` Utf8 NOT NULL,
                PRIMARY KEY (`pk`){bloom}
            )
        """)
        source.query(f"""
            ALTER TABLE `{table_name}` ADD INDEX `ft_idx`
                GLOBAL USING fulltext_relevance ON (`text`)
                WITH (tokenizer=standard, use_filter_lowercase=true)
        """)

        match_query = f"""
            SELECT `pk` FROM `{table_name}` VIEW `ft_idx`
            WHERE FulltextMatch(`text`, "unicorn") LIMIT 10
        """
        source.query(f"""
            UPSERT INTO `{table_name}` (`pk`, `text`) VALUES
                ("a"u, "the unicorn is here"u),
                ("b"u, "another unicorn"u)
        """)
        assert wait_for(lambda: len(source.query(match_query)) == 2, timeout_seconds=100), \
            "The fulltext index is not filled"

        destination.query(f"""
            CREATE ASYNC REPLICATION `replication_{table_name}`
            FOR `{table_path}` AS `{table_path}`
            WITH (
                CONNECTION_STRING = 'grpc://{self.get_endpoint(self.clusters[0])}/?database={self.get_database()}',
                INITIAL_SCAN = FALSE
            )
        """)
        # The index impl tables are restored as is, so the destination index keeps serving the
        # restored rows and the replication continues on top of it.
        self.seed_destination_from_dump(
            table_name, table_path, source, destination,
            export_args=["--include-index-data", "true"],
            import_args=["--index-population-mode", "Import"])

        assert wait_for(lambda: sorted(row.pk for row in destination.query(
            f"SELECT `pk` FROM `{table_name}`")) == [b"a", b"b"], timeout_seconds=100), "Data was not restored"

        if with_bloom:
            table = self.describe(self.clusters[1], table_path)
            indexes = [idx for idx in table["indexes"] if "local_bloom_filter_index" in idx]
            assert [(i["name"], i["index_columns"], i["status"]) for i in indexes] == [("ix", ["pk"], "STATUS_READY")]

        # The restored index impl tables take a moment to be attached, and the destination index
        # reads may be retried while its scheme settles.
        def destination_matches(expected):
            try:
                return len(destination.query(match_query)) == expected
            except ydb.issues.Error:
                return False

        assert wait_for(lambda: destination_matches(2), timeout_seconds=100), \
            "The restored index impl tables were not attached"

        source.query(f'UPSERT INTO `{table_name}` (`pk`, `text`) VALUES ("c"u, "a new unicorn"u)')
        assert wait_for(lambda: destination_matches(3), timeout_seconds=100), \
            "The index impl tables were not replicated on top of the restored index"

        assert wait_for(lambda: self.replication_done(destination, table_name), timeout_seconds=100), \
            "Cannot complete the replication"

        self.write_after_done(destination, table_name,
                              f'UPSERT INTO `{table_name}` (`pk`, `text`) VALUES ("d"u, "one more unicorn"u)')
        assert wait_for(lambda: len(destination.query(f"SELECT `pk` FROM `{table_name}`")) == 4,
                        timeout_seconds=100), "The row was not inserted"
        assert wait_for(lambda: destination_matches(4), timeout_seconds=100), \
            "The destination did not index the new row"


class TestAsyncReplicationPrefixedVectorIndex(TestAsyncReplicationBase):
    @classmethod
    def get_extra_feature_flags(cls):
        return super().get_extra_feature_flags() + ["enable_index_materialization"]

    @classmethod
    def get_extra_grpc_services(cls):
        return ["replication"]

    def test_prefixed_vector_index(self):
        table_name = f"vector_{self.hash_short}"
        table_path = f"{self.get_database()}/{table_name}"

        source = Query.create(self.get_database(), self.get_endpoint(self.clusters[0]))
        destination = Query.create(self.get_database(), self.get_endpoint(self.clusters[1]))

        # A prefixed vector index keeps cluster ids in the indexImplPrefixTable, generated by a
        # table-local sequence.
        source.query(f"""
            CREATE TABLE `{table_name}` (
                `key` Uint64,
                `user` Uint64,
                `vec` String,
                PRIMARY KEY (`key`)
            )
        """)
        source.query(f"""
            ALTER TABLE `{table_name}` ADD INDEX `vec_idx`
                GLOBAL USING vector_kmeans_tree ON (`user`, `vec`)
                WITH (distance=cosine, vector_type=float, vector_dimension=4, levels=2, clusters=2)
        """)

        knn_query = f"""
            $Target = Knn::ToBinaryStringFloat([1.0f, 0.0f, 0.0f, 0.0f]);
            SELECT `key` FROM `{table_name}` VIEW `vec_idx`
            WHERE `user` = 1
            ORDER BY Knn::CosineDistance(`vec`, $Target) ASC LIMIT 10
        """
        assert wait_for(lambda: self.query_ok(source, knn_query), timeout_seconds=100), \
            "The vector index is not ready"

        source.query(f"""
            UPSERT INTO `{table_name}` (`key`, `user`, `vec`) VALUES
                (1, 1, Untag(Knn::ToBinaryStringFloat([1.0f, 0.0f, 0.0f, 0.0f]), "FloatVector")),
                (2, 1, Untag(Knn::ToBinaryStringFloat([0.0f, 1.0f, 0.0f, 0.0f]), "FloatVector"))
        """)
        assert wait_for(lambda: len(source.query(knn_query)) == 2, timeout_seconds=100), \
            "The vector index is not filled"

        destination.query(f"""
            CREATE ASYNC REPLICATION `replication_{table_name}`
            FOR `{table_path}` AS `{table_path}`
            WITH (CONNECTION_STRING =
                'grpc://{self.get_endpoint(self.clusters[0])}/?database={self.get_database()}')
        """)

        destination_dml = DMLOperations(destination)
        assert wait_for(lambda: destination_dml.table_exists(table_name), timeout_seconds=100), "Table not created"
        assert wait_for(lambda: sorted(row.key for row in destination.query(
            f"SELECT `key` FROM `{table_name}`")) == [1, 2], timeout_seconds=100), "Data was not replicated"
        assert wait_for(lambda: len(destination.query(knn_query)) == 2, timeout_seconds=100), \
            "The index impl tables were not replicated"

        assert wait_for(lambda: self.replication_done(destination, table_name), timeout_seconds=100), \
            "Cannot complete the replication"

        self.write_after_done(destination, table_name, f"""
            UPSERT INTO `{table_name}` (`key`, `user`, `vec`)
            VALUES (3, 1, Untag(Knn::ToBinaryStringFloat([0.5f, 0.5f, 0.0f, 0.0f]), "FloatVector"))
        """)
        assert wait_for(lambda: len(destination.query(f"SELECT `key` FROM `{table_name}`")) == 3,
                        timeout_seconds=100), "The row was not inserted"
        assert wait_for(lambda: 3 in [row.key for row in destination.query(knn_query)], timeout_seconds=100), \
            "The destination did not index the new row"

    # The destination is seeded with a dump of the source: the restored vector index is kept, and
    # the level/posting/prefix impl tables are attached and replicated on top of the restored data.
    def test_prefixed_vector_index_seeded_from_dump(self):
        table_name = f"vector_dump_{self.hash_short}"
        table_path = f"{self.get_database()}/{table_name}"

        source = Query.create(self.get_database(), self.get_endpoint(self.clusters[0]))
        destination = Query.create(self.get_database(), self.get_endpoint(self.clusters[1]))

        source.query(f"""
            CREATE TABLE `{table_name}` (
                `key` Uint64,
                `user` Uint64,
                `vec` String,
                PRIMARY KEY (`key`)
            )
        """)
        source.query(f"""
            ALTER TABLE `{table_name}` ADD INDEX `vec_idx`
                GLOBAL USING vector_kmeans_tree ON (`user`, `vec`)
                WITH (distance=cosine, vector_type=float, vector_dimension=4, levels=2, clusters=2)
        """)

        knn_query = f"""
            $Target = Knn::ToBinaryStringFloat([1.0f, 0.0f, 0.0f, 0.0f]);
            SELECT `key` FROM `{table_name}` VIEW `vec_idx`
            WHERE `user` = 1
            ORDER BY Knn::CosineDistance(`vec`, $Target) ASC LIMIT 10
        """
        source.query(f"""
            UPSERT INTO `{table_name}` (`key`, `user`, `vec`) VALUES
                (1, 1, Untag(Knn::ToBinaryStringFloat([1.0f, 0.0f, 0.0f, 0.0f]), "FloatVector")),
                (2, 1, Untag(Knn::ToBinaryStringFloat([0.0f, 1.0f, 0.0f, 0.0f]), "FloatVector"))
        """)
        assert wait_for(lambda: len(source.query(knn_query)) == 2, timeout_seconds=100), \
            "The vector index is not filled"

        destination.query(f"""
            CREATE ASYNC REPLICATION `replication_{table_name}`
            FOR `{table_path}` AS `{table_path}`
            WITH (
                CONNECTION_STRING = 'grpc://{self.get_endpoint(self.clusters[0])}/?database={self.get_database()}',
                INITIAL_SCAN = FALSE
            )
        """)
        # The vector index data is restored as is: the level table with the source centroids is
        # imported as well, so the replicated posting rows refer to the clusters it describes.
        self.seed_destination_from_dump(
            table_name, table_path, source, destination,
            export_args=["--include-index-data", "true"],
            import_args=["--index-population-mode", "Import"])

        assert wait_for(lambda: sorted(row.key for row in destination.query(
            f"SELECT `key` FROM `{table_name}`")) == [1, 2], timeout_seconds=100), "Data was not restored"

        # The destination index reads may be retried while the restored scheme settles.
        def destination_knn_keys():
            try:
                return {row.key for row in destination.query(knn_query)}
            except ydb.issues.Error:
                return set()

        assert wait_for(lambda: len(destination_knn_keys()) == 2, timeout_seconds=100), \
            "The restored index impl tables were not attached"

        source.query(f"""
            UPSERT INTO `{table_name}` (`key`, `user`, `vec`) VALUES
                (3, 1, Untag(Knn::ToBinaryStringFloat([0.5f, 0.5f, 0.0f, 0.0f]), "FloatVector"))
        """)
        assert wait_for(lambda: 3 in destination_knn_keys(), timeout_seconds=100), \
            "The index impl tables were not replicated on top of the restored index"

        assert wait_for(lambda: self.replication_done(destination, table_name), timeout_seconds=100), \
            "Cannot complete the replication"

        self.write_after_done(destination, table_name, f"""
            UPSERT INTO `{table_name}` (`key`, `user`, `vec`)
            VALUES (4, 1, Untag(Knn::ToBinaryStringFloat([0.0f, 0.0f, 0.0f, 1.0f]), "FloatVector"))
        """)
        assert wait_for(lambda: len(destination.query(f"SELECT `key` FROM `{table_name}`")) == 4,
                        timeout_seconds=100), "The row was not inserted"
        assert wait_for(lambda: 4 in destination_knn_keys(), timeout_seconds=100), \
            "The destination did not index the new row"


class TestAsyncReplicationLocalIndex(TestAsyncReplicationBase):
    def test_local_bloom_index(self):
        table_name = f"local_{self.hash_short}"
        table_path = f"{self.get_database()}/{table_name}"

        source = Query.create(self.get_database(), self.get_endpoint(self.clusters[0]))
        destination = Query.create(self.get_database(), self.get_endpoint(self.clusters[1]))

        # A local index lives inside the table and has no impl tables, but the destination table
        # still has to be created with it instead of being rejected by the scheme validation.
        source.query(f"""
            CREATE TABLE `{table_name}` (
                `key` Uint64,
                `value` Utf8,
                PRIMARY KEY (`key`),
                INDEX `bloom_idx` LOCAL USING bloom_filter ON (`key`) WITH (false_positive_probability=0.01)
            )
        """)

        destination.query(f"""
            CREATE ASYNC REPLICATION `replication_{table_name}`
            FOR `{table_path}` AS `{table_path}`
            WITH (CONNECTION_STRING =
                'grpc://{self.get_endpoint(self.clusters[0])}/?database={self.get_database()}')
        """)

        destination_dml = DMLOperations(destination)
        assert wait_for(lambda: destination_dml.table_exists(table_name), timeout_seconds=100), "Table not created"

        source.query(f'INSERT INTO `{table_name}` (`key`, `value`) VALUES (1, "a"), (2, "b")')
        assert wait_for(lambda: sorted(row.key for row in destination.query(
            f"SELECT `key` FROM `{table_name}`")) == [1, 2], timeout_seconds=100), "Data was not replicated"


class BloomFilterBase(TestAsyncReplicationBase):
    @classmethod
    def get_disabled_feature_flags(cls):
        return super().get_disabled_feature_flags() + ["enable_async_replication_schema_changes"]

    @classmethod
    def get_extra_grpc_services(cls):
        return ["replication"]

    def setup_method(self):
        super().setup_method()
        self.table_name = f"bloom_prefix_{self.hash_short}"
        self.table_path = f"{self.get_database()}/{self.table_name}"
        self.source = Query.create(self.get_database(), self.get_endpoint(self.clusters[0]))
        self.destination = Query.create(self.get_database(), self.get_endpoint(self.clusters[1]))

    def teardown_method(self):
        for db in (self.source, self.destination):
            db.pool.stop()
            db.driver.stop()

    def destination_keys(self):
        return sorted(row.k3 for row in self.destination.query(f"SELECT k3 FROM `{self.table_path}`"))


class TestLocalBloomFilterPrefix(BloomFilterBase):
    source_fpp = 0.05

    @classmethod
    def build_cluster(cls):
        # SWITCHOVER requires an explicitly configured cluster administrator.
        return super().build_cluster(default_clusteradmin="root@builtin")

    @classmethod
    def get_disabled_feature_flags(cls):
        return super().get_disabled_feature_flags() + ["enable_local_index_as_scheme_object"]

    def setup_method(self):
        super().setup_method()
        self.create_table(self.source, self.source_fpp)

    def create_table(self, db, fpp):
        db.query(f"""
            CREATE TABLE `{self.table_path}` (
                k1 Uint64, k2 Uint64, k3 Uint64,
                PRIMARY KEY (k1, k2, k3),
                INDEX bloom_idx LOCAL USING bloom_filter ON (k1, k2)
                    WITH (false_positive_probability = {fpp})
            ) WITH (KEY_BLOOM_FILTER = DISABLED)
        """)
        db.query(f"INSERT INTO `{self.table_path}` (k1, k2, k3) VALUES (1, 2, 1)")

    def assert_destination_bloom_filter(self, expected_fpp):
        description = self.describe(self.clusters[1], self.table_path)
        assert [
            (index["name"], index["index_columns"], index["local_bloom_filter_index"].get("false_positive_probability"))
            for index in description.get("indexes", []) if "local_bloom_filter_index" in index
        ] == [("idx_bloom_2", ["k1", "k2"], expected_fpp)], description
        assert description.get("key_bloom_filter") == "DISABLED", description

    def test_backup_restore_with_disabled_key_bloom_filter(self):
        self.backup_restore_table(self.table_name, self.table_path)
        self.assert_destination_bloom_filter(self.source_fpp)
        assert self.destination_keys() == [1]

    @pytest.mark.parametrize("bootstrap", ["initial_scan", "backup_restore", "switchover"])
    def test_async_replication(self, bootstrap):
        expected_fpp = self.source_fpp
        if bootstrap == "switchover":
            expected_fpp = 0.01
            self.create_table(self.destination, expected_fpp)
        setting = {
            "initial_scan": "INITIAL_SCAN = TRUE",
            "backup_restore": "INITIAL_SCAN = FALSE",
            "switchover": "BOOTSTRAP = 'SWITCHOVER'",
        }[bootstrap]
        statement = f"""
            CREATE ASYNC REPLICATION `replication_{self.table_name}`
            FOR `{self.table_path}` AS `{self.table_path}`
            WITH (
                CONNECTION_STRING = 'grpc://{self.get_endpoint(self.clusters[0])}/?database={self.get_database()}',
                {setting}
            )
        """
        if bootstrap == "switchover":
            cluster = self.clusters[1]
            with ydb.Driver(endpoint=self.get_endpoint(cluster), database=self.get_database(),
                            credentials=ydb.AuthTokenCredentials(cluster.config.default_clusteradmin)) as driver:
                driver.wait(timeout=20)
                with ydb.QuerySessionPool(driver) as pool:
                    pool.execute_with_retries(statement)
        else:
            self.destination.query(statement)
        if bootstrap == "backup_restore":
            self.seed_destination_from_dump(self.table_name, self.table_path, self.source, self.destination)
        elif bootstrap == "switchover":
            assert wait_for(lambda: self.describe(self.clusters[0], self.table_path).get("changefeeds"),
                            timeout_seconds=100), "Source stream was not created"
        else:
            destination_dml = DMLOperations(self.destination)
            assert wait_for(lambda: destination_dml.table_exists(self.table_name), timeout_seconds=100), \
                "Destination table was not created"

        self.source.query(f"INSERT INTO `{self.table_path}` (k1, k2, k3) VALUES (1, 2, 2)")
        assert wait_for(lambda: self.destination_keys() == [1, 2], timeout_seconds=100), "Data was not replicated"
        self.assert_destination_bloom_filter(expected_fpp)


class TestNamedLocalBloomFilter(BloomFilterBase):
    default_fpp = 0.0001

    @classmethod
    def get_extra_feature_flags(cls):
        return super().get_extra_feature_flags() + [
            "enable_local_index_as_scheme_object", "enable_index_materialization", "enable_fs_backups",
            "enable_cdc_key_range_partitioning",
        ]

    def start_replication(self, indexes, initial_scan, consistency):
        self.source.query(f"""
            CREATE TABLE `{self.table_path}` (
                id Uint64, k2 Uint64, k3 Uint64,
                PRIMARY KEY (id, k2, k3),
                {indexes}
            ) WITH (KEY_BLOOM_FILTER = DISABLED)
        """)
        self.source.query(f"INSERT INTO `{self.table_path}` (id, k2, k3) VALUES (1, 2, 1)")
        self.destination.query(f"""
            CREATE ASYNC REPLICATION `replication_{self.table_name}`
            FOR `{self.table_path}` AS `{self.table_path}`
            WITH (
                CONNECTION_STRING = 'grpc://{self.get_endpoint(self.clusters[0])}/?database={self.get_database()}',
                INITIAL_SCAN = {'TRUE' if initial_scan else 'FALSE'},
                CONSISTENCY_LEVEL = '{consistency}'
            )
        """)

    def check_replication(self, expected):
        destination = DMLOperations(self.destination)

        def running():
            # The public API reports the controller's STANDBY state as running.
            replication = self.describe(self.clusters[1], f"replication_{self.table_name}")
            assert "error" not in replication, replication
            if "running" not in replication or not replication.get("items"):
                return False
            assert [item["source_path"] for item in replication["items"]] == [self.table_path], replication
            return destination.table_exists(self.table_name)

        assert wait_for(running, timeout_seconds=100), "Replication did not start"
        assert wait_for(lambda: self.destination_keys() == [1], timeout_seconds=100), "Missing initial row"
        self.source.query(f"INSERT INTO `{self.table_path}` (id, k2, k3) VALUES (1, 2, 2)")
        assert wait_for(lambda: self.destination_keys() == [1, 2], timeout_seconds=100), "Missing replicated row"

        description = self.describe(self.clusters[1], self.table_path)
        assert description.get("key_bloom_filter") == "DISABLED", description
        assert sorted(
            (idx["name"], idx["index_columns"], idx["status"],
             idx["local_bloom_filter_index"].get("false_positive_probability", self.default_fpp))
            for idx in description.get("indexes", [])
        ) == sorted((name, columns, "STATUS_READY", fpp) for name, columns, fpp in expected), description

        # DescribeTable can report the named object even if the partition config lacks the filter.
        node = self.clusters[1].nodes[1]
        url = (f"http://{node.host}:{node.mon_port}/viewer/json/describe?database={self.database}"
               f"&path={self.table_path}&partitioning_info=false&subs=0")
        with urlopen(url, timeout=30) as response:
            # The viewer can include raw protobuf bytes in unrelated fields.
            table = json.loads(response.read().decode("utf-8", errors="surrogateescape"))["PathDescription"]["Table"]
        assert sorted(idx["Name"] for idx in table["TableIndexes"]) == sorted(name for name, _, _ in expected), table
        assert sorted(
            (prefix["PrefixLength"], prefix.get("FalsePositiveProbability", self.default_fpp))
            for prefix in table["PartitionConfig"].get("ByKeyFilterPrefixes", [])
        ) == sorted((len(columns), fpp) for _, columns, fpp in expected), table

    def test_initial_scan(self):
        self.start_replication("""
            INDEX ix LOCAL USING bloom_filter ON (id) WITH (false_positive_probability = 0.02),
            INDEX by_pair LOCAL USING bloom_filter ON (id, k2)
        """, initial_scan=True, consistency="ROW")
        self.check_replication([("ix", ["id"], 0.02), ("by_pair", ["id", "k2"], self.default_fpp)])

    @pytest.mark.parametrize("storage", ["s3", "nfs"])
    @pytest.mark.parametrize("consistency", ["ROW", "GLOBAL"])
    @pytest.mark.parametrize("mode", ["default", "IMPORT"])
    def test_backup_restore(self, tmp_path, storage, consistency, mode):
        self.start_replication("INDEX ix LOCAL USING bloom_filter ON (id) WITH (false_positive_probability = 0.02)",
                               initial_scan=False, consistency=consistency)
        self.seed_destination_from_dump(
            self.table_name, self.table_path, self.source, self.destination,
            fs_path=tmp_path if storage == "nfs" else None,
            export_args=["--include-index-data", "true"] if mode == "IMPORT" else [],
            import_args=["--index-population-mode", "Import"] if mode == "IMPORT" else [])
        self.check_replication([("ix", ["id"], 0.02)])


class TestPgAsyncReplication(TestPgBase, TestAsyncReplicationBase):
    @pytest.mark.parametrize(
        "table_name, pk_types, all_types, index, ttl, unique, sync",
        [
            # TODO: add UNIQUE_SYNC
            ("table_index_0__SYNC", pk_pg_types_mixed, {}, pk_pg_types_mixed, "", "", "SYNC"),
            ("table_index_0__ASYNC", pk_pg_types_mixed, {}, pk_pg_types_mixed, "", "", "ASYNC"),
            ("table_all_types", pk_pg_types_mixed, {**pk_pg_types_mixed, **non_pk_pg_types_mixed}, {}, "", "", ""),
            ("table_ttl_pgint4", pk_pg_types_mixed, {}, {}, "pgint4", "", ""),
            ("table_ttl_pgint8", pk_pg_types_mixed, {}, {}, "pgint8", "", ""),
            ("table_ttl_pgdate", pk_pg_types_mixed, {}, {}, "pgdate", "", ""),
            ("table_ttl_pgtimestamp", pk_pg_types_mixed, {}, {}, "pgtimestamp", "", ""),
        ]
    )
    def test_async_replication(self, table_name: str, pk_types: dict[str, str], all_types: dict[str, str], index: dict[str, str], ttl: str, unique: str, sync: str):
        self.do_test_async_replication(table_name, pk_types, all_types, index, ttl, unique, sync)

    def test_serial_column(self):
        table_name = f"pg_serial_{self.hash_short}"
        table_path = f"{self.get_database()}/{table_name}"

        source = Query.create(self.get_database(), self.get_endpoint(self.clusters[0]))
        destination = Query.create(self.get_database(), self.get_endpoint(self.clusters[1]))

        # A PostgreSQL serial column is a pg integer backed by a native sequence, so replication
        # has to advance it the same way it does for YQL serial columns.
        source.query(f"CREATE TABLE `{table_name}` (id Serial, value Utf8, PRIMARY KEY (id))")

        # An explicit value far above the sequence position: only the advance moves it past.
        source.query(f'INSERT INTO `{table_name}` (id, value) VALUES (1000, "a")')

        destination.query(f"""
            CREATE ASYNC REPLICATION `replication_{table_name}`
            FOR `{table_path}` AS `{table_path}`
            WITH (CONNECTION_STRING =
                'grpc://{self.get_endpoint(self.clusters[0])}/?database={self.get_database()}')
        """)

        destination_dml = DMLOperations(destination)
        assert wait_for(lambda: destination_dml.table_exists(table_name), timeout_seconds=100), "Table not created"

        count_query = f"SELECT COUNT(*) AS count FROM `{table_name}`"
        assert wait_for(lambda: destination.query(count_query)[0].count == 1, timeout_seconds=100), \
            "Data was not replicated"

        assert wait_for(lambda: self.replication_done(destination, table_name), timeout_seconds=100), \
            "Cannot complete the replication"

        # A generated value must not collide with the replicated one, so the destination sequence
        # has to be past it.
        self.write_after_done(destination, table_name, f'INSERT INTO `{table_name}` (value) VALUES ("b")')
        assert wait_for(lambda: destination.query(count_query)[0].count == 2, timeout_seconds=100), \
            "The row was not inserted"
        assert wait_for(lambda: destination.query(
            f"SELECT COUNT(*) AS count FROM `{table_name}` WHERE id > 1000")[0].count == 1,
            timeout_seconds=100), "The destination sequence was not advanced"
