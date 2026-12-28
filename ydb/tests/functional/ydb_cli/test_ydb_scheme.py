import json
import os

import pexpect
import pytest

import yatest

from ydb.tests.functional.ydb_cli.ydb_cli_helpers import ydb_bin, set_ydb_cli_test_canondata_root
from ydb.tests.functional.ydb_cli.ydb_cli_interactive_helpers import BaseInteractiveTest

from ydb.tests.library.common.wait_for import retry_assertions, wait_for

CLUSTER_CONFIG = dict(
    extra_feature_flags=[
        "enable_views", "enable_external_data_sources", "enable_data_shard_detailed_metrics",
        "enable_cdc_key_range_partitioning", "enable_row_table_zstd_compression",
    ],
    extra_grpc_services=["view", "secret", "replication"],
    query_service_config=dict(available_external_data_sources=["ObjectStorage"]),
)


def canonical_result(output_result, tmp_path):
    output_path = tmp_path / "result.output"
    with output_path.open("w") as f:
        f.write(output_result)
    return yatest.common.canonical_file(output_path, local=True, universal_lines=True)


def run_ydb_cli_command(node, database, args, stdin=None, check_exit_code=True):
    return yatest.common.execute(
        [ydb_bin(), "--endpoint", f"grpc://{node.host}:{node.grpc_port}", "--database", database] + args,
        stdin=stdin, check_exit_code=check_exit_code,
    )


def execute_ydb_cli_command(node, database, args, stdin=None):
    return run_ydb_cli_command(node, database, args, stdin=stdin).std_out.decode("utf-8")


def create_view(session, view, query="SELECT 42"):
    session.execute_scheme(
        f"""
        CREATE VIEW {view} WITH security_invoker = TRUE AS {query};
        """
    )


def create_external_data_source(session, external_data_source):
    session.execute_scheme(
        f"""
        CREATE EXTERNAL DATA SOURCE {external_data_source} WITH (
            SOURCE_TYPE = "ObjectStorage",
            LOCATION = "localhost:1",
            AUTH_METHOD = "NONE"
        );
        """
    )


def create_external_table(session, external_table, external_data_source):
    session.execute_scheme(
        f"""
        CREATE EXTERNAL TABLE {external_table} (
            key Int,
            value Utf8
        ) WITH (
            DATA_SOURCE = "{external_data_source}",
            VALIDATE = "false",
            LOCATION = "whatever",
            FORMAT = "csv_with_names",
            COMPRESSION = "gzip"
        );
        """
    )


def create_secret(session, secret_name, value, inherit_permissions):
    inherit_permissions_sql_value = "TRUE" if inherit_permissions else "FALSE"
    session.execute_scheme(
        f"""
        CREATE SECRET `{secret_name}` WITH (
            value = '{value}',
            inherit_permissions = {inherit_permissions_sql_value}
        );
        """
    )


def alter_secret(session, secret_name, value):
    session.execute_scheme(
        f"""
        ALTER SECRET `{secret_name}` WITH ( value = '{value}' );
        """
    )


class TestSchemeDescribe:
    @pytest.fixture(autouse=True, scope="function")
    def init_test(self, tmp_path):
        self.tmp_path = tmp_path
        set_ydb_cli_test_canondata_root()

    def test_describe_partitioned_table(self, ydb_cluster, ydb_database, ydb_client_session):
        """Inspect the schema, retention and partitions of an indexed orders table."""
        with ydb_client_session(ydb_database).checkout() as session:
            session.execute_scheme("""
                CREATE TABLE orders (
                    order_id Uint64,
                    customer_id Utf8,
                    amount Uint64 FAMILY archive,
                    created_at Timestamp,
                    INDEX by_customer GLOBAL ON (customer_id) COVER (amount),
                    PRIMARY KEY (order_id),
                    FAMILY archive (COMPRESSION = "zstd", COMPRESSION_LEVEL = 3)
                ) WITH (
                    PARTITION_AT_KEYS = (1000),
                    AUTO_PARTITIONING_BY_SIZE = DISABLED,
                    AUTO_PARTITIONING_BY_LOAD = DISABLED,
                    AUTO_PARTITIONING_MAX_PARTITIONS_COUNT = 8,
                    READ_REPLICAS_SETTINGS = "PER_AZ:1",
                    KEY_BLOOM_FILTER = ENABLED,
                    TTL = Interval("P30D") ON created_at
                );
            """)
            session.execute_scheme("""
                ALTER TABLE orders ADD CHANGEFEED updates WITH (
                    MODE = "UPDATES", FORMAT = "JSON", VIRTUAL_TIMESTAMPS = TRUE
                );
            """)

        output = execute_ydb_cli_command(
            ydb_cluster.nodes[1], ydb_database,
            ["scheme", "describe", "orders", "--stats", "--partition-stats", "--partition-boundaries"],
        )
        assert "<table> orders" in output
        rows = [
            [cell.strip() for cell in line.split("│")[1:-1]]
            for line in output.splitlines() if line.startswith("│")
        ]
        expected_columns = {
            "order_id": ("Uint64?", "K0"),
            "customer_id": ("Utf8?", ""),
            "amount": ("Uint64?", ""),
            "created_at": ("Timestamp?", ""),
        }
        columns = {row[0]: (row[1], row[3]) for row in rows if row[0] in expected_columns}
        assert columns == expected_columns, output
        index_rows = [row for row in rows if row[0] == "by_customer"]
        assert len(index_rows) == 1, output
        assert index_rows[0][2:] == ["customer_id", "amount"], output
        assert any(row[0] == "archive" and row[2] == "ZSTD(3)" for row in rows), output
        feed, = [row for row in rows if row[0] == "updates"]
        assert [cell.lower() for cell in feed[1:]] == ["updates", "json", "enabled", "on"], output
        assert "Ttl settings (date type column):" in output
        assert "Column name: created_at" in output
        assert "Expire after: 2592000.000000s" in output
        assert "Bloom filter by key: true" in output
        assert "Partitioning by size: false" in output
        assert "Partitioning by load: false" in output
        assert "Max partitions count: 8" in output
        assert "Read replicas count in each AZ: 1" in output
        assert "Partitions count: 2" in output
        assert "Approximate number of rows:" in output
        assert "Approximate size of table:" in output
        assert "Created:" in output and "Last modified:" in output
        # Sizes and timestamps may change; the two partition ranges must not.
        partitions = [row for row in rows if len(row) == 7 and row[0] in ("1", "2")]
        assert [row[:5] for row in partitions] == [
            ["1", "(", "-Inf", "[1000]", ")"],
            ["2", "[", "[1000]", "+Inf", ")"],
        ], output
        assert all(int(row[5]) >= 0 and row[6] for row in partitions), output

    def test_describe_partition_stats_view(self, ydb_cluster, ydb_database):
        # A monitoring query must distinguish followers of the same table partition.
        def describe(*options):
            return execute_ydb_cli_command(
                ydb_cluster.nodes[1], ydb_database, ["scheme", "describe", ".sys/partition_stats", *options],
            )

        schema = json.loads(describe("--format", "proto-json-base64"))
        assert schema["primary_key"] == ["OwnerId", "PathId", "PartIdx", "FollowerId"]
        assert {"Path", "RowCount", "DataSize"} <= {column["name"] for column in schema["columns"]}

        output = describe()
        assert "<sys-view> partition_stats" in output
        assert f'Id: {schema["sys_view_id"]} ({schema["sys_view_name"]})' in output
        rows = [line.split("│")[1:-1] for line in output.splitlines() if line.startswith("│")]
        keys = {row[0].strip(): row[3].strip() for row in rows if len(row) == 4 and row[3].strip() not in ("", "Key")}
        assert keys == {"OwnerId": "K0", "PathId": "K1", "PartIdx": "K2", "FollowerId": "K3"}

    def test_describe_replication_topology(self, ydb_cluster, ydb_database, ydb_client_session):
        node = ydb_cluster.nodes[1]
        endpoint = f"{node.host}:{node.grpc_port}"
        with ydb_client_session(ydb_database).checkout() as session:
            session.execute_scheme("CREATE TABLE `live/orders` (id Uint64, PRIMARY KEY (id));")
            before_mirror = str(self.tmp_path / "before_mirror")
            execute_ydb_cli_command(node, ydb_database, ["tools", "dump", "--path", "live", "--output", before_mirror])
            session.execute_scheme(f"""
                CREATE ASYNC REPLICATION `live/mirror`
                FOR `{ydb_database}/live/orders` AS `{ydb_database}/live/replica`
                WITH (ENDPOINT = "{endpoint}", DATABASE = "{ydb_database}", CONSISTENCY_LEVEL = "GLOBAL",
                      COMMIT_INTERVAL = Interval("PT1S"));
            """)

            def check_discovered_target(folder):
                topology = json.loads(execute_ydb_cli_command(
                    node, ydb_database, ["scheme", "describe", f"{folder}/mirror", "--stats", "--format", "proto-json-base64"],
                ))
                assert topology.get("items"), topology
                source, = topology["items"]
                assert (source["source_path"], source["destination_path"]) == (
                    f"{ydb_database}/{folder}/orders", f"{ydb_database}/{folder}/replica",
                )

            # The controller discovers source tables asynchronously after CREATE returns.
            retry_assertions(lambda: check_discovered_target("live"), timeout_seconds=60)
            backup = str(self.tmp_path / "mirror")
            execute_ydb_cli_command(node, ydb_database, ["tools", "dump", "--path", "live", "--output", backup])
            restore = ["tools", "restore", "--path", "recovered", "--input", backup]
            execute_ydb_cli_command(node, ydb_database, restore)
            retry_assertions(lambda: check_discovered_target("recovered"), timeout_seconds=60)

            def order_ids():
                result, = session.transaction().execute("SELECT id FROM `recovered/orders`;", commit_tx=True)
                return [row.id for row in result.rows]

            session.transaction().execute("UPSERT INTO `recovered/orders` (id) VALUES (42);", commit_tx=True)
            execute_ydb_cli_command(node, ydb_database, restore + ["--replace", "--dry-run"])
            assert order_ids() == [42]

            # Rolling back just the source table would orphan the newer replication.
            rejected = yatest.common.execute([
                ydb_bin(), "--endpoint", f"grpc://{endpoint}", "--database", ydb_database,
                "tools", "restore", "--path", "recovered", "--input", before_mirror, "--replace",
            ], check_exit_code=False)
            assert rejected.exit_code != 0
            error = rejected.std_err.decode()
            assert f"{ydb_database}/recovered/orders" in error and f"{ydb_database}/recovered/mirror" in error, error
            assert order_ids() == [42]

            output = execute_ydb_cli_command(node, ydb_database, ["scheme", "describe", "recovered/mirror", "--stats"])
            assert f"Endpoint: {endpoint}" in output
            assert f"Database: {ydb_database}" in output
            assert "consistency level: global" in output.lower()
            assert "Commit interval: 1.000000s" in output
            header, item = [
                [cell.strip() for cell in line.split("│")[1:-1]]
                for line in output.splitlines() if line.startswith("│")
            ]
            assert header == ["#", "Source", "Destination", "Changefeed", "Lag", "Progress"], output
            assert item[1] == "recovered/orders"
            assert item[2].endswith("recovered/replica")
            session.execute_scheme("DROP ASYNC REPLICATION `recovered/mirror` CASCADE;")
            session.execute_scheme("DROP ASYNC REPLICATION `live/mirror` CASCADE;")

    def test_restore_topic_transfer(self, ydb_cluster, ydb_database, ydb_client_session):
        node = ydb_cluster.nodes[1]
        execute_ydb_cli_command(node, ydb_database, ["scheme", "mkdir", "pipeline"])
        with ydb_client_session(ydb_database).checkout() as session:
            session.execute_scheme("CREATE TOPIC `pipeline/inbox`;")
            session.execute_scheme("CREATE TABLE `pipeline/events` (id Uint64, PRIMARY KEY(id));")
            session.execute_scheme(f"""
                CREATE TRANSFER `pipeline/ingest` FROM `pipeline/inbox` TO `pipeline/events`
                USING ($msg) -> {{ RETURN [<| id: CAST($msg._offset AS Uint64) |>]; }}
                WITH (ENDPOINT = "{node.host}:{node.grpc_port}", DATABASE = "{ydb_database}",
                      BATCH_SIZE_BYTES = 2048, FLUSH_INTERVAL = Interval("PT2S"));
            """)
            backup = self.tmp_path / "backup"
            execute_ydb_cli_command(node, ydb_database, ["tools", "dump", "--path", "pipeline", "--output", str(backup)])
            restore = ["tools", "restore", "--path", "restored", "--input", str(backup)]
            execute_ydb_cli_command(node, ydb_database, restore)

            # A preview must preserve new events. Replacing the whole pipeline rolls them back
            # and reconnects the transfer to the recreated topic and table.
            def event_ids():
                result, = session.transaction().execute("SELECT id FROM `restored/events`;", commit_tx=True)
                return [row.id for row in result.rows]

            session.transaction().execute("UPSERT INTO `restored/events` (id) VALUES (42);", commit_tx=True)
            execute_ydb_cli_command(node, ydb_database, restore + ["--replace", "--dry-run"])
            assert event_ids() == [42]
            execute_ydb_cli_command(node, ydb_database, restore + ["--replace"])
            assert event_ids() == []
            listing = execute_ydb_cli_command(node, ydb_database, ["scheme", "ls", "-l", "restored"])
            rows = [line.split("│")[1:-1] for line in listing.splitlines() if line.startswith("│")]
            assert {row[-1].strip(): row[0].strip() for row in rows[1:]} == {
                "ingest": "transfer", "inbox": "topic", "events": "table",
            }, listing
            details = execute_ydb_cli_command(node, ydb_database, ["scheme", "describe", "restored/ingest"])
            assert f"Source path: {ydb_database}/restored/inbox" in details
            assert f"Destination path: {ydb_database}/restored/events" in details
            assert "Transformation lambda:" in details and "$msg._offset" in details
            assert "Batch size, bytes: 2048" in details
            assert "Batch flush interval: 2.000000s" in details
            # Retire the restored pipeline without touching the original one.
            execute_ydb_cli_command(node, ydb_database, ["scheme", "rmdir", "-rf", "restored/ingest"])
            execute_ydb_cli_command(node, ydb_database, ["scheme", "rmdir", "-rf", "restored"])
            remaining = json.loads(execute_ydb_cli_command(node, ydb_database, ["scheme", "ls", "--format", "json", "."]))
            names = {entry["path"] for entry in remaining}
            assert "pipeline" in names and "restored" not in names
            session.execute_scheme("DROP TRANSFER `pipeline/ingest`;")

    def test_manage_database_ownership_labels(self, ydb_cluster, ydb_database):
        def attributes(*args):
            return execute_ydb_cli_command(
                ydb_cluster.nodes[1], ydb_database, ["-y", "admin", "database", "attribute", *args],
            )

        attributes("set", "owner=checkout", "lifecycle=trial")
        assert {"owner: checkout", "lifecycle: trial"} <= set(attributes("get").splitlines())
        attributes("set", "owner=payments")
        attributes("delete", "lifecycle")
        current = attributes("get").splitlines()
        assert "owner: payments" in current
        assert all(not line.startswith("lifecycle:") for line in current)

    def test_migrate_orders_index_and_retention(self, ydb_cluster, ydb_database, ydb_client_session):
        def cli(*args):
            return execute_ydb_cli_command(ydb_cluster.nodes[1], ydb_database, list(args))

        def table_rows(output):
            return [
                [cell.strip() for cell in line.split("│")[1:-1]]
                for line in output.splitlines() if line.startswith("│")
            ]

        cli("scheme", "mkdir", "migration")
        table = "migration/orders"
        with ydb_client_session(ydb_database).checkout() as session:
            session.execute_scheme(f"""
                CREATE TABLE `{table}` (
                    id Uint64,
                    customer Utf8,
                    amount Uint64 FAMILY archive,
                    imported_at Uint64,
                    INDEX by_customer GLOBAL ON (customer),
                    PRIMARY KEY (id),
                    FAMILY archive (COMPRESSION = "lz4")
                ) WITH (METRICS_LEVEL = "TABLE", READ_REPLICAS_SETTINGS = "ANY_AZ:1");
            """)
            # The future timestamps keep the fixture out of expiry during the schema migration.
            session.transaction().execute(f"""
                UPSERT INTO `{table}` (id, customer, amount, imported_at) VALUES
                    (1, 'alice'u, 20, 4102444800), (2, 'bob'u, 50, 4102444801);
            """, commit_tx=True)

            cli("table", "attribute", "add", table, "--attribute", "application=checkout",
                "--attribute", "migration=covering-index")
            cli("table", "ttl", "set", table, "--column", "imported_at", "--unit", "seconds",
                "--expire-after", "86400", "--run-interval", "30m")

            started = cli("table", "index", "add", "global-sync", table,
                          "--index-name", "by_customer_v2", "--columns", "customer", "--cover", "amount")
            operation_id, = [row[0] for row in table_rows(started) if row[0].startswith("ydb://buildindex/")]
            operation = {}

            def index_ready():
                nonlocal operation
                output = cli("operation", "get", operation_id)
                header, row, *_ = table_rows(output)
                operation = dict(zip(header, row))
                return operation["ready"] == "true"

            assert wait_for(index_ready, timeout_seconds=60), operation
            assert operation["id"] == operation_id
            assert operation["status"] == "SUCCESS", operation
            assert operation["state"] == "Done", operation
            assert float(operation["progress"].rstrip("%")) == 100
            assert operation["table"] == f"{ydb_database}/{table}"
            assert operation["index"] == "by_customer_v2"
            cli("operation", "forget", operation_id)

            cli("table", "index", "rename", table, "--index-name", "by_customer_v2",
                "--to", "by_customer", "--replace")
            description = cli("scheme", "describe", table)
            rows = table_rows(description)
            assert [row[2:] for row in rows if row[0] == "by_customer"] == [["customer", "amount"]], description
            assert all(row[0] != "by_customer_v2" for row in rows), description
            assert ["application", "checkout"] in rows
            assert ["migration", "covering-index"] in rows
            assert any(row[0] == "archive" and row[2] == "LZ4" for row in rows), description
            assert "Metrics level: TABLE" in description
            assert "Read replicas total count in all AZs: 1" in description
            assert "Ttl settings (value since unix epoch):" in description
            assert "Column name: imported_at" in description
            assert "Column unit: Seconds" in description
            assert "Expire after: 86400.000000s" in description
            assert "Run interval: 1800.000000s" in description

            result, = session.transaction().execute(
                f"SELECT id, amount FROM `{table}` VIEW by_customer WHERE customer = 'alice'u;",
                commit_tx=True,
            )
            assert [(row.id, row.amount) for row in result.rows] == [(1, 20)]

            cli("table", "index", "drop", table, "--index-name", "by_customer")
            cli("table", "ttl", "reset", table)
            cli("table", "attribute", "drop", table, "--attributes", "migration")
            description = cli("scheme", "describe", table)
            assert "Indexes:" not in description
            assert "Ttl settings" not in description
            assert ["application", "checkout"] in table_rows(description)
            assert all(row[0] != "migration" for row in table_rows(description)), description

        cli("table", "drop", table)
        cli("scheme", "rmdir", "migration")

    def test_describe_external_data_source(self, ydb_cluster, ydb_database, ydb_client_session):
        database_path = ydb_database
        external_data_source = "external_data_source"
        session_pool = ydb_client_session(database_path)
        with session_pool.checkout() as session:
            create_external_data_source(session, external_data_source)

            output = execute_ydb_cli_command(
                ydb_cluster.nodes[1],
                database_path,
                ["scheme", "describe", external_data_source],
            )
            # The pretty output is non-deterministic (it carries a creation timestamp),
            # so assert on the rendered fields rather than comparing against canondata.
            assert "<external-data-source> " + external_data_source in output
            assert "Source type: ObjectStorage" in output
            assert "Location: localhost:1" in output
            assert "Auth method: NONE" in output
            assert "Created:" in output

    def test_describe_external_table_references_json(self, ydb_cluster, ydb_database, ydb_client_session):
        database_path = ydb_database
        external_data_source = "external_data_source"
        external_table = "external_table"
        session_pool = ydb_client_session(database_path)
        with session_pool.checkout() as session:
            create_external_data_source(session, external_data_source)
            create_external_table(session, external_table, external_data_source)

            output = execute_ydb_cli_command(
                ydb_cluster.nodes[1],
                database_path,
                ["scheme", "describe", "--format", "proto-json-base64", external_table],
            )
            description = json.loads(output)
            source = description["data_source_path"]
            expected_source = database_path.rstrip("/") + "/" + external_data_source
            assert source == expected_source

            output = execute_ydb_cli_command(
                ydb_cluster.nodes[1],
                database_path,
                ["scheme", "describe", "--format", "proto-json-base64", external_data_source],
            )
            description = json.loads(output)
            print(description)
            references = json.loads(description["properties"]["REFERENCES"])
            expected_reference = database_path.rstrip("/") + "/" + external_table
            assert isinstance(references, list)
            assert len(references) == 1
            assert references[0] == expected_reference

            output = execute_ydb_cli_command(
                ydb_cluster.nodes[1], database_path, ["scheme", "describe", external_data_source]
            )
            assert "Properties:" in output
            references_line, = [line for line in output.splitlines() if line.startswith("│") and "REFERENCES" in line]
            assert json.loads(references_line.split("│")[2].strip()) == [expected_reference]


class TestSecretSchemeDescribe:
    secret_value_created = "secret-random-value-9f3a2c1e"
    secret_value_altered = "secret-updated-value-7b4d8e2a"

    @staticmethod
    def _parse_secret_version_from_scheme_describe(describe_result):
        for line in describe_result.splitlines():
            line = line.strip()
            if line.startswith("Version:"):
                parts = line.split()
                return int(parts[1])
        raise AssertionError(f"Version is missing: {describe_result}")

    def _assert_scheme_describe_secret_default(
        self, ydb_cluster, ydb_database, secret_name, absent_substrings, expected_version
    ):
        describe_result = execute_ydb_cli_command(
            ydb_cluster.nodes[1],
            ydb_database,
            ["scheme", "describe", secret_name],
        )
        # type check
        assert "<secret>" in describe_result
        # secret value check: it should never be exposed
        for marker in absent_substrings:
            assert marker not in describe_result
        # version check
        version = self._parse_secret_version_from_scheme_describe(describe_result)
        assert version == expected_version, f"version: {version}"

    def _assert_scheme_describe_secret_proto_json_base64(
        self, ydb_cluster, ydb_database, secret_name, absent_substrings, expected_version
    ):
        describe_result = execute_ydb_cli_command(
            ydb_cluster.nodes[1],
            ydb_database,
            ["scheme", "describe", "--format", "proto-json-base64", secret_name],
        )
        description = json.loads(describe_result)
        # type check
        assert description["self"]["type"] == "SECRET"
        # secret value check: it should never be exposed
        for marker in absent_substrings:
            assert marker not in describe_result  # raw CLI output, not only parsed JSON
        # version check
        if expected_version is None:
            # There's no assert on `version` value here: proto3 JSON omits default fields
            assert "version" not in description
        else:
            assert int(description["version"]) == expected_version, (
                f"actual version: {description.get('version')!r}"
            )

    def test_describe_secret_format_default(self, ydb_cluster, ydb_database, ydb_client_session):
        secret_name = "cli_scheme_describe_secret"
        session_pool = ydb_client_session(ydb_database)

        # check the initial state
        with session_pool.checkout() as session:
            create_secret(session, secret_name, self.secret_value_created, inherit_permissions=False)
        self._assert_scheme_describe_secret_default(
            ydb_cluster,
            ydb_database,
            secret_name,
            absent_substrings=[self.secret_value_created],
            expected_version=0,
        )

        # check the altered state
        with session_pool.checkout() as session:
            alter_secret(session, secret_name, self.secret_value_altered)
        self._assert_scheme_describe_secret_default(
            ydb_cluster,
            ydb_database,
            secret_name,
            absent_substrings=[self.secret_value_created, self.secret_value_altered],
            expected_version=1,
        )

    def test_describe_secret_format_proto_json(self, ydb_cluster, ydb_database, ydb_client_session):
        secret_name = "cli_scheme_describe_secret_json"
        session_pool = ydb_client_session(ydb_database)

        # check the initial state
        with session_pool.checkout() as session:
            create_secret(session, secret_name, self.secret_value_created, inherit_permissions=False)
        self._assert_scheme_describe_secret_proto_json_base64(
            ydb_cluster,
            ydb_database,
            secret_name,
            absent_substrings=[self.secret_value_created],
            expected_version=None,
        )

        # check the altered state
        with session_pool.checkout() as session:
            alter_secret(session, secret_name, self.secret_value_altered)
        self._assert_scheme_describe_secret_proto_json_base64(
            ydb_cluster,
            ydb_database,
            secret_name,
            absent_substrings=[self.secret_value_created, self.secret_value_altered],
            expected_version=1,
        )

    @pytest.mark.parametrize(
        "inherit_permissions",
        [
            pytest.param(False, id="inherit_permissions_false"),
            pytest.param(True, id="inherit_permissions_true"),
        ],
    )
    def test_describe_secret_permissions(
        self,
        ydb_cluster,
        ydb_database,
        ydb_client_session,
        inherit_permissions,
    ):
        secret_name = f"cli_scheme_describe_secret_permissions_{str(inherit_permissions).lower()}"
        session_pool = ydb_client_session(ydb_database)
        interrupted_line = "Is permission inheritance interrupted: true"

        with session_pool.checkout() as session:
            create_secret(session, secret_name, self.secret_value_created, inherit_permissions=inherit_permissions)

        describe_permissions = execute_ydb_cli_command(
            ydb_cluster.nodes[1],
            ydb_database,
            ["scheme", "describe", "--permissions", secret_name],
        )

        assert "<secret>" in describe_permissions
        assert "Version: 0" in describe_permissions
        if not inherit_permissions:
            assert interrupted_line in describe_permissions
        else:
            assert interrupted_line not in describe_permissions


class TestViewSchemeDescribe:
    @pytest.fixture(
        scope="module",
        params=[True, False],
        ids=lambda param: f"view_service_{"enabled" if param else "disabled"}",
    )
    def ydb_cluster_configuration(self, request):
        view_service_enabled = request.param

        extra_grpc_services = []
        disabled_grpc_services = []
        if view_service_enabled:
            extra_grpc_services = ["view"]
        else:
            disabled_grpc_services = ["view"]

        return dict(
            extra_grpc_services=extra_grpc_services,
            disabled_grpc_services=disabled_grpc_services,
        )

    @pytest.fixture(autouse=True, scope="function")
    def init_test(self, tmp_path):
        self.tmp_path = tmp_path
        set_ydb_cli_test_canondata_root()

    def test_describe_view(self, ydb_cluster_configuration, ydb_cluster, ydb_database, ydb_client_session):
        session_pool = ydb_client_session(ydb_database)
        with session_pool.checkout() as session:
            view_name = "view"
            create_view(session, view_name)

            output = execute_ydb_cli_command(ydb_cluster.nodes[1], ydb_database, ["scheme", "describe", view_name])

            return canonical_result(output, self.tmp_path)


class TestSchemeOperations:
    def test_scheme_completion(self):
        graph = json.loads(yatest.common.execute([ydb_bin(), "config", "completion", "json"]).std_out)
        commands = graph["handlers"]["scheme"]["handlers"]
        assert commands["cp"]["free_args"] == "value"
        assert commands["rm"]["free_args"] == "value"
        assert "--best-effort" in commands["cp"]["options"]
        assert "--recursive" in commands["permissions"]["handlers"]["chown"]["options"]

    def test_copy_table_into_directory(self, ydb_cluster, ydb_database, ydb_client_session):
        node = ydb_cluster.nodes[1]
        pool = ydb_client_session(ydb_database)
        with pool.checkout() as session:
            session.execute_scheme("CREATE TABLE source (key Uint64, value Utf8, PRIMARY KEY (key));")
            session.transaction().execute('UPSERT INTO source (key, value) VALUES (1u, "kept"u);', commit_tx=True)

        execute_ydb_cli_command(node, ydb_database, ["scheme", "mkdir", "target"])
        execute_ydb_cli_command(node, ydb_database, ["scheme", "copy", "source", "target"])
        rejected = run_ydb_cli_command(
            node, ydb_database, ["scheme", "cp", "source", "target"], check_exit_code=False,
        )
        assert rejected.exit_code != 0
        assert b"Destination already exists" in rejected.std_err

        existing = run_ydb_cli_command(
            node, ydb_database, ["scheme", "cp", "source", "target/source"], check_exit_code=False,
        )
        assert existing.exit_code != 0 and b"Destination already exists" in existing.std_err

        with pool.checkout() as session:
            rows = session.transaction().execute("SELECT key, value FROM `target/source`;", commit_tx=True)[0].rows
        assert [(row.key, row.value) for row in rows] == [(1, "kept")]

    def test_mkdir_reports_existing_empty_directory(self, ydb_cluster, ydb_database):
        # Recursive copy relies on MakeDirectory reporting a conflict even when it returns SUCCESS.
        node = ydb_cluster.nodes[1]
        args = ["scheme", "mkdir", "target/nested"]
        created = run_ydb_cli_command(node, ydb_database, args)
        assert b"Error:" not in created.std_err
        repeated = run_ydb_cli_command(node, ydb_database, args)
        assert repeated.exit_code == 0
        assert b"Error:" in repeated.std_err and b"target/nested" in repeated.std_err, repeated.std_err

    def test_copy_directory_checks_before_writing(self, ydb_cluster, ydb_database, ydb_client_session, ydb_client):
        node = ydb_cluster.nodes[1]
        execute_ydb_cli_command(node, ydb_database, ["scheme", "mkdir", "source/nested/empty"])
        with ydb_client_session(ydb_database).checkout() as session:
            session.execute_scheme("CREATE TABLE `source/orders` (key Uint64, PRIMARY KEY (key));")
            session.execute_scheme("CREATE TABLE `source/nested/history` (key Uint64, PRIMARY KEY (key));")
            session.execute_scheme("CREATE TOPIC `source/nested/inbox`;")
            session.transaction().execute("UPSERT INTO `source/nested/history` (key) VALUES (42u);", commit_tx=True)

        def copy(*flags):
            return run_ydb_cli_command(
                node, ydb_database, ["scheme", "cp", "-r", *flags, "source", "target"], check_exit_code=False,
            )

        driver = ydb_client(ydb_database)
        driver.wait(timeout=10, fail_fast=True)
        for args, reason in [
            (["cp", "source", "target"], b"Use --recursive"),
            (["cp", "-r", "source", "source/nested"], b"own subtree"),
        ]:
            invalid = run_ydb_cli_command(node, ydb_database, ["scheme", *args], check_exit_code=False)
            assert invalid.exit_code != 0 and reason in invalid.std_err
        rejected = copy()
        assert rejected.exit_code != 0
        assert b"source/nested/inbox" in rejected.std_err
        assert b"topic" in rejected.std_err.lower() and b"not supported yet" in rejected.std_err
        assert b"--best-effort" in rejected.std_err
        assert not rejected.std_out
        assert "target" not in [entry.name for entry in driver.scheme_client.list_directory(ydb_database).children]

        partial = copy("--best-effort")
        assert partial.exit_code != 0
        assert b"Skipped:" in partial.std_err and b"source/nested/inbox" in partial.std_err
        assert b"Copied:" in partial.std_out and b"target/orders" in partial.std_out
        nested = driver.scheme_client.list_directory(f"{ydb_database}/target/nested")
        assert {entry.name for entry in nested.children} == {"empty", "history"}

        with ydb_client_session(ydb_database).checkout() as session:
            session.execute_scheme("DROP TOPIC `source/nested/inbox`;")
        execute_ydb_cli_command(node, ydb_database, ["scheme", "cp", "-r", "source", "target"])
        assert not driver.scheme_client.list_directory(f"{ydb_database}/target/source/nested/empty").children
        with ydb_client_session(ydb_database).checkout() as session:
            rows = session.transaction().execute("SELECT key FROM `target/source/nested/history`;", commit_tx=True)[0].rows
        assert [row.key for row in rows] == [42]

        execute_ydb_cli_command(node, ydb_database, ["scheme", "mkdir", "empty"])
        execute_ydb_cli_command(node, ydb_database, ["scheme", "cp", "-r", "empty", "empty-copy"])
        assert not driver.scheme_client.list_directory(f"{ydb_database}/empty-copy").children

    def test_relative_database_paths(self, ydb_cluster, ydb_database, ydb_client_session, ydb_client):
        node = ydb_cluster.nodes[1]
        name = ydb_database.rsplit("/", 1)[-1]
        with ydb_client_session(ydb_database).checkout() as session:
            session.execute_scheme(f"CREATE TABLE `{name}` (key Uint64, PRIMARY KEY (key));")
        execute_ydb_cli_command(node, name, ["scheme", "mkdir", "src"])

        for source, target in [
            ("././src", "src/new"),
            ("./src", f"{ydb_database}/src/new"),
            (f"{ydb_database}/src", "./src/new"),
        ]:
            result = run_ydb_cli_command(node, name, ["scheme", "cp", "-r", source, target], check_exit_code=False)
            assert result.exit_code != 0 and b"own subtree" in result.std_err
        driver = ydb_client(ydb_database)
        driver.wait(timeout=10, fail_fast=True)
        scheme = driver.scheme_client
        assert not scheme.list_directory(f"{ydb_database}/src").children

        execute_ydb_cli_command(node, name, ["scheme", "cp", f"{ydb_database}/{name}", "dst"])
        execute_ydb_cli_command(node, name, ["scheme", "rm", "-f", name])
        assert scheme.describe_path(f"{ydb_database}/dst").name == "dst"
        execute_ydb_cli_command(node, name, ["scheme", "rm", "-rf", f"{ydb_database}/dst"])
        assert not {name, "dst"}.intersection(entry.name for entry in scheme.list_directory(ydb_database).children)

    def test_rm_preserves_directory_and_database_guards(self, ydb_cluster, ydb_database, ydb_client_session):
        node = ydb_cluster.nodes[1]
        execute_ydb_cli_command(node, ydb_database, ["scheme", "mkdir", "dir"])
        with ydb_client_session(ydb_database).checkout() as session:
            session.execute_scheme("CREATE TABLE `dir/orders` (key Uint64, PRIMARY KEY (key));")

        for args in [["rm", "dir"], ["rmdir", "dir/orders"], ["rm", "-rf", "."]]:
            rejected = run_ydb_cli_command(node, ydb_database, ["scheme", *args], check_exit_code=False)
            assert rejected.exit_code != 0, args

        execute_ydb_cli_command(node, ydb_database, ["scheme", "rm", "--force", "dir/orders"])
        with open(os.devnull) as no_input:
            execute_ydb_cli_command(node, ydb_database, ["scheme", "rmdir", "-i", "dir"], stdin=no_input)
        execute_ydb_cli_command(node, ydb_database, ["scheme", "describe", "dir"])
        execute_ydb_cli_command(node, ydb_database, ["scheme", "rmdir", "dir"])

        execute_ydb_cli_command(node, ydb_database, ["scheme", "mkdir", "dir"])
        execute_ydb_cli_command(node, ydb_database, ["scheme", "mkdir", "dir/nested"])
        with ydb_client_session(ydb_database).checkout() as session:
            session.execute_scheme("CREATE TABLE `dir/nested/orders` (key Uint64, PRIMARY KEY (key));")
        execute_ydb_cli_command(node, ydb_database, ["scheme", "rm", "-rf", "dir"])
        missing = run_ydb_cli_command(node, ydb_database, ["scheme", "describe", "dir"], check_exit_code=False)
        assert missing.exit_code != 0

    @pytest.mark.parametrize("recursive", [False, True], ids=["table", "directory"])
    def test_rm_prompts_by_default(self, ydb_cluster, ydb_database, ydb_client_session, recursive):
        node = ydb_cluster.nodes[1]
        execute_ydb_cli_command(node, ydb_database, ["scheme", "mkdir", "dir"])
        with ydb_client_session(ydb_database).checkout() as session:
            session.execute_scheme("CREATE TABLE `dir/orders` (key Uint64, PRIMARY KEY (key));")

        args = ["scheme", "rm", "-r", "dir"] if recursive else ["scheme", "rm", "dir/orders"]
        target = args[-1]
        cli_args = ["--endpoint", f"grpc://{node.host}:{node.grpc_port}", "--database", ydb_database, *args]

        def answer(value):
            with pexpect.spawn(ydb_bin(), cli_args, encoding="utf-8", timeout=15, env={**os.environ, "TERM": "xterm"}) as child:
                child.expect_exact("[y/N]")
                child.send(value + "\r")
                BaseInteractiveTest.close_interactive(child)

        with open(os.devnull) as no_input:
            execute_ydb_cli_command(node, ydb_database, args, stdin=no_input)
        answer("n")
        execute_ydb_cli_command(node, ydb_database, ["scheme", "describe", "dir/orders"])

        answer("y")
        missing = run_ydb_cli_command(node, ydb_database, ["scheme", "describe", target], check_exit_code=False)
        assert missing.exit_code != 0

    def test_rm_interactive_keeps_declined_subtree(self, ydb_cluster, ydb_database, ydb_client_session, ydb_client):
        node = ydb_cluster.nodes[1]
        with ydb_client_session(ydb_database).checkout() as session:
            for name in ("keep", "remove"):
                session.execute_scheme(f"CREATE TABLE `dir/{name}` (key Uint64, PRIMARY KEY (key));")

        args = ["--endpoint", f"grpc://{node.host}:{node.grpc_port}", "--database", ydb_database.rsplit("/", 1)[-1],
                "scheme", "rm", "-ri", "dir"]
        with pexpect.spawn(ydb_bin(), args, encoding="utf-8", timeout=15, env={**os.environ, "TERM": "xterm"}) as child:
            for _ in range(2):
                keep = child.expect_exact(["dir/keep'", "dir/remove'"]) == 0
                child.expect_exact("[y/N]")
                child.send("n\r" if keep else "y\r")
            BaseInteractiveTest.close_interactive(child)
        driver = ydb_client(ydb_database)
        driver.wait(timeout=10, fail_fast=True)
        scheme = driver.scheme_client
        assert [entry.name for entry in scheme.list_directory(f"{ydb_database}/dir").children] == ["keep"]

    def test_chown_descendants(self, ydb_cluster, ydb_database, ydb_client_session, ydb_client):
        node = ydb_cluster.nodes[1]
        execute_ydb_cli_command(node, ydb_database, ["scheme", "mkdir", "dir"])
        execute_ydb_cli_command(node, ydb_database, ["scheme", "mkdir", "dir/nested"])
        with ydb_client_session(ydb_database).checkout() as session:
            session.execute_scheme("CREATE USER newowner;")
            session.execute_scheme("CREATE TABLE `dir/nested/orders` (key Uint64, PRIMARY KEY (key));")

        driver = ydb_client(ydb_database)
        driver.wait(timeout=10, fail_fast=True)
        execute_ydb_cli_command(node, ydb_database, ["scheme", "permissions", "chown", "dir", "newowner"])
        assert driver.scheme_client.describe_path(f"{ydb_database}/dir").owner == "newowner"
        assert driver.scheme_client.describe_path(f"{ydb_database}/dir/nested").owner != "newowner"
        output = execute_ydb_cli_command(
            node, ydb_database, ["-v", "scheme", "permissions", "chown", "--recursive", "dir", "newowner"],
        )
        paths = [f"{ydb_database}/{path}" for path in ["dir", "dir/nested", "dir/nested/orders"]]
        assert output.splitlines() == paths
        assert all(driver.scheme_client.describe_path(path).owner == "newowner" for path in paths)
