import json
import os

import pexpect

from hamcrest import assert_that, contains_inanyorder, only_contains
import pytest

import yatest

from ydb.public.api.protos.ydb_status_codes_pb2 import StatusIds
from ydb.tests.functional.ydb_cli.ydb_cli_helpers import ydb_bin
from ydb.tests.functional.ydb_cli.ydb_cli_interactive_helpers import BaseInteractiveTest
from ydb.tests.library.common.wait_for import wait_for

CLUSTER_CONFIG = dict(
    extra_feature_flags=["enable_external_data_sources", "enable_schema_secrets", "enable_backup_service"],
    disabled_feature_flags=["enable_system_names_protection"],
    extra_grpc_services=["keyvalue"],
    enable_resource_pools=True,
    query_service_config=dict(
        available_external_data_sources=["ObjectStorage"]
    ))


def execute_ydb_cli_command(node, database, args, stdin=None):
    execution = yatest.common.execute(
        [ydb_bin(), "--endpoint", f"grpc://{node.host}:{node.grpc_port}", "--database", database] + args, stdin=stdin
    )
    return execution.std_out.decode("utf-8")


def create_table(session, table):
    session.execute_scheme(
        f"""
        CREATE TABLE `{table}` (key Int, value Utf8, PRIMARY KEY(key));
        """
    )


def create_view(session, view, query="SELECT 42"):
    session.execute_scheme(
        f"""
        CREATE VIEW `{view}` WITH security_invoker = TRUE AS {query};
        """
    )


def create_secret(session, secret):
    session.execute_scheme(
        f"""
        CREATE SECRET `{secret}` WITH (value = 'synthetic-value');
        """
    )


def create_external_data_source(session, external_data_source):
    session.execute_scheme(
        f"""
        CREATE EXTERNAL DATA SOURCE `{external_data_source}` WITH (
            SOURCE_TYPE="ObjectStorage",
            LOCATION="192.168.1.1:8123",
            AUTH_METHOD="NONE"
        );
        """
    )


def create_external_table(session, external_table, external_data_source):
    session.execute_scheme(
        f"""
        CREATE EXTERNAL TABLE `{external_table}` (
            key Utf8 NOT NULL,
            value Utf8 NOT NULL
        ) WITH (
            DATA_SOURCE="{external_data_source}",
            VALIDATE="false",
            LOCATION="folder",
            FORMAT="csv_with_names",
            COMPRESSION="gzip"
        );
        """
    )


class TestRecursiveRemove:
    @pytest.fixture(autouse=True, scope="function")
    def init_test(self, tmp_path):
        self.tmp_path = tmp_path

    @pytest.mark.parametrize(
        "create_object", [create_view, create_external_data_source], ids=["view", "external_data_source"],
    )
    def test_backtick_in_name(self, ydb_cluster, ydb_database, ydb_client, ydb_client_session, create_object):
        scheme = ydb_client(ydb_database).scheme_client
        with ydb_client_session(ydb_database).checkout() as session:
            create_object(session, "objects/quoted``name")
        assert [child.name for child in scheme.list_directory(f"{ydb_database}/objects").children] == ["quoted`name"]

        execute_ydb_cli_command(
            ydb_cluster.nodes[1], ydb_database, ["scheme", "rmdir", "--recursive", "--force", "objects"]
        )
        assert "objects" not in [child.name for child in scheme.list_directory(ydb_database).children]

    @pytest.mark.parametrize(
        "path,volume", [(".", "volume"), ("volumes", "volumes/nested/volume")],
        ids=["database_root", "nested_directory"],
    )
    def test_solomon_volumes(self, ydb_cluster, ydb_database, ydb_client, path, volume):
        driver = ydb_client(ydb_database)
        driver.wait(timeout=10, fail_fast=True)
        if "/" in volume:
            driver.scheme_client.make_directory(f"{ydb_database}/{volume.rsplit('/', 1)[0]}")
        response = ydb_cluster.kv_client.create_tablets(1, f"{ydb_database}/{volume}")
        assert response.operation.status == StatusIds.SUCCESS, response
        entry = json.loads(execute_ydb_cli_command(
            ydb_cluster.nodes[1], ydb_database,
            ["scheme", "ls", "--format", "json", f"{ydb_database}/{volume}"],
        ))
        assert entry == {"type": "solomon-volume", "path": "volume"}
        execute_ydb_cli_command(
            ydb_cluster.nodes[1], ydb_database, ["scheme", "rmdir", "--recursive", "--force", path]
        )
        remaining = json.loads(execute_ydb_cli_command(
            ydb_cluster.nodes[1], ydb_database, ["scheme", "ls", "--format", "json", "."],
        ))
        assert_that(
            [child["path"] for child in remaining],
            only_contains(".metadata", ".sys"),
        )

    def test_resource_pools(self, ydb_cluster, ydb_database, ydb_client, ydb_client_session):
        driver = ydb_client(ydb_database)
        with ydb_client_session(ydb_database).checkout() as session:
            session.execute_scheme("CREATE RESOURCE POOL test_pool WITH (concurrent_query_limit = 1);")
        pools = f"{ydb_database}/.metadata/workload_manager/pools"
        assert "test_pool" in [child.name for child in driver.scheme_client.list_directory(pools).children]
        execute_ydb_cli_command(
            ydb_cluster.nodes[1], ydb_database,
            ["scheme", "rmdir", "--recursive", "--force", f"{pools}/test_pool"],
        )
        assert "test_pool" not in [child.name for child in driver.scheme_client.list_directory(pools).children]

    @pytest.mark.parametrize("with_backup", [False, True], ids=["empty", "populated"])
    def test_backup_collections(self, ydb_cluster, ydb_database, ydb_client, ydb_client_session, with_backup):
        driver = ydb_client(ydb_database)
        driver.wait(timeout=10, fail_fast=True)
        collections = f"{ydb_database}/.backups/collections"
        with ydb_client_session(ydb_database).checkout() as session:
            create_table(session, "source")
            session.transaction().execute(
                'UPSERT INTO source (key, value) VALUES (1, "retained");', commit_tx=True,
            )
            session.execute_scheme(
                f"CREATE BACKUP COLLECTION `{collections}/test_collection` "
                f"(TABLE `{ydb_database}/source`) WITH (STORAGE = 'cluster');"
            )
        entries = json.loads(execute_ydb_cli_command(
            ydb_cluster.nodes[1], ydb_database, ["scheme", "ls", "--format", "json", collections],
        ))
        assert entries == [{"type": "backup-collection", "path": "test_collection"}]
        if with_backup:
            backup = json.loads(execute_ydb_cli_command(
                ydb_cluster.nodes[1], ydb_database,
                ["sql", "--script", "BACKUP `test_collection`;", "--format", "json-unicode"],
            ))
            operation_id = f"ydb://fullbackup/14?id={backup['operation_id']}"

            def backup_is_complete():
                status = execute_ydb_cli_command(ydb_cluster.nodes[1], ydb_database, ["operation", "get", operation_id])
                header, row, *_ = [
                    [cell.strip() for cell in line.split("│")[1:-1]]
                    for line in status.splitlines() if line.startswith("│")
                ]
                operation = dict(zip(header, row))
                if operation["ready"] == "false":
                    return False
                assert operation == {"id": operation_id, "ready": "true", "status": "SUCCESS", "progress": "Done"}
                return True

            assert wait_for(backup_is_complete, timeout_seconds=60), f"Backup {operation_id} did not complete"

            snapshots = driver.scheme_client.list_directory(f"{collections}/test_collection").children
            assert len(snapshots) == 1
            snapshot_path = f"{collections}/test_collection/{snapshots[0].name}"
            assert [child.name for child in driver.scheme_client.list_directory(snapshot_path).children] == ["source"]

            node = ydb_cluster.nodes[1]
            command = ["--endpoint", f"grpc://{node.host}:{node.grpc_port}", "--database", ydb_database, "scheme", "rm"]
            refused = yatest.common.execute(
                [ydb_bin(), *command, "-f", f"{collections}/test_collection"], check_exit_code=False,
            )
            assert refused.exit_code != 0
            assert b"--recursive" in refused.std_err
            assert [child.name for child in driver.scheme_client.list_directory(snapshot_path).children] == ["source"]

            # Declining a table must protect its ancestors, even if a subsequent
            # confirmation would have allowed DROP BACKUP COLLECTION to cascade.
            args = [*command, "-ri", f"{collections}/test_collection"]
            with pexpect.spawn(ydb_bin(), args, encoding="utf-8", timeout=15, env={**os.environ, "TERM": "xterm"}) as child:
                child.expect_exact("[y/N]")
                child.send("n\rn\ry\r")
                BaseInteractiveTest.close_interactive(child)
            assert [child.name for child in driver.scheme_client.list_directory(snapshot_path).children] == ["source"]

        node = ydb_cluster.nodes[1]
        removal = yatest.common.execute(
            [ydb_bin(), "--endpoint", f"grpc://{node.host}:{node.grpc_port}", "--database", ydb_database,
             "scheme", "rmdir", "--recursive", "--force", collections],
        )
        assert b"Couldn't delete path" not in removal.std_err, removal.std_err.decode("utf-8")
        assert not driver.scheme_client.list_directory(f"{ydb_database}/.backups").children
        assert driver.scheme_client.describe_path(f"{ydb_database}/source").name == "source"
        with ydb_client_session(ydb_database).checkout() as session:
            rows = session.transaction().execute("SELECT key, value FROM source;", commit_tx=True)[0].rows
        assert [(row.key, row.value) for row in rows] == [(1, "retained")]

    @pytest.mark.parametrize(
        "path,secret", [(".", "secret"), ("secrets", "secrets/nested/secret")],
        ids=["database_root", "nested_directory"],
    )
    def test_secrets(self, ydb_cluster, ydb_database, ydb_client, ydb_client_session, path, secret):
        database_path = ydb_database
        driver = ydb_client(database_path)
        session_pool = ydb_client_session(database_path)
        with session_pool.checkout() as session:
            create_secret(session, secret)
            execute_ydb_cli_command(
                ydb_cluster.nodes[1], database_path, ["scheme", "rmdir", "--recursive", "--force", path]
            )
            assert_that(
                [child.name for child in driver.scheme_client.list_directory(database_path).children],
                only_contains(".metadata", ".sys"),
            )

    @pytest.mark.parametrize(
        "path", [".", "~backup_root"], ids=["database_root", "backup_directory"],
    )
    def test_tilde_names(self, ydb_cluster, ydb_database, ydb_client, ydb_client_session, path):
        database_path = ydb_database
        driver = ydb_client(database_path)
        session_pool = ydb_client_session(database_path)
        prefix = "" if path == "." else f"{path}/"
        with session_pool.checkout() as session:
            create_table(session, f"{prefix}~table")
            create_table(session, f"{prefix}~dir/~nested/~table")
            create_table(session, f"{prefix}~backup_12345/~nested/~table")
            create_table(session, f"{prefix}export-12345/nested/table")
            driver.scheme_client.make_directory(f"{database_path}/{prefix}~empty")
            driver.scheme_client.make_directory(f"{database_path}/{prefix}~backup_empty")
            driver.scheme_client.make_directory(f"{database_path}/{prefix}export-empty")
            execute_ydb_cli_command(
                ydb_cluster.nodes[1], database_path, ["scheme", "rmdir", "--recursive", "--force", path]
            )
            assert_that(
                [child.name for child in driver.scheme_client.list_directory(database_path).children],
                only_contains(".metadata", ".sys"),
            )

    def test_system_name_prefixes(self, ydb_cluster, ydb_database, ydb_client, ydb_client_session):
        database_path = ydb_database
        driver = ydb_client(database_path)
        session_pool = ydb_client_session(database_path)
        system_directories = [".sys_health", ".metadata_user", ".tmp_user", ".backups_user"]
        with session_pool.checkout() as session:
            for directory in system_directories:
                create_table(session, f"{directory}/table")
            expected_entries = [child.name for child in driver.scheme_client.list_directory(database_path).children]
            create_table(session, "ordinary/nested/table")
            execute_ydb_cli_command(
                ydb_cluster.nodes[1], database_path, ["scheme", "rmdir", "--recursive", "--force", "."]
            )
            assert_that(
                [child.name for child in driver.scheme_client.list_directory(database_path).children],
                contains_inanyorder(*expected_entries),
            )
            for directory in system_directories:
                session.describe_table(f"{database_path}/{directory}/table")

    def test_cleanup_progress_in_terminal(self, ydb_cluster, ydb_database, ydb_client_session):
        node = ydb_cluster.nodes[1]
        with ydb_client_session(ydb_database).checkout() as session:
            for path in ("old/events", "old/totals", "current/events"):
                create_table(session, path)

        # The final count includes both tables and the directory itself.
        args = [
            "-e", f"grpc://{node.host}:{node.grpc_port}", "-d", ydb_database,
            "scheme", "rmdir", "--force", "--recursive", "--in-flight", "2", "old",
        ]
        with pexpect.spawn(ydb_bin(), args, encoding="utf-8", dimensions=(24, 120), timeout=60) as cli:
            cli.expect_exact("100%")
            cli.expect_exact("3 / 3")
            cli.expect(pexpect.EOF)
        assert cli.exitstatus == 0
        remaining = json.loads(execute_ydb_cli_command(node, ydb_database, ["scheme", "ls", "-R", "--format", "json", "."]))
        paths = {entry["path"] for entry in remaining}
        assert "current/events" in paths and "old" not in paths, paths

    def test_confirm_archive_removal(self, ydb_cluster, ydb_database, ydb_client_session):
        node = ydb_cluster.nodes[1]

        def scheme(*args, answers=None):
            command = ["scheme", *args]
            if answers is None:
                return execute_ydb_cli_command(node, ydb_database, command)
            path = self.tmp_path / "answers"
            path.write_text(answers)
            with path.open("rb") as stdin:
                return execute_ydb_cli_command(node, ydb_database, command, stdin=stdin)

        with ydb_client_session(ydb_database).checkout() as session:
            session.execute_scheme("""
                CREATE TABLE `archive/daily` (day Date NOT NULL, total Int64, PRIMARY KEY (day))
                PARTITION BY HASH(day) WITH (STORE = COLUMN);
            """)

        # A request for table statistics on the enclosing directory should point
        # out the mistake and still report the directory's permissions.
        directory = yatest.common.execute([
            ydb_bin(), "--endpoint", f"grpc://{node.host}:{node.grpc_port}", "--database", ydb_database,
            "scheme", "describe", "archive", "--permissions", "--stats", "--partition-boundaries",
        ])
        assert b"<dir> archive" in directory.std_out and b"Effective permissions:" in directory.std_out
        assert b"not a table" in directory.std_err and b"partition-boundaries" in directory.std_err
        assert b'"stats"' in directory.std_err and b"have no effect" in directory.std_err

        # Decline the default, single prompt. Both the directory and its table must survive.
        scheme("rmdir", "-r", "archive", answers="\n")
        description = scheme("describe", "archive/daily", "--stats")
        assert "<column-table> daily" in description and "Approximate number of rows:" in description
        columns = [line.split("│")[1:-1] for line in description.splitlines() if line.startswith("│")]
        assert [(row[0].strip(), row[3].strip()) for row in columns[1:3]] == [("day", "K0"), ("total", "")]

        # Approve only the table, leaving its parent in place for the next export.
        scheme("rmdir", "-ri", "archive", answers="yes\nno\n")
        assert json.loads(scheme("ls", "archive", "--format", "json")) == []

        scheme("rmdir", "-I", "archive", answers="no\n")
        assert "archive" in scheme("ls", ".").split()
        scheme("rmdir", "-I", "archive", answers="yes\n")
        assert "archive" not in scheme("ls", ".").split()

    def test_various_scheme_objects(self, ydb_cluster, ydb_database, ydb_client, ydb_client_session):
        database_path = ydb_database
        driver = ydb_client(database_path)
        session_pool = ydb_client_session(database_path)
        with session_pool.checkout() as session:
            create_table(session, "workspace/table")
            create_view(session, "workspace/views/view")
            create_secret(session, "workspace/secret")
            create_secret(session, "workspace/secrets/nested/secret")
            create_external_data_source(session, "workspace/externals/data_source")
            create_external_table(session, "workspace/externals/table", "workspace/externals/data_source")
            response = ydb_cluster.kv_client.create_tablets(1, f"{database_path}/workspace/volume")
            assert response.operation.status == StatusIds.SUCCESS, response

            # Inventory the workspace before removing it, including nested objects
            # and table metadata, without depending on concurrent listing order.
            inventory = json.loads(execute_ydb_cli_command(
                ydb_cluster.nodes[1], database_path,
                ["scheme", "ls", "-R", "-m", "-l", "--format", "json", "workspace"],
            ))
            expected_entries = {
                "table": "table",
                "views": "dir",
                "views/view": "view",
                "secret": "secret",
                "secrets": "dir",
                "secrets/nested": "dir",
                "secrets/nested/secret": "secret",
                "externals": "dir",
                "externals/data_source": "external-data-source",
                "externals/table": "external-table",
                "volume": "solomon-volume",
            }
            assert len(inventory) == len(expected_entries)
            assert {entry["path"]: entry["type"] for entry in inventory} == expected_entries
            # The line-oriented listing groups names by directory. Two different
            # objects named "table" must still resolve to distinct paths.
            listing = execute_ydb_cli_command(
                ydb_cluster.nodes[1], database_path, ["scheme", "ls", "-R", "-1", "workspace"],
            )
            paths = []
            for block in listing.strip().split("\n\n"):
                heading, *names = block.splitlines()
                directory = heading.removesuffix(":")
                paths.extend(name if directory == "./" else f"{directory}/{name}" for name in names)
            assert sorted(paths) == sorted(expected_entries), listing
            assert all(isinstance(entry["owner"], str) for entry in inventory)
            table_entry = next(entry for entry in inventory if entry["path"] == "table")
            for field in ("size", "created", "modified"):
                assert isinstance(table_entry[field], int) and table_entry[field] >= 0, table_entry

            execute_ydb_cli_command(
                ydb_cluster.nodes[1], database_path, ["scheme", "rmdir", "--recursive", "--force", "."]
            )
            assert_that(
                [child.name for child in driver.scheme_client.list_directory(database_path).children],
                only_contains(".metadata", ".sys"),
            )

    @pytest.mark.parametrize("in_flight", [1, 16, 64])
    def test_nested_directories(self, ydb_cluster, ydb_database, ydb_client, ydb_client_session, in_flight):
        database_path = ydb_database
        driver = ydb_client(database_path)
        session_pool = ydb_client_session(database_path)
        with session_pool.checkout() as session:
            for directory in ["a", "a/b", "a/b/c", "a/d"]:
                for i in range(5):
                    create_table(session, f"{directory}/table_{i}")
            create_external_data_source(session, "a/b/c/externals/data_source")
            create_external_table(session, "external_table", "a/b/c/externals/data_source")
            execute_ydb_cli_command(
                ydb_cluster.nodes[1],
                database_path,
                ["scheme", "rmdir", "--recursive", "--force", "--in-flight", str(in_flight), "."],
            )
            assert_that(
                [child.name for child in driver.scheme_client.list_directory(database_path).children],
                only_contains(".metadata", ".sys"),
            )
