# -*- coding: utf-8 -*-

from ydb.tests.functional.ydb_cli.ydb_cli_helpers import ydb_bin as backup_bin, BaseCliTestWithDatabase
from ydb.tests.library.common.wait_for import retry_assertions
from ydb.tests.library.harness.kikimr_config import KikimrConfigGenerator
from ydb.tests.library.harness.kikimr_runner import KiKiMR
from ydb.tests.oss.ydb_sdk_import import ydb

from email.utils import parsedate_to_datetime
from hamcrest import assert_that, is_, contains_inanyorder, has_items, equal_to
import enum
import json
import logging
import os
import pytest

import yatest

logger = logging.getLogger(__name__)


def upsert_simple(session, full_path):
    path, table = os.path.split(full_path)
    session.transaction().execute(
        """
        PRAGMA TablePathPrefix("{0}");
        UPSERT INTO {1} (`id`, `number`, `string`, `fixed_point`) VALUES (2, 6,  "pen",       CAST("2.4" AS Decimal(22,9)));
        UPSERT INTO {1} (`id`,           `string`, `fixed_point`) VALUES (3,     "pineapple", CAST("3.5" AS Decimal(22,9)));
        UPSERT INTO {1} (`id`, `number`,          `fixed_point`) VALUES (5, 12,              CAST("512.6" AS Decimal(22,9)));
        UPSERT INTO {1} (`id`, `number`, `string`             ) VALUES (7, 15, "pen"          );
        """.format(path, table),
        commit_tx=True,
    )


def output_path(*args):
    path = os.path.join(yatest.common.output_path(), *args)
    os.makedirs(path, exist_ok=False)
    return path


def list_to_string(arr, formatter=lambda x: x):
    string = "{"
    needsComma = False
    for x in arr:
        if needsComma:
            string += ", "
        needsComma = True
        string += formatter(x)
    string += "}"
    return string


def columns_to_string(columns):
    return list_to_string(columns, lambda col: col.name + ":" + str(col.type.item).strip())


def permissions_to_string(permissions):
    return list_to_string(permissions, lambda p: p.subject + ":" + str(p.permission_names))


def sort_permissions(permissions):
    for permission in permissions:
        permission.permission_names = sorted(permission.permission_names)
    return sorted(permissions, key=lambda p: p.subject)


def create_table_with_data(session, path, not_null=False):
    path = "/Root/" + path
    session.create_table(
        path,
        ydb.TableDescription()
        .with_column(ydb.Column("id", ydb.PrimitiveType.Uint32 if not_null else ydb.OptionalType(ydb.PrimitiveType.Uint32)))
        .with_column(ydb.Column("number", ydb.OptionalType(ydb.PrimitiveType.Uint64)))
        .with_column(ydb.Column("string", ydb.OptionalType(ydb.PrimitiveType.String)))
        .with_column(ydb.Column("fixed_point", ydb.OptionalType(ydb.DecimalType())))
        .with_primary_keys("id")
    )

    upsert_simple(session, path)


def modify_permissions(scheme_client, path):
    path = "/Root/" + path
    scheme_client.modify_permissions(
        path,
        ydb.ModifyPermissionsSettings()
        .grant_permissions(
            "alice", (
                "ydb.generic.read",
                "ydb.generic.write",
            )
        )
        .grant_permissions(
            "bob", (
                "ydb.generic.read",
            )
        )
        .change_owner("eve")
    )


def are_tables_the_same(session, scheme_client, path_left, path_right, check_data=True):
    if not are_tables_descriptions_the_same(session, path_left, path_right):
        return False

    if not are_permissions_the_same_for_two_paths(scheme_client, path_left, path_right):
        return False

    if check_data:
        return is_data_the_same(session, path_left, path_right)

    return True


def are_tables_descriptions_the_same(session, path_left, path_right):
    table_desc_left = session.describe_table(path_left)
    table_desc_right = session.describe_table(path_right)
    if (
        sorted(table_desc_left.columns, key=lambda x: x.name) != sorted(table_desc_right.columns, key=lambda x: x.name)
            or table_desc_left.primary_key != table_desc_right.primary_key):
        left_cols = columns_to_string(table_desc_left.columns)
        left_pk = list_to_string(table_desc_left.primary_key)
        right_cols = columns_to_string(table_desc_right.columns)
        right_pk = list_to_string(table_desc_right.primary_key)
        logging.debug("Tables descriptions (is not the same)!" +
                      "\npath_left# " + path_left + " has columns# " + left_cols + " primary_key# " + left_pk +
                      "\npath_right# " + path_right + " has columns# " + right_cols + " primary_key# " + right_pk)
        return False
    return True


def is_data_the_same(session, path_left, path_right):
    table_it_left = session.read_table(path_left, ordered=True)
    table_it_right = session.read_table(path_right, ordered=True)
    left_rows = []
    right_rows = []
    processed_rows = 0
    while True:
        if len(left_rows) == 0:
            try:
                left_rows = next(table_it_left).rows
            except StopIteration:
                if len(right_rows) == 0:
                    return True
                else:
                    logging.debug(path_left + " is shorter than " + path_right + " processed# " + str(processed_rows) +
                                  " len(right_rows)#" + str(len(right_rows)))
                    return False
        if len(right_rows) == 0:
            try:
                right_rows = next(table_it_right).rows
            except StopIteration:
                if len(left_rows) == 0:
                    return True
                else:
                    logging.debug(path_right + " is shorter than " + path_left + " processed# " + str(processed_rows) +
                                  " len(left_rows)#" + str(len(left_rows)))
                    return False

        rows_to_process = min(len(left_rows), len(right_rows))
        for i in range(rows_to_process):
            if left_rows[i] != right_rows[i]:
                logging.debug(str(left_rows[i]) + " != " + str(right_rows[i]))
                return False
        processed_rows += rows_to_process
        left_rows = left_rows[rows_to_process:]
        right_rows = right_rows[rows_to_process:]


def are_permissions_the_same(permissions_string_left, owner_left, permissions_string_right, owner_right):
    if owner_left != owner_right or permissions_string_left != permissions_string_right:
        logging.debug("Permissions (are not the same)!" +
                      "\nleft object has owner# " + owner_left +
                      " permissions# " + permissions_string_left +
                      "\nright object has owner# " + owner_right +
                      " permissions# " + permissions_string_right)
        return False
    return True


def are_permissions_the_same_for_two_paths(scheme_client, path_left, path_right):
    path_left_desc = scheme_client.describe_path(path_left)
    path_right_desc = scheme_client.describe_path(path_right)

    path_left_permissions = permissions_to_string(sort_permissions(path_left_desc.permissions))
    path_right_permsissions = permissions_to_string(sort_permissions(path_right_desc.permissions))

    return are_permissions_the_same(path_left_permissions, path_left_desc.owner, path_right_permsissions, path_right_desc.owner)


def _topic_codec_sort_key(codec):
    return int(codec)


def _topic_compare_value(value):
    if isinstance(value, dict):
        return tuple(sorted((k, _topic_compare_value(v)) for k, v in value.items()))
    if isinstance(value, (list, tuple, set)):
        normalized = tuple(_topic_compare_value(v) for v in value)
        try:
            return tuple(sorted(normalized))
        except TypeError:
            return normalized
    if isinstance(value, enum.Enum):
        return int(value)
    return value


def _topic_extra_public_attrs(obj, excluded_names):
    extra_attrs = []
    for attr_name in dir(obj):
        if attr_name.startswith("_") or attr_name in excluded_names:
            continue
        try:
            attr_value = getattr(obj, attr_name)
        except Exception:
            continue
        if callable(attr_value):
            continue
        extra_attrs.append((attr_name, _topic_compare_value(attr_value)))
    return tuple(sorted(extra_attrs))


def _topic_consumer_compare_key(consumer):
    return (
        consumer.name,
        consumer.important,
        consumer.read_from,
        tuple(sorted(_topic_codec_sort_key(x) for x in consumer.supported_codecs)),
        tuple(sorted(consumer.attributes.items())),
        _topic_extra_public_attrs(
            consumer,
            {
                "name",
                "important",
                "read_from",
                "supported_codecs",
                "attributes",
            },
        ),
    )


def topic_description_compare_key(desc):
    user_attrs = tuple(sorted((k, v) for k, v in desc.attributes.items() if not k.startswith("_")))
    consumers = tuple(sorted(_topic_consumer_compare_key(c) for c in desc.consumers))
    partitions = tuple(
        sorted(
            (
                p.partition_id,
                p.active,
                tuple(sorted(p.child_partition_ids)),
                tuple(sorted(p.parent_partition_ids)),
            )
            for p in desc.partitions
        )
    )
    ap = desc.auto_partitioning_settings
    ap_key = None
    if ap is not None:
        ap_key = (
            ap.strategy,
            ap.stabilization_window,
            ap.down_utilization_percent,
            ap.up_utilization_percent,
        )
    mm = desc.metering_mode
    mm_key = int(mm) if mm is not None else None
    return (
        desc.min_active_partitions,
        desc.max_active_partitions,
        desc.partition_count_limit,
        desc.retention_period,
        desc.retention_storage_mb,
        tuple(sorted(_topic_codec_sort_key(c) for c in desc.supported_codecs)),
        desc.partition_write_speed_bytes_per_second,
        desc.partition_write_burst_bytes,
        user_attrs,
        consumers,
        partitions,
        mm_key,
        ap_key,
    )


def are_topic_descriptions_equivalent(driver, path_left, path_right):
    left = driver.topic_client.describe_topic(path_left, include_stats=False)
    right = driver.topic_client.describe_topic(path_right, include_stats=False)
    return topic_description_compare_key(left) == topic_description_compare_key(right)


@enum.unique
class ListMode(enum.IntEnum):
    DIRS = 0,
    FILES = 1,


def fs_recursive_list(prefix, mode=ListMode.DIRS, path=""):
    paths = []
    full_path = os.path.join(prefix, path)
    logger.debug("prefix# " + prefix + " path# " + path)
    for item in os.listdir(full_path):
        item_path = os.path.join(full_path, item)
        if os.path.isdir(item_path):
            if mode == ListMode.DIRS:
                paths.append(os.path.join(path, item))
            paths += fs_recursive_list(prefix, mode, os.path.join(path, item))
        elif os.path.isfile(item_path):
            if mode == ListMode.FILES:
                paths.append(os.path.join(path, item))
    return paths


def is_system_object(object):
    return object.name.startswith(".")


class BaseTestBackupInFiles(BaseCliTestWithDatabase):
    @classmethod
    def get_cluster_configurator(cls):
        return KikimrConfigGenerator(extra_feature_flags=["enable_resource_pools", "enable_topic_message_level_parallelism"])

    @pytest.fixture(autouse=True, scope='class')
    @classmethod
    def set_test_name(cls, request):
        cls.test_name = request.node.name

    @classmethod
    def create_backup(cls, path, expected_dirs, check_data, additional_args=[]):
        backup_files_dir = output_path(cls.test_name, "backup_files_dir_" + path.replace("/", "_"))
        execution = yatest.common.execute(
            [
                backup_bin(),
                "--verbose",
                "--endpoint", "grpc://localhost:%d" % cls.cluster.nodes[1].grpc_port,
                "--database", "/Root",
                "tools", "dump",
                "--path", os.path.join('/Root', path),
                "--output", backup_files_dir
            ] +
            additional_args
        )

        logger.debug("std_out:\n" + execution.std_out.decode('utf-8'))
        fs_recursive_list(backup_files_dir)
        logger.debug("fs_recursive_list(backup_files_dir)# " + str(fs_recursive_list(backup_files_dir)))
        logger.debug("expected_dirs# " + str(expected_dirs))

        assert_that(
            fs_recursive_list(backup_files_dir),
            has_items(*expected_dirs)
        )

        for _dir in expected_dirs:
            if check_data:
                assert_that(
                    os.listdir(backup_files_dir + "/" + _dir),
                    contains_inanyorder("data_00.csv", "scheme.pb", "permissions.pb")
                )
            else:
                assert_that(
                    os.listdir(backup_files_dir + "/" + _dir),
                    has_items("scheme.pb", "permissions.pb")
                )

        return backup_files_dir

    def scheme_listdir(self, path):
        return [
            child.name
            for child in self.driver.scheme_client.list_directory(path).children
            if not is_system_object(child)
        ]

    def create_user(self, user, password="password"):
        yatest.common.execute(
            [
                backup_bin(),
                "--verbose",
                "--endpoint", "grpc://localhost:%d" % self.cluster.nodes[1].grpc_port,
                "--database", "/Root",
                "yql",
                "--script", f"CREATE USER {user} PASSWORD '{password}'",
            ]
        )

    def create_users(self):
        self.create_user("alice")
        self.create_user("bob")
        self.create_user("eve")


class TestDumpColumnExpressions(BaseCliTestWithDatabase):
    column_definitions = {
        "STORED": "generated_stored Int32 GENERATED ALWAYS AS (value + 1) STORED",
        "VIRTUAL": "generated_virtual Int32 GENERATED ALWAYS AS (value + 1) VIRTUAL",
        "DEFAULT": "default_value Uint64 DEFAULT RandomNumber(1) * 0ul + 42ul",
    }

    @classmethod
    def get_cluster_configurator(cls):
        return KikimrConfigGenerator(extra_feature_flags=[
            "enable_generated_stored", "enable_generated_virtual", "enable_default_from_expression",
        ])

    @staticmethod
    def assert_dump_rejected(result, table_path, expression_kinds, backup_files_dir):
        expression_type = "DEFAULT expressions" if "DEFAULT" in expression_kinds else "generated columns"
        assert result.exit_code != 0, result.stdout
        assert "UNSUPPORTED" in result.stderr, result.stderr
        assert f"exporting tables with {expression_type} is not supported" in result.stderr, result.stderr
        assert table_path in result.stderr, result.stderr
        assert not os.path.exists(backup_files_dir)

    @pytest.mark.parametrize(
        "expression_kinds",
        [("STORED",), ("VIRTUAL",), ("STORED", "VIRTUAL"), ("DEFAULT",)],
        ids=["stored", "virtual", "stored_and_virtual", "default_expression"],
    )
    @pytest.mark.parametrize(
        "dump_options",
        [[], ["--consistency-level", "table"], ["--avoid-copy"], ["--scheme-only"]],
        ids=["database_copy", "table_copy", "avoid_copy", "scheme_only"],
    )
    def test_dump_rejects_column_expressions(self, expression_kinds, dump_options):
        table_name = "_".join(("column_expressions", *expression_kinds, *dump_options)).replace("-", "_").lower()
        table_path = f"/Root/{table_name}"
        expression_columns = ",\n".join(self.column_definitions[kind] for kind in expression_kinds)
        self.execute_ydb_cli_command(["sql", "-s", f"""
            CREATE TABLE `{table_name}` (
                key Uint32 NOT NULL,
                value Int32,
                {expression_columns},
                PRIMARY KEY (key)
            );
        """])
        self.execute_ydb_cli_command([
            "sql", "-s", f"UPSERT INTO `{table_name}` (key, value) VALUES (1, 42);",
        ])
        self.execute_ydb_cli_command(["scheme", "describe", table_path])

        backup_files_dir = yatest.common.output_path(table_name + "_dump")
        result = self.execute_ydb_cli_command([
            "tools", "dump", "--path", table_path, "--output", backup_files_dir,
        ] + dump_options, check_exit_code=False)

        self.assert_dump_rejected(result, table_path, expression_kinds, backup_files_dir)

    @pytest.mark.parametrize("expression_kind", ["STORED", "VIRTUAL", "DEFAULT"])
    @pytest.mark.parametrize(
        "dump_options",
        [[], ["--consistency-level", "table"]],
        ids=["database_copy", "table_copy"],
    )
    def test_dump_validates_directory_before_copying(self, expression_kind, dump_options):
        folder_name = "_".join(("validate_before_copy", expression_kind, *dump_options)).replace("-", "_").lower()
        folder_path = f"/Root/{folder_name}"
        table_path = f"{folder_path}/nested/expressions"
        self.driver.scheme_client.make_directory(folder_path)
        self.driver.scheme_client.make_directory(f"{folder_path}/nested")
        session = self.driver.table_client.session().create()
        create_table_with_data(session, f"{folder_name}/regular")
        # The nested table is visited after the regular table, regardless of
        # the order in which ListDirectory returns the root's children.
        self.execute_ydb_cli_command(["sql", "-s", f"""
            CREATE TABLE `{table_path}` (
                key Uint32 NOT NULL,
                value Int32,
                {self.column_definitions[expression_kind]},
                PRIMARY KEY (key)
            );
        """])
        root_children_before = {child.name for child in self.driver.scheme_client.list_directory("/Root").children}

        backup_files_dir = yatest.common.output_path(folder_name + "_dump")
        result = self.execute_ydb_cli_command([
            "-vv", "tools", "dump", "--path", folder_path, "--output", backup_files_dir,
        ] + dump_options, check_exit_code=False)

        self.assert_dump_rejected(result, table_path, (expression_kind,), backup_files_dir)
        assert "Copy table" not in result.stderr, result.stderr
        root_children_after = {child.name for child in self.driver.scheme_client.list_directory("/Root").children}
        assert root_children_after == root_children_before

    @pytest.mark.parametrize(
        "dump_options",
        [[], ["--consistency-level", "table"], ["--avoid-copy"], ["--scheme-only"]],
        ids=["database_copy", "table_copy", "avoid_copy", "scheme_only"],
    )
    def test_dump_accepts_serial_and_literal_defaults(self, dump_options):
        table_name = "_".join(("default_columns", *dump_options)).replace("-", "_").lower()
        self.execute_ydb_cli_command(["sql", "-s", f"""
            CREATE TABLE `{table_name}` (
                id Serial,
                value Int32 DEFAULT 42,
                payload String,
                PRIMARY KEY (id)
            );
        """])
        self.execute_ydb_cli_command([
            "sql", "-s", f"INSERT INTO `{table_name}` (payload) VALUES ('value');",
        ])

        backup_files_dir = yatest.common.output_path(table_name + "_dump")
        self.execute_ydb_cli_command([
            "tools", "dump", "--path", f"/Root/{table_name}", "--output", backup_files_dir,
        ] + dump_options)

        table_backup_dir = os.path.join(backup_files_dir, table_name)
        assert os.path.isfile(os.path.join(table_backup_dir, "scheme.pb"))
        data_file = os.path.join(table_backup_dir, "data_00.csv")
        if "--scheme-only" in dump_options:
            assert not os.path.exists(data_file)
        else:
            assert os.path.getsize(data_file) > 0

    @pytest.mark.parametrize("expression_kind", ["STORED", "VIRTUAL", "DEFAULT"])
    @pytest.mark.parametrize(
        "dump_options",
        [[], ["--consistency-level", "table"], ["--avoid-copy"], ["--scheme-only"]],
        ids=["database_copy", "table_copy", "avoid_copy", "scheme_only"],
    )
    def test_dump_skips_omitted_column_expressions(self, expression_kind, dump_options):
        folder_name = "_".join(("omitted_expressions", expression_kind, *dump_options)).replace("-", "_").lower()
        folder_path = f"/Root/{folder_name}"
        self.driver.scheme_client.make_directory(folder_path)
        self.execute_ydb_cli_command(["sql", "-s", f"""
            CREATE TABLE `{folder_path}/omitted` (
                key Uint32 NOT NULL,
                value Int32,
                {self.column_definitions[expression_kind]},
                PRIMARY KEY (key)
            );
        """])
        session = self.driver.table_client.session().create()
        session.alter_table(f"{folder_path}/omitted", alter_attributes={"__omit_backup": "true"})
        create_table_with_data(session, f"{folder_name}/included")

        backup_files_dir = yatest.common.output_path(folder_name + "_dump")
        self.execute_ydb_cli_command([
            "tools", "dump", "--path", folder_path, "--output", backup_files_dir,
        ] + dump_options)

        assert os.listdir(backup_files_dir) == ["included"]
        assert os.path.isfile(os.path.join(backup_files_dir, "included", "scheme.pb"))
        if "--scheme-only" not in dump_options:
            assert os.path.isfile(os.path.join(backup_files_dir, "included", "data_00.csv"))

    @pytest.mark.parametrize("expression_kind", ["STORED", "VIRTUAL", "DEFAULT"])
    def test_dump_changefeed_of_table_with_column_expression(self, expression_kind):
        table_path = f"/Root/expression_changefeed_{expression_kind.lower()}"
        self.execute_ydb_cli_command(["sql", "-s", f"""
            CREATE TABLE `{table_path}` (
                key Uint32 NOT NULL,
                value Int32,
                {self.column_definitions[expression_kind]},
                PRIMARY KEY (key)
            );
        """])
        self.execute_ydb_cli_command(["sql", "-s", f"""
            ALTER TABLE `{table_path}` ADD CHANGEFEED feed WITH (MODE = 'UPDATES', FORMAT = 'JSON');
        """])

        backup_files_dir = yatest.common.output_path(f"changefeed_{expression_kind.lower()}_dump")
        self.execute_ydb_cli_command([
            "tools", "dump", "--path", f"{table_path}/feed", "--output", backup_files_dir,
        ])

        assert os.listdir(backup_files_dir) == ["feed"]
        assert sorted(os.listdir(os.path.join(backup_files_dir, "feed"))) == ["create_topic.pb", "permissions.pb"]


class TestBackupSingle(BaseTestBackupInFiles):
    def test_single_table_backup(self):
        session = self.driver.table_client.session().create()
        # Create table
        path = "table"
        create_table_with_data(session, path)

        # Backup table
        self.create_backup(path, [path], False)

        assert_that(
            [child.name for child in self.driver.scheme_client.list_directory("/Root").children],
            contains_inanyorder("table", ".metadata", ".sys")
        )


class TestBackupSingleNotNull(BaseTestBackupInFiles):
    def test_single_table_backup(self):
        session = self.driver.table_client.session().create()
        # Create table
        path = "table"
        create_table_with_data(session, path, True)

        # Backup table
        self.create_backup(path, [path], False)

        assert_that(
            [child.name for child in self.driver.scheme_client.list_directory("/Root").children],
            contains_inanyorder("table", ".metadata", ".sys")
        )


class TestBackupTildeDirectories(BaseTestBackupInFiles):
    @classmethod
    def get_cluster_configurator(cls):
        configurator = super().get_cluster_configurator()
        configurator.yaml_config["feature_flags"]["enable_system_names_protection"] = False
        return configurator

    @pytest.mark.parametrize("consistency_level", ["database", "table"])
    def test_backup_restore(self, consistency_level):
        session = self.driver.table_client.session().create()
        folder = f"folder_{consistency_level}"
        source_path = f"/Root/{folder}"
        user_directories = ["~my_directory", "~backup", "user~backup_12345"]
        excluded_directories = [
            "~backup_12345", "export-12345", ".sys_health", ".metadata_user", ".tmp_user", ".backups_user", ".backups"
        ]
        table_paths = ["table"] + [f"{directory}/table" for directory in user_directories]
        self.driver.scheme_client.make_directory(source_path)
        for directory in user_directories + excluded_directories:
            self.driver.scheme_client.make_directory(f"{source_path}/{directory}")
        for path in table_paths + [f"{directory}/table" for directory in excluded_directories]:
            create_table_with_data(session, f"{folder}/{path}")
        root_entries = [child.name for child in self.driver.scheme_client.list_directory("/Root").children]

        backup_files_dir = self.create_backup(folder, table_paths, True, ["--consistency-level", consistency_level])

        assert_that(fs_recursive_list(backup_files_dir), contains_inanyorder(*(user_directories + table_paths)))
        for directory in excluded_directories:
            assert_that(
                is_data_the_same(session, f"{source_path}/table", f"{source_path}/{directory}/table"),
                is_(True)
            )
        assert_that(
            [child.name for child in self.driver.scheme_client.list_directory("/Root").children],
            contains_inanyorder(*root_entries)
        )

        restored_path = f"/Root/restored_{consistency_level}"
        self.execute_ydb_cli_command(["tools", "restore", "--path", restored_path, "--input", backup_files_dir])
        assert_that(
            [child.name for child in self.driver.scheme_client.list_directory(restored_path).children],
            contains_inanyorder("table", *user_directories)
        )
        for path in table_paths:
            assert_that(
                are_tables_the_same(session, self.driver.scheme_client, f"{source_path}/{path}", f"{restored_path}/{path}"),
                is_(True)
            )


class TestBaseSingleFromDifPlaces(BaseTestBackupInFiles):
    def test_single_table_backup_from_different_places(self):
        session = self.driver.table_client.session().create()
        # Create table
        self.driver.scheme_client.make_directory(
            '/Root/folder'
        )
        self.driver.scheme_client.make_directory(
            '/Root/folder/sub_folder'
        )
        tables_paths = [
            "first",
            "second",
            "folder/third",
            "folder/fourth",
            "folder/sub_folder/fifth",
        ]

        for path in tables_paths:
            create_table_with_data(session, path)

        # Backup table
        for path in tables_paths:
            _, table_name = os.path.split(path)
            self.create_backup(path, [table_name], True)


class TestRecursiveNonConsistent(BaseTestBackupInFiles):
    def test_recursive_table_backup_from_different_places(self):
        session = self.driver.table_client.session().create()
        # Create table
        self.driver.scheme_client.make_directory(
            '/Root/folder'
        )
        self.driver.scheme_client.make_directory(
            '/Root/folder/sub_folder'
        )
        tables_paths = [
            "first",
            "second",
            "folder/third",
            "folder/fourth",
            "folder/sub_folder/fifth",
        ]

        for path in tables_paths:
            create_table_with_data(session, path)

        # Backup all tables from Root recursively
        self.create_backup("/Root", tables_paths, True, ["--consistency-level", "table"])

        # Backup single table
        self.create_backup("first", ["first"], True, ["--consistency-level", "table"])
        self.create_backup("folder/third", ["third"], True, ["--consistency-level", "table"])

        # Backup tables from folder recursively
        tables_paths = [
            "third",
            "fourth",
            "sub_folder/fifth",
        ]
        self.create_backup("folder", tables_paths, True, ["--consistency-level", "table"])

        # Backup table from sub_folder recursively
        tables_paths = [
            "fifth",
        ]
        self.create_backup("folder/sub_folder", tables_paths, True, ["--consistency-level", "table"])


class TestRecursiveSchemeOnly(BaseTestBackupInFiles):
    def test_recursive_table_backup_from_different_places(self):
        session = self.driver.table_client.session().create()
        # Create table
        self.driver.scheme_client.make_directory(
            '/Root/folder'
        )
        self.driver.scheme_client.make_directory(
            '/Root/folder/sub_folder'
        )
        tables_paths = [
            "first",
            "second",
            "folder/third",
            "folder/fourth",
            "folder/sub_folder/fifth",
        ]

        for path in tables_paths:
            create_table_with_data(session, path)

        # Backup all tables from Root recursively
        self.create_backup("/Root", tables_paths, False, ["--scheme-only"])

        # Backup single table
        self.create_backup("first", ["first"], False, ["--scheme-only"])
        self.create_backup("folder/third", ["third"], False, ["--scheme-only"])

        # Backup tables from folder recursively
        tables_paths = [
            "third",
            "fourth",
            "sub_folder/fifth",
        ]
        self.create_backup("folder", tables_paths, False, ["--scheme-only"])

        # Backup table from sub_folder recursively
        tables_paths = [
            "fifth",
        ]
        self.create_backup("folder/sub_folder", tables_paths, False, ["--scheme-only"])


class TestRecursiveConsistent(BaseTestBackupInFiles):
    def test_recursive_table_backup_from_different_places(self):
        session = self.driver.table_client.session().create()
        # Create table
        self.driver.scheme_client.make_directory(
            '/Root/folder'
        )
        self.driver.scheme_client.make_directory(
            '/Root/folder/sub_folder'
        )
        tables_paths = [
            "first",
            "second",
            "folder/third",
            "folder/fourth",
            "folder/sub_folder/fifth",
        ]

        for path in tables_paths:
            create_table_with_data(session, path)

        # Backup all tables from Root recursively
        self.create_backup("/Root", tables_paths, True, ["--consistency-level", "database"])

        # Backup single table
        self.create_backup("first", ["first"], True, ["--consistency-level", "database"])
        self.create_backup("folder/third", ["third"], True, ["--consistency-level", "database"])

        # Backup tables from folder recursively
        tables_paths = [
            "third",
            "fourth",
            "sub_folder/fifth",
        ]
        self.create_backup("folder", tables_paths, True, ["--consistency-level", "database"])

        # Backup table from sub_folder recursively
        tables_paths = [
            "fifth",
        ]
        self.create_backup("folder/sub_folder", tables_paths, True, ["--consistency-level", "database"])


class TestSingleBackupRestore(BaseTestBackupInFiles):
    def test_single_table_with_data_backup_restore(self):
        self._test_single_table_with_data_backup_restore_impl(False, False)
        self._test_single_table_with_data_backup_restore_impl(False, True)
        self._test_single_table_with_data_backup_restore_impl(True, False)
        self._test_single_table_with_data_backup_restore_impl(True, True)

    @classmethod
    def _test_single_table_with_data_backup_restore_impl(self, use_bulk_upsert, not_null):
        self.driver.scheme_client.make_directory(
            '/Root/folder'
        )
        postfix = '_bulk_upsert' if use_bulk_upsert else ''
        postfix += '_not_null' if not_null else ''

        session = self.driver.table_client.session().create()

        # Create table and fill with data
        create_table_with_data(session, "folder/table", not_null)

        # Backup table
        backup_files_dir = output_path(self.test_name, 'test_single_table_with_data_backup_restore' + postfix, "backup_files_dir")
        yatest.common.execute(
            [
                backup_bin(),
                "--verbose",
                "--endpoint", "grpc://localhost:%d" % self.cluster.nodes[1].grpc_port,
                "--database", "/Root",
                "tools", "dump",
                "--path", "/Root/folder",
                "--output", backup_files_dir
            ]
        )
        assert_that(
            os.listdir(backup_files_dir),
            is_(["table"])
        )
        assert_that(
            [child.name for child in self.driver.scheme_client.list_directory("/Root").children],
            contains_inanyorder("folder", ".metadata", ".sys")
        )

        # Restore table
        restore_cmd = [
            backup_bin(),
            "--verbose",
            "--endpoint", "grpc://localhost:%d" % self.cluster.nodes[1].grpc_port,
            "--database", "/Root",
            "tools", "restore",
            "--path", "/Root/restored" + postfix,
            "--input", backup_files_dir
        ]
        if use_bulk_upsert:
            restore_cmd.append("--bulk-upsert")
        yatest.common.execute(restore_cmd)

        assert_that(
            [child.name for child in self.driver.scheme_client.list_directory("/Root").children],
            contains_inanyorder("folder", "restored" + postfix, ".metadata", ".sys")
        )
        assert_that(
            [child.name for child in self.driver.scheme_client.list_directory("/Root/restored" + postfix).children],
            is_(["table"])
        )
        assert_that(
            are_tables_the_same(session, self.driver.scheme_client, "/Root/folder/table", "/Root/restored" + postfix + "/table"),
            is_(True)
        )
        session.drop_table("/Root/restored" + postfix + "/table")
        self.driver.scheme_client.remove_directory("/Root/restored" + postfix)


class TestTopicBackupRestore(BaseTestBackupInFiles):
    @classmethod
    def get_cluster_configurator(cls):
        configurator = super().get_cluster_configurator()
        quoting = configurator.yaml_config["pqconfig"]["quoting_config"]
        quoting["partition_read_quota_is_twice_write_quota"] = True
        quoting["max_parallel_consumers_per_partition"] = 2
        return configurator

    def test_topic_backup_restore(self):
        source = "/Root/folder"
        restored = "/Root/restored_topic"
        topic_name = "cli_backup_topic"
        src_topic = f"{source}/{topic_name}"
        dst_topic = f"{restored}/{topic_name}"
        shared_consumer = "consumer_shared_cli"
        self.driver.scheme_client.make_directory(source)
        self.driver.topic_client.create_topic(src_topic, consumers=["consumer_a"], min_active_partitions=2)
        self.execute_ydb_cli_command([
            "topic", "consumer", "add", src_topic, "--consumer", shared_consumer, "--type", "shared",
            "--starting-message-timestamp", "1000000000", "--availability-period", "48h", "--supported-codecs", "raw",
            "--default-processing-timeout", "35m", "--receive-message-wait-time", "18s", "--receive-message-delay", "4s",
            "--max-processing-attempts", "9",
        ])
        src_desc = self.driver.topic_client.describe_topic(src_topic, include_stats=False)
        assert {consumer.name for consumer in src_desc.consumers} == {"consumer_a", shared_consumer}
        src_proto = self.execute_ydb_cli_command([
            "scheme", "describe", src_topic, "--format", "proto-json-base64",
        ])
        assert int(json.loads(src_proto.stdout)["partition_total_read_speed_bytes_per_second"]) > 0

        # Orders publish changes to a feed with a streaming consumer and a shared worker.
        # The shared worker sends poison messages to a persistent topic outside the backup.
        quarantine = "/Root/orders_quarantine"
        self.driver.topic_client.create_topic(quarantine, min_active_partitions=1)
        session = self.driver.table_client.session().create()
        session.execute_scheme(f"CREATE TABLE `{source}/orders` (id Uint64, status Utf8, PRIMARY KEY (id));")
        session.transaction().execute(
            f"UPSERT INTO `{source}/orders` (id, status) VALUES (1, 'pending');", commit_tx=True,
        )
        session.execute_scheme(f"""
            ALTER TABLE `{source}/orders` ADD CHANGEFEED updates WITH (
                FORMAT = 'JSON', MODE = 'NEW_AND_OLD_IMAGES', RETENTION_PERIOD = Interval('PT2H')
            );
        """)
        src_feed = f"{source}/orders/updates"
        dst_feed = f"{restored}/orders/updates"
        self.execute_ydb_cli_command(["topic", "consumer", "add", src_feed, "--consumer", "order_events"])
        self.execute_ydb_cli_command([
            "topic", "consumer", "add", src_feed, "--consumer", "order_worker", "--type", "shared",
            "--max-processing-attempts", "4", "--dlq-queue-name", quarantine,
        ])

        backup_dir = output_path(self.test_name, "topic_backup_files_dir")
        self.execute_ydb_cli_command(["tools", "dump", "--path", source, "--output", backup_dir])
        assert sorted(os.listdir(backup_dir)) == [topic_name, "orders"]
        assert sorted(os.listdir(os.path.join(backup_dir, topic_name))) == ["create_topic.pb", "permissions.pb"]
        with open(os.path.join(backup_dir, topic_name, "create_topic.pb"), encoding="utf-8") as topic_backup:
            assert "partition_total_read_speed_bytes_per_second:" not in topic_backup.read()
        assert sorted(os.listdir(os.path.join(backup_dir, "orders", "updates"))) == [
            "changefeed_description.pb", "topic_description.pb",
        ]

        self.execute_ydb_cli_command(["tools", "restore", "--path", restored, "--input", backup_dir])
        assert set(self.scheme_listdir("/Root")) == {"folder", "restored_topic", "orders_quarantine"}
        assert set(self.scheme_listdir(restored)) == {topic_name, "orders"}
        assert are_permissions_the_same_for_two_paths(self.driver.scheme_client, src_topic, dst_topic)
        assert are_topic_descriptions_equivalent(self.driver, src_topic, dst_topic)
        assert are_topic_descriptions_equivalent(self.driver, src_feed, dst_feed)

        restored_consumer = self.execute_ydb_cli_command([
            "scheme", "describe", f"{dst_topic}/{shared_consumer}",
        ]).stdout
        read_from, = [
            line.removeprefix("Read from: ") for line in restored_consumer.splitlines() if line.startswith("Read from: ")
        ]
        assert parsedate_to_datetime(read_from).timestamp() == 1000000000

        worker = self.execute_ydb_cli_command([
            "topic", "consumer", "describe", dst_feed, "--consumer", "order_worker", "--format", "proto-json-base64",
        ])
        consumer = json.loads(worker.stdout)["consumer"]
        assert consumer["shared_consumer_type"]["dead_letter_policy"] == {
            "enabled": True,
            "condition": {"max_processing_attempts": 4},
            "move_action": {"dead_letter_queue": quarantine},
        }

        session.transaction().execute(
            f"UPDATE `{restored}/orders` SET status = 'shipped' WHERE id = 1;", commit_tx=True,
        )
        with self.driver.topic_client.reader(dst_feed, consumer="order_events") as reader:
            event = json.loads(reader.receive_message(timeout=20).data)
            assert event["key"] == [1]
            assert event["oldImage"]["status"] == "pending"
            assert event["newImage"]["status"] == "shipped"

        for folder in (source, restored):
            session.drop_table(f"{folder}/orders")
            self.driver.topic_client.drop_topic(f"{folder}/{topic_name}")
            self.driver.scheme_client.remove_directory(folder)
        self.driver.topic_client.drop_topic(quarantine)


class TestBackupRestoreInRoot(BaseTestBackupInFiles):
    def test_table_backup_restore_in_root(self):
        self.driver.scheme_client.make_directory(
            '/Root/folder'
        )

        session = self.driver.table_client.session().create()

        # Create table and fill with data
        create_table_with_data(session, "folder/table")

        # Backup table
        backup_files_dir = output_path(self.test_name, 'test_single_table_with_data_backup_restore', "backup_files_dir")
        yatest.common.execute(
            [
                backup_bin(),
                "--verbose",
                "--endpoint", "grpc://localhost:%d" % self.cluster.nodes[1].grpc_port,
                "--database", "/Root",
                "tools", "dump",
                "--path", "/Root/folder",
                "--output", backup_files_dir
            ]
        )
        assert_that(
            os.listdir(backup_files_dir),
            is_(["table"])
        )
        assert_that(
            [child.name for child in self.driver.scheme_client.list_directory("/Root").children],
            contains_inanyorder("folder", ".metadata", ".sys")
        )

        # Restore table
        yatest.common.execute(
            [
                backup_bin(),
                "--verbose",
                "--endpoint", "grpc://localhost:%d" % self.cluster.nodes[1].grpc_port,
                "--database", "/Root",
                "tools", "restore",
                "--path", "/Root/",
                "--input", backup_files_dir
            ]
        )
        assert_that(
            [child.name for child in self.driver.scheme_client.list_directory("/Root").children],
            contains_inanyorder("folder", "table", ".metadata", ".sys")
        )
        assert_that(
            are_tables_the_same(session, self.driver.scheme_client, "/Root/folder/table", "/Root/table"),
            is_(True)
        )


class TestBackupRestoreInRootSchemeOnly(BaseTestBackupInFiles):
    def test_table_backup_restore_in_root_scheme_only(self):
        self.driver.scheme_client.make_directory(
            '/Root/folder'
        )

        session = self.driver.table_client.session().create()

        # Create table and fill with data
        create_table_with_data(session, "folder/table")

        # Backup table
        backup_files_dir = output_path(self.test_name, 'test_single_table_with_data_backup_restore', "backup_files_dir")
        yatest.common.execute(
            [
                backup_bin(),
                "--verbose",
                "--endpoint", "grpc://localhost:%d" % self.cluster.nodes[1].grpc_port,
                "--database", "/Root",
                "tools", "dump",
                "--scheme-only",
                "--path", "/Root/folder",
                "--output", backup_files_dir
            ]
        )
        assert_that(
            os.listdir(backup_files_dir),
            is_(["table"])
        )
        assert_that(
            [child.name for child in self.driver.scheme_client.list_directory("/Root").children],
            contains_inanyorder("folder", ".metadata", ".sys")
        )

        # Restore table
        yatest.common.execute(
            [
                backup_bin(),
                "--verbose",
                "--endpoint", "grpc://localhost:%d" % self.cluster.nodes[1].grpc_port,
                "--database", "/Root",
                "tools", "restore",
                "--path", "/Root/",
                "--input", backup_files_dir
            ]
        )
        assert_that(
            [child.name for child in self.driver.scheme_client.list_directory("/Root").children],
            contains_inanyorder("folder", "table", ".metadata", ".sys")
        )
        assert_that(
            are_tables_the_same(session, self.driver.scheme_client, "/Root/folder/table", "/Root/table", False),
            is_(True)
        )


class TestRestoreDestinationPath(BaseTestBackupInFiles):
    def test_parent_path_component(self, tmp_path):
        scheme = self.driver.scheme_client
        scheme.make_directory("/Root/source")
        scheme.make_directory("/Root/source/child")
        archive = str(tmp_path / "dump")
        self.execute_ydb_cli_command(["tools", "dump", "--path", "source", "--output", archive, "--scheme-only"])
        restore = ["tools", "restore", "--input", archive, "--path"]

        for path in ("../copy", "/Root/old/../copy", "/Root/copy/.."):
            result = self.execute_ydb_cli_command(restore + [path], check_exit_code=False)
            assert result.exit_code != 0, path
            assert "Restore destination must not contain '..' path components" in result.stderr, result.stderr
            assert self.scheme_listdir("/Root") == ["source"], path

        for path, destination in (
            ("./copy", "/Root/copy"),
            ("copy.v2", "/Root/copy.v2"),
            ("copy..v2", "/Root/copy..v2"),
        ):
            self.execute_ydb_cli_command(restore + [path])
            assert self.scheme_listdir(destination) == ["child"], path


class TestIncompleteBackup(BaseTestBackupInFiles):
    def test_incomplete_backup_will_not_be_restored(self):
        self.driver.scheme_client.make_directory('/Root/folder')
        session = self.driver.table_client.session().create()
        create_table_with_data(session, "folder/table")

        backup_files_dir = self.create_backup("folder", ["table"], check_data=True)
        table_backup = os.path.join(backup_files_dir, "table")
        restore = ["tools", "restore", "--path", "/Root/restored", "--import-data"]

        # An interrupted dump can leave a marker in either the folder or a table.
        for incomplete_backup in (backup_files_dir, table_backup):
            marker = os.path.join(incomplete_backup, "incomplete")
            open(marker, "w").close()
            result = self.execute_ydb_cli_command(restore + ["--input", incomplete_backup], check_exit_code=False)
            assert result.exit_code != 0
            assert "There is incomplete file in folder" in result.stderr, result.stderr
            assert self.scheme_listdir("/Root") == ["folder"]
            os.remove(marker)

        # A dump without the marker can still contain a damaged CSV record.
        data_file = os.path.join(table_backup, "data_00.csv")
        with open(data_file, "rb+") as data:
            contents = data.read()
            if not contents.endswith(b"\n"):
                data.write(b"\n")
            data.write(b",truncated-record\n")
        invalid_record_location = f"{data_file}:{len(contents.splitlines()) + 1}"

        restore += ["--input", backup_files_dir]
        result = self.execute_ydb_cli_command(restore, check_exit_code=False)
        assert result.exit_code != 0
        assert f"Invalid data: {invalid_record_location}" in result.stderr, result.stderr
        assert self.scheme_listdir("/Root") == ["folder"]

        result = self.execute_ydb_cli_command(restore + ["--save-partial-result"], check_exit_code=False)
        assert result.exit_code != 0
        assert f"Invalid data: {invalid_record_location}" in result.stderr, result.stderr
        assert self.scheme_listdir("/Root/restored") == ["table"]
        assert are_tables_descriptions_the_same(session, "/Root/folder/table", "/Root/restored/table")
        assert self.scheme_listdir("/Root/folder") == ["table"]

        # Bad keys fail while sorting the dump locally. Report the exact row, not the whole batch.
        with open(data_file, "wb") as data:
            data.write(b"bad-id," + contents.split(b",", 1)[1])
        result = self.execute_ydb_cli_command(restore + ["--replace", "--save-partial-result"], check_exit_code=False)
        assert result.exit_code != 0
        assert "bad-id" in result.stderr and f"{data_file}:1" in result.stderr, result.stderr
        assert f"{data_file}:1-" not in result.stderr, result.stderr
        assert not any(part.rows for part in session.read_table("/Root/restored/table"))

        # A corrupt non-key value passes local key parsing, but the server rejects the batch.
        with open(data_file, "wb") as data:
            data.write(contents.replace(b",6,", b",bad-number,"))
        result = self.execute_ydb_cli_command(restore + ["--replace", "--save-partial-result"], check_exit_code=False)
        assert result.exit_code != 0
        assert "bad-number" in result.stderr, result.stderr
        assert f"{data_file}:1-{len(contents.splitlines())}" in result.stderr, result.stderr
        assert not any(part.rows for part in session.read_table("/Root/restored/table"))


class TestMixedStorageBackupRestore(BaseTestBackupInFiles):
    def test_import_data_restores_event_log_and_daily_totals(self, tmp_path):
        source, target = "/Root/metrics", "/Root/recovered"
        self.driver.scheme_client.make_directory(source)
        with ydb.QuerySessionPool(self.driver, size=1) as pool:
            pool.execute_with_retries(f"""
                CREATE TABLE `{source}/events` (
                    tenant Utf8, recorded_at Timestamp, delta Int64, seq Int32,
                    PRIMARY KEY (tenant, recorded_at, seq)
                ) WITH (PARTITION_AT_KEYS = (("west"u)));
            """)
            pool.execute_with_retries(f"""
                CREATE TABLE `{source}/daily` (
                    day Date NOT NULL, total Int64, PRIMARY KEY (day)
                ) PARTITION BY HASH(day) WITH (STORE = COLUMN);
            """)
            pool.execute_with_retries(f"""
                UPSERT INTO `{source}/events` (tenant, recorded_at, seq, delta) VALUES
                    ("east,1"u, Timestamp("2025-01-01T10:00:00Z"), 1, 10),
                    ("east,1"u, Timestamp("2025-01-01T10:00:00Z"), 2, -3),
                    ("west"u, Timestamp("2025-01-01T10:00:00Z"), NULL, 5);
            """)
            pool.execute_with_retries(f"""
                UPSERT INTO `{source}/daily` (day, total) VALUES (Date("2025-01-01"), 12);
            """)

            backup = str(tmp_path / "metrics")
            self.execute_ydb_cli_command(["tools", "dump", "--path", source, "--output", backup, "--avoid-copy"])
            restore = ["--verbose", "tools", "restore", "--input", backup, "--path", target, "--import-data"]
            oversized = self.execute_ydb_cli_command(restore + ["--upload-batch-bytes", "32MiB"], check_exit_code=False)
            assert oversized.exit_code != 0
            assert "--upload-batch-bytes cannot be larger" in oversized.stderr
            assert self.scheme_listdir("/Root") == ["metrics"]
            result = self.execute_ydb_cli_command(restore + ["--in-flight", "1", "--rps", "100"])
            assert f"{target}/daily" in result.stderr and "falling back to BulkUpsert" in result.stderr, result.stderr

            def read_rows(path, table, order):
                result, = pool.execute_with_retries(f"SELECT * FROM `{path}/{table}` ORDER BY {order};")
                return result.rows

            for table, order in (("events", "tenant, recorded_at, seq"), ("daily", "day")):
                expected = read_rows(source, table, order)
                assert expected and read_rows(target, table, order) == expected


class TestAlterBackupRestore(BaseTestBackupInFiles):
    def test_alter_table_with_data_backup_restore(self):
        self.driver.scheme_client.make_directory(
            '/Root/folder'
        )

        session = self.driver.table_client.session().create()

        # Create table and fill with data
        path = "/Root/folder/table"
        session.create_table(
            path,
            ydb.TableDescription()
            .with_column(ydb.Column("a", ydb.OptionalType(ydb.PrimitiveType.Uint32)))
            .with_column(ydb.Column("b", ydb.OptionalType(ydb.PrimitiveType.String)))
            .with_column(ydb.Column("c", ydb.OptionalType(ydb.PrimitiveType.Uint32)))
            .with_column(ydb.Column("d", ydb.OptionalType(ydb.PrimitiveType.String)))
            .with_column(ydb.Column("e", ydb.OptionalType(ydb.PrimitiveType.Uint32)))
            .with_column(ydb.Column("f", ydb.OptionalType(ydb.PrimitiveType.String)))
            .with_column(ydb.Column("g", ydb.OptionalType(ydb.PrimitiveType.Uint32)))
            .with_column(ydb.Column("h", ydb.OptionalType(ydb.PrimitiveType.String)))
            .with_primary_keys("a")
        )
        prefix, table = os.path.split(path)
        session.transaction().execute(
            """
            PRAGMA TablePathPrefix("{0}");
            UPSERT INTO {1} (a, b, c, d, e, f, g, h) VALUES (5, "b", 5, "b", 5, "b", 5, "b");
            """.format(prefix, table),
            commit_tx=True,
        )
        session.alter_table(
            path,
            [],
            ['b']
        )

        # Backup table
        backup_files_dir = output_path(self.test_name, 'test_single_table_with_data_backup_restore', "backup_files_dir")
        yatest.common.execute(
            [
                backup_bin(),
                "--verbose",
                "--endpoint", "grpc://localhost:%d" % self.cluster.nodes[1].grpc_port,
                "--database", "/Root",
                "tools", "dump",
                "--path", "/Root/folder",
                "--output", backup_files_dir
            ]
        )
        assert_that(
            os.listdir(backup_files_dir),
            is_(["table"])
        )
        assert_that(
            [child.name for child in self.driver.scheme_client.list_directory("/Root").children],
            contains_inanyorder("folder", ".metadata", ".sys")
        )

        # Restore table
        yatest.common.execute(
            [
                backup_bin(),
                "--verbose",
                "--endpoint", "grpc://localhost:%d" % self.cluster.nodes[1].grpc_port,
                "--database", "/Root",
                "tools", "restore",
                "--path", "/Root/restored",
                "--input", backup_files_dir
            ]
        )
        assert_that(
            [child.name for child in self.driver.scheme_client.list_directory("/Root").children],
            contains_inanyorder("folder", "restored", ".metadata", ".sys")
        )
        assert_that(
            [child.name for child in self.driver.scheme_client.list_directory("/Root/restored").children],
            is_(["table"])
        )
        assert_that(
            are_tables_the_same(session, self.driver.scheme_client, "/Root/folder/table", "/Root/restored/table"),
            is_(True)
        )

        # Previewing the old backup after a schema migration must preserve the new column and its data.
        session.execute_scheme("ALTER TABLE `/Root/restored/table` ADD COLUMN note Utf8;")
        session.transaction().execute('UPDATE `/Root/restored/table` SET note = "keep"u WHERE a = 5;', commit_tx=True)
        preview = self.execute_ydb_cli_command([
            "tools", "restore", "--path", "/Root/restored", "--input", backup_files_dir, "--dry-run",
        ], check_exit_code=False)
        assert preview.exit_code != 0
        assert "Columns differ" in preview.stderr and "note" in preview.stderr, preview.stderr
        result, = session.transaction().execute("SELECT note FROM `/Root/restored/table` WHERE a = 5;", commit_tx=True)
        assert [row.note for row in result.rows] == ["keep"]


class BasePermissionsBackupRestore(BaseTestBackupInFiles):
    @staticmethod
    def permissions_by_subject(permissions):
        result = {}
        for permission in permissions:
            result.setdefault(permission.subject, set()).update(permission.permission_names)
        return result

    @staticmethod
    def merge_permissions(*permissions):
        result = {}
        for entries in permissions:
            for subject, names in entries.items():
                result.setdefault(subject, set()).update(names)
        return result

    def assert_permissions(self, path, permissions, effective_permissions, interrupted=False, check_listing=False):
        description = self.driver.scheme_client.describe_path(path)
        assert description.owner == "eve"
        assert self.permissions_by_subject(description.permissions) == permissions
        assert self.permissions_by_subject(description.effective_permissions) == effective_permissions
        assert description.interrupt_permission_inheritance == interrupted

        if check_listing:
            output = self.execute_ydb_cli_command(["scheme", "permissions", "list", path]).stdout
            explicit_output, effective_output = output.split("Effective permissions:", 1)
            owner_output, explicit_output = explicit_output.split("Permissions:", 1)
            assert owner_output.strip() == "Owner: eve"
            inheritance_marker = "Is permission inheritance interrupted: true"
            assert (inheritance_marker in explicit_output) == interrupted
            explicit_output = explicit_output.replace(inheritance_marker, "")

            def parse_permissions(text):
                lines = [line.strip() for line in text.splitlines() if line.strip()]
                assert lines, "Missing permission list"
                if lines == ["none"]:
                    return {}
                result = {}
                for line in lines:
                    subject, names = line.split(":", 1)
                    result.setdefault(subject, set()).update(names.split(","))
                return result

            assert parse_permissions(explicit_output) == permissions
            assert parse_permissions(effective_output) == effective_permissions


class TestPermissionsBackupRestoreSingleTable(BasePermissionsBackupRestore):
    def test_single_table(self):
        self.driver.scheme_client.make_directory("/Root/folder")

        session = self.driver.table_client.session().create()

        # Create table and modify permissions on it
        self.create_users()
        create_table_with_data(session, "folder/table")
        inherited_permissions = self.permissions_by_subject(
            self.driver.scheme_client.describe_path("/Root/folder").effective_permissions
        )
        permissions = {
            "alice": {"ydb.generic.read", "ydb.generic.write"},
            "bob": {"ydb.generic.read"},
        }
        self.execute_ydb_cli_command([
            "scheme", "permissions", "grant", "folder/table", "alice",
            "-p", "ydb.generic.read", "-p", "ydb.generic.write",
        ])
        self.execute_ydb_cli_command([
            "scheme", "permissions", "grant", "/Root/folder/table", "bob", "-p", "ydb.generic.read",
        ])
        self.execute_ydb_cli_command(["scheme", "permissions", "chown", "folder/table", "eve"])
        effective_permissions = self.merge_permissions(inherited_permissions, permissions)
        self.assert_permissions("/Root/folder/table", permissions, effective_permissions, check_listing=True)

        # Backup table
        backup_files_dir = output_path(self.test_name, "test_single_table", "backup_files_dir")
        yatest.common.execute(
            [
                backup_bin(),
                "--verbose",
                "--endpoint", "grpc://localhost:%d" % self.cluster.nodes[1].grpc_port,
                "--database", "/Root",
                "tools", "dump",
                "--path", "/Root/folder",
                "--output", backup_files_dir
            ]
        )
        assert_that(
            os.listdir(backup_files_dir),
            is_(["table"])
        )
        assert_that(
            self.scheme_listdir("/Root"),
            is_(["folder"])
        )

        # Restore table
        restore_cmd = [
            backup_bin(),
            "--verbose",
            "--endpoint", "grpc://localhost:%d" % self.cluster.nodes[1].grpc_port,
            "--database", "/Root",
            "tools", "restore",
            "--path", "/Root/restored",
            "--input", backup_files_dir
        ]
        yatest.common.execute(restore_cmd)

        assert_that(
            self.scheme_listdir("/Root"),
            contains_inanyorder("folder", "restored")
        )
        assert_that(
            self.scheme_listdir("/Root/restored"),
            is_(["table"])
        )
        assert_that(
            are_tables_the_same(session, self.driver.scheme_client, "/Root/folder/table", "/Root/restored/table"),
            is_(True)
        )
        self.assert_permissions("/Root/restored/table", permissions, effective_permissions, check_listing=True)


class TestPermissionsBackupRestoreFolderWithTable(BasePermissionsBackupRestore):
    def test_folder_with_table(self):
        # Create folder and modify permissions on it
        self.create_users()
        self.driver.scheme_client.make_directory("/Root/folder")
        inherited_permissions = self.permissions_by_subject(
            self.driver.scheme_client.describe_path("/Root").effective_permissions
        )
        folder_permissions = {
            "alice": {"ydb.generic.read", "ydb.generic.write"},
            "bob": {"ydb.generic.read"},
        }
        self.execute_ydb_cli_command([
            "scheme", "permissions", "grant", "folder", "alice",
            "-p", "ydb.generic.read", "-p", "ydb.generic.write",
        ])
        self.execute_ydb_cli_command([
            "scheme", "permissions", "grant", "folder", "bob", "-p", "ydb.generic.read",
        ])
        self.execute_ydb_cli_command(["scheme", "permissions", "chown", "folder", "eve"])
        folder_effective_permissions = self.merge_permissions(inherited_permissions, folder_permissions)
        self.assert_permissions("/Root/folder", folder_permissions, folder_effective_permissions)

        session = self.driver.table_client.session().create()

        # Create table and modify permissions on it
        create_table_with_data(session, "folder/table")
        table_permissions = {
            "alice": {"ydb.generic.list"},
            "bob": {"ydb.generic.read", "ydb.generic.write"},
        }
        self.execute_ydb_cli_command([
            "scheme", "permissions", "grant", "folder/table", "alice", "-p", "ydb.generic.list",
        ])
        self.execute_ydb_cli_command([
            "scheme", "permissions", "grant", "folder/table", "bob",
            "-p", "ydb.generic.read", "-p", "ydb.generic.write",
        ])
        self.execute_ydb_cli_command(["scheme", "permissions", "chown", "folder/table", "eve"])
        self.assert_permissions(
            "/Root/folder/table", table_permissions,
            self.merge_permissions(folder_effective_permissions, table_permissions),
        )

        # Bob's import is complete: remove writes, then retain only metadata access.
        self.execute_ydb_cli_command([
            "scheme", "permissions", "revoke", "folder/table", "bob", "-p", "ydb.generic.write",
        ])
        table_permissions["bob"] = {"ydb.generic.read"}
        self.assert_permissions(
            "/Root/folder/table", table_permissions,
            self.merge_permissions(folder_effective_permissions, table_permissions),
        )
        self.execute_ydb_cli_command([
            "scheme", "permissions", "set", "folder/table", "bob", "-p", "ydb.generic.list",
        ])
        table_permissions["bob"] = {"ydb.generic.list"}
        self.assert_permissions(
            "/Root/folder/table", table_permissions,
            self.merge_permissions(folder_effective_permissions, table_permissions),
        )

        # Temporarily isolate the table from the folder's data-access policy.
        self.execute_ydb_cli_command(["scheme", "permissions", "clear-inheritance", "folder/table"])
        self.assert_permissions(
            "/Root/folder/table", table_permissions, table_permissions, interrupted=True, check_listing=True,
        )

        # Return it to the shared policy before backing up the folder.
        self.execute_ydb_cli_command(["scheme", "permissions", "set-inheritance", "folder/table"])
        table_effective_permissions = self.merge_permissions(folder_effective_permissions, table_permissions)
        self.assert_permissions(
            "/Root/folder/table", table_permissions, table_effective_permissions, check_listing=True,
        )

        # A private table in the same folder must stay isolated after restore.
        create_table_with_data(session, "folder/private")
        self.execute_ydb_cli_command(["scheme", "permissions", "chown", "folder/private", "eve"])
        self.execute_ydb_cli_command(["scheme", "permissions", "clear-inheritance", "folder/private"])
        self.assert_permissions("/Root/folder/private", {}, {}, interrupted=True)

        # Backup folder with table
        backup_files_dir = output_path(self.test_name, "test_folder_with_table", "backup_files_dir")
        yatest.common.execute(
            [
                backup_bin(),
                "--verbose",
                "--endpoint", "grpc://localhost:%d" % self.cluster.nodes[1].grpc_port,
                "--database", "/Root",
                "tools", "dump",
                "--path", "/Root",
                "--output", backup_files_dir
            ]
        )
        assert_that(
            self.scheme_listdir("/Root"),
            is_(["folder"])
        )

        # Restore folder with table
        restore_cmd = [
            backup_bin(),
            "--verbose",
            "--endpoint", "grpc://localhost:%d" % self.cluster.nodes[1].grpc_port,
            "--database", "/Root",
            "tools", "restore",
            "--path", "/Root/restored",
            "--input", backup_files_dir
        ]
        yatest.common.execute(restore_cmd)

        assert_that(
            self.scheme_listdir("/Root"),
            contains_inanyorder("folder", "restored")
        )
        assert_that(
            are_permissions_the_same_for_two_paths(self.driver.scheme_client, "/Root/folder/", "/Root/restored/folder/"),
            is_(True)
        )
        assert_that(
            are_tables_the_same(session, self.driver.scheme_client, "/Root/folder/table", "/Root/restored/folder/table"),
            is_(True)
        )
        self.assert_permissions("/Root/restored/folder", folder_permissions, folder_effective_permissions)
        self.assert_permissions(
            "/Root/restored/folder/table", table_permissions, table_effective_permissions,
        )

        private = "/Root/restored/folder/private"
        self.assert_permissions(private, {}, {}, interrupted=True)
        details = self.execute_ydb_cli_command(["scheme", "describe", private, "--permissions"]).stdout
        assert "Owner: eve" in details
        assert "Is permission inheritance interrupted: true" in details

        # Clear the restored table's local permissions without changing its source.
        self.execute_ydb_cli_command(["scheme", "permissions", "clear", "restored/folder/table"])
        self.assert_permissions("/Root/restored/folder/table", {}, folder_effective_permissions, check_listing=True)
        self.assert_permissions("/Root/folder/table", table_permissions, table_effective_permissions)


class TestPermissionsBackupRestoreDontOverwriteOnAlreadyExisting(BaseTestBackupInFiles):
    def test_dont_overwrite_on_already_existing(self):
        # Create folder and modify permissions on it
        self.create_users()
        self.driver.scheme_client.make_directory("/Root/folder")
        modify_permissions(self.driver.scheme_client, "folder")

        session = self.driver.table_client.session().create()

        # Create table and modify permissions on it
        create_table_with_data(session, "folder/table")
        modify_permissions(self.driver.scheme_client, "folder/table")

        # Backup folder with table
        backup_files_dir = output_path(self.test_name, "test_dont_overwrite_on_already_existing", "backup_files_dir")
        yatest.common.execute(
            [
                backup_bin(),
                "--verbose",
                "--endpoint", "grpc://localhost:%d" % self.cluster.nodes[1].grpc_port,
                "--database", "/Root",
                "tools", "dump",
                "--path", "/Root",
                "--output", backup_files_dir
            ]
        )
        assert_that(
            self.scheme_listdir("/Root"),
            is_(["folder"])
        )

        # Recreate table and folder but without permissions and data
        session.drop_table("/Root/folder/table")
        self.driver.scheme_client.remove_directory("/Root/folder")
        self.driver.scheme_client.make_directory("/Root/folder")
        session.create_table(
            "/Root/folder/table",
            ydb.TableDescription()
            .with_column(ydb.Column("id", ydb.OptionalType(ydb.PrimitiveType.Uint32)))
            .with_column(ydb.Column("number", ydb.OptionalType(ydb.PrimitiveType.Uint64)))
            .with_column(ydb.Column("string", ydb.OptionalType(ydb.PrimitiveType.String)))
            .with_column(ydb.Column("fixed_point", ydb.OptionalType(ydb.DecimalType())))
            .with_primary_keys("id")
        )
        assert_that(
            self.scheme_listdir("/Root"),
            is_(["folder"])
        )

        # Restore folder with table in already existing folder and table
        restore_cmd = [
            backup_bin(),
            "--verbose",
            "--endpoint", "grpc://localhost:%d" % self.cluster.nodes[1].grpc_port,
            "--database", "/Root",
            "tools", "restore",
            "--path", "/Root",
            "--input", backup_files_dir
        ]
        yatest.common.execute(restore_cmd)
        assert_that(
            self.scheme_listdir("/Root"),
            is_(["folder"])
        )

        # Restore folder with table one more time in another folder
        restore_cmd = [
            backup_bin(),
            "--verbose",
            "--endpoint", "grpc://localhost:%d" % self.cluster.nodes[1].grpc_port,
            "--database", "/Root",
            "tools", "restore",
            "--path", "/Root/restored",
            "--input", backup_files_dir
        ]
        yatest.common.execute(restore_cmd)

        assert_that(
            self.scheme_listdir("/Root"),
            contains_inanyorder("folder", "restored")
        )

        assert_that(
            are_permissions_the_same_for_two_paths(self.driver.scheme_client, "/Root/folder/", "/Root/restored/folder/"),
            is_(False)
        )
        assert_that(
            are_tables_descriptions_the_same(session, "/Root/folder/table", "/Root/restored/folder/table"),
            is_(True)
        )
        assert_that(
            is_data_the_same(session, "/Root/folder/table", "/Root/restored/folder/table"),
            is_(True)
        )
        assert_that(
            are_permissions_the_same_for_two_paths(self.driver.scheme_client, "/Root/folder/table", "/Root/restored/folder/table"),
            is_(False)
        )


class TestPermissionsBackupRestoreSchemeOnly(BaseTestBackupInFiles):
    def test_scheme_only(self):
        # Create folder and modify permissions on it
        self.create_users()
        self.driver.scheme_client.make_directory("/Root/folder")
        modify_permissions(self.driver.scheme_client, "folder")

        session = self.driver.table_client.session().create()

        # Create table and modify permissions on it
        create_table_with_data(session, "folder/table")
        modify_permissions(self.driver.scheme_client, "folder/table")

        # Backup folder with table
        backup_files_dir = output_path(self.test_name, "test_scheme_only", "backup_files_dir")
        yatest.common.execute(
            [
                backup_bin(),
                "--verbose",
                "--endpoint", "grpc://localhost:%d" % self.cluster.nodes[1].grpc_port,
                "--database", "/Root",
                "tools", "dump",
                "--path", "/Root",
                "--output", backup_files_dir,
                "--scheme-only",
            ]
        )
        assert_that(
            self.scheme_listdir("/Root"),
            is_(["folder"])
        )

        # Restore folder with table
        restore_cmd = [
            backup_bin(),
            "--verbose",
            "--endpoint", "grpc://localhost:%d" % self.cluster.nodes[1].grpc_port,
            "--database", "/Root",
            "tools", "restore",
            "--path", "/Root/restored",
            "--input", backup_files_dir,
        ]
        yatest.common.execute(restore_cmd)

        assert_that(
            self.scheme_listdir("/Root"),
            contains_inanyorder("folder", "restored")
        )
        assert_that(
            are_permissions_the_same_for_two_paths(self.driver.scheme_client, "/Root/folder/", "/Root/restored/folder/"),
            is_(True)
        )
        assert_that(
            are_tables_the_same(session, self.driver.scheme_client, "/Root/folder/table", "/Root/restored/folder/table", False),
            is_(True)
        )


class TestPermissionsBackupRestoreEmptyDir(BaseTestBackupInFiles):
    def test_empty_dir(self):
        # Create empty folder and modify permissions on it
        self.create_users()
        self.driver.scheme_client.make_directory("/Root/folder")
        modify_permissions(self.driver.scheme_client, "folder")

        # Backup folder
        backup_files_dir = output_path(self.test_name, "test_empty_dir", "backup_files_dir")
        yatest.common.execute(
            [
                backup_bin(),
                "--verbose",
                "--endpoint", "grpc://localhost:%d" % self.cluster.nodes[1].grpc_port,
                "--database", "/Root",
                "tools", "dump",
                "--path", "/Root",
                "--output", backup_files_dir
            ]
        )
        assert_that(
            self.scheme_listdir("/Root"),
            is_(["folder"])
        )

        # Restore folder
        restore_cmd = [
            backup_bin(),
            "--verbose",
            "--endpoint", "grpc://localhost:%d" % self.cluster.nodes[1].grpc_port,
            "--database", "/Root",
            "tools", "restore",
            "--path", "/Root/restored",
            "--input", backup_files_dir
        ]
        yatest.common.execute(restore_cmd)

        assert_that(
            self.scheme_listdir("/Root"),
            contains_inanyorder("folder", "restored")
        )
        assert_that(
            are_permissions_the_same_for_two_paths(self.driver.scheme_client, "/Root/folder/", "/Root/restored/folder/"),
            is_(True)
        )


class TestRestoreACLOption(BaseTestBackupInFiles):
    def test_restore_acl_option(self):
        self.driver.scheme_client.make_directory("/Root/folder")

        session = self.driver.table_client.session().create()

        # Create table and modify permissions on it
        self.create_users()
        create_table_with_data(session, "folder/table")
        modify_permissions(self.driver.scheme_client, "folder/table")

        # Backup table
        backup_files_dir = output_path(self.test_name, "test_single_table", "backup_files_dir")
        yatest.common.execute(
            [
                backup_bin(),
                "--verbose",
                "--endpoint", "grpc://localhost:%d" % self.cluster.nodes[1].grpc_port,
                "--database", "/Root",
                "tools", "dump",
                "--path", "/Root/folder",
                "--output", backup_files_dir
            ]
        )
        assert_that(
            os.listdir(backup_files_dir),
            is_(["table"])
        )
        assert_that(
            self.scheme_listdir("/Root"),
            is_(["folder"])
        )

        # Restore table
        restore_cmd = [
            backup_bin(),
            "--verbose",
            "--endpoint", "grpc://localhost:%d" % self.cluster.nodes[1].grpc_port,
            "--database", "/Root",
            "tools", "restore",
            "--path", "/Root/restored",
            "--input", backup_files_dir,
            "--restore-acl", "false"
        ]
        yatest.common.execute(restore_cmd)

        assert_that(
            self.scheme_listdir("/Root"),
            contains_inanyorder("folder", "restored")
        )
        assert_that(
            self.scheme_listdir("/Root/restored"),
            is_(["table"])
        )
        assert_that(
            are_tables_descriptions_the_same(session, "/Root/folder/table", "/Root/restored/table"),
            is_(True)
        )
        assert_that(
            is_data_the_same(session, "/Root/folder/table", "/Root/restored/table"),
            is_(True)
        )
        assert_that(
            are_permissions_the_same_for_two_paths(self.driver.scheme_client, "/Root/folder/table", "/Root/restored/table"),
            is_(False)
        )


class TestRestoreNoData(BaseTestBackupInFiles):
    def test_restore_no_data(self):
        self.driver.scheme_client.make_directory("/Root/folder")

        session = self.driver.table_client.session().create()

        # Create table and modify permissions on it
        self.create_users()
        create_table_with_data(session, "folder/table")
        modify_permissions(self.driver.scheme_client, "folder/table")

        # Backup table
        backup_files_dir = output_path(self.test_name, "test_single_table", "backup_files_dir")
        yatest.common.execute(
            [
                backup_bin(),
                "--verbose",
                "--endpoint", "grpc://localhost:%d" % self.cluster.nodes[1].grpc_port,
                "--database", "/Root",
                "tools", "dump",
                "--path", "/Root/folder",
                "--output", backup_files_dir
            ]
        )
        assert_that(
            os.listdir(backup_files_dir),
            is_(["table"])
        )
        assert_that(
            self.scheme_listdir("/Root"),
            is_(["folder"])
        )

        # Restore table
        restore_cmd = [
            backup_bin(),
            "--verbose",
            "--endpoint", "grpc://localhost:%d" % self.cluster.nodes[1].grpc_port,
            "--database", "/Root",
            "tools", "restore",
            "--path", "/Root/restored",
            "--input", backup_files_dir,
            "--restore-data", "false",
        ]
        yatest.common.execute(restore_cmd)

        assert_that(
            self.scheme_listdir("/Root"),
            contains_inanyorder("folder", "restored")
        )
        assert_that(
            self.scheme_listdir("/Root/restored"),
            is_(["table"])
        )
        assert_that(
            are_tables_the_same(session, self.driver.scheme_client, "/Root/folder/table", "/Root/restored/table", False),
            is_(True)
        )
        assert_that(
            is_data_the_same(session, "/Root/folder/table", "/Root/restored/table"),
            is_(False)
        )


class BaseTestClusterBackupInFiles(BaseCliTestWithDatabase):
    @classmethod
    def setup_class(cls):
        cfg = KikimrConfigGenerator(
            extra_feature_flags=[
                "enable_strict_acl_check",
                "enable_strict_user_management",
                "enable_database_admin"
            ],
            domain_login_only=False,
            enforce_user_token_requirement=True,
            default_clusteradmin="root@builtin",
        )
        cfg.yaml_config.setdefault("auth_config", {})["staff_api_user_token"] = cfg.default_clusteradmin
        cls.cluster = cls._start_cluster(cfg)

        cls.database = os.path.join(cls.root_dir, "db1")

        cls.cluster.create_database(
            cls.database,
            storage_pool_units_count={
                'hdd': 1
            },
            timeout_seconds=240,
            token=cls.cluster.config.default_clusteradmin
        )

        cls.database_nodes = cls.cluster.register_and_start_slots(cls.database, count=3)
        cls.cluster.wait_tenant_up(cls.database, cls.cluster.config.default_clusteradmin)

        cls.driver = cls._start_driver(cls.database, ydb.AuthTokenCredentials(cls.cluster.config.default_clusteradmin))

    @classmethod
    def teardown_class(cls):
        cls.cluster.unregister_and_stop_slots(cls.database_nodes)
        super().teardown_class()

    @pytest.fixture(autouse=True, scope='class')
    @classmethod
    def set_test_name(cls, request):
        cls.test_name = request.node.name

    @classmethod
    def create_backup(cls, command, expected_files, output, additional_args=[], token=""):
        backup_files_dir = output_path(cls.test_name, output)
        execution = yatest.common.execute(
            [
                backup_bin(),
                "--verbose",
                "--endpoint", "grpc://localhost:%d" % cls.cluster.nodes[1].grpc_port,
            ]
            + command
            + ["--output", backup_files_dir]
            + additional_args,
            env={"YDB_TOKEN": token}
        )

        list_result = fs_recursive_list(backup_files_dir, ListMode.FILES)

        logger.debug("std_out:\n" + execution.std_out.decode('utf-8'))
        logger.debug("fs_recursive_list(backup_files_dir)# " + str(list_result))
        logger.debug("expected_files# " + str(expected_files))

        assert_that(
            len(list_result),
            equal_to(len(expected_files))
        )

        assert_that(
            list_result,
            has_items(*expected_files)
        )

    @classmethod
    def create_cluster_backup(cls, expected_files, output="backup_files_dir", additional_args=[]):
        cls.create_backup(
            [
                "--database", cls.root_dir,
                "admin", "cluster", "dump",
            ],
            expected_files,
            output,
            additional_args,
            token=cls.cluster.config.default_clusteradmin,
        )

    @classmethod
    def create_database_backup(cls, expected_files, output="backup_files_dir", additional_args=[]):
        cls.create_backup(
            [
                "--database", cls.database,
                "--user", "dbadmin1", "--no-password",
                "admin", "database", "dump",
            ],
            expected_files,
            output,
            additional_args
        )

    @classmethod
    def setup_sample_data(cls):
        pool = ydb.SessionPool(cls.driver)
        with pool.checkout() as session:
            session.execute_scheme("CREATE GROUP people")
            session.execute_scheme("CREATE USER alice PASSWORD '1234'")
            session.execute_scheme("CREATE USER bob PASSWORD '1234'")
            session.execute_scheme("ALTER GROUP people ADD USER alice")
            session.execute_scheme("ALTER GROUP people ADD USER bob")

            session.execute_scheme("CREATE GROUP dbadmins")
            session.execute_scheme("CREATE USER dbadmin1")
            session.execute_scheme("CREATE USER dbadmin2 PASSWORD '1234'")
            session.execute_scheme("ALTER GROUP dbadmins ADD USER dbadmin1")
            session.execute_scheme("ALTER GROUP dbadmins ADD USER dbadmin2")
            session.execute_scheme(f'GRANT "ydb.generic.use" on `{cls.database}` TO dbadmins')

            cls.driver.scheme_client.modify_permissions(
                cls.database,
                ydb.ModifyPermissionsSettings().change_owner("dbadmins")
            )

        create_table_with_data(cls.driver.table_client.session().create(), "db1/table")


class TestClusterBackup(BaseTestClusterBackupInFiles):
    def test_cluster_backup(self):
        self.setup_sample_data()

        self.create_cluster_backup(expected_files=[
            # cluster metadata
            "permissions.pb",
            "create_user.sql",
            "create_group.sql",
            "alter_group.sql",

            # database metadata
            "Root/db1/database.pb",
            "Root/db1/permissions.pb",
            "Root/db1/create_user.sql",
            "Root/db1/create_group.sql",
            "Root/db1/alter_group.sql",
        ])


class TestDatabaseBackup(BaseTestClusterBackupInFiles):
    def test_database_backup(self):
        self.setup_sample_data()

        self.create_database_backup(expected_files=[
            # database metadata
            "database.pb",
            "permissions.pb",
            "create_user.sql",
            "create_group.sql",
            "alter_group.sql",

            # database table
            "table/scheme.pb",
            "table/permissions.pb",
            "table/data_00.csv",

            # system views directory
            ".sys/permissions.pb",

            # system views
            ".sys/auth_effective_permissions/system_view.pb",
            ".sys/auth_effective_permissions/permissions.pb",
            ".sys/auth_group_members/system_view.pb",
            ".sys/auth_group_members/permissions.pb",
            ".sys/auth_groups/system_view.pb",
            ".sys/auth_groups/permissions.pb",
            ".sys/auth_owners/system_view.pb",
            ".sys/auth_owners/permissions.pb",
            ".sys/auth_permissions/system_view.pb",
            ".sys/auth_permissions/permissions.pb",
            ".sys/auth_users/system_view.pb",
            ".sys/auth_users/permissions.pb",
            ".sys/compile_cache_queries/system_view.pb",
            ".sys/compile_cache_queries/permissions.pb",
            ".sys/nodes/system_view.pb",
            ".sys/nodes/permissions.pb",
            ".sys/partition_stats/system_view.pb",
            ".sys/partition_stats/permissions.pb",
            ".sys/query_metrics_one_hour/system_view.pb",
            ".sys/query_metrics_one_hour/permissions.pb",
            ".sys/query_metrics_one_minute/system_view.pb",
            ".sys/query_metrics_one_minute/permissions.pb",
            ".sys/query_sessions/system_view.pb",
            ".sys/query_sessions/permissions.pb",
            ".sys/resource_pool_classifiers/system_view.pb",
            ".sys/resource_pool_classifiers/permissions.pb",
            ".sys/resource_pools/system_view.pb",
            ".sys/resource_pools/permissions.pb",
            ".sys/streaming_queries/system_view.pb",
            ".sys/streaming_queries/permissions.pb",
            ".sys/top_partitions_by_tli_one_hour/system_view.pb",
            ".sys/top_partitions_by_tli_one_hour/permissions.pb",
            ".sys/top_partitions_by_tli_one_minute/system_view.pb",
            ".sys/top_partitions_by_tli_one_minute/permissions.pb",
            ".sys/top_partitions_one_hour/system_view.pb",
            ".sys/top_partitions_one_hour/permissions.pb",
            ".sys/top_partitions_one_minute/system_view.pb",
            ".sys/top_partitions_one_minute/permissions.pb",
            ".sys/top_queries_by_cpu_time_one_hour/system_view.pb",
            ".sys/top_queries_by_cpu_time_one_hour/permissions.pb",
            ".sys/top_queries_by_cpu_time_one_minute/system_view.pb",
            ".sys/top_queries_by_cpu_time_one_minute/permissions.pb",
            ".sys/top_queries_by_duration_one_hour/system_view.pb",
            ".sys/top_queries_by_duration_one_hour/permissions.pb",
            ".sys/top_queries_by_duration_one_minute/system_view.pb",
            ".sys/top_queries_by_duration_one_minute/permissions.pb",
            ".sys/top_queries_by_read_bytes_one_hour/system_view.pb",
            ".sys/top_queries_by_read_bytes_one_hour/permissions.pb",
            ".sys/top_queries_by_read_bytes_one_minute/system_view.pb",
            ".sys/top_queries_by_read_bytes_one_minute/permissions.pb",
            ".sys/top_queries_by_request_units_one_hour/system_view.pb",
            ".sys/top_queries_by_request_units_one_hour/permissions.pb",
            ".sys/top_queries_by_request_units_one_minute/system_view.pb",
            ".sys/top_queries_by_request_units_one_minute/permissions.pb",
            ".sys/udf_modules/system_view.pb",
            ".sys/udf_modules/permissions.pb",
        ])


class BaseTestMultipleClusterBackupInFiles(BaseTestClusterBackupInFiles):
    @classmethod
    def setup_class(cls):
        super().setup_class()

        cfg = KikimrConfigGenerator(
            extra_feature_flags=[
                "enable_strict_acl_check",
                "enable_strict_user_management",
                "enable_database_admin"
            ],
            domain_name="Root2",
            domain_login_only=False,
            enforce_user_token_requirement=True,
            default_clusteradmin="root@builtin",
        )

        cfg.yaml_config.setdefault("auth_config", {})["staff_api_user_token"] = cfg.default_clusteradmin

        cls.restore_cluster = KiKiMR(
            cfg,
            cluster_name="restore_cluster"
        )

        cls.restore_cluster.start()

        cls.restore_root_dir = "/Root2"
        cls.restore_database = os.path.join(cls.restore_root_dir, "db1")
        cls.restore_database_nodes = cls.restore_cluster.register_and_start_slots(
            cls.restore_database,
            count=1
        )

        restore_driver_config = ydb.DriverConfig(
            database=cls.restore_database,
            endpoint="%s:%s" % (
                cls.restore_cluster.nodes[1].host,
                cls.restore_cluster.nodes[1].port
            ),
            credentials=ydb.AuthTokenCredentials(cls.cluster.config.default_clusteradmin),
        )
        cls.restore_driver = ydb.Driver(restore_driver_config)

    @classmethod
    def teardown_class(cls):
        cls.restore_cluster.unregister_and_stop_slots(cls.restore_database_nodes)
        cls.restore_cluster.stop()
        super().teardown_class()

    @classmethod
    def restore(cls, command, input, additional_args=[], token="", check_exit_code=True):
        backup_files_dir = os.path.join(
            yatest.common.output_path(),
            cls.test_name,
            input
        )

        return yatest.common.execute(
            [
                backup_bin(),
                "--verbose",
                "--assume-yes",
                "--endpoint", f"grpc://localhost:{cls.restore_cluster.nodes[1].grpc_port}",
            ]
            + command
            + ["--input", backup_files_dir, "-w", "240s"]
            + additional_args,
            env={"YDB_TOKEN": token},
            check_exit_code=check_exit_code,
        )

    @classmethod
    def restore_cluster_backup(cls, input="backup_files_dir", additional_args=[], check_exit_code=True):
        return cls.restore(
            [
                "--database", cls.restore_root_dir,
                "admin", "cluster", "restore"
            ],
            input,
            additional_args,
            token=cls.restore_cluster.config.default_clusteradmin,
            check_exit_code=check_exit_code,
        )

    @classmethod
    def restore_database_backup(cls, input="backup_files_dir", additional_args=[]):
        cls.restore(
            [
                "--database", cls.restore_database,
                "--user", "dbadmin1", "--no-password",
                "admin", "database", "restore"
            ],
            input,
            additional_args
        )

    @classmethod
    def restored_group_members(cls):
        with ydb.QuerySessionPool(cls.restore_driver, size=1) as pool:
            members, = pool.execute_with_retries(f"""
                SELECT GroupSid, MemberSid FROM `{cls.restore_database}/.sys/auth_group_members`
                WHERE GroupSid IN ("dbadmins"u, "people"u);
            """)
            return {(row.GroupSid, row.MemberSid) for row in members.rows}


class TestClusterBackupRestore(BaseTestMultipleClusterBackupInFiles):
    def test_cluster_backup_restore(self):
        self.setup_sample_data()

        self.create_cluster_backup(expected_files=[
            # cluster metadata
            "permissions.pb",
            "create_user.sql",
            "create_group.sql",
            "alter_group.sql",

            # database metadata
            "Root/db1/database.pb",
            "Root/db1/permissions.pb",
            "Root/db1/create_user.sql",
            "Root/db1/create_group.sql",
            "Root/db1/alter_group.sql",
        ])

        # An interrupted tenant dump must fail the whole command, even when the cluster
        # metadata is complete. Retry the same restore once the copy is complete.
        tenant_dump = os.path.join(yatest.common.output_path(), self.test_name, "backup_files_dir", "Root", "db1")
        marker = os.path.join(tenant_dump, "incomplete")
        open(marker, "w").close()
        failed = self.restore_cluster_backup(check_exit_code=False)
        assert failed.exit_code != 0
        error = failed.std_err.decode("utf-8")
        assert "There is incomplete file in folder" in error and tenant_dump in error, error
        os.remove(marker)
        self.restore_cluster_backup()

        self.restore_cluster.wait_tenant_up(self.restore_database, self.cluster.config.default_clusteradmin)
        self.restore_driver.wait(timeout=10)
        # The cluster dump only includes administrators of the tenant.
        assert self.restored_group_members() == {("dbadmins", "dbadmin1"), ("dbadmins", "dbadmin2")}


class TestDatabaseBackupRestore(BaseTestMultipleClusterBackupInFiles):
    def test_database_backup_restore(self):
        self.setup_sample_data()

        self.create_cluster_backup(output="cluster_backup", expected_files=[
            # cluster metadata
            "permissions.pb",
            "create_user.sql",
            "create_group.sql",
            "alter_group.sql",

            # database metadata
            "Root/db1/database.pb",
            "Root/db1/permissions.pb",
            "Root/db1/create_user.sql",
            "Root/db1/create_group.sql",
            "Root/db1/alter_group.sql",
        ])

        self.create_database_backup(output="database_backup", expected_files=[
            # database metadata
            "database.pb",
            "permissions.pb",
            "create_user.sql",
            "create_group.sql",
            "alter_group.sql",

            # database table
            "table/scheme.pb",
            "table/permissions.pb",
            "table/data_00.csv",

            # system views directory
            ".sys/permissions.pb",

            # system views
            ".sys/auth_effective_permissions/system_view.pb",
            ".sys/auth_effective_permissions/permissions.pb",
            ".sys/auth_group_members/system_view.pb",
            ".sys/auth_group_members/permissions.pb",
            ".sys/auth_groups/system_view.pb",
            ".sys/auth_groups/permissions.pb",
            ".sys/auth_owners/system_view.pb",
            ".sys/auth_owners/permissions.pb",
            ".sys/auth_permissions/system_view.pb",
            ".sys/auth_permissions/permissions.pb",
            ".sys/auth_users/system_view.pb",
            ".sys/auth_users/permissions.pb",
            ".sys/compile_cache_queries/system_view.pb",
            ".sys/compile_cache_queries/permissions.pb",
            ".sys/nodes/system_view.pb",
            ".sys/nodes/permissions.pb",
            ".sys/partition_stats/system_view.pb",
            ".sys/partition_stats/permissions.pb",
            ".sys/query_metrics_one_hour/system_view.pb",
            ".sys/query_metrics_one_hour/permissions.pb",
            ".sys/query_metrics_one_minute/system_view.pb",
            ".sys/query_metrics_one_minute/permissions.pb",
            ".sys/query_sessions/system_view.pb",
            ".sys/query_sessions/permissions.pb",
            ".sys/resource_pool_classifiers/system_view.pb",
            ".sys/resource_pool_classifiers/permissions.pb",
            ".sys/resource_pools/system_view.pb",
            ".sys/resource_pools/permissions.pb",
            ".sys/streaming_queries/system_view.pb",
            ".sys/streaming_queries/permissions.pb",
            ".sys/top_partitions_by_tli_one_hour/system_view.pb",
            ".sys/top_partitions_by_tli_one_hour/permissions.pb",
            ".sys/top_partitions_by_tli_one_minute/system_view.pb",
            ".sys/top_partitions_by_tli_one_minute/permissions.pb",
            ".sys/top_partitions_one_hour/system_view.pb",
            ".sys/top_partitions_one_hour/permissions.pb",
            ".sys/top_partitions_one_minute/system_view.pb",
            ".sys/top_partitions_one_minute/permissions.pb",
            ".sys/top_queries_by_cpu_time_one_hour/system_view.pb",
            ".sys/top_queries_by_cpu_time_one_hour/permissions.pb",
            ".sys/top_queries_by_cpu_time_one_minute/system_view.pb",
            ".sys/top_queries_by_cpu_time_one_minute/permissions.pb",
            ".sys/top_queries_by_duration_one_hour/system_view.pb",
            ".sys/top_queries_by_duration_one_hour/permissions.pb",
            ".sys/top_queries_by_duration_one_minute/system_view.pb",
            ".sys/top_queries_by_duration_one_minute/permissions.pb",
            ".sys/top_queries_by_read_bytes_one_hour/system_view.pb",
            ".sys/top_queries_by_read_bytes_one_hour/permissions.pb",
            ".sys/top_queries_by_read_bytes_one_minute/system_view.pb",
            ".sys/top_queries_by_read_bytes_one_minute/permissions.pb",
            ".sys/top_queries_by_request_units_one_hour/system_view.pb",
            ".sys/top_queries_by_request_units_one_hour/permissions.pb",
            ".sys/top_queries_by_request_units_one_minute/system_view.pb",
            ".sys/top_queries_by_request_units_one_minute/permissions.pb",
            ".sys/udf_modules/system_view.pb",
            ".sys/udf_modules/permissions.pb",
        ])

        self.restore_cluster_backup(input="cluster_backup")

        self.restore_cluster.wait_tenant_up(self.restore_database, self.cluster.config.default_clusteradmin)
        self.restore_driver.wait(timeout=10)

        # The cluster backup only recreates the tenant and its access policy.
        tenant = self.restore_driver.scheme_client.list_directory(self.restore_database)
        assert "table" not in {entry.name for entry in tenant.children}
        self.restore_database_backup(input="database_backup")
        assert self.restored_group_members() == {
            ("dbadmins", "dbadmin1"), ("dbadmins", "dbadmin2"), ("people", "alice"), ("people", "bob"),
        }

        def read_table(driver, database):
            session = driver.table_client.session().create()
            return [row for part in session.read_table(f"{database}/table", ordered=True) for row in part.rows]

        original = read_table(self.driver, self.database)
        assert original and read_table(self.restore_driver, self.restore_database) == original


class TestRestoreReplaceOption(BaseTestBackupInFiles):
    def test_table_replacement(self):
        source = "/Root/workspace"
        destination = "/Root/restoration/point"
        self.driver.scheme_client.make_directory(source)
        with ydb.QuerySessionPool(self.driver, size=1) as pool:
            pool.execute_with_retries(f"""
                CREATE TABLE `{source}/orders` (
                    id Uint64,
                    customer Utf8,
                    amount Uint64,
                    INDEX by_customer GLOBAL ON (customer) COVER (amount),
                    PRIMARY KEY (id)
                ) WITH (
                    PARTITION_AT_KEYS = (1000),
                    AUTO_PARTITIONING_BY_SIZE = DISABLED,
                    AUTO_PARTITIONING_BY_LOAD = DISABLED
                );
            """)
            pool.execute_with_retries(f"""
                UPSERT INTO `{source}/orders` (id, customer, amount) VALUES
                    (2, "Alice", 20), (3, "Alice", 30), (5, "Bob", 50),
                    (1000, "Alice", 100), (1001, "Alice", 110), (1002, "Bob", 120);
            """)
            pool.execute_with_retries(f"""
                PRAGMA TablePathPrefix = '{source}';
                CREATE VIEW `{source}/order_details` WITH security_invoker = TRUE AS
                SELECT id, customer, amount FROM orders;
            """)
            pool.execute_with_retries(f"""
                CREATE VIEW `{source}/alice_orders` WITH security_invoker = TRUE AS
                SELECT id, amount FROM `{source}/order_details` WHERE customer = "Alice"u;
            """)

            def read_alice_orders(path):
                result, = pool.execute_with_retries(f"SELECT id, amount FROM `{path}/alice_orders` ORDER BY id;")
                return [(row.id, row.amount) for row in result.rows]

            # A selective backup missing an intermediate view cannot be restored.
            partial = output_path(self.test_name, "partial")
            self.execute_ydb_cli_command([
                "tools", "dump", "--path", source, "--output", partial, "--exclude", "order_details$",
            ])
            assert sorted(os.listdir(partial)) == ["alice_orders", "orders"]
            result = self.execute_ydb_cli_command([
                "tools", "restore", "--path", destination, "--input", partial,
            ], check_exit_code=False)
            assert result.exit_code != 0
            assert f"{destination}/order_details" in result.stderr, result.stderr
            assert self.scheme_listdir("/Root") == ["workspace"]

            backup_dir = output_path(self.test_name, "backup_files_dir")
            self.execute_ydb_cli_command(["tools", "dump", "--path", source, "--output", backup_dir])
            assert sorted(os.listdir(backup_dir)) == ["alice_orders", "order_details", "orders"]

            restore = [
                "tools", "restore", "--path", "./restoration/point", "--input", backup_dir,
                "--import-data", "--upload-batch-bytes", "32",
            ]
            invalid = self.execute_ydb_cli_command(restore + ["--verify-existence"], check_exit_code=False)
            assert invalid.exit_code != 0
            assert "--verify-existence option must be used together with the --replace" in invalid.stderr
            result = self.execute_ydb_cli_command(restore + ["--dry-run"], check_exit_code=False)
            assert result.exit_code != 0
            assert self.scheme_listdir("/Root") == ["workspace"]

            # Restore data first; a dry run checks that the missing index is reported.
            self.execute_ydb_cli_command(restore + ["--restore-indexes", "false"])
            expected_orders = [(2, 20), (3, 30), (1000, 100), (1001, 110)]
            assert read_alice_orders(destination) == expected_orders

            # The restored view reads the restored table even when it diverges from the source.
            pool.execute_with_retries(f"DELETE FROM `{destination}/orders` WHERE id = 2;")
            result = self.execute_ydb_cli_command(restore + ["--dry-run"], check_exit_code=False)
            assert result.exit_code != 0
            assert "Indexes differ" in result.stderr, result.stderr
            assert read_alice_orders(destination) == expected_orders[1:]
            assert read_alice_orders(source) == expected_orders

            # Replacing a table also recreates the dependent view and its index.
            self.execute_ydb_cli_command(restore + ["--replace", "--verify-existence"])
            session = self.driver.table_client.session().create()
            assert are_tables_the_same(session, self.driver.scheme_client, f"{source}/orders", f"{destination}/orders")
            result, = pool.execute_with_retries(f"""
                SELECT id, amount FROM `{destination}/orders` VIEW by_customer
                WHERE customer = "Alice"u ORDER BY id;
            """)
            assert [(row.id, row.amount) for row in result.rows] == expected_orders
            assert read_alice_orders(destination) == expected_orders

            # A replacement preview must leave a local deletion in place.
            pool.execute_with_retries(f"DELETE FROM `{destination}/orders` WHERE id = 2;")
            self.execute_ydb_cli_command(restore + ["--replace", "--dry-run"])
            assert read_alice_orders(destination) == expected_orders[1:]

            # An old empty-directory marker mixed into a table dump makes replacement ambiguous.
            # Detect it before dropping the live table or any of its dependent views.
            marker = os.path.join(backup_dir, "orders", "empty_dir")
            open(marker, "w").close()
            rejected = self.execute_ydb_cli_command(restore + ["--replace"], check_exit_code=False)
            assert rejected.exit_code != 0
            assert "multiple scheme object definitions" in rejected.stderr, rejected.stderr
            assert read_alice_orders(destination) == expected_orders[1:]
            os.remove(marker)

            self.execute_ydb_cli_command(["scheme", "rmdir", "--force", "--recursive", destination])
            for flags in (["--verify-existence", "--dry-run"], ["--verify-existence"], ["--dry-run"]):
                result = self.execute_ydb_cli_command(restore + ["--replace"] + flags, check_exit_code=False)
                assert result.exit_code != 0
                assert self.scheme_listdir("/Root/restoration") == []

            # A directory reusing the table name must survive a failed replacement.
            self.driver.scheme_client.make_directory(f"{destination}/orders/receipts")
            result = self.execute_ydb_cli_command(restore + ["--replace"], check_exit_code=False)
            assert result.exit_code != 0
            assert "Type mismatch" in result.stderr and f"{destination}/orders" in result.stderr, result.stderr
            assert self.scheme_listdir(destination) == ["orders"]
            assert self.scheme_listdir(f"{destination}/orders") == ["receipts"]
            self.execute_ydb_cli_command(["scheme", "rmdir", "--force", "--recursive", destination])

            self.execute_ydb_cli_command(restore + ["--replace"])
            assert are_tables_the_same(session, self.driver.scheme_client, f"{source}/orders", f"{destination}/orders")
            assert read_alice_orders(destination) == expected_orders


class TestStreamingQueryPathRestore(BaseCliTestWithDatabase):
    @classmethod
    def get_cluster_configurator(cls):
        return KikimrConfigGenerator(
            extra_grpc_services=["replication"],
            table_service_config={"bindings_mode": "BM_DROP"},
            extra_feature_flags=[
                "enable_external_data_sources",
                "enable_streaming_queries",
                "enable_streaming_query_read_from",
                "enable_streaming_query_state_recompute",
                "enable_topics_sql_io_operations",
            ],
            query_service_config={"available_external_data_sources": ["Ydb"]},
            pq_client_service_types=["yandex-query"],
        )

    def dump(self, database_path, directory):
        return self.execute_ydb_cli_command(
            args=["tools", "dump", "--scheme-only", "-p", database_path, "-o", str(directory)]
        )

    def restore(self, directory, database_path, *, options=(), check_exit_code=True):
        return self.execute_ydb_cli_command(
            args=["tools", "restore", "-i", str(directory), "-p", database_path, *options],
            check_exit_code=check_exit_code,
        )

    @staticmethod
    def create_query(pool, path, body):
        pool.execute_with_retries(
            query=f"CREATE STREAMING QUERY `{path}` WITH (RUN = FALSE) AS DO BEGIN\n{body}\nEND DO;"
        )

    @staticmethod
    def archived_body(query_dir):
        sql = (query_dir / "create_streaming_query.sql").read_text()
        header, separator, body = sql.partition(" AS DO BEGIN\n")
        assert separator and body.endswith("\nEND DO;\n"), sql
        assert "RUN" not in header
        return body.removesuffix("\nEND DO;\n")

    def test_replace_preserves_query_when_replication_depends_on_table(self, tmp_path):
        source = "/Root/replace_guard"
        self.driver.scheme_client.make_directory(source)
        for topic in ("input", "output"):
            self.driver.topic_client.create_topic(path=f"{source}/{topic}")

        with ydb.QuerySessionPool(self.driver, size=1) as pool:
            pool.execute_with_retries(f"CREATE TABLE `{source}/t` (k Uint64, PRIMARY KEY (k));")
            self.create_query(
                pool, path=f"{source}/q", body=f"INSERT INTO `{source}/output` SELECT * FROM `{source}/input`;"
            )
            archive = tmp_path / "archive"
            self.dump(source, archive)
            assert (archive / "q" / "create_streaming_query.sql").is_file()
            pool.execute_with_retries(f"""
                CREATE ASYNC REPLICATION `{source}/replication`
                FOR `{source}/t` AS `/Root/replica`
                WITH (CONNECTION_STRING = '{self.grpc_endpoint()}/?database=/Root');
            """)

            def check_replication_source():
                result = self.execute_ydb_cli_command(
                    args=["scheme", "describe", f"{source}/replication", "--stats", "--format", "proto-json-base64"]
                )
                topology = json.loads(result.stdout)
                assert f"{source}/t" in [item["source_path"] for item in topology.get("items", [])], topology

            retry_assertions(check_replication_source, timeout_seconds=60)
            rejected = self.restore(archive, source, options=("--replace",), check_exit_code=False)
            assert rejected.exit_code != 0
            expected = f"Cannot replace the table: {source}/t, because the replication: {source}/replication depends on it."
            assert expected in rejected.stderr, rejected.stderr
            assert {entry.name for entry in self.driver.scheme_client.list_directory(source).children} == {
                "input", "output", "q", "replication", "t",
            }

    def test_relocated_view_preserves_implicit_table_alias(self, tmp_path):
        destination = "/Root/alias_dst"
        self.driver.scheme_client.make_directory(destination)
        with ydb.QuerySessionPool(self.driver, size=1) as pool:
            for directory, key in (("/Root", 1), (destination, 2)):
                for table in ("t", "r"):
                    pool.execute_with_retries(query=f"CREATE TABLE `{directory}/{table}` (k Uint32, PRIMARY KEY (k));")
                    pool.execute_with_retries(query=f"UPSERT INTO `{directory}/{table}` (k) VALUES ({key}u);")

            for scope in ("", "db", "kikimr"):
                name = f"v_alias_{scope}" if scope else "v_alias"
                pragma = f"PRAGMA TablePathPrefix('{scope}', '');" if scope else ""
                pool.execute_with_retries(
                    query=f"{pragma} CREATE VIEW {name} WITH security_invoker = TRUE AS "
                    "SELECT t.k AS k FROM t JOIN `./r` AS b ON t.k = b.k;"
                )
                archive = tmp_path / name
                self.dump(database_path=f"/Root/{name}", directory=archive)
                self.restore(archive, destination)
                rows = pool.execute_with_retries(query=f"SELECT k FROM `{destination}/{name}`;")[0].rows
                assert [row.k for row in rows] == [2]

    def test_relocated_wildcard_join_preserves_dependent_view(self, tmp_path):
        destination = "/Root/join_dst"
        self.driver.scheme_client.make_directory(path=destination)
        with ydb.QuerySessionPool(self.driver, size=1) as pool:
            for directory, key in (("/Root", 1), (destination, 2)):
                for table in ("a", "b"):
                    pool.execute_with_retries(query=f"CREATE TABLE `{directory}/{table}` (k Uint32, PRIMARY KEY (k));")
                    pool.execute_with_retries(query=f"UPSERT INTO `{directory}/{table}` (k) VALUES ({key}u);")

            for scope in ("db", "kikimr"):
                joined = f"joined_{scope}"
                dependent = f"dependent_{scope}"
                pool.execute_with_retries(query=f"""
                    PRAGMA DisableSimpleColumns;
                    PRAGMA TablePathPrefix('{scope}', '');
                    CREATE VIEW {joined} WITH security_invoker = TRUE AS SELECT * FROM a CROSS JOIN b;
                """)
                pool.execute_with_retries(query=f"""
                    CREATE VIEW {dependent} WITH security_invoker = TRUE AS
                    SELECT `a.k` AS x, `b.k` AS y FROM {joined};
                """)
                for name in (joined, dependent):
                    archive = tmp_path / name
                    self.dump(database_path=f"/Root/{name}", directory=archive)
                    self.restore(directory=archive, database_path=destination)
                rows = pool.execute_with_retries(query=f"SELECT * FROM `{destination}/{dependent}`;")[0].rows
                assert [(row.x, row.y) for row in rows] == [(2, 2)]

    def test_relocated_bindings_read_destination_topic(self, tmp_path):
        source = "/Root/bindings_source"
        destination = "/Root/bindings_destination"
        self.driver.scheme_client.make_directory(source)
        self.driver.topic_client.create_topic(path=f"{source}/input")
        self.driver.topic_client.create_topic(path=f"{source}/output", consumers=["verify"])
        with ydb.QuerySessionPool(self.driver, size=1) as pool:
            self.create_query(
                pool, path=f"{source}/q", body=f"INSERT INTO `{source}/output` SELECT * FROM bindings.`{source}/input`;"
            )
            archive = tmp_path / "topics"
            self.dump(source, archive)
            self.restore(archive, destination)
            for directory, message in ((source, "source"), (destination, "destination")):
                with self.driver.topic_client.writer(topic=f"{directory}/input") as writer:
                    writer.write_with_ack(messages=message, timeout=30)
            pool.execute_with_retries(f"ALTER STREAMING QUERY `{destination}/q` SET (RUN = TRUE, READ_FROM = EARLIEST);")
            with self.driver.topic_client.reader(topic=f"{destination}/output", consumer="verify") as reader:
                assert reader.receive_message(timeout=60).data == b"destination"

    def test_nested_directories(self, tmp_path):
        src = "/Root/source/nested"
        dst = "/Root/restored/archive/v2"
        sibling = "/Root/source/shared/topics"
        moved_sibling = "/Root/restored/archive/shared/topics"
        local = f"{src}/topics"
        moved = f"{dst}/topics"
        # Some server versions resolve the slashless TablePathPrefix for topics relative to the database.
        slashless_topic_lookup = f"/Root{local}"
        topic_dirs = (local, sibling, moved_sibling, "/Root/dynamic", f"{dst}/dynamic", slashless_topic_lookup)
        self.driver.scheme_client.make_directory(path=f"{src}/queries")
        for directory in topic_dirs:
            self.driver.scheme_client.make_directory(directory)
            for topic in ("input", "output"):
                self.driver.topic_client.create_topic(path=f"{directory}/{topic}")

        note = f"-- preserve this source path in a comment: {src}"
        predicate = f'WHERE Data != "{src}/topics/input";'
        computed = '$input = "input";\n$output = "output";\nINSERT INTO $output SELECT * FROM $input;'
        dynamic = '$input = "dynamic/input";\n$output = "dynamic/output";\nINSERT INTO $output SELECT * FROM $input;'
        warning_pragma = 'PRAGMA Warning("disable","4510");'
        copy_action = (
            "DEFINE ACTION $copy() AS\n    INSERT INTO `output` SELECT * FROM `input`;\nEND DEFINE;\nDO $copy();"
        )
        cases = {
            "implicit": (
                "USE db;\nINSERT INTO `source/nested/topics/output` SELECT * FROM db.`source/nested/topics/input`;",
                "USE db;\nINSERT INTO `restored/archive/v2/topics/output` SELECT * FROM db.`restored/archive/v2/topics/input`;",
            ),
            "explicit_alias": (
                f"INSERT INTO `{local}/output` SELECT i.Data AS Data FROM `{local}/input` AS i;",
                f"INSERT INTO `{moved}/output` SELECT i.Data AS Data FROM `{moved}/input` AS i;",
            ),
            "sibling_sink": (
                f'{note}\npragma tablepathprefix("{local}");\nINSERT INTO `{sibling}/output` SELECT * FROM `input` {predicate}',
                f'{note}\npragma tablepathprefix("{moved}");\nINSERT INTO `{moved_sibling}/output` SELECT * FROM `input` {predicate}',
            ),
            "sibling_source": (
                f'PRAGMA TablePathPrefix = "{local}";\nINSERT INTO `output` SELECT * FROM `{sibling}/input`;',
                f'PRAGMA TablePathPrefix = "{moved}";\nINSERT INTO `output` SELECT * FROM `{moved_sibling}/input`;',
            ),
            "parent_directory": (
                f'PRAGMA TablePathPrefix = "{local}";\n'
                "INSERT INTO `../../shared/topics/output` SELECT * FROM `input`;",
                f'PRAGMA TablePathPrefix = "{moved}";\n'
                "INSERT INTO `../../shared/topics/output` SELECT * FROM `input`;",
            ),
            "relative_prefix": (
                'PRAGMA TablePathPrefix = "Root/source/nested/topics";\nINSERT INTO `output` SELECT * FROM `input`;',
                f'PRAGMA TablePathPrefix = "{moved}";\nINSERT INTO `output` SELECT * FROM `input`;',
            ),
            "clear_cluster_prefix_before_action": (
                f'PRAGMA TablePathPrefix = "{local}";\nPRAGMA TablePathPrefix("db", "{src}/unused");\n'
                f'PRAGMA TablePathPrefix("db", "");\n{copy_action}',
                f'PRAGMA TablePathPrefix = "{moved}";\nPRAGMA TablePathPrefix("db", "{dst}/unused");\n'
                f'PRAGMA TablePathPrefix("db", "");\n{copy_action}',
            ),
            "provider_prefix": (
                f"{warning_pragma}\nPRAGMA TablePathPrefix('kikimr', '{local}');\n"
                "INSERT INTO kikimr:db.`output` SELECT * FROM `input`;",
                f"""{warning_pragma}\nPRAGMA TablePathPrefix('kikimr', "{moved}");\n"""
                "INSERT INTO kikimr:db.`output` SELECT * FROM `input`;",
            ),
            "cluster_prefix": (
                f'PRAGMA TablePathPrefix("db", "{local}");\nPRAGMA TablePathPrefix = "{sibling}";\n'
                f'PRAGMA TablePathPrefix("yt", "/remote/keep");\nINSERT INTO `output` SELECT * FROM `{local}/input`;',
                f'PRAGMA TablePathPrefix("db", "{moved}");\nPRAGMA TablePathPrefix = "{moved_sibling}";\n'
                f'PRAGMA TablePathPrefix("yt", "/remote/keep");\nINSERT INTO `output` SELECT * FROM `{moved}/input`;',
            ),
            "computed": (
                f'PRAGMA TablePathPrefix = "{local}";\n{computed}',
                f'PRAGMA TablePathPrefix = "{moved}";\n{computed}',
            ),
            "computed_implicit": (dynamic, f'PRAGMA TablePathPrefix = "{dst}";\n{dynamic}'),
        }

        with ydb.QuerySessionPool(self.driver, size=1) as pool:
            for name, (body, _) in cases.items():
                self.create_query(pool, path=f"{src}/queries/{name}", body=body)

        archive = tmp_path / "archive"
        warnings = self.dump(src, archive).stderr
        for name in ("computed", "computed_implicit"):
            assert warnings.count(f'Restorability of the streaming query "{src}/queries/{name}"') == 1
            for reference in ("$input", "$output"):
                assert f'Check computed reference "{reference}" in streaming query "{name}"' in warnings
        for name, (body, _) in cases.items():
            assert self.archived_body(archive / "queries" / name) == body

        (archive / "queries" / "implicit").rename(archive / "queries" / "renamed")
        self.restore(archive, dst)
        restored = tmp_path / "restored"
        self.dump(dst, restored)
        for name, (_, expected) in cases.items():
            directory = "renamed" if name == "implicit" else name
            assert self.archived_body(restored / "queries" / directory) == expected

    def test_clear_table_path_prefix(self, tmp_path):
        src = "/Root/reset/source"
        dst = "/Root/reset/restored/v2"
        self.driver.scheme_client.make_directory(dst)
        self.driver.scheme_client.make_directory(path=f"{src}/topics")
        self.driver.topic_client.create_topic(path=f"{src}/topics/input")
        self.driver.topic_client.create_topic(path=f"{src}/topics/output", consumers=["verify"])

        body = (
            'PRAGMA TablePathPrefix = "{root}/unused";\n'
            'PRAGMA TablePathPrefix = "";\n'
            "INSERT INTO `{root}/topics/output` SELECT * FROM `{root}/topics/input`;"
        )
        with ydb.QuerySessionPool(self.driver, size=1) as pool:
            self.create_query(pool, path=f"{src}/q", body=body.format(root=src))
            archive = tmp_path / "archive"
            self.dump(src, archive)
            assert self.archived_body(archive / "q") == body.format(root=src)
            self.restore(archive, dst)
            (row,) = pool.execute_with_retries(query=f"SHOW CREATE STREAMING QUERY `{dst}/q`;")[0].rows
            assert row.CreateQuery.endswith(f" AS DO BEGIN\n{body.format(root=dst)}\nEND DO;")
            with self.driver.topic_client.writer(topic=f"{dst}/topics/input") as writer:
                writer.write_with_ack(messages="after-reset", timeout=30)
            pool.execute_with_retries(query=f"ALTER STREAMING QUERY `{dst}/q` SET (RUN = TRUE, READ_FROM = EARLIEST);")
            with self.driver.topic_client.reader(topic=f"{dst}/topics/output", consumer="verify") as reader:
                assert reader.receive_message(timeout=60).data == b"after-reset"

    def test_encoded_pool_and_runtime_settings(self, tmp_path):
        src = "/Root/settings/source"
        dst = "/Root/settings/restored/v2"
        self.driver.scheme_client.make_directory(src)
        self.driver.scheme_client.make_directory(dst)
        for topic in ("input", "output"):
            self.driver.topic_client.create_topic(path=f"{src}/{topic}")

        pool_name = "ops'archive"
        pool_setting = f"RESOURCE_POOL = String::HexDecode('{pool_name.encode().hex().upper()}')"
        body = (
            "-- RUN = TRUE, READ_FROM = EARLIEST, OUTPUT_FROM = LATEST\n"
            "INSERT INTO `{root}/output` SELECT * FROM `{root}/input` WHERE Data != 'RUN READ_FROM OUTPUT_FROM';"
        )
        with ydb.QuerySessionPool(self.driver, size=1) as pool:
            pool.execute_with_retries(
                query=f'CREATE STREAMING QUERY `{src}/q` WITH (RESOURCE_POOL = "{pool_name}", RUN = FALSE, '
                "READ_FROM = EARLIEST, OUTPUT_FROM = Timestamp('2025-01-02T00:00:00Z')) AS DO BEGIN\n"
                f"{body.format(root=src)}\nEND DO;"
            )
            archive = tmp_path / "archive"
            self.dump(src, archive)
            sql = (archive / "q" / "create_streaming_query.sql").read_text()
            assert f"CREATE STREAMING QUERY IF NOT EXISTS `q` WITH (\n    {pool_setting}\n) AS DO BEGIN\n" in sql
            assert self.archived_body(archive / "q") == body.format(root=src)

            self.restore(archive, dst)
            (row,) = pool.execute_with_retries(query=f"SHOW CREATE STREAMING QUERY `{dst}/q`;")[0].rows
            header, restored_body = row.CreateQuery.split(sep=" AS DO BEGIN\n")
            assert pool_setting in header
            assert "RUN = FALSE" in header
            assert "READ_FROM" not in header and "OUTPUT_FROM" not in header
            assert restored_body == body.format(root=dst) + "\nEND DO;"

    def test_inner_ansi_directive_survives_restore(self, tmp_path):
        src = "/Root/ansi/source"
        dst = "/Root/ansi/restored"
        for directory in (src, dst):
            self.driver.scheme_client.make_directory(path=directory)
        self.driver.topic_client.create_topic(path=f"{src}/input")
        self.driver.topic_client.create_topic(path=f"{src}/output", consumers=["verify"])

        with ydb.QuerySessionPool(self.driver, size=1) as pool:
            pool.execute_with_retries(
                query=f"CREATE STREAMING QUERY `{src}/q` WITH (RUN = TRUE) AS DO BEGIN\n"
                f"--!ansi_lexer\nINSERT INTO `{src}/output` SELECT * FROM `{src}/input` WHERE \"Data\" != 'skip';\nEND DO;"
            )
            (row,) = pool.execute_with_retries(query=f"SHOW CREATE STREAMING QUERY `{src}/q`;")[0].rows
            assert row.CreateQuery.startswith("CREATE STREAMING QUERY")
            assert " AS DO BEGIN\n--!ansi_lexer\n" in row.CreateQuery
            archive = tmp_path / "archive"
            self.dump(database_path=src, directory=archive)
            self.restore(directory=archive, database_path=dst)
            with self.driver.topic_client.writer(topic=f"{dst}/input") as writer:
                writer.write_with_ack(messages="skip", timeout=30)
                writer.write_with_ack(messages="after-restore", timeout=30)
            pool.execute_with_retries(query=f"ALTER STREAMING QUERY `{dst}/q` SET (RUN = TRUE, READ_FROM = EARLIEST);")
            with self.driver.topic_client.reader(topic=f"{dst}/output", consumer="verify") as reader:
                assert reader.receive_message(timeout=60).data == b"after-restore"

    def test_database_root(self, tmp_path):
        src = "/Root/single/nested"
        for directory in (f"{src}/topics", "/Root/topics"):
            self.driver.scheme_client.make_directory(directory)
            for name in ("input", "output"):
                self.driver.topic_client.create_topic(path=f"{directory}/{name}")
        with ydb.QuerySessionPool(self.driver, size=1) as pool:
            self.create_query(
                pool,
                path=f"{src}/root_query",
                body=f"INSERT INTO `single/nested/topics/output` SELECT * FROM `{src}/topics/input`;",
            )

        archive = tmp_path / "archive"
        self.dump(database_path=f"{src}/root_query", directory=archive)
        self.restore(archive, database_path="/Root", options=("--replace",))
        restored = tmp_path / "restored"
        self.dump(database_path="/Root/root_query", directory=restored)
        assert (
            self.archived_body(restored / "root_query")
            == "INSERT INTO `topics/output` SELECT * FROM `/Root/topics/input`;"
        )

        with ydb.QuerySessionPool(self.driver, size=1) as pool:
            pool.execute_with_retries(query=f"DROP STREAMING QUERY `{src}/root_query`;")
        self.restore(archive, src)
        same = tmp_path / "same"
        self.dump(database_path=f"{src}/root_query", directory=same)
        assert self.archived_body(same / "root_query") == (
            f"INSERT INTO `single/nested/topics/output` SELECT * FROM `{src}/topics/input`;"
        )

    def test_replace_standalone_query(self, tmp_path):
        source = "/Root/standalone/source"
        target = "/Root/standalone/target"
        query_path = f"{target}/q"
        for directory in (source, target):
            self.driver.scheme_client.make_directory(path=directory)
            for name in ("input", "output"):
                self.driver.topic_client.create_topic(path=f"{directory}/{name}")

        with ydb.QuerySessionPool(self.driver, size=1) as pool:
            self.create_query(
                pool, path=f"{source}/q", body=f"INSERT INTO `{source}/output` SELECT * FROM `{source}/input`;"
            )
            archive = tmp_path / "archive"
            self.dump(database_path=f"{source}/q", directory=archive)
            standalone = archive / "q"
            self.restore(directory=standalone, database_path=target)
            show = f"SHOW CREATE STREAMING QUERY `{query_path}`;"
            original = pool.execute_with_retries(query=show)[0].rows[0].CreateQuery
            expected_body = f"INSERT INTO `{target}/output` SELECT * FROM `{target}/input`;"
            assert expected_body in original
            pool.execute_with_retries(query=f'ALTER STREAMING QUERY `{query_path}` SET (RESOURCE_POOL = "local_pool");')
            modified = pool.execute_with_retries(query=show)[0].rows[0].CreateQuery
            assert modified != original

            mismatch = self.restore(
                directory=standalone, database_path=target, options=("--replace",), check_exit_code=False
            )
            assert mismatch.exit_code != 0 and f'Type mismatch: "{target}"' in mismatch.stderr, mismatch.stderr
            self.restore(
                directory=standalone, database_path=query_path, options=("--replace", "--verify-existence", "--dry-run")
            )
            assert pool.execute_with_retries(query=show)[0].rows[0].CreateQuery == modified
            self.restore(directory=standalone, database_path=query_path, options=("--replace", "--verify-existence"))
            assert pool.execute_with_retries(query=show)[0].rows[0].CreateQuery == original

            renamed = f"{target}/renamed"
            missing = self.restore(
                directory=standalone,
                database_path=renamed,
                options=("--replace", "--verify-existence"),
                check_exit_code=False,
            )
            assert missing.exit_code != 0 and "missing from the database" in missing.stderr, missing.stderr
            self.restore(directory=standalone, database_path=renamed, options=("--replace",))
            (row,) = pool.execute_with_retries(query=f"SHOW CREATE STREAMING QUERY `{renamed}`;")[0].rows
            assert expected_body in row.CreateQuery

    def test_external_topics_and_use(self, tmp_path):
        src = "/Root/external/nested"
        dst = "/Root/recovered/external/v2"
        ds = f"{src}/connections/streams"
        moved_ds = f"{dst}/connections/streams"
        sink = f"{src}/connections/publish"
        moved_sink = f"{dst}/connections/publish"
        for directory in (f"{src}/connections", dst, "/Root/remote/deep"):
            self.driver.scheme_client.make_directory(directory)
        self.driver.topic_client.create_topic(path="/Root/remote/deep/input")
        self.driver.topic_client.create_topic(path="/Root/remote/deep/output", consumers=["verify"])
        self.driver.topic_client.create_topic(path=f"{src}/local_input")
        self.driver.topic_client.create_topic(path=f"{src}/local_output", consumers=["verify"])
        qualified = "INSERT INTO `{sink}`.`remote/deep/output` SELECT * FROM `{source}`.`remote/deep/input`;"
        action = (
            "DEFINE ACTION $copy() AS\n"
            "    USE `{source}`;\n"
            "    INSERT INTO `remote/deep/output` SELECT * FROM `remote/deep/input`;\n"
            "END DEFINE;\nDO $copy();\n"
            "INSERT INTO `{local_out}` SELECT * FROM db.`{local_in}`;"
        )
        aliased = (
            "USE `{source}`;\n"
            "$events = (SELECT * FROM `remote/deep/input`);\n"
            "USE db;\n"
            'PRAGMA TablePathPrefix = "{prefix}";\n'
            "INSERT INTO `local_output` SELECT * FROM $events;"
        )
        with ydb.QuerySessionPool(self.driver, size=1) as pool:
            endpoint = self.grpc_endpoint().removeprefix("grpc://")
            for data_source in (ds, sink):
                pool.execute_with_retries(query=f"""
                    CREATE EXTERNAL DATA SOURCE `{data_source}` WITH (
                        SOURCE_TYPE = "Ydb", LOCATION = "{endpoint}", DATABASE_NAME = "/Root", AUTH_METHOD = "NONE"
                    );
                """)
            self.create_query(
                pool,
                path=f"{src}/qualified",
                body=qualified.format(sink=sink, source="external/nested/connections/streams"),
            )
            self.create_query(
                pool,
                path=f"{src}/scoped",
                body=action.format(
                    source="external/nested/connections/streams",
                    local_out="external/nested/local_output",
                    local_in="external/nested/local_input",
                ),
            )

            mixed = 'PRAGMA TablePathPrefix = "{prefix}";\nINSERT INTO `local_output` SELECT * FROM `{source}`.`remote/deep/input`;'
            self.create_query(
                pool, path=f"{src}/mixed", body=mixed.format(prefix=src, source="external/nested/connections/streams")
            )
            self.create_query(pool, path=f"{src}/aliased", body=aliased.format(source=ds, prefix=src))

            archive = tmp_path / "archive"
            self.dump(src, archive)
            self.restore(archive, dst)
            restored = tmp_path / "restored"
            self.dump(dst, restored)
            assert self.archived_body(restored / "mixed") == mixed.format(prefix=dst, source=moved_ds)
            assert self.archived_body(restored / "qualified") == qualified.format(sink=moved_sink, source=moved_ds)
            assert self.archived_body(restored / "scoped") == action.format(
                source=moved_ds, local_out="recovered/external/v2/local_output", local_in="recovered/external/v2/local_input"
            )
            assert self.archived_body(restored / "aliased") == aliased.format(source=moved_ds, prefix=dst)

            for query in ("qualified", "scoped", "mixed", "aliased"):
                pool.execute_with_retries(query=f"DROP STREAMING QUERY `{src}/{query}`;")
            for data_source in (ds, sink):
                pool.execute_with_retries(query=f"DROP EXTERNAL DATA SOURCE `{data_source}`;")
            with self.driver.topic_client.writer(topic="/Root/remote/deep/input") as writer:
                writer.write_with_ack(messages="after-restore", timeout=30)
            for query, output in (("qualified", "/Root/remote/deep/output"), ("aliased", f"{dst}/local_output")):
                pool.execute_with_retries(
                    query=f"ALTER STREAMING QUERY `{dst}/{query}` SET (RUN = TRUE, READ_FROM = EARLIEST);"
                )
                with self.driver.topic_client.reader(output, consumer="verify") as reader:
                    assert reader.receive_message(timeout=60).data == b"after-restore"

        # An absolute remote topic must reach the external database with its original spelling.
        sql_file = archive / "qualified" / "create_streaming_query.sql"
        missing = f"{src}/remote/missing"
        sql_file.write_text(sql_file.read_text().replace("`remote/deep/input`", f"`{missing}`"))
        other = "/Root/other/external"
        self.driver.scheme_client.make_directory(other)
        rejected = self.restore(archive, other, check_exit_code=False)
        assert rejected.exit_code != 0
        assert f"{other}/connections/streams" in rejected.stderr, rejected.stderr
        assert missing in rejected.stderr, rejected.stderr

    @pytest.mark.parametrize(
        "filename,definition,retries",
        [
            (
                "create_streaming_query.sql",
                "CREATE STREAMING QUERY q AS DO BEGIN $p = '/Root/missing_retry_input'; "
                "INSERT INTO output SELECT * FROM $p; END DO;",
                False,
            ),
            (
                "create_view.sql",
                "$p = '/Root/missing_retry_input'; CREATE VIEW q WITH security_invoker = TRUE AS SELECT * FROM $p;",
                True,
            ),
        ],
    )
    def test_schema_error_retry_log(self, tmp_path, filename, definition, retries):
        archive = tmp_path / "archive"
        query_dir = archive / "q"
        query_dir.mkdir(parents=True)
        (query_dir / filename).write_text(f'-- database: "/Root"\n-- backup root: "/Root"\n{definition}\n')
        dst = "/Root/retry_diagnostics"
        self.driver.scheme_client.make_directory(path=dst)
        result = self.execute_ydb_cli_command(
            args=["--verbose", "--verbose", "tools", "restore", "--input", str(archive), "--path", dst],
            check_exit_code=False,
        )
        assert result.exit_code != 0
        assert "SCHEME_ERROR" in result.stderr, result.stderr
        retry_count = result.stderr.count("Retrying restore of ")
        assert (retry_count > 0) == retries, result.stderr
        failure = f'Failed to create "{dst}/q"'
        assert result.stderr.count(failure) == 1 + retry_count, result.stderr
        before_failure, _, after_failure = result.stderr.partition(failure)
        assert 'Check computed reference "$p"' in before_failure, result.stderr
        assert "/Root/missing_retry_input" in after_failure, result.stderr
        assert "Will retry" not in result.stderr, result.stderr

    def test_reject_invalid_archive(self, tmp_path):
        src = "/Root/invalid/source"
        dst = "/Root/invalid/target"
        for directory in (src, dst):
            self.driver.scheme_client.make_directory(directory)
            for topic in ("input", "output"):
                self.driver.topic_client.create_topic(path=f"{directory}/{topic}")

        with ydb.QuerySessionPool(self.driver, size=1) as pool:
            self.create_query(pool, path=f"{src}/q", body=f"INSERT INTO `{src}/output` SELECT * FROM `{src}/input`;")
        archive = tmp_path / "archive"
        self.dump(database_path=f"{src}/q", directory=archive)
        sql_file = archive / "q" / "create_streaming_query.sql"
        sql = sql_file.read_text()
        create, start, body = sql.partition(" AS DO BEGIN")
        assert start

        def assert_rejected(invalid, error):
            sql_file.write_text(invalid)
            rejected = self.restore(archive, dst, check_exit_code=False)
            assert rejected.exit_code != 0
            assert error in rejected.stderr, rejected.stderr
            assert "q" not in {entry.name for entry in self.driver.scheme_client.list_directory(dst).children}

        for key, value in (
            ("RUN", "TRUE"),
            ("READ_FROM", "EARLIEST"),
            ("OUTPUT_FROM", "Timestamp('2025-01-02T00:00:00Z')"),
        ):
            assert_rejected(
                invalid=f"{create} WITH ({key} = {value}){start}{body}",
                error=f'Unexpected archived streaming query setting "{key}"',
            )
        assert_rejected(sql + "\nSELECT 1;", error="Expected a single CREATE STREAMING QUERY")
        assert_rejected(
            invalid=f'{create}{start}\nDEFINE ACTION $copy() AS\nPRAGMA TablePathPrefix = "{src}";\n'
            "INSERT INTO `output` SELECT * FROM `input`;\nEND DEFINE;\nDO $copy();\nEND DO;",
            error="not allowed to be used in actions or subqueries",
        )

    def test_view_retry_precedes_streaming_query_creation(self, tmp_path):
        source = "/Root/archive_order"
        target = "/Root/restored_order"
        self.driver.scheme_client.make_directory(path=source)
        self.driver.scheme_client.make_directory(path=target)
        for topic in ("input", "output"):
            self.driver.topic_client.create_topic(path=f"{source}/{topic}")

        with ydb.QuerySessionPool(self.driver, size=1) as pool:
            pool.execute_with_retries(query=f"CREATE TABLE `{source}/data` (k Uint64, PRIMARY KEY (k));")
            pool.execute_with_retries(query=f"""
                CREATE VIEW `{source}/v` WITH security_invoker = TRUE AS SELECT k FROM `{source}/data`;
            """)
            self.create_query(
                pool, path=f"{source}/q", body=f"INSERT INTO `{source}/output` SELECT * FROM `{source}/input`;"
            )
            archive = tmp_path / "archive"
            self.execute_ydb_cli_command(
                args=["tools", "dump", "--scheme-only", "--exclude", f"{source}/data$", "-p", source, "-o", str(archive)]
            )
            rejected = self.restore(archive, target, options=("--save-partial-result",), check_exit_code=False)
            assert rejected.exit_code != 0
            assert f"{target}/data" in rejected.stderr, rejected.stderr
            assert {entry.name for entry in self.driver.scheme_client.list_directory(path=target).children} == {
                "input", "output",
            }

            pool.execute_with_retries(query=f"CREATE TABLE `{target}/data` (k Uint64, PRIMARY KEY (k));")
            self.restore(archive, target, options=("--replace",))
            names = {entry.name for entry in self.driver.scheme_client.list_directory(path=target).children}
            assert {"v", "q"} <= names


class TestRestoreExternalDataSource(BaseTestBackupInFiles):
    @classmethod
    def get_cluster_configurator(cls):
        return KikimrConfigGenerator(
            extra_feature_flags=[
                "enable_external_data_sources",
                "enable_streaming_queries",
                "enable_topics_sql_io_operations",
            ],
            query_service_config={"available_external_data_sources": ["ObjectStorage"]},
            pq_client_service_types=["yandex-query"],
        )

    def test_restore_rebinds_external_source_to_destination_secret(self, tmp_path):
        source = "/Root/warehouse"
        target = "/Root/recovery"
        self.driver.scheme_client.make_directory(source)
        self.driver.scheme_client.make_directory(target)
        with ydb.QuerySessionPool(self.driver, size=1) as pool:
            pool.execute_with_retries("CREATE SECRET signing_key WITH (value = 'source-credential');")
            pool.execute_with_retries(f"""
                CREATE EXTERNAL DATA SOURCE `{source}/archive` WITH (
                    SOURCE_TYPE = "ObjectStorage", LOCATION = "archive-bucket",
                    AUTH_METHOD = "SERVICE_ACCOUNT", SERVICE_ACCOUNT_ID = "archiver",
                    SERVICE_ACCOUNT_SECRET_PATH = "/Root/signing_key"
                );
            """)
            path = str(tmp_path / "archive-backup")
            self.execute_ydb_cli_command(["tools", "dump", "--path", source, "--output", path])
            restore = ["tools", "restore", "--input", path, "--path", target]
            missing = self.execute_ydb_cli_command(restore, check_exit_code=False)
            assert missing.exit_code != 0
            assert f"{target}/signing_key" in missing.stderr
            assert "does not exist or you do not have access" in missing.stderr
            assert not self.scheme_listdir(target)

            pool.execute_with_retries(f"CREATE SECRET `{target}/signing_key` WITH (value = 'recovery-credential');")
            self.execute_ydb_cli_command(restore)
            result = self.execute_ydb_cli_command(["scheme", "describe", f"{target}/archive", "--format", "proto-json-base64"])
            description = json.loads(result.stdout)
            assert description["location"] == "archive-bucket"
            assert description["properties"]["SERVICE_ACCOUNT_SECRET_PATH"] == f"{target}/signing_key"

    def test_replace_preserves_external_table_outside_backup(self):
        source = "/Root/archive_storage"
        archive = "/Root/events_archive"
        preview = "/Root/events_preview"

        def describe(path):
            result = self.execute_ydb_cli_command(["scheme", "describe", "--format", "proto-json-base64", path])
            return json.loads(result.stdout)

        with ydb.QuerySessionPool(self.driver, size=1) as pool:
            def create_external_table(path, location):
                pool.execute_with_retries(f"""
                    CREATE EXTERNAL TABLE `{path}` (event_id Uint64, payload Utf8) WITH (
                        DATA_SOURCE = "{source}", LOCATION = "{location}", FORMAT = "csv_with_names"
                    );
                """)

            pool.execute_with_retries(f"""
                CREATE EXTERNAL DATA SOURCE `{source}` WITH (
                    SOURCE_TYPE = "ObjectStorage", LOCATION = "localhost:1", AUTH_METHOD = "NONE"
                );
            """)
            create_external_table(archive, "exports/2025/")
            original_archive = describe(archive)

            self.driver.topic_client.create_topic(path="/Root/events_in")
            self.driver.topic_client.create_topic(path="/Root/events_out")
            pool.execute_with_retries(
                query="""
                CREATE STREAMING QUERY events_copy WITH (RUN = FALSE) AS DO BEGIN
                    INSERT INTO events_out SELECT * FROM events_in;
                END DO;
                """
            )
            show_query = "SHOW CREATE STREAMING QUERY events_copy;"
            original_query = pool.execute_with_retries(show_query)[0].rows[0].CreateQuery

            backup_dir = output_path(self.test_name, "backup_files_dir")
            self.execute_ydb_cli_command([
                "tools", "dump", "--path", "/Root", "--output", backup_dir, "--exclude", ".sys", "--scheme-only",
            ])
            assert os.path.isfile(os.path.join(backup_dir, "events_copy", "create_streaming_query.sql"))

            # The archive has moved since the backup, and a new preview uses the same source.
            pool.execute_with_retries(f"DROP EXTERNAL TABLE `{archive}`;")
            create_external_table(archive, "exports/2026/")
            create_external_table(preview, "preview/")
            current_objects = {path: describe(path) for path in (source, archive, preview)}

            restore = ["tools", "restore", "--path", "/Root", "--input", backup_dir, "--replace"]
            rejected = self.execute_ydb_cli_command(restore, check_exit_code=False)
            assert rejected.exit_code != 0
            assert "referenced by an external table that is not in the backup" in rejected.stderr, rejected.stderr
            assert {path: describe(path) for path in current_objects} == current_objects
            assert pool.execute_with_retries(show_query)[0].rows[0].CreateQuery == original_query

            pool.execute_with_retries(f"DROP EXTERNAL TABLE `{preview}`;")
            self.execute_ydb_cli_command(restore + ["--dry-run"])
            assert describe(archive) == current_objects[archive]
            self.execute_ydb_cli_command(restore)
            restored_archive = describe(archive)
            for field in ("data_source_path", "source_type", "location", "columns", "content"):
                assert restored_archive[field] == original_archive[field]
            restored_source = describe(source)
            assert restored_source["location"] == "localhost:1"
            assert json.loads(restored_source["properties"]["REFERENCES"]) == [archive]


class BaseTestReplaceSysACLOption(BaseTestBackupInFiles):
    @classmethod
    def get_cluster_configurator(cls):
        return KikimrConfigGenerator()

    def ydb_cli(self, args):
        return yatest.common.execute(
            [
                backup_bin(),
                '-vvv',
                '--endpoint', 'grpc://localhost:%d' % self.cluster.nodes[1].grpc_port,
                '--database', '/Root',
            ]
            + args
        )

    def try_ydb_cli(self, args):
        try:
            result = self.ydb_cli(args)
            return True, result.stdout.decode('utf-8')

        except yatest.common.process.ExecutionError as exception:
            return False, exception.execution_result.std_err.decode('utf-8')


class TestReplaceSysACLOption(BaseTestReplaceSysACLOption):
    def test_disabled_option(self):
        # Create folder
        self.driver.scheme_client.make_directory('/Root/folder')

        # Modify permissions on '.sys' dir and 'partition_stats' sys view
        modify_permissions(self.driver.scheme_client, '.sys')
        modify_permissions(self.driver.scheme_client, '.sys/partition_stats')

        sys_dir_desc = self.driver.scheme_client.describe_path('/Root/.sys')
        sys_dir_dumped_permissions = permissions_to_string(sort_permissions(sys_dir_desc.permissions))
        sys_dir_dumped_owner = sys_dir_desc.owner

        sysview_desc = self.driver.scheme_client.describe_path('/Root/.sys/partition_stats')
        sysview_dumped_permissions = permissions_to_string(sort_permissions(sysview_desc.permissions))
        sysview_dumped_owner = sysview_desc.owner

        # Backup the domain
        backup_files_dir = output_path(self.test_name, 'test_replace_sys_acl_disabled', 'backup_files_dir')
        self.ydb_cli(['tools', 'dump', '--path', '/Root', '--output', backup_files_dir])
        assert_that(os.listdir(backup_files_dir), contains_inanyorder('.sys', 'folder'))

        # Remove directory
        self.driver.scheme_client.remove_directory('/Root/folder')

        # Modify permissions on '.sys' dir and 'partition_stats' sys view
        new_permissions_settings = ydb.ModifyPermissionsSettings()\
            .clear_permissions()\
            .change_owner('user1')

        self.driver.scheme_client.modify_permissions('/Root/.sys', new_permissions_settings)
        self.driver.scheme_client.modify_permissions('/Root/.sys/partition_stats', new_permissions_settings)

        # Restore the domain
        self.ydb_cli(['tools', 'restore', '--path', '/Root', '--input', backup_files_dir, '--replace-sys-acl', 'false'])

        # Check the restored directory
        assert_that(
            self.scheme_listdir('/Root'),
            contains_inanyorder('folder')
        )

        sys_dir_desc = self.driver.scheme_client.describe_path('/Root/.sys')
        sys_dir_restored_permissions = permissions_to_string(sort_permissions(sys_dir_desc.permissions))
        sys_dir_restored_owner = sys_dir_desc.owner

        sysview_desc = self.driver.scheme_client.describe_path('/Root/.sys/partition_stats')
        sysview_restored_permissions = permissions_to_string(sort_permissions(sysview_desc.permissions))
        sysview_restored_owner = sysview_desc.owner

        # Check '.sys' restored permissions
        assert_that(
            are_permissions_the_same(
                sys_dir_restored_permissions, sys_dir_restored_owner,
                sys_dir_dumped_permissions, sys_dir_dumped_owner
            ),
            is_(False),
        )

        # Check sys view 'partition_stats' restored permissions
        assert_that(
            are_permissions_the_same(
                sysview_restored_permissions, sysview_restored_owner,
                sysview_dumped_permissions, sysview_dumped_owner
            ),
            is_(False),
        )

        # Restore the domain in ordinary directory
        assert_that(
            self.try_ydb_cli(
                ['tools', 'restore', '--path', '/Root/restored', '--input', backup_files_dir, '--replace-sys-acl', 'false']
            )[0],
            is_(True),
        )

        # Check the restored directory
        assert_that(
            self.scheme_listdir('/Root/restored'),
            contains_inanyorder('folder')
        )


class TestReplaceSysACLOptionEnabled(BaseTestReplaceSysACLOption):
    def test_enabled_option(self):
        # Create folder
        self.driver.scheme_client.make_directory('/Root/folder')

        # Modify permissions on '.sys' dir and 'partition_stats' sys view
        modify_permissions(self.driver.scheme_client, '.sys')
        modify_permissions(self.driver.scheme_client, '.sys/partition_stats')

        sys_dir_desc = self.driver.scheme_client.describe_path('/Root/.sys')
        sys_dir_dumped_permissions = permissions_to_string(sort_permissions(sys_dir_desc.permissions))
        sys_dir_dumped_owner = sys_dir_desc.owner

        sysview_desc = self.driver.scheme_client.describe_path('/Root/.sys/partition_stats')
        sysview_dumped_permissions = permissions_to_string(sort_permissions(sysview_desc.permissions))
        sysview_dumped_owner = sysview_desc.owner

        # Backup the domain
        backup_files_dir = output_path(self.test_name, 'test_replace_sys_acl_disabled', 'backup_files_dir')
        self.ydb_cli(['tools', 'dump', '--path', '/Root', '--output', backup_files_dir])
        assert_that(os.listdir(backup_files_dir), contains_inanyorder('.sys', 'folder'))

        # Modify permissions on '.sys' dir and 'partition_stats' sys view
        new_permissions_settings = ydb.ModifyPermissionsSettings()\
            .clear_permissions()\
            .change_owner('user1')

        sys_paths = ('/Root/.sys', '/Root/.sys/partition_stats')
        for path in sys_paths:
            self.driver.scheme_client.modify_permissions(path, new_permissions_settings)

        # The preview must preserve both the owner and local permissions.
        self.ydb_cli([
            "tools", "restore", "--path", "/Root", "--input", backup_files_dir,
            "--replace", "--replace-sys-acl", "true", "--dry-run",
        ])
        for path in sys_paths:
            desc = self.driver.scheme_client.describe_path(path)
            assert desc.owner == 'user1', path
            assert not desc.permissions, path

        self.driver.scheme_client.remove_directory('/Root/folder')

        # Restore the domain
        self.ydb_cli(['tools', 'restore', '--path', '/Root', '--input', backup_files_dir, '--replace-sys-acl', 'true'])

        # Check the restored directory
        assert_that(
            self.scheme_listdir('/Root'),
            contains_inanyorder('folder')
        )

        sys_dir_desc = self.driver.scheme_client.describe_path('/Root/.sys')
        sys_dir_restored_permissions = permissions_to_string(sort_permissions(sys_dir_desc.permissions))
        sys_dir_restored_owner = sys_dir_desc.owner

        sysview_desc = self.driver.scheme_client.describe_path('/Root/.sys/partition_stats')
        sysview_restored_permissions = permissions_to_string(sort_permissions(sysview_desc.permissions))
        sysview_restored_owner = sysview_desc.owner

        # Check '.sys' restored permissions
        assert_that(
            are_permissions_the_same(
                sys_dir_restored_permissions, sys_dir_restored_owner,
                sys_dir_dumped_permissions, sys_dir_dumped_owner
            ),
            is_(True),
        )

        # Check sys view 'partition_stats' restored permissions
        assert_that(
            are_permissions_the_same(
                sysview_restored_permissions, sysview_restored_owner,
                sysview_dumped_permissions, sysview_dumped_owner
            ),
            is_(True),
        )

        # Check the sys views compatibility
        assert_that(
            self.try_ydb_cli(
                ["tools", "restore", "--path", "/Root", "--input", backup_files_dir, "--dry-run"]
            )[0],
            is_(True),
        )

        # Restore the domain in ordinary directory
        assert_that(
            self.try_ydb_cli(
                ['tools', 'restore', '--path', '/Root/restored', '--input', backup_files_dir, '--replace-sys-acl', 'true']
            )[0],
            is_(True),
        )

        # Check the restored directory
        assert_that(
            self.scheme_listdir('/Root/restored'),
            contains_inanyorder('folder')
        )
