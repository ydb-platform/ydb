# -*- coding: utf-8 -*-
import logging
import math
from datetime import datetime, timedelta
from decimal import Decimal

import pytest

from ydb import _apis, convert
from ydb.tests.datashard.lib.types_of_variables import (
    cleanup_type_name,
    non_pk_types,
    pk_types,
    string_to_ydb_type,
    type_to_literal_lambda,
)
from ydb.tests.library.compatibility.fixtures import RestartToAnotherVersionFixture
from ydb.tests.oss.ydb_sdk_import import ydb


class TestDefaultColumns(RestartToAnotherVersionFixture):
    @pytest.fixture(autouse=True, scope="function")
    def setup(self):
        self.table_name = "test_default_columns"
        self.partitions_count = 64
        self.rows_per_partition = 10
        self.all_types = {**pk_types, **non_pk_types}

        if min(self.versions) < (25, 3):
            pytest.skip("Only available since 25-3")

        feature_flags = ["enable_add_colums_with_defaults"]

        if min(self.versions) >= (26, 1):
            feature_flags.append("enable_set_drop_default_value")

        yield from self.setup_cluster(
            extra_feature_flags=feature_flags
        )

    # First way: create table with default columns
    def test_create_table(self):
        self.create_table(with_columns=True)

        self.fill_table()
        self.check_table(with_columns=True)

        self.change_cluster_version()

        self.check_table(with_columns=True)
        self.fill_table()
        self.check_table(with_columns=True)

    # Second way: add columns with default values
    def test_add_columns(self):
        self.create_table(with_columns=False)

        self.fill_table()

        self.check_table(with_columns=False)
        self.add_columns()
        self.check_table(with_columns=True)

        self.change_cluster_version()

        self.check_table(with_columns=True)
        self.drop_columns()
        self.check_table(with_columns=False)

        self.fill_table()

        self.add_columns()
        self.check_table(with_columns=True)

    # Third way: add columns without default, then set default via ALTER COLUMN SET DEFAULT
    def test_set_default(self):
        if min(self.versions) < (26, 1):
            pytest.skip("SET DEFAULT is supported since 26-1")

        self.create_table(with_columns=False)
        self.add_nullable_columns_no_default()

        self.fill_table()
        self.check_columns_are_null()

        self.set_default_columns()

        self.clear_table()
        self.fill_table()
        self.check_table(with_columns=True)

        self.change_cluster_version()

        self.clear_table()
        self.fill_table()
        self.check_table(with_columns=True)

        self.drop_default_columns()
        self.clear_table()
        self.fill_table()
        self.check_columns_are_null()

    # Fourth way (nullable): add columns with default, then drop default via ALTER COLUMN DROP DEFAULT
    # Without explicit write to nullable column → NULL is substituted
    def test_drop_default_nullable(self):
        if min(self.versions) < (26, 1):
            pytest.skip("DROP DEFAULT is supported since 26-1")

        self.create_table(with_columns=False)
        self.add_nullable_columns_with_defaults()

        self.fill_table()
        self.check_table(with_columns=True)

        self.drop_default_columns()

        self.clear_table()
        self.fill_table()
        self.check_columns_are_null()

        self.change_cluster_version()

        self.clear_table()
        self.fill_table()
        self.check_columns_are_null()

        self.set_default_columns()
        self.clear_table()
        self.fill_table()
        self.check_table(with_columns=True)

    # Fifth way (not null): add NOT NULL columns with default, then drop default via ALTER COLUMN DROP DEFAULT
    def test_drop_default_not_null(self):
        if min(self.versions) < (26, 1):
            pytest.skip("DROP DEFAULT is supported since 26-1")

        self.create_table(with_columns=False)
        self.add_columns()

        self.fill_table()
        self.check_table(with_columns=True)

        self.drop_default_columns()

        self.clear_table()
        self.check_fill_table_fails()

        self.change_cluster_version()

        self.check_fill_table_fails()

        self.set_default_columns()
        self.fill_table()
        self.check_table(with_columns=True)

    def assert_type(self, data_type: str, values: int, values_from_rows):
        result = self.all_types[data_type](values)
        if data_type == "String" or data_type == "Yson":
            assert values_from_rows.decode("utf-8") == result, f"{data_type}, expected {result}, received {values_from_rows.decode('utf-8')}"
        elif data_type == "Float" or data_type == "DyNumber":
            assert math.isclose(float(values_from_rows), float(result), rel_tol=1e-3), f"{data_type}, expected {result}, received {values_from_rows}"
        elif data_type == "Interval" or data_type == "Interval64":
            assert values_from_rows == timedelta(days=result), f"{data_type}, expected {timedelta(days=result)}, received {values_from_rows}"
        elif data_type == "Timestamp" or data_type == "Timestamp64":
            assert values_from_rows == datetime.fromtimestamp(result / 1_000_000), f"{data_type}, expected {datetime.fromtimestamp(result / 1_000_000)}, received {values_from_rows}"
        elif data_type == "Json" or data_type == "JsonDocument":
            assert str(values_from_rows).replace("'", "\"") == str(result), f"{data_type}, expected {result}, received {values_from_rows}"
        else:
            assert str(values_from_rows) == str(result), f"{data_type}, expected {result}, received {values_from_rows}"

    def create_table(self, with_columns):
        with ydb.QuerySessionPool(self.driver) as session_pool:
            session_pool.execute_with_retries(f"""
                CREATE TABLE `{self.table_name}` (
                    K1 UInt64 NOT NULL,
                    K2 UInt64 DEFAULT 0,
                    {" ".join([f"V_{cleanup_type_name(name)} {name} NOT NULL DEFAULT {type_to_literal_lambda[name](i)}," for i, name in enumerate(self.all_types.keys())]) if with_columns else ""}
                    PRIMARY KEY (K1, K2)
                ) WITH (
                    UNIFORM_PARTITIONS = {self.partitions_count}
                )
            """)

    def fill_table(self):
        last_partition_num = 2 ** 64 - self.rows_per_partition - 1
        queries = []

        for partition_num in range(0, last_partition_num, last_partition_num // (self.partitions_count - 1)):
            query = f"""
                UPSERT INTO `{self.table_name}` (K1)
                VALUES {", ".join([f"({partition_num + i})" for i in range(self.rows_per_partition)])};
            """
            queries.append(query)

        with ydb.QuerySessionPool(self.driver) as session_pool:
            for query in queries:
                session_pool.execute_with_retries(query)

    def check_table(self, with_columns):
        last_partition_num = 2 ** 64 - self.rows_per_partition - 1
        queries = []

        projection = ", ".join([f"V_{cleanup_type_name(name)}" for name in self.all_types.keys()]) if with_columns else ""

        for partition_num in range(0, last_partition_num, last_partition_num // (self.partitions_count - 1)):
            for i in range(self.rows_per_partition):
                query = f"""
                    SELECT {projection if projection else "*"} FROM `{self.table_name}` WHERE K1 = {partition_num + i};
                """
                queries.append(query)

        with ydb.QuerySessionPool(self.driver) as session_pool:
            for query in queries:
                result_sets = session_pool.execute_with_retries(query)

                rows = []
                for result_set in result_sets:
                    rows.extend(result_set.rows)

                assert len(rows) == 1
                for i, type_name in enumerate(self.all_types.keys()):
                    if with_columns:
                        self.assert_type(type_name, i, rows[0][f"V_{cleanup_type_name(type_name)}"])
                    else:
                        assert f"V_{cleanup_type_name(type_name)}" not in rows[0], f"Column V_{cleanup_type_name(type_name)} should not be in the table"

    def add_columns(self):
        ddl_settings = ydb.RetrySettings(max_retries=0)
        with ydb.QuerySessionPool(self.driver) as session_pool:
            for i, type_name in enumerate(self.all_types):
                column_name = f"V_{cleanup_type_name(type_name)}"
                default = type_to_literal_lambda[type_name](i)
                query = f"""
                    ALTER TABLE `{self.table_name}`
                    ADD COLUMN {column_name} {type_name} NOT NULL DEFAULT {default};
                """
                try:
                    session_pool.execute_with_retries(query, retry_settings=ddl_settings)
                except (
                    ydb.issues.BadSession,
                    ydb.issues.ConnectionLost,
                    ydb.issues.DeadlineExceed,
                    ydb.issues.SessionExpired,
                    ydb.issues.Timeout,
                    ydb.issues.Unavailable,
                    ydb.issues.Undetermined,
                ) as error:
                    # The column may have been added before the response was lost.
                    try:
                        self.check_added_column(session_pool, column_name, type_name, default)
                    except (AssertionError, ydb.issues.Error) as check_error:
                        error.add_note(f"Could not verify {column_name}: {check_error}")
                    else:
                        logging.getLogger(__name__).warning("Verified %s after ADD COLUMN failed: %s", column_name, error)
                        continue
                    raise

    def check_added_column(self, session_pool, column_name, type_name, default):
        # The SDK's table description omits column defaults.
        request = _apis.ydb_table.DescribeTableRequest(path=f"{self.database_path}/{self.table_name}")
        settings = ydb.BaseRequestSettings().with_timeout(10)

        def describe_table():
            response = self.driver(request, _apis.TableService.Stub, _apis.TableService.DescribeTable, settings=settings)
            ydb.issues._process_response(response.operation)
            description = _apis.ydb_table.DescribeTableResult()
            assert response.operation.result.Unpack(description), response.operation
            return description

        read_settings = ydb.RetrySettings(max_retries=3, idempotent=True)
        description = ydb.retry_operation_sync(describe_table, read_settings)
        column = next((column for column in description.columns if column.name == column_name), None)
        assert column is not None, f"Column {column_name} is missing"
        # A non-optional type is NOT NULL, including decimals whose not_null flag is omitted.
        assert column.type == string_to_ydb_type[type_name].proto, f"Unexpected column type: {column}"
        assert column.HasField("from_literal"), f"Column has no literal default: {column}"
        actual = convert._to_native_value(column.from_literal.type, column.from_literal.value, ydb.QueryClientSettings())
        result_sets = session_pool.execute_with_retries(
            f"SELECT CAST({default} AS {type_name}) AS expected;",
            retry_settings=read_settings,
            settings=settings,
        )
        expected = result_sets[0].rows[0].expected
        if type_name == "DyNumber":
            # DescribeTable and ExecuteQuery may format the same number differently.
            actual, expected = Decimal(actual), Decimal(expected)
        assert actual == expected, f"Column {column_name} has default {actual!r}, expected {expected!r}"

    def drop_columns(self):
        queries = []
        for name in self.all_types.keys():
            query = f"""
                ALTER TABLE `{self.table_name}`
                DROP COLUMN V_{cleanup_type_name(name)};
            """
            queries.append(query)
        with ydb.QuerySessionPool(self.driver) as session_pool:
            for query in queries:
                session_pool.execute_with_retries(query)

    def add_nullable_columns_no_default(self):
        queries = []
        for name in self.all_types.keys():
            query = f"""
                ALTER TABLE `{self.table_name}`
                ADD COLUMN V_{cleanup_type_name(name)} {name};
            """
            queries.append(query)
        with ydb.QuerySessionPool(self.driver) as session_pool:
            for query in queries:
                session_pool.execute_with_retries(query)

    def add_nullable_columns_with_defaults(self):
        queries = []
        for i, name in enumerate(self.all_types.keys()):
            query = f"""
                ALTER TABLE `{self.table_name}`
                ADD COLUMN V_{cleanup_type_name(name)} {name} DEFAULT {type_to_literal_lambda[name](i)};
            """
            queries.append(query)
        with ydb.QuerySessionPool(self.driver) as session_pool:
            for query in queries:
                session_pool.execute_with_retries(query)

    def set_default_columns(self):
        queries = []
        for i, name in enumerate(self.all_types.keys()):
            query = f"""
                ALTER TABLE `{self.table_name}`
                ALTER COLUMN V_{cleanup_type_name(name)} SET DEFAULT {type_to_literal_lambda[name](i)};
            """
            queries.append(query)
        with ydb.QuerySessionPool(self.driver) as session_pool:
            for query in queries:
                session_pool.execute_with_retries(query)

    def drop_default_columns(self):
        queries = []
        for name in self.all_types.keys():
            query = f"""
                ALTER TABLE `{self.table_name}`
                ALTER COLUMN V_{cleanup_type_name(name)} DROP DEFAULT;
            """
            queries.append(query)
        with ydb.QuerySessionPool(self.driver) as session_pool:
            for query in queries:
                session_pool.execute_with_retries(query)

    def clear_table(self):
        with ydb.QuerySessionPool(self.driver) as session_pool:
            session_pool.execute_with_retries(f"DELETE FROM `{self.table_name}`")

    def check_columns_are_null(self):
        last_partition_num = 2 ** 64 - self.rows_per_partition - 1
        projection = ", ".join([f"V_{cleanup_type_name(name)}" for name in self.all_types.keys()])

        with ydb.QuerySessionPool(self.driver) as session_pool:
            for partition_num in range(0, last_partition_num, last_partition_num // (self.partitions_count - 1)):
                for i in range(self.rows_per_partition):
                    query = f"""
                        SELECT {projection} FROM `{self.table_name}` WHERE K1 = {partition_num + i};
                    """
                    result_sets = session_pool.execute_with_retries(query)
                    rows = []
                    for result_set in result_sets:
                        rows.extend(result_set.rows)
                    assert len(rows) == 1
                    for name in self.all_types.keys():
                        col_name = f"V_{cleanup_type_name(name)}"
                        assert rows[0][col_name] is None, \
                            f"Column {col_name} should be NULL but got {rows[0][col_name]}"

    def check_fill_table_fails(self):
        query = f"""
            UPSERT INTO `{self.table_name}` (K1) VALUES (0);
        """
        with ydb.QuerySessionPool(self.driver) as session_pool:
            with pytest.raises(Exception):
                session_pool.execute_with_retries(query)


class TestDefaultFromExpression(RestartToAnotherVersionFixture):
    # Keep the expression volatile while making its result predictable.
    default_expr = "RandomNumber(1) * 0ul + 42ul"

    @pytest.fixture(autouse=True, scope="function")
    def setup(self):
        if min(self.versions) < (27, 1):
            pytest.skip("DEFAULT from expression is supported since 27.1")

        yield from self.setup_cluster(extra_feature_flags=["enable_default_from_expression"])

    def query(self, sql):
        with ydb.QuerySessionPool(self.driver) as pool:
            return pool.execute_with_retries(sql)

    def check_rows(self, expected):
        rows = self.query("SELECT id, value FROM expression_defaults ORDER BY id;")[0].rows
        assert [(row.id, row.value) for row in rows] == expected

    def check_default_expression(self):
        row, = self.query("SHOW CREATE TABLE expression_defaults;")[0].rows
        assert f"DEFAULT {self.default_expr}" in row.CreateQuery

    def test_create_table(self):
        self.query(f"""
            CREATE TABLE expression_defaults (
                id Int32 NOT NULL,
                value Uint64 DEFAULT {self.default_expr},
                PRIMARY KEY (id)
            );
        """)
        self.query("INSERT INTO expression_defaults (id) VALUES (1);")
        self.query("INSERT INTO expression_defaults (id, value) VALUES (2, 7ul);")
        self.check_rows([(1, 42), (2, 7)])

        self.change_cluster_version()

        self.check_default_expression()
        self.check_rows([(1, 42), (2, 7)])
        self.query("INSERT INTO expression_defaults (id) VALUES (3);")
        self.check_rows([(1, 42), (2, 7), (3, 42)])

    def test_set_default(self):
        self.query("""
            CREATE TABLE expression_defaults (
                id Int32 NOT NULL,
                value Uint64,
                PRIMARY KEY (id)
            );
        """)
        self.query("INSERT INTO expression_defaults (id) VALUES (1);")
        self.query(f"ALTER TABLE expression_defaults ALTER COLUMN value SET DEFAULT {self.default_expr};")
        self.query("INSERT INTO expression_defaults (id) VALUES (2);")
        self.check_rows([(1, None), (2, 42)])

        self.change_cluster_version()

        self.check_default_expression()
        self.check_rows([(1, None), (2, 42)])
        self.query("INSERT INTO expression_defaults (id) VALUES (3);")
        self.check_rows([(1, None), (2, 42), (3, 42)])

    @pytest.mark.skip(reason="ADD COLUMN with an arbitrary DEFAULT is pending (#64105)")
    def test_add_column(self):
        self.query("CREATE TABLE expression_defaults (id Int32 NOT NULL, PRIMARY KEY (id));")
        self.query("INSERT INTO expression_defaults (id) VALUES (1);")
        self.query(f"ALTER TABLE expression_defaults ADD COLUMN value Uint64 DEFAULT {self.default_expr};")
        self.query("INSERT INTO expression_defaults (id) VALUES (2);")
        self.check_rows([(1, 42), (2, 42)])

        self.change_cluster_version()

        self.check_default_expression()
        self.check_rows([(1, 42), (2, 42)])
        self.query("INSERT INTO expression_defaults (id) VALUES (3);")
        self.check_rows([(1, 42), (2, 42), (3, 42)])
