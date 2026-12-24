# -*- coding: utf-8 -*-
import pytest
import yatest
import os
from ydb.tests.library.compatibility.fixtures import (
    RestartToAnotherVersionFixture,
    prepare_table_service_config,
    string_version_to_tuple,
)
from ydb.tests.oss.ydb_sdk_import import ydb

from decimal import Decimal


@pytest.mark.parametrize("versions, expected", [
    (("26.1.1.ent.5", "stable-25-4-1"), {}),
    (("stable-25-4-1", "current"), {}),
    (("26.1.1.10", "stable-26-2-1"), {}),
    (("current", None), {}),
    (("stable-26-2-1", "current"), {"enable_compile_cache_warmup": False}),
])
def test_shared_table_service_config(versions, expected):
    versions = [string_version_to_tuple(v) if v else None for v in versions]
    overrides = {"enable_htap_tx": True}
    assert prepare_table_service_config(overrides, versions) == {**overrides, **expected}
    assert overrides == {"enable_htap_tx": True}


def test_explicit_compile_cache_warmup():
    overrides = {"enable_compile_cache_warmup": True}
    assert prepare_table_service_config(overrides, [(26, 4), (27, 1)]) == overrides


class TestCompatibility(RestartToAnotherVersionFixture):
    @pytest.fixture(autouse=True, scope="function")
    def setup(self):
        yield from self.setup_cluster(
            extra_feature_flags=[
                # "enable_table_datetime64", # uncomment for 64 datetime in tpc-h/tpc-ds
                "enable_parameterized_decimal",
            ],
            column_shard_config={
                'disabled_on_scheme_shard': False,
            }
        )

    def execute_query(self, query_body):
        with ydb.QuerySessionPool(self.driver) as pool:
            result_sets = pool.execute_with_retries(query_body)
        return result_sets[0].rows if result_sets else []

    @pytest.mark.parametrize("store_type", ["row", "column"])
    def test_simple(self, store_type):
        if store_type == "column" and min(self.versions) < (25, 1, 3):
            pytest.skip("compatibility for column tables is not supported in < 25.1.3")

        def upsert_and_check_sum(self, iteration_count=1, start_index=0):
            id_ = start_index

            upsert_count = 200
            iteration_count = iteration_count
            for i in range(iteration_count):
                rows = []
                for j in range(upsert_count):
                    row = {}
                    row["id"] = id_
                    row["value"] = 1
                    row["payload"] = "DEADBEEF" * 1024 * 16  # 128 kb
                    row["income"] = Decimal("123.001").quantize(Decimal('0.000000000'))

                    rows.append(row)
                    id_ += 1

                column_types = ydb.BulkUpsertColumns()
                column_types.add_column("id", ydb.PrimitiveType.Uint64)
                column_types.add_column("value", ydb.PrimitiveType.Uint64)
                column_types.add_column("payload", ydb.PrimitiveType.Utf8)
                column_types.add_column("income", ydb.DecimalType())
                self.driver.table_client.bulk_upsert(
                    f"{self.database_path}/sample_table", rows, column_types
                )

            query_body = "SELECT SUM(value) as sum_value from `sample_table`"
            assert self.execute_query(query_body)[0]['sum_value'] == upsert_count * iteration_count + start_index

        def create_table(self, store_type):
            query = """create table `sample_table` (
                            id Uint64 NOT NULL, value Uint64,
                            payload Utf8, income Decimal(22,9),
                            PRIMARY KEY(id)
                            ) WITH (
                            STORE = {store_type},
                            AUTO_PARTITIONING_BY_SIZE = ENABLED,
                            AUTO_PARTITIONING_PARTITION_SIZE_MB = 1);""".format(store_type=store_type.upper())
            with ydb.QuerySessionPool(self.driver) as pool:
                pool.execute_with_retries(query)

        create_table(self, store_type)
        upsert_and_check_sum(self)
        self.change_cluster_version()
        assert self.execute_query('select count(*) as row_count from `sample_table`')[0]['row_count'] == 200, 'Expected 200 rows after update version'
        upsert_and_check_sum(self, iteration_count=2, start_index=100)
        assert self.execute_query('select count(*) as row_count from `sample_table`')[0]['row_count'] == 500, 'Expected 500 rows: update 100-200 rows and added 300 rows'

    @pytest.mark.parametrize("store_type, date64", [
        pytest.param("row",    False, id="row"),
        pytest.param("column", False, id="column"),
        pytest.param("column", True,  id="column-date64")
    ])
    def test_tpch1(self, store_type, date64):
        if date64 and min(self.versions) < (25, 1):
            pytest.skip("date64 is not supported in 24-4")

        if store_type == "column" and min(self.versions) < (25, 1) and max(self.versions) >= (25, 1):
            pytest.skip("no compatibility with 24-4")

        if date64:
            date_args = ["--datetime-types=dt64"]
        else:
            date_args = ["--datetime-types=dt32"]

        result_json_path = os.path.join(yatest.common.test_output_path(), "result.json")
        query_output_path = os.path.join(yatest.common.test_output_path(), "query_output.json")
        init_command = [
            yatest.common.binary_path(os.getenv("YDB_CLI_BINARY")),
            "--verbose",
            "--endpoint",
            "grpc://localhost:%d" % self.cluster.nodes[1].port,
            "--database=/Root",
            "workload",
            "tpch",
            "-p",
            "tpch",
            "init",
            "--store={}".format(store_type),
            "--partition-size=25",
        ] + date_args
        import_command = [
            yatest.common.binary_path(os.getenv("YDB_CLI_BINARY")),
            "--verbose",
            "--endpoint",
            "grpc://localhost:%d" % self.cluster.nodes[1].port,
            "--database=/Root",
            "workload",
            "tpch",
            "-p",
            "tpch",
            "import",
            "generator",
            "--scale=0.1",
        ]
        run_command = [
            yatest.common.binary_path(os.getenv("YDB_CLI_BINARY")),
            "--verbose",
            "--endpoint",
            "grpc://localhost:%d" % self.cluster.nodes[1].port,
            "--database=/Root",
            "workload",
            "tpch",
            "-p",
            "tpch",
            "run",
            "--scale=0.1",
            "--check-canonical",
            "--retries",
            "5",  # in row tables we have to retry query by design
            "--json",
            result_json_path,
            "--output",
            query_output_path,
        ]
        clean_command = [
            yatest.common.binary_path(os.getenv("YDB_CLI_BINARY")),
            "--verbose",
            "--endpoint",
            "grpc://localhost:%d" % self.cluster.nodes[1].port,
            "--database=/Root",
            "workload",
            "tpch",
            "-p",
            "tpch",
            "clean"
        ]

        yatest.common.execute(init_command, wait=True)
        yatest.common.execute(import_command, wait=True)
        yatest.common.execute(run_command, wait=True)
        self.change_cluster_version()
        yatest.common.execute(run_command, wait=True)
        yatest.common.execute(clean_command, wait=True)
