from concurrent.futures import ThreadPoolExecutor
import time

import pytest
import ydb

from ydb.tests.library.stress.fixtures import StressFixture
from ydb.tests.stress.common.instrumented_pools import InstrumentedQuerySessionPool


def exercise_generated_column(execute, table, column_type, add_column):
    definition = f"result Int32 NOT NULL GENERATED ALWAYS AS (key + 2 * COALESCE(payload, 0)) {column_type}"
    generated_column = "" if add_column else definition + ","
    execute(f"""
        CREATE TABLE {table} (
            key Int32 NOT NULL,
            payload Int32,
            {generated_column}
            PRIMARY KEY (key)
        ) WITH (PARTITION_AT_KEYS = (32, 64));
    """)

    def insert_batch(start, stop):
        values = {key: key * 3 if key % 2 else None for key in range(start, stop)}
        rows = ", ".join(f"({key}, {value if value is not None else 'NULL'})" for key, value in values.items())
        execute(f"INSERT INTO {table} (key, payload) VALUES {rows};")
        return values

    def check_rows(values):
        rows = execute(f"SELECT key, payload, result FROM {table} ORDER BY key;")[0].rows
        assert [(row.key, row.payload, row.result) for row in rows] == [
            (key, payload, key + 2 * (payload or 0)) for key, payload in sorted(values.items())
        ]

    values = insert_batch(0, 96)
    if add_column:
        execute(f"ALTER TABLE {table} ADD COLUMN {definition};")
    check_rows(values)

    values.update(insert_batch(96, 128))
    execute(f"UPDATE {table} SET payload = payload + 100 WHERE key >= 32 AND key < 64;")
    for key in range(32, 64):
        if values[key] is not None:
            values[key] += 100
    execute(f"UPSERT INTO {table} (key, payload) VALUES (0, 100), (1, NULL);")
    values.update({0: 100, 1: None})
    check_rows(values)

    rows = execute(f"SELECT key FROM {table} WHERE result = 200 ORDER BY key;")[0].rows
    assert [row.key for row in rows] == [0]
    execute(f"DROP TABLE {table};")


class TestGeneratedColumns(StressFixture):
    @pytest.fixture(autouse=True)
    def setup(self):
        yield from self.setup_cluster(
            extra_feature_flags=[
                "enable_generated_stored",
                "enable_generated_virtual",
                "enable_add_column_generated_virtual",
            ],
            table_service_config={"enable_index_stream_write": True},
        )

    @pytest.mark.parametrize(
        "column_type,add_column",
        [
            pytest.param("STORED", False, id="create-stored"),
            pytest.param("VIRTUAL", False, id="create-virtual"),
            pytest.param("VIRTUAL", True, id="add-virtual"),
            pytest.param(
                "STORED", True, id="add-stored",
                marks=pytest.mark.skip(reason="ADD COLUMN STORED is tracked in #56859"),
            ),
        ],
    )
    def test_generated_column(self, column_type, add_column):
        settings = ydb.BaseRequestSettings().with_timeout(20)
        deadline = time.monotonic() + int(self.base_duration)

        with InstrumentedQuerySessionPool(self.driver, size=4) as pool:
            def execute(query):
                return pool.execute_with_retries(query, settings=settings)

            def run(worker):
                iteration = 0
                while iteration == 0 or time.monotonic() < deadline:
                    table = f"`{self.database}/generated_{worker}_{iteration}`"
                    exercise_generated_column(execute, table, column_type, add_column)
                    iteration += 1

            with ThreadPoolExecutor(max_workers=4) as workers:
                list(workers.map(run, range(4)))

        assert all(node.is_alive() for node in self.cluster.nodes.values())
