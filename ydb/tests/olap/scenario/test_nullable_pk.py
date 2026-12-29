import random
from typing import Dict, List, Optional, Tuple

from conftest import BaseTestSet
from ydb.tests.olap.scenario.helpers import (
    ScenarioTestHelper,
    TestContext,
    CreateTable,
)
from ydb.tests.olap.common.thread_helper import TestThread, TestThreads
from ydb.tests.olap.lib.utils import get_external_param
from ydb import PrimitiveType

Key = Tuple[Optional[int], Optional[int]]


class TestNullablePk(BaseTestSet):
    """Concurrent writers fill a column table whose key columns are nullable, the final state is compared with what they wrote."""

    schema = (
        ScenarioTestHelper.Schema()
        .with_column(name="a", type=PrimitiveType.Int64)
        .with_column(name="b", type=PrimitiveType.Int64)
        .with_column(name="v", type=PrimitiveType.Int64)
        .with_key_columns("a", "b")
    )
    table_name = "nullable_pk"
    # the keys of a writer start here, so the writers never touch each other's rows
    writer_range = 1000000

    @classmethod
    def _get_cluster_config(cls):
        config = super()._get_cluster_config()
        config.yaml_config["column_shard_config"]["allow_nullable_columns_in_pk"] = True
        return config

    @staticmethod
    def _literal(value: Optional[int]) -> str:
        return "NULL" if value is None else str(value)

    @staticmethod
    def _condition(key: Key) -> str:
        return " AND ".join(f"{name} IS NULL" if value is None else f"{name} = {value}" for name, value in zip(("a", "b"), key))

    @staticmethod
    def _key_order(key: Key):
        # NULL is the smallest value of a key cell
        return tuple((value is not None, value or 0) for value in key)

    def _random_key(self, writer: int, keys_count: int) -> Key:
        value = writer * self.writer_range + random.randrange(keys_count)
        kind = random.randrange(4)
        if kind == 0:
            return (None, value)
        if kind == 1:
            return (value, None)
        if kind == 2 and writer == 0:
            # the key without any value belongs to the first writer
            return (None, None)
        return (value, value)

    @staticmethod
    def _scan(sth: ScenarioTestHelper, yql: str) -> list:
        result = sth.execute_scan_query(yql)
        return [] if result is None else result.result_set.rows

    def _check_own_rows(self, sth: ScenarioTestHelper, path: str, writer: int, expected: Dict[Key, int]):
        low = writer * self.writer_range
        high = low + self.writer_range
        # the rows of the writer that have NULL in the first key column: a range of the key under the NULL prefix
        rows = self._scan(sth, f"SELECT b, v FROM `{path}` WHERE a IS NULL AND b >= {low} AND b < {high} ORDER BY b")
        actual = [(row["b"], row["v"]) for row in rows]
        assert actual == sorted((key[1], v) for key, v in expected.items() if key[0] is None and key[1] is not None), f"writer {writer}"
        # and the ones that have it in the second one: no key range, a filter
        rows = self._scan(sth, f"SELECT a, v FROM `{path}` WHERE b IS NULL AND a >= {low} AND a < {high} ORDER BY a")
        actual = [(row["a"], row["v"]) for row in rows]
        assert actual == sorted((key[0], v) for key, v in expected.items() if key[1] is None and key[0] is not None), f"writer {writer}"

    def _writer(self, ctx: TestContext, writer: int, iterations: int, keys_count: int) -> Dict[Key, int]:
        sth = ScenarioTestHelper(ctx)
        path = sth.get_full_path(self.table_name)
        expected: Dict[Key, int] = {}
        version = 0
        for iteration in range(iterations):
            operation = random.randrange(3)
            # a statement that names a key twice would leave it to the database which of the values stays
            keys = list({self._random_key(writer, keys_count) for _ in range(random.randint(1, 40))})
            if operation == 0:
                batch: List[Dict[str, Optional[int]]] = []
                for key in keys:
                    version += 1
                    batch.append({"a": key[0], "b": key[1], "v": version})
                    expected[key] = version
                sth.bulk_upsert_data(self.table_name, self.schema, batch)
            elif operation == 1:
                values = []
                for key in keys[:10]:
                    version += 1
                    values.append(f"({self._literal(key[0])}, {self._literal(key[1])}, {version})")
                    expected[key] = version
                sth.execute_query(f"UPSERT INTO `{path}` (a, b, v) VALUES {', '.join(values)}", retries=20)
            else:
                for key in keys[:3]:
                    sth.execute_query(f"DELETE FROM `{path}` WHERE {self._condition(key)}", retries=20)
                    expected.pop(key, None)
            if iteration % 5 == 4:
                self._check_own_rows(sth, path, writer, expected)
        return expected

    def scenario_concurrent_writers(self, ctx: TestContext):
        sth = ScenarioTestHelper(ctx)
        writers_count = int(get_external_param("writers_count", "4"))
        iterations = int(get_external_param("iterations", "40"))
        keys_count = int(get_external_param("keys_count", "200"))
        sth.execute_scheme_query(CreateTable(self.table_name).with_schema(self.schema))

        threads: TestThreads = TestThreads()
        for writer in range(writers_count):
            threads.append(TestThread(target=self._writer, args=[ctx, writer, iterations, keys_count]))
        threads.start_all()
        expected: Dict[Key, int] = {}
        for thread in threads.threads:
            expected.update(thread.join())

        path = sth.get_full_path(self.table_name)
        rows = self._scan(sth, f"SELECT a, b, v FROM `{path}` ORDER BY a, b")
        actual = [(row["a"], row["b"], row["v"]) for row in rows]
        assert actual == [(key[0], key[1], expected[key]) for key in sorted(expected, key=self._key_order)]

        counts = self._scan(sth, f"SELECT COUNT(*) AS rows_count, COUNT(a) AS a_count, COUNT(b) AS b_count FROM `{path}`")[0]
        assert counts["rows_count"] == len(expected)
        assert counts["a_count"] == sum(key[0] is not None for key in expected)
        assert counts["b_count"] == sum(key[1] is not None for key in expected)
        # the scenario is about NULL keys: rows with NULL in either key column must be left
        assert counts["a_count"] < len(expected) and counts["b_count"] < len(expected)
