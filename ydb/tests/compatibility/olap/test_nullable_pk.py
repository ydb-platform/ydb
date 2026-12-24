import pytest

from ydb.tests.library.compatibility.fixtures import RollingUpgradeAndDowngradeFixture
from ydb.tests.oss.ydb_sdk_import import ydb


class TestNullablePk(RollingUpgradeAndDowngradeFixture):
    """
    A column table with nullable primary key columns lives through a rolling upgrade and downgrade.
    On every step rows with NULL in the key are written, changed, deleted and read back.
    The answers are checked against a row table that gets the same statements and against the state the test keeps itself.
    """

    row_table = "nullable_pk_row"
    column_table = "nullable_pk_column"

    @pytest.fixture(autouse=True, scope="function")
    def setup(self):
        # Older column shards take the nullability of a key column from the flag of their node instead of the table schema
        # and lose NULL when they copy key cells, so a table with NULL keys must not be served by them.
        if min(self.versions) < (27, 1):
            pytest.skip("NULL in the key of a column table is supported starting from 27.1")

        yield from self.setup_cluster(
            column_shard_config={
                "disabled_on_scheme_shard": False,
                "allow_nullable_columns_in_pk": True,
            },
        )

    def _execute(self, query, idempotent=True):
        with ydb.QuerySessionPool(self.driver) as session_pool:
            return session_pool.execute_with_retries(query, retry_settings=ydb.RetrySettings(idempotent=idempotent))

    def _create_tables(self):
        columns = "a Int64, b Int64, v Int32, PRIMARY KEY (a, b)"
        self._execute(f"CREATE TABLE `{self.row_table}` ({columns});", idempotent=False)
        self._execute(
            f"""
            CREATE TABLE `{self.column_table}` ({columns})
            PARTITION BY HASH(a, b)
            WITH (STORE = COLUMN, PARTITION_COUNT = 4);
            """,
            idempotent=False,
        )

    @staticmethod
    def _literal(value):
        return "NULL" if value is None else str(value)

    def _upsert(self, rows):
        values = ", ".join(f"({self._literal(a)}, {self._literal(b)}, {v})" for a, b, v in rows)
        for table in (self.row_table, self.column_table):
            self._execute(f"UPSERT INTO `{table}` (a, b, v) VALUES {values};")
        for a, b, v in rows:
            self.expected[(a, b)] = v

    @staticmethod
    def _condition(a, b):
        return " AND ".join(f"{name} IS NULL" if value is None else f"{name} = {value}" for name, value in (("a", a), ("b", b)))

    def _delete(self, a, b):
        for table in (self.row_table, self.column_table):
            self._execute(f"DELETE FROM `{table}` WHERE {self._condition(a, b)};")
        self.expected.pop((a, b), None)

    def _update(self, a, b, v):
        for table in (self.row_table, self.column_table):
            self._execute(f"UPDATE `{table}` SET v = {v} WHERE {self._condition(a, b)};")
        if (a, b) in self.expected:
            self.expected[(a, b)] = v

    def _select(self, query, table):
        result_sets = self._execute(query.format(table=table))
        return [tuple(row.values()) for row in result_sets[0].rows]

    @staticmethod
    def _key_order(key):
        # NULL is the smallest value of a key cell
        return tuple((value is not None, value or 0) for value in key)

    def _check(self, step):
        """step is the number of the last step that has written its rows"""
        all_rows = "SELECT a, b, v FROM `{table}` ORDER BY a, b;"
        expected = [(a, b, self.expected[(a, b)]) for a, b in sorted(self.expected, key=self._key_order)]
        for table in (self.row_table, self.column_table):
            assert self._select(all_rows, table) == expected, f"step {step}: rows of {table}"

        queries = [
            "SELECT a, b, v FROM `{table}` ORDER BY a DESC, b DESC LIMIT 5;",
            "SELECT a, b, v FROM `{table}` ORDER BY a, b LIMIT 3;",
            "SELECT b, v FROM `{table}` WHERE a IS NULL ORDER BY b;",
            "SELECT a, v FROM `{table}` WHERE b IS NULL ORDER BY a;",
            "SELECT v FROM `{table}` WHERE a IS NULL AND b IS NULL;",
            "SELECT b, v FROM `{table}` WHERE a IS NULL AND b > 0 ORDER BY b DESC LIMIT 2;",
            f"SELECT v FROM `{{table}}` WHERE a = {step} AND b IS NULL;",
            f"SELECT v FROM `{{table}}` WHERE a IS NULL AND b = {step};",
            "SELECT a, b, v FROM `{table}` WHERE a IS NOT NULL AND b IS NOT NULL ORDER BY a, b;",
            "SELECT COUNT(*), COUNT(a), COUNT(b), MIN(a), MAX(a), MIN(b), MAX(b), SUM(v) FROM `{table}`;",
            "SELECT a, COUNT(*) AS c, SUM(v) AS s FROM `{table}` GROUP BY a ORDER BY a;",
        ]
        for query in queries:
            assert self._select(query, self.column_table) == self._select(query, self.row_table), f"step {step}: {query}"

    def test_nullable_pk(self):
        self.expected = {}
        self._create_tables()
        # written by the old version before any node is replaced
        self._upsert([(None, None, -1), (None, 0, 0), (0, None, 0), (0, 0, 0)])
        self._check(0)

        for step, _ in enumerate(self.roll(), start=1):
            # every step leaves rows of its own and a new version of the key (NULL, NULL)
            self._upsert([(None, step, step), (step, None, step), (step, step, step), (None, None, step)])
            # rows that the previous step wrote, maybe on a node of the other version
            self._update(step - 1, None, 1000 + step)
            self._delete(None, step - 1)
            self._check(step)

        # the four rows written at the start, then every step added three rows and deleted one
        assert len(self.expected) == 4 + 2 * step
