import pytest

from ydb.tests.library.compatibility.fixtures import RestartToAnotherVersionFixture
from ydb.tests.oss.ydb_sdk_import import ydb


class TestGeneratedColumns(RestartToAnotherVersionFixture):
    @pytest.fixture(autouse=True, scope="function")
    def setup(self):
        if min(self.versions) < (27, 1):
            pytest.skip("Generated columns are supported since 27.1")

        yield from self.setup_cluster(
            extra_feature_flags=[
                "enable_generated_stored",
                "enable_generated_virtual",
                "enable_add_column_generated_virtual",
            ],
        )

    def query(self, sql):
        with ydb.QuerySessionPool(self.driver) as pool:
            return pool.execute_with_retries(sql)

    def check_rows(self, expected):
        rows = self.query("SELECT id, calculated FROM generated_columns ORDER BY id;")[0].rows
        assert [(row.id, row.calculated) for row in rows] == expected

    def restart_and_check(self):
        self.check_rows([(1, 21)])

        self.change_cluster_version()

        self.check_rows([(1, 21)])
        self.query("UPDATE generated_columns SET source = 15 WHERE id = 1;")
        self.query("INSERT INTO generated_columns (id) VALUES (2);")
        self.check_rows([(1, 31), (2, 2)])

    @pytest.mark.parametrize("kind", ["STORED", "VIRTUAL"])
    def test_create_table(self, kind):
        self.query(f"""
            CREATE TABLE generated_columns (
                id Int32 NOT NULL,
                source Int32,
                calculated Int32 GENERATED ALWAYS AS (COALESCE(source, 0) * 2 + id) {kind},
                PRIMARY KEY (id)
            );
        """)
        self.query("INSERT INTO generated_columns (id, source) VALUES (1, 10);")
        self.restart_and_check()

    @pytest.mark.parametrize(
        "kind",
        [
            "VIRTUAL",
            pytest.param("STORED", marks=pytest.mark.skip(reason="ADD COLUMN STORED is pending (#56859)")),
        ],
    )
    def test_add_column(self, kind):
        self.query("""
            CREATE TABLE generated_columns (
                id Int32 NOT NULL,
                source Int32,
                PRIMARY KEY (id)
            );
        """)
        self.query("INSERT INTO generated_columns (id, source) VALUES (1, 10);")
        self.query(f"""
            ALTER TABLE generated_columns
                ADD COLUMN calculated Int32 GENERATED ALWAYS AS (COALESCE(source, 0) * 2 + id) {kind};
        """)
        self.restart_and_check()
