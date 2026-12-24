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
                "enable_default_from_expression",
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

    def test_create_table_with_mixed_expressions(self):
        self.query("""
            CREATE TABLE mixed_generated_columns (
                id Int32 NOT NULL,
                literal_value Uint64 DEFAULT 7ul,
                expression_value Uint64 DEFAULT RandomNumber(1) * 0ul + 42ul,
                stored_literal Uint64 GENERATED ALWAYS AS (literal_value + 1ul) STORED,
                virtual_literal Uint64 GENERATED ALWAYS AS (literal_value + 1ul) VIRTUAL,
                stored_literal_copy Uint64 GENERATED ALWAYS AS (literal_value + 1ul) STORED,
                stored_expression Uint64 GENERATED ALWAYS AS (expression_value * 2ul) STORED,
                virtual_expression Uint64 GENERATED ALWAYS AS (expression_value * 2ul) VIRTUAL,
                virtual_expression_copy Uint64 GENERATED ALWAYS AS (expression_value * 2ul) VIRTUAL,
                PRIMARY KEY (id)
            );
        """)

        columns = (
            "id", "literal_value", "expression_value",
            "stored_literal", "virtual_literal", "stored_literal_copy",
            "stored_expression", "virtual_expression", "virtual_expression_copy",
        )

        def check_mixed_rows(expected):
            rows = self.query(f"SELECT {', '.join(columns)} FROM mixed_generated_columns ORDER BY id;")[0].rows
            assert [tuple(row[column] for column in columns) for row in rows] == expected

        self.query("INSERT INTO mixed_generated_columns (id) VALUES (1);")
        self.query("INSERT INTO mixed_generated_columns (id, literal_value, expression_value) VALUES (2, 11ul, 13ul);")
        original_rows = [(1, 7, 42, 8, 8, 8, 84, 84, 84), (2, 11, 13, 12, 12, 12, 26, 26, 26)]
        check_mixed_rows(original_rows)

        self.change_cluster_version()

        check_mixed_rows(original_rows)
        self.query("UPDATE mixed_generated_columns SET expression_value = 21ul WHERE id = 1;")
        self.query("UPDATE mixed_generated_columns SET literal_value = 17ul WHERE id = 2;")
        self.query("INSERT INTO mixed_generated_columns (id) VALUES (3);")
        check_mixed_rows([
            (1, 7, 21, 8, 8, 8, 42, 42, 42),
            (2, 17, 13, 18, 18, 18, 26, 26, 26),
            (3, 7, 42, 8, 8, 8, 84, 84, 84),
        ])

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
