from itertools import count

import pytest

from ydb.tests.library.compatibility.fixtures import RestartToAnotherVersionFixture
from ydb.tests.oss.ydb_sdk_import import ydb


class TestGeneratedColumns(RestartToAnotherVersionFixture):
    source_expression = "COALESCE(source, 0) * 2 + id"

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

    def check_column_definitions(self, table_name, expected):
        row, = self.query(f"SHOW CREATE TABLE `{table_name}`;")[0].rows
        ddl = row.CreateQuery
        definitions = [line.strip() for line in ddl.splitlines()]
        for column, clause in expected.items():
            assert any(line.startswith(f"`{column}` ") and clause in line for line in definitions), ddl

    def restart_and_check(self, kind):
        self.check_rows([(1, 21)])

        self.change_cluster_version()

        self.check_column_definitions(
            "generated_columns",
            {"calculated": f"GENERATED ALWAYS AS ({self.source_expression}) {kind}"},
        )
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
                calculated Int32 GENERATED ALWAYS AS ({self.source_expression}) {kind},
                PRIMARY KEY (id)
            );
        """)
        self.query("INSERT INTO generated_columns (id, source) VALUES (1, 10);")
        self.restart_and_check(kind)

    def test_create_table_with_mixed_expressions(self):
        literal_values = count(10, step=10)
        expression_values = count(100, step=100)
        literal_default = next(literal_values)
        default_range = range(1_000, 2_000)
        default_clause = f"DEFAULT RandomNumber(1) % {len(default_range)}ul + {default_range.start}ul"
        generated_columns = {
            "stored_literal": "GENERATED ALWAYS AS (literal_value + 1ul) STORED",
            "virtual_literal": "GENERATED ALWAYS AS (literal_value + 1ul) VIRTUAL",
            "stored_literal_copy": "GENERATED ALWAYS AS (literal_value + 1ul) STORED",
            "stored_literal_plus_two": "GENERATED ALWAYS AS (literal_value + 2ul) STORED",
            "stored_expression": "GENERATED ALWAYS AS (expression_value * 2ul) STORED",
            "virtual_expression": "GENERATED ALWAYS AS (expression_value * 2ul) VIRTUAL",
            "virtual_expression_copy": "GENERATED ALWAYS AS (expression_value * 2ul) VIRTUAL",
            "virtual_expression_triple": "GENERATED ALWAYS AS (expression_value * 3ul) VIRTUAL",
        }
        generated_definitions = ",\n                ".join(
            f"{column} Uint64 {clause}" for column, clause in generated_columns.items()
        )

        self.query(f"""
            CREATE TABLE mixed_generated_columns (
                id Int32 NOT NULL,
                literal_value Uint64 DEFAULT {literal_default}ul,
                expression_value Uint64 {default_clause},
                {generated_definitions},
                PRIMARY KEY (id)
            );
        """)

        columns = ("id", "literal_value", "expression_value", *generated_columns)

        def insert_with_defaults(row_id):
            row, = self.query(f"""
                INSERT INTO mixed_generated_columns (id) VALUES ({row_id})
                RETURNING expression_value;
            """)[0].rows
            assert row.expression_value in default_range
            return row.expression_value

        def check_mixed_rows(expected_sources):
            rows = self.query(f"SELECT {', '.join(columns)} FROM mixed_generated_columns ORDER BY id;")[0].rows
            expected_rows = []
            for row_id, literal, expression in expected_sources:
                from_literal = literal + 1
                from_expression = expression * 2
                expected_rows.append((
                    row_id, literal, expression,
                    from_literal, from_literal, from_literal, literal + 2,
                    from_expression, from_expression, from_expression, expression * 3,
                ))
            assert [tuple(row[column] for column in columns) for row in rows] == expected_rows

        defaulted_id, explicit_id, new_id = range(1, 4)
        defaulted_expression = insert_with_defaults(defaulted_id)
        explicit_literal = next(literal_values)
        explicit_expression = next(expression_values)
        self.query(f"""
            INSERT INTO mixed_generated_columns (id, literal_value, expression_value)
            VALUES ({explicit_id}, {explicit_literal}ul, {explicit_expression}ul);
        """)
        original_sources = [
            (defaulted_id, literal_default, defaulted_expression),
            (explicit_id, explicit_literal, explicit_expression),
        ]
        check_mixed_rows(original_sources)

        self.change_cluster_version()

        self.check_column_definitions(
            "mixed_generated_columns",
            {"expression_value": default_clause, **generated_columns},
        )
        check_mixed_rows(original_sources)
        updated_expression = next(expression_values)
        updated_literal = next(literal_values)
        self.query(f"""
            UPDATE mixed_generated_columns SET expression_value = {updated_expression}ul WHERE id = {defaulted_id};
        """)
        self.query(f"""
            UPDATE mixed_generated_columns SET literal_value = {updated_literal}ul WHERE id = {explicit_id};
        """)
        new_expression = insert_with_defaults(new_id)
        check_mixed_rows([
            (defaulted_id, literal_default, updated_expression),
            (explicit_id, updated_literal, explicit_expression),
            (new_id, literal_default, new_expression),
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
                ADD COLUMN calculated Int32 GENERATED ALWAYS AS ({self.source_expression}) {kind};
        """)
        self.restart_and_check(kind)
