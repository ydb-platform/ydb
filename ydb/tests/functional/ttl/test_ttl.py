# -*- coding: utf-8 -*-

import os
import time

import pytest
from hamcrest import (
    any_of,
    assert_that,
    equal_to,
    has_item,
    has_length,
    has_properties,
    none,
    not_none,
)

from ydb.tests.datashard.lib.vector_index import wait_for_index
from ydb.tests.library.common.wait_for import wait_for_and_assert
from ydb.tests.library.harness.kikimr_runner import KiKiMR
from ydb.tests.library.harness.kikimr_config import KikimrConfigGenerator
from ydb.tests.library.harness.util import LogLevels
from ydb.tests.oss.ydb_sdk_import import ydb


class TestTTL(object):
    EXTRA_FEATURE_FLAGS = ()

    @classmethod
    def setup_class(cls):
        cls.cluster = KiKiMR(KikimrConfigGenerator(
            extra_feature_flags=cls.EXTRA_FEATURE_FLAGS,
            additional_log_configs={
                'FLAT_TX_SCHEMESHARD': LogLevels.DEBUG,
                'TX_DATASHARD': LogLevels.DEBUG,
            },
        ))
        cls.cluster.start()
        cls.endpoint = "%s:%s" % (cls.cluster.nodes[1].host, cls.cluster.nodes[1].port)
        cls.database = '/Root'

    @classmethod
    def teardown_class(cls):
        cls.cluster.stop()

    @classmethod
    def build_table_description(cls):
        return ydb.TableDescription().with_primary_keys(
            'id'
        ).with_columns(
            ydb.Column('id', ydb.OptionalType(ydb.PrimitiveType.Uint64)),
            ydb.Column('expire_at', ydb.OptionalType(ydb.PrimitiveType.Timestamp)),
        ).with_ttl(
            ydb.TtlSettings().with_date_type_column('expire_at')
        )

    @classmethod
    def upsert(cls, session, table):
        session.transaction().execute(
            'upsert into `{}` (id, expire_at) values'
            '(1, cast("1970-01-01T00:00:00.000000Z" as Timestamp)),'
            '(2, cast("1990-03-01T00:00:00.000000Z" as Timestamp)),'
            '(3, cast("2030-04-15T00:00:00.000000Z" as Timestamp));'.format(table),
            commit_tx=True
        )

    def _run_test(self):
        with ydb.Driver(ydb.DriverConfig(self.endpoint, self.database)) as driver:
            with ydb.SessionPool(driver) as pool:
                with pool.checkout() as session:
                    table = os.path.join(self.database, 'table_with_ttl_column')

                    session.create_table(table, self.build_table_description())

                    description = session.describe_table(table)
                    assert_that(description.ttl_settings, not_none())
                    assert_that(any_of(
                        description.ttl_settings.date_type_column,
                        description.ttl_settings.value_since_unix_epoch
                    ), not_none())

                    self.upsert(session, table)

                    # conditional erase runs every 60 second
                    for i in range(60):
                        time.sleep(4)

                        content = list(self._read_table(session, table, columns=('id',)))
                        if len(content) == 1:
                            break

                    content = list(self._read_table(session, table, columns=('id',)))
                    assert_that(content, has_length(1))
                    assert_that(content, has_item(has_properties(id=3)))

    @staticmethod
    def _read_table(session, *args, **kwargs):
        for chunk in iter(session.read_table(*args, **kwargs)):
            for row in chunk.rows:
                yield row


class TestTTLDefaultEnv(TestTTL):
    def test_case(self):
        self._run_test()


class TestTTLOnIndexedTable(TestTTL):
    EXTRA_FEATURE_FLAGS = (
        "enable_vector_index",
        "enable_vector_index_ttl",
        "enable_fulltext_index",
        "enable_compact_fulltext_index",
        "enable_fulltext_index_ttl",
    )

    @classmethod
    def build_table_description(cls):
        return super(TestTTLOnIndexedTable, cls).build_table_description().with_index(
            ydb.TableIndex('by_expire_at').with_index_columns('expire_at')
        )

    def test_case(self):
        self._run_test()

    @pytest.fixture
    def query_pool(self):
        with ydb.Driver(ydb.DriverConfig(self.endpoint, self.database)) as driver:
            with ydb.QuerySessionPool(driver) as pool:
                yield pool

    @staticmethod
    def _select_ids(pool, query):
        return sorted(row.id for row in pool.execute_with_retries(query)[0].rows)

    def _enable_ttl_and_wait(self, pool, table, surviving_ids):
        pool.execute_with_retries(f'ALTER TABLE `{table}` SET (TTL = Interval("PT0S") ON expire_at)')
        wait_for_and_assert(
            lambda: self._select_ids(pool, f'SELECT id FROM `{table}`'),
            equal_to(surviving_ids),
            f"Waiting for TTL on {table}",
            timeout_seconds=240,
        )

    def test_ttl_with_vector_index(self, query_pool):
        query_pool.execute_with_retries("""
            CREATE TABLE ttl_vectors (
                id Uint64 NOT NULL, embedding String, expire_at Timestamp, PRIMARY KEY (id)
            )
        """)
        query_pool.execute_with_retries("""
            $past = CurrentUtcTimestamp() - Interval("P1D");
            $future = CurrentUtcTimestamp() + Interval("P1D");
            UPSERT INTO ttl_vectors (id, embedding, expire_at) VALUES
                (1, Untag(Knn::ToBinaryStringFloat([1.f, 0.f]), "FloatVector"), $past),
                (2, Untag(Knn::ToBinaryStringFloat([2.f, 0.f]), "FloatVector"), $future),
                (3, Untag(Knn::ToBinaryStringFloat([3.f, 0.f]), "FloatVector"), NULL),
                (4, NULL, $past);
        """)
        query_pool.execute_with_retries("""
            ALTER TABLE ttl_vectors ADD INDEX by_embedding GLOBAL USING vector_kmeans_tree
                ON (embedding) COVER (embedding)
                WITH (distance=euclidean, vector_type=float, vector_dimension=2, levels=1, clusters=2)
        """)

        # Cover the distance column and search both clusters so stale posting rows are observable.
        index_query = """
            PRAGMA ydb.KMeansTreeSearchTopSize = "2";
            SELECT id FROM ttl_vectors VIEW by_embedding
            ORDER BY Knn::EuclideanDistance(embedding, Knn::ToBinaryStringFloat([0.f, 0.f]))
            LIMIT 10;
        """
        postings_query = 'SELECT id FROM `ttl_vectors/by_embedding/indexImplPostingTable`'

        assert self._select_ids(query_pool, "SELECT id FROM ttl_vectors") == [1, 2, 3, 4]
        # The completed index build can take a moment to become visible to queries.
        assert wait_for_index(lambda: self._select_ids(query_pool, index_query), timeout_seconds=100) == [1, 2, 3]
        assert self._select_ids(query_pool, postings_query) == [1, 2, 3]
        self._enable_ttl_and_wait(query_pool, 'ttl_vectors', [2, 3])
        assert self._select_ids(query_pool, index_query) == [2, 3]
        assert self._select_ids(query_pool, postings_query) == [2, 3]

    @pytest.mark.parametrize(
        "index_type, predicate",
        [
            ("fulltext_plain", 'FulltextMatch(body, "shared")'),
            ("fulltext_relevance", 'FulltextScore(body, "shared") > 0'),
        ],
        ids=["plain", "relevance"],
    )
    def test_ttl_with_fulltext_index(self, query_pool, index_type, predicate):
        table = f"ttl_{index_type}"

        def matches(term):
            return self._select_ids(
                query_pool, f'SELECT id FROM `{table}` VIEW by_body WHERE FulltextMatch(body, "{term}")'
            )

        def posting_balances():
            # Each selected term occurs in one document. Its add and erase segments cancel, even before compaction.
            rows = query_pool.execute_with_retries(f"""
                SELECT __ydb_token AS term, SUM(IF(__ydb_added, 1, -1)) AS balance
                FROM `{table}/by_body/indexImplTable`
                WHERE __ydb_token IN ("expire"u, "live"u, "unrelated"u)
                GROUP BY __ydb_token, __ydb_segment
            """)[0].rows
            return sorted((row.term, row.balance) for row in rows if row.balance)

        def assert_relevance_documents(expected_ids):
            docs_query = f'SELECT id FROM `{table}/by_body/indexImplDocsTable`'
            assert self._select_ids(query_pool, docs_query) == expected_ids
            stats_query = f'SELECT __ydb_doc_count AS doc_count FROM `{table}/by_body/indexImplStatsTable`'
            assert [row.doc_count for row in query_pool.execute_with_retries(stats_query)[0].rows] == [len(expected_ids)]

        query_pool.execute_with_retries(f"""
            CREATE TABLE `{table}` (
                id Uint64 NOT NULL, body Utf8, expire_at Timestamp, PRIMARY KEY (id),
                INDEX by_body GLOBAL USING {index_type} ON (body) WITH (tokenizer=standard)
            )
        """)
        query_pool.execute_with_retries(f"""
            UPSERT INTO `{table}` (id, body, expire_at) VALUES
                (2, "shared live"u, CurrentUtcTimestamp() + Interval("P1D")),
                (3, "unrelated"u, NULL);
        """)
        # Relevance uses the total document count and length of the indexed corpus.
        columns = 'id, FulltextScore(body, "shared") AS score' if index_type == "fulltext_relevance" else 'id'
        index_query = f'SELECT {columns} FROM `{table}` VIEW by_body WHERE {predicate} ORDER BY id'
        live_results = query_pool.execute_with_retries(index_query)[0].rows
        assert [row.id for row in live_results] == [2]

        query_pool.execute_with_retries(f"""
            UPSERT INTO `{table}` (id, body, expire_at) VALUES
                (1, "shared expire expire"u, CurrentUtcTimestamp() - Interval("P1D"));
        """)
        before_ttl = query_pool.execute_with_retries(index_query)[0].rows
        assert self._select_ids(query_pool, f'SELECT id FROM `{table}`') == [1, 2, 3]
        assert [row.id for row in before_ttl] == [1, 2]
        assert matches("expire") == [1]
        assert matches("unrelated") == [3]
        assert posting_balances() == [("expire", 1), ("live", 1), ("unrelated", 1)]
        if index_type == "fulltext_relevance":
            assert_relevance_documents([1, 2, 3])
            assert before_ttl[1].score != live_results[0].score
        self._enable_ttl_and_wait(query_pool, table, [2, 3])
        assert query_pool.execute_with_retries(index_query)[0].rows == live_results
        assert matches("unrelated") == [3]
        assert posting_balances() == [("live", 1), ("unrelated", 1)]
        if index_type == "fulltext_relevance":
            assert_relevance_documents([2, 3])

        # Reusing the expired document ID must not bring its old term back into search results.
        query_pool.execute_with_retries(f'INSERT INTO `{table}` (id, body) VALUES (1, "replacement"u)')
        assert self._select_ids(query_pool, index_query) == [2]
        assert matches("expire") == []
        assert matches("replacement") == [1]


class TestTTLValueSinceUnixEpoch(TestTTL):
    @classmethod
    def build_table_description(cls):
        return ydb.TableDescription().with_primary_keys(
            'id'
        ).with_columns(
            ydb.Column('id', ydb.OptionalType(ydb.PrimitiveType.Uint64)),
            ydb.Column('expire_at', ydb.OptionalType(ydb.PrimitiveType.Uint64)),
        ).with_ttl(
            ydb.TtlSettings().with_value_since_unix_epoch('expire_at', ydb.ColumnUnit.UNIT_SECONDS)
        )

    @classmethod
    def upsert(cls, session, table):
        session.transaction().execute(
            'upsert into `{}` (id, expire_at) values'
            '(1, 0),'
            '(2, 636249600),'
            '(3, 1902441600);'.format(table),
            commit_tx=True
        )

    def test_case(self):
        self._run_test()


class TestTTLAlterSettings(object):
    @classmethod
    def setup_class(cls):
        cls.cluster = KiKiMR(KikimrConfigGenerator())
        cls.cluster.start()
        cls.endpoint = "%s:%s" % (cls.cluster.nodes[1].host, cls.cluster.nodes[1].port)
        cls.database = '/Root'

    @classmethod
    def teardown_class(cls):
        cls.cluster.stop()

    def test_case(self):
        with ydb.Driver(ydb.DriverConfig(self.endpoint, self.database)) as driver:
            with ydb.SessionPool(driver) as pool:
                with pool.checkout() as session:
                    table = os.path.join(self.database, 'table_with_ttl_column')

                    session.create_table(
                        table, ydb.TableDescription()
                        .with_primary_keys('id')
                        .with_columns(
                            ydb.Column('id', ydb.OptionalType(ydb.PrimitiveType.Uint64)),
                            ydb.Column('expire_at', ydb.OptionalType(ydb.PrimitiveType.Timestamp)),
                        )
                    )

                    description = session.describe_table(table)
                    assert_that(description.ttl_settings, none())

                    session.alter_table(table, set_ttl_settings=ydb.TtlSettings().with_date_type_column('expire_at'))

                    description = session.describe_table(table)
                    assert_that(description.ttl_settings, not_none())
                    assert_that(description.ttl_settings.date_type_column, not_none())
                    assert_that(description.ttl_settings.date_type_column, has_properties(column_name='expire_at'))

                    session.alter_table(table, drop_ttl_settings=True)

                    description = session.describe_table(table)
                    assert_that(description.ttl_settings, none())
