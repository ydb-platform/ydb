# -*- coding: utf-8 -*-
"""KQP V2 query cache with pre-CBO graphs on a live node: the new RBO serializes the graph, the
compile service stores it, and later executions resume from it. Every read asserts that the plan
was compiled again (from the graph), not served as a cached physical plan, and the compile cache
view shows that the same publication served them."""
import pytest
from ydb import PrimitiveType, QuerySessionPool, QueryStatsMode, TableClientSettings, TypedValue


CLUSTER_CONFIG = {
    "nodes": 1,
    "use_in_memory_pdisks": True,
    "extra_feature_flags": ["enable_compile_cache_v2", "enable_compile_cache_view"],
    "table_service_config": {
        "enable_new_rbo": True,
        "enable_new_rbo_pre_cbo_snapshot": True,
        "enable_fallback_on_row_tables": False,
        "enable_fallback_on_dml": False,
        "enable_fallback_to_yql_optimizer": False,
        "enable_temp_tables_for_user": True,
    },
}


@pytest.fixture
def pool(ydb_root, ydb_client):
    driver = ydb_client(ydb_root)
    driver.wait(timeout=5)
    with QuerySessionPool(driver) as sessions:
        yield sessions


def cached_queries(pool, database, query):
    # The view may stream its rows in several result set parts.
    parts = pool.execute_with_retries(
        f"SELECT Query, QueryId, CompiledAt, AccessCount FROM `{database}/.sys/compile_cache_queries`"
    )
    return [row for part in parts for row in part.rows if row.Query == query]


def cached_query(pool, database, query):
    return max(cached_queries(pool, database, query), key=lambda row: row.CompiledAt)


def publication(row):
    return row.QueryId, row.CompiledAt


def read(session, query, parameters=None):
    tx = session.transaction()
    with tx.execute(query, parameters=parameters, commit_tx=True, stats_mode=QueryStatsMode.BASIC) as results:
        rows = [{col.name: row[col.name] for col in result.columns} for result in results for row in result.rows]
    stats = tx.last_query_stats
    assert stats is not None and stats.HasField("compilation")
    assert not stats.compilation.from_cache, "received a cached physical plan"
    return rows


def test_text_query_graph_lifecycle(pool, ydb_root):
    execute = pool.execute_with_retries
    schema = "(id Int64 NOT NULL, value Int64, PRIMARY KEY (id))"
    execute(f"CREATE TABLE items {schema}")
    execute("UPSERT INTO items (id, value) VALUES (1, 10), (2, 20)")
    query = "DECLARE $id AS Int64; SELECT * FROM items WHERE id = $id"

    def item(session, key):
        return read(session, query, {"$id": TypedValue(key, PrimitiveType.Int64)})

    with pool.checkout() as session:
        # One graph serves other parameter values and survives a data change.
        assert item(session, 1) == [{"id": 1, "value": 10}]
        cold = cached_query(pool, ydb_root, query)
        assert item(session, 2) == [{"id": 2, "value": 20}]
        execute("UPSERT INTO items (id, value) VALUES (1, 30)")
        assert item(session, 1) == [{"id": 1, "value": 30}]
        warm = cached_query(pool, ydb_root, query)
        assert publication(warm) == publication(cold)
        assert warm.AccessCount == cold.AccessCount + 2

        # A temp table that shadows the name: its session reads its own table, the shared record stays.
        with pool.checkout() as private:
            list(private.execute(f"CREATE TEMP TABLE items {schema}"))
            list(private.execute("UPSERT INTO items (id, value) VALUES (1, 99)"))
            assert item(private, 1) == [{"id": 1, "value": 99}]
            # The session goes back to the pool: drop the temp table, or a later DROP may hit it.
            list(private.execute("DROP TABLE items"))
        assert item(session, 1) == [{"id": 1, "value": 30}]
        assert publication(cached_query(pool, ydb_root, query)) == publication(cold)

        # A new column: the graph bound to the old schema version is not reused for it.
        execute("ALTER TABLE items ADD COLUMN extra Uint64")
        execute("UPSERT INTO items (id, extra) VALUES (1, 42)")
        assert item(session, 1) == [{"id": 1, "value": 30, "extra": 42}]

        # The table dropped and created again at the same path: a new publication, reused afterwards.
        before = cached_query(pool, ydb_root, query)
        execute("DROP TABLE items")
        execute(f"CREATE TABLE items {schema}")
        execute("UPSERT INTO items (id, value) VALUES (1, 50)")
        assert item(session, 1) == [{"id": 1, "value": 50}]
        replaced = cached_query(pool, ydb_root, query)
        assert publication(replaced) != publication(before)
        assert item(session, 1) == [{"id": 1, "value": 50}]
        assert cached_query(pool, ydb_root, query).AccessCount == replaced.AccessCount + 1


def test_prepared_uid_reuses_single_graph(pool, ydb_root, ydb_client_session, ydb_cluster):
    monitor = ydb_cluster.nodes[1].monitor

    def resumed():
        # Force a fresh sample even if both executions finish within the monitor's refresh interval.
        assert monitor.has_actual_data()
        return monitor.sensor(counters="kqp", sensor="Compilation/PreCboGraph/Resumed", _default=0)

    pool.execute_with_retries("CREATE TABLE prepared_items (id Int64 NOT NULL, PRIMARY KEY (id))")
    pool.execute_with_retries("UPSERT INTO prepared_items (id) VALUES (1), (2)")
    query = "DECLARE $id AS Int64; SELECT id FROM prepared_items WHERE id = $id"
    # With the client query cache enabled, Table SDK sends the UID returned by PREPARE.
    table_pool = ydb_client_session(ydb_root, table_client_settings=TableClientSettings().with_client_query_cache(True))
    with table_pool.checkout() as session:
        prepared = session.prepare(query)
        entries = cached_queries(pool, ydb_root, query)
        assert len(entries) == 1, "expected a single prepared graph without a typed plan alias"
        before = resumed()
        for key in (1, 2):
            result, = session.transaction().execute(prepared, {"$id": key}, commit_tx=True)
            assert [row.id for row in result.rows] == [key]
        # Reading the cache view below can resume its own graph.
        assert resumed() - before == 2

    warm, = cached_queries(pool, ydb_root, query)
    assert publication(warm) == publication(entries[0])
    assert warm.AccessCount == entries[0].AccessCount + 2
