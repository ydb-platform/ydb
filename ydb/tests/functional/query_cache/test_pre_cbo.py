from ydb import QuerySessionPool


CLUSTER_CONFIG = {
    "nodes": 1,
    "use_in_memory_pdisks": True,
    "extra_feature_flags": ["enable_compile_cache_v2"],
    "table_service_config": {
        "enable_new_rbo": True,
        "enable_new_rbo_pre_cbo_snapshot": True,
        "enable_fallback_on_row_tables": False,
        "enable_fallback_to_yql_optimizer": False,
    },
}


def test_repeated_query_after_schema_change(ydb_root, ydb_client):
    driver = ydb_client(ydb_root)
    driver.wait(timeout=5)
    with QuerySessionPool(driver) as pool:
        execute = pool.execute_with_retries
        execute("CREATE TABLE items (id Int64 NOT NULL, value Int64, PRIMARY KEY (id))")
        execute("UPSERT INTO items (id, value) VALUES (1, 10)")
        query = "SELECT * FROM items WHERE id = 1"

        with pool.checkout() as session:
            def read():
                with session.transaction().execute(query, commit_tx=True) as result_sets:
                    return [{col.name: row[col.name] for col in result.columns} for result in result_sets for row in result.rows]

            assert read() == [{"id": 1, "value": 10}]
            execute("UPSERT INTO items (id, value) VALUES (1, 20)")
            assert read() == [{"id": 1, "value": 20}]
            execute("ALTER TABLE items ADD COLUMN extra Uint64")
            execute("UPSERT INTO items (id, extra) VALUES (1, 42)")
            assert read() == [{"id": 1, "value": 20, "extra": 42}]
