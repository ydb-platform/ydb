PY3_LIBRARY()

PY_SRCS(
    bloom_filter_index.py
    fulltext_index.py
    generated_columns.py
    vector_index.py
    json_index.py
    index_ttl.py
    insert_delete_all_types.py
    select_partition.py
    secondary_index.py
    secondary_index_schema.py
    tli.py
    combined_indexes.py
)

PEERDIR(
    library/python/resource
    ydb/tests/stress/common
    ydb/tests/library/fixtures
    ydb/public/sdk/python
    ydb/tests/datashard/lib
)

END()
