PY3_LIBRARY()

PY_SRCS(
    bloom_filter_index.py
    fulltext_index.py
    vector_index.py
    json_index.py
    index_ttl.py
    insert_delete_all_types.py
    select_partition.py
    secondary_index.py
    tli.py
    combined_indexes.py
)

PEERDIR(
    ydb/tests/stress/common
    ydb/tests/library/fixtures
    ydb/public/sdk/python
    ydb/tests/datashard/lib
)

END()
