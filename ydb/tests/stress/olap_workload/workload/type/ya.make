PY3_LIBRARY()

PY_SRCS(
    tables_create_drop.py
    insert_delete.py
    transactions.py
    rename_tables.py
    truncate_column_table.py
    encodings.py
)

PEERDIR(
    ydb/tests/stress/common
)

END()
