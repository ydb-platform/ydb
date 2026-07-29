PY3_LIBRARY()

PY_SRCS(__init__.py)

<<<<<<< HEAD
BUNDLE(
    ydb/apps/ydb NAME ydb_cli
)
=======
BUNDLE(ydb/apps/ydb NAME ydb_cli)
>>>>>>> 56f4b6d7bda (TPC-C stress workload (#46987))
RESOURCE(ydb_cli ydb_cli)

PEERDIR(
    ydb/tests/stress/common
    ydb/public/sdk/python
    ydb/public/sdk/python/enable_v3_new_behavior
    library/python/resource
)

END()
