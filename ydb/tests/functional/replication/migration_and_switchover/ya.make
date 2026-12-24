PY3TEST()

ENV(YDB_USE_IN_MEMORY_PDISKS=true)

TEST_SRCS(
    test_switchover.py
    test_drop_replication.py
    test_rotate_replication.py
    test_migration_objects.py
)

PY_SRCS(
    fixtures.py
)

INCLUDE(${ARCADIA_ROOT}/ydb/tests/harness_dep.inc)

INCLUDE(${ARCADIA_ROOT}/ydb/tests/tools/s3_recipe/recipe.inc)

PEERDIR(
    contrib/python/boto3
    contrib/python/PyYAML
    ydb/tests/library
    ydb/tests/oss/ydb_sdk_import
)

SIZE(MEDIUM)

REQUIREMENTS(
    ram:8
    cpu:1
)

END()
