PY3TEST()

TEST_SRCS(
    test_ttl.py
)

INCLUDE(${ARCADIA_ROOT}/ydb/tests/harness_dep.inc)
SIZE(MEDIUM)
REQUIREMENTS(cpu:1)

DEPENDS(
)

PEERDIR(
    ydb/tests/datashard/lib
    ydb/tests/library
    ydb/tests/oss/ydb_sdk_import
    ydb/public/sdk/python
    contrib/python/PyHamcrest
)

FORK_SUBTESTS()
SPLIT_FACTOR(5)

END()
