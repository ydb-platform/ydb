PY3TEST()

STYLE_PYTHON()

INCLUDE(${ARCADIA_ROOT}/ydb/tests/harness_dep.inc)

ENV(YDB_CLI_BINARY="ydb/apps/ydb/ydb")

ENV(YDB_ERASURE=mirror_3_dc)

ENV(YDB_USE_IN_MEMORY_PDISKS=true)

ENV(YDB_TEST_PATH="ydb/tests/stress/streaming/streaming")

TEST_SRCS(
    test_exactly_once.py
    test_read_from.py
    test_streamlookup.py
    test_text_change.py
    test_workload.py
)

PY_SRCS(
    fixtures.py
)

REQUIREMENTS(
    ram:32
    cpu:4
)

SIZE(MEDIUM)

IF (SANITIZER_TYPE)
    FORK_SUBTESTS()
    SPLIT_FACTOR(12)
ENDIF()

DEPENDS(
    ydb/apps/ydb
    ydb/tests/stress/streaming
)

PEERDIR(
    ydb/tests/fq/streaming_common
    ydb/tests/library
    ydb/tests/library/stress
    ydb/tests/stress/streaming/workload
)

END()
