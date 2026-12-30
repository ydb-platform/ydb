UNITTEST_FOR(ydb/core/kqp)

FORK_SUBTESTS()
SPLIT_FACTOR(30)

IF (SANITIZER_TYPE)
    SIZE(LARGE)
    INCLUDE(${ARCADIA_ROOT}/ydb/tests/large.inc)
ELSE()
    SIZE(MEDIUM)
ENDIF()

SRCS(
    background_ut.cpp
    dataset.cpp
    read_ut.cpp
    reader_ut.cpp
    schema_ut.cpp
    tiering_ut.cpp
    twin_tables.cpp
    write_ut.cpp
)

PEERDIR(
    ydb/core/testlib
    ydb/core/kqp
    ydb/core/kqp/ut/common
    ydb/core/protos
    yql/essentials/sql/pg_dummy
    ydb/core/tx/columnshard/hooks/testing
    ydb/core/tx/columnshard/test_helper
    ydb/core/tx/columnshard
    ydb/core/wrappers
    ydb/library/aws_init
)

YQL_LAST_ABI_VERSION()

END()
