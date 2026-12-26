UNITTEST_FOR(ydb/core/kqp)

FORK_SUBTESTS()
SPLIT_FACTOR(150)

REQUIREMENTS(cpu:2)
IF (SANITIZER_TYPE)
    SIZE(LARGE)
    INCLUDE(${ARCADIA_ROOT}/ydb/tests/large.inc)
ELSE()
    SIZE(MEDIUM)
ENDIF()

SRCS(
    GLOBAL blobs_sharing_ut.cpp
    GLOBAL kqp_olap_ut.cpp
    aggregations_ut.cpp
    clickbench_ut.cpp
    locks_ut.cpp
    not_null_ut.cpp
    scan_cleanup_ut.cpp
    optimizer_ut.cpp
    options_ut.cpp
    peephole_ut.cpp
    sys_view_ut.cpp
    tiering_ut.cpp
    column_defaults_ut.cpp
)

GENERATE_ENUM_SERIALIZATION(tiering_test_enums.h)

PEERDIR(
    ydb/core/kqp
    ydb/core/kqp/ut/common
    ydb/core/protos
    yql/essentials/sql/pg_dummy
    ydb/core/tx/columnshard/hooks/testing
    ydb/core/tx/columnshard/test_helper
    ydb/core/tx/columnshard
    ydb/core/kqp/ut/olap/helpers
    ydb/core/kqp/ut/olap/combinatory
    ydb/core/tx/datashard/ut_common
    ydb/library/aws_init
    ydb/public/sdk/cpp/src/client/operation
)

YQL_LAST_ABI_VERSION()

GENERATE_ENUM_SERIALIZATION(not_null_test_enums.h)

END()

RECURSE_FOR_TESTS(
    indexes
    types
    operations
    statistics
    storage
    reading
    pushdown
    event_log
)
