UNITTEST_FOR(ydb/core/statistics/aggregator)

# Avoid DWARF32 relocation overflow when linking this test executable.
IF (OS_LINUX)
    LDFLAGS(-Wl,--strip-debug)
ENDIF()

FORK_SUBTESTS()

SPLIT_FACTOR(60)

IF (SANITIZER_TYPE)
    SIZE(MEDIUM)
    REQUIREMENTS(cpu:2)
ELSE()
    SIZE(MEDIUM)
ENDIF()

YQL_LAST_ABI_VERSION()

PEERDIR(
    library/cpp/testing/unittest
    ydb/library/yql/udfs/statistics_internal
    ydb/core/kqp/node_service
    ydb/core/protos
    ydb/core/scheme
    ydb/core/testlib/pg
    ydb/core/statistics/ut_common
    ydb/core/tx/conveyor_composite/usage
    ydb/public/sdk/cpp/src/client/params
    yql/essentials/core/histogram
    yql/essentials/types/dynumber
    yql/essentials/udfs/common/digest
    yql/essentials/udfs/common/hyperloglog
)

SRCS(
    ut_base_statistics_counters.cpp
    ut_analyze.cpp
    ut_traverse.cpp
    ut_analyze_op.cpp
    ut_key_range_predicate.cpp
    ut_analyze_sampling.cpp
)

END()
