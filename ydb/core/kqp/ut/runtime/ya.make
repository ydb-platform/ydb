UNITTEST_FOR(ydb/core/kqp)

FORK_SUBTESTS()
IF (SANITIZER_TYPE)
    SPLIT_FACTOR(34)
ENDIF()

REQUIREMENTS(cpu:1)
SIZE(MEDIUM)

SRCS(
    kqp_hash_shuffle_ut.cpp
    kqp_log_capture_ut.cpp
    kqp_re2_ut.cpp
    kqp_scan_spilling_ut.cpp
    kqp_scan_logging_ut.cpp
)

PEERDIR(
    ydb/public/sdk/cpp/src/client/proto
    ydb/core/kqp
    ydb/core/kqp/counters
    ydb/core/kqp/host
    ydb/core/kqp/provider
    ydb/core/kqp/ut/common
    yql/essentials/sql/pg_dummy
    yql/essentials/udfs/common/set
)

YQL_LAST_ABI_VERSION()

END()
