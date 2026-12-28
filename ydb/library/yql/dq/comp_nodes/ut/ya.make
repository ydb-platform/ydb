UNITTEST_FOR(ydb/library/yql/dq/comp_nodes)

PEERDIR(
    ydb/library/yql/dq/comp_nodes
    ydb/library/yql/dq/comp_nodes/ut/utils
    ydb/library/yql/dq/comp_nodes/ut/join_perf
    yql/essentials/public/udf/service/exception_policy
    yql/essentials/sql/pg_dummy
    yql/essentials/udfs/common/set

    library/cpp/testing/unittest
    library/cpp/dwarf_backtrace
    library/cpp/dwarf_backtrace/registry
)

IF (SANITIZER_TYPE)
    TIMEOUT(1800)
    SIZE(LARGE)
    INCLUDE(${ARCADIA_ROOT}/ydb/tests/large.inc)
ELSE()
    TIMEOUT(600)
    SIZE(MEDIUM)
ENDIF()

FORK_SUBTESTS()

YQL_LAST_ABI_VERSION()

SRCS(
    dq_hash_combine_layout_ut.cpp
    dq_hash_combine_ut.cpp
    dq_native_aggregation_ut.cpp
    dq_hash_join_ut.cpp
    dq_multihopping_saveload_ut.cpp
    dq_rh_hash_ut.cpp
    dq_watermark_generator_ut.cpp
)

END()
