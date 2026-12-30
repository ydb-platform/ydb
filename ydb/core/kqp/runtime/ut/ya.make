UNITTEST_FOR(ydb/core/kqp/runtime)

FORK_SUBTESTS()

SIZE(MEDIUM)
REQUIREMENTS(cpu:4)
IF (SANITIZER_TYPE == "address")
    REQUIREMENTS(cpu:1)
ENDIF()

SRCS(
    kqp_arrow_memory_pool_ut.cpp
    kqp_scan_data_ut.cpp
    kqp_scan_fetcher_ut.cpp
    kqp_stream_lookup_actor_ut.cpp
    kqp_write_actor_ut.cpp
    kqp_write_table_ut.cpp
)

YQL_LAST_ABI_VERSION()

PEERDIR(
    library/cpp/testing/unittest
    ydb/core/kqp/common
    ydb/core/kqp/query_data
    ydb/core/kqp/ut/common
    ydb/core/testlib/basics/pg
    ydb/library/yql/dq/actors/compute
    ydb/library/yql/dq/comp_nodes/operator_memory_quota
    yql/essentials/ast
    yql/essentials/minikql/comp_nodes/llvm16
    yql/essentials/public/udf/service/exception_policy
    yql/essentials/sql/v1/lexer/antlr4
    yql/essentials/sql/v1/lexer/antlr4_ansi
    yt/yql/providers/yt/codec/codegen
    yt/yql/providers/yt/comp_nodes/dq/llvm16
    yt/yql/providers/yt/comp_nodes/llvm16
)

END()
