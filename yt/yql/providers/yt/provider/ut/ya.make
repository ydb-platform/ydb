IF (NOT OPENSOURCE)

UNITTEST_FOR(yt/yql/providers/yt/provider)

SIZE(SMALL)

SRCS(
    yql_yt_activation_ut.cpp
    yql_yt_view_ut.cpp
    yql_yt_dq_hybrid_ut.cpp
    yql_yt_dq_full_result_ut.cpp
    yql_yt_dq_integration_ut.cpp
    yql_yt_dq_task_preprocessor_ut.cpp
    yql_yt_dq_writer_ut.cpp
    yql_yt_hybrid_execution_ut.cpp
    yql_yt_epoch_ut.cpp
    yql_yt_cbo_ut.cpp
    yql_yt_optimize_ut.cpp
    yql_lineage_ut.cpp
    yql_nile_cluster_validation_ut.cpp
)

PEERDIR(
    contrib/ydb/library/yql/dq/opt
    contrib/ydb/library/yql/providers/dq/mkql
    yt/cpp/mapreduce/common
    yt/yql/providers/yt/dq_task_preprocessor
    yt/yql/providers/yt/lib/schema
    yt/yql/providers/yt/lib/yt_rpc_helpers
    yt/yql/providers/yt/mkql_dq
    yt/yql/providers/yt/provider
    yt/yql/providers/yt/gateway/file
    yt/yql/providers/yt/codec/codegen
    yt/yql/providers/yt/codec/format
    yt/yql/providers/yt/comp_nodes/llvm16
    yt/yql/providers/yt/lib/ut_common
    yql/essentials/ast
    yql/essentials/public/udf/service/terminate_policy
    yql/essentials/core/services
    yql/essentials/core/facade
    yql/essentials/core
    yql/essentials/core/qplayer/storage/memory
    yql/essentials/providers/common/gateway
    yql/essentials/providers/common/provider
    yql/essentials/providers/common/config
    yql/essentials/providers/config
    yql/essentials/providers/result/provider
    yql/essentials/sql
    yql/essentials/sql/v1/translation
    yql/essentials/sql/v1/lexer/antlr4
    yql/essentials/sql/v1/lexer/antlr4_ansi
    yql/essentials/sql/v1/proto_parser/antlr4
    yql/essentials/sql/v1/proto_parser/antlr4_ansi
    yql/essentials/minikql/invoke_builtins/llvm16
    yql/essentials/minikql/comp_nodes/llvm16
    yql/essentials/sql/pg
)

YQL_LAST_ABI_VERSION()

END()

ENDIF()
