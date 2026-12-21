UNITTEST_FOR(ydb/core/kqp)

FORK_SUBTESTS()

SIZE(SMALL)

SRCS(
    kqp_query_request_ut.cpp
    kqp_tli_ut.cpp
    kqp_tx_manager_ut.cpp
    dynamic_function_registry_ut.cpp
)

PEERDIR(
    ydb/core/grpc_services/local_rpc
    ydb/core/kqp/common
    ydb/core/kqp/ut/common
    yql/essentials/minikql
    yql/essentials/minikql/invoke_builtins/llvm16
    yql/essentials/sql/pg_dummy
)

YQL_LAST_ABI_VERSION()

END()
