UNITTEST_FOR(yql/essentials/core/peephole_opt)

SRCS(
    yql_opt_peephole_simulate_use_blocks_ut.cpp
)

PEERDIR(
    library/cpp/yson/node
    yql/essentials/core
    yql/essentials/core/facade
    yql/essentials/core/services
    yql/essentials/minikql/comp_nodes/llvm16
    yql/essentials/minikql/invoke_builtins/llvm16
    yql/essentials/providers/common/proto
    yql/essentials/providers/pure
    yql/essentials/public/udf/service/exception_policy
    yql/essentials/sql/pg_dummy
    yql/essentials/sql/settings
)

YQL_LAST_ABI_VERSION()

END()
