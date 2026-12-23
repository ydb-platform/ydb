INCLUDE(../../benchmark_flags.inc)

PEERDIR(
    library/cpp/yt/misc
    yql/essentials/parser/pg_wrapper
    yql/essentials/public/udf/service/exception_policy
    yql/essentials/sql/pg
)

YQL_CURRENT_ABI_VERSION()

SRCS(
    ../mkql_computation_node_pack_bench.cpp
    ../mkql_computation_pattern_cache_bench.cpp
)
