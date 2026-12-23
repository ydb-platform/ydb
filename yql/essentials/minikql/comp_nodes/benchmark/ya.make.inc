INCLUDE(../../benchmark_flags.inc)

REQUIREMENTS(ram:16)

PEERDIR(
    library/cpp/yt/misc
    yql/essentials/core/arrow_kernels/registry
    yql/essentials/core/arrow_kernels/request
    yql/essentials/parser/pg_wrapper
    yql/essentials/public/udf
    yql/essentials/public/udf/arrow
    yql/essentials/public/udf/service/exception_policy
    yql/essentials/sql/pg
)

IF (ARCH_X86_64)
    CFLAGS(
        -mprfchw
    )
ENDIF()

YQL_LAST_ABI_VERSION()

SRCS(
    ../mkql_aggregation_test_data.cpp
    ../mkql_aggregation_test_data.h
    ../mkql_block_coalesce_bench.cpp
    ../mkql_combine_bench.cpp
    ../mkql_computation_node_bench.cpp
    ../mkql_fold_bench.cpp
    ../mkql_grace_join_bench.cpp
    ../mkql_rh_hash_bench.cpp
    ../mkql_safe_circular_buffer_bench.cpp
    ../mkql_switch_bench.cpp
)
