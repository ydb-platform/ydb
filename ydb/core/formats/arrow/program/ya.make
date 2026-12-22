YQL_LIBRARY()

PEERDIR(
    ydb/core/formats/arrow/accessor/composite
    ydb/core/formats/arrow/accessor/plain
    ydb/core/formats/arrow/accessor/sub_columns
    ydb/core/formats/arrow/filter
    ydb/core/formats/arrow/program/index_check
    ydb/library/actors/core
    ydb/library/conclusion
    ydb/library/conclusion/verify
    ydb/library/services
    yql/essentials/core/arrow_kernels/registry
    yql/essentials/core/arrow_kernels/request
    yql/essentials/minikql/comp_nodes/llvm16
    yql/essentials/minikql/computation
    yql/essentials/minikql/invoke_builtins/llvm16
)

IF (OS_WINDOWS)
    ADDINCL(
        ydb/library/yql/udfs/common/clickhouse/client/base
        ydb/library/arrow_clickhouse
    )
ELSE()
    PEERDIR(
        ydb/library/arrow_clickhouse
    )
    ADDINCL(
        ydb/library/arrow_clickhouse
    )
ENDIF()

SRCS(
    abstract.cpp
    short_circuit_logic.cpp
    visitor.cpp
    index.cpp
    execution.cpp
    graph_optimization.cpp
    graph_execute.cpp
    original.cpp
    collection.cpp
    functions.cpp
    aggr_keys.cpp
    aggr_common.cpp
    filter.cpp
    deduplication.cpp
    projection.cpp
    assign_const.cpp
    assign_internal.cpp
    pattern_hints.cpp
    custom_registry.cpp
    GLOBAL kernel_logic.cpp
    reserve.cpp
)

GENERATE_ENUM_SERIALIZATION(abstract.h)
GENERATE_ENUM_SERIALIZATION(aggr_common.h)
GENERATE_ENUM_SERIALIZATION(execution.h)

CFLAGS(
    -Wno-unused-parameter
)

END()


RECURSE_FOR_TESTS(
    benchmark
    ut
)

RECURSE(
    ascii_contains
    index_check
    olap_kernels
)
