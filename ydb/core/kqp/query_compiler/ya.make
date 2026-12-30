LIBRARY()

SRCS(
    kqp_mkql_compiler.cpp
    kqp_olap_compiler.cpp
    kqp_query_compiler.cpp
    vector_execution/kqp_vector_execution.cpp
)

PEERDIR(
    ydb/core/kqp/wasm_services
    ydb/core/fq/libs/wasm_services/query
    ydb/library/yql/providers/function/proto
    ydb/core/formats
    ydb/core/kqp/common
    ydb/core/kqp/common/simple
    ydb/core/kqp/predictor
    ydb/core/kqp/query_compiler/remote_embedder
    ydb/core/kqp/runtime/common
    ydb/core/kqp/tracing
    ydb/core/protos
    ydb/core/scheme
    ydb/library/mkql_proto
    ydb/library/yql/dq/opt
    ydb/library/yql/dq/tasks
    ydb/library/yql/dq/type_ann
    ydb/library/yql/providers/dq/common
    ydb/library/yql/providers/dq/expr_nodes
    ydb/library/yql/providers/pq/proto
    ydb/library/yql/providers/s3/expr_nodes
    yql/essentials/core
    yql/essentials/core/arrow_kernels/request
    yql/essentials/core/dq_integration
    yql/essentials/minikql
    yql/essentials/providers/common/mkql
    yql/essentials/utils
)

YQL_LAST_ABI_VERSION()

END()

RECURSE_FOR_TESTS(
    remote_embedder
)
