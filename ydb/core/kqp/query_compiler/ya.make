LIBRARY()

SRCS(
    kqp_mkql_compiler.cpp
    kqp_olap_compiler.cpp
    kqp_query_compiler.cpp
    vector_execution/kqp_vector_execution.cpp
)

PEERDIR(
    ydb/core/formats/arrow
    ydb/core/kqp/common
    ydb/core/kqp/common/simple
    ydb/core/kqp/predictor
    ydb/core/kqp/query_compiler/remote_embedder
    ydb/core/kqp/runtime/common
    ydb/core/kqp/tracing
    ydb/core/protos
    ydb/core/scheme
    ydb/core/ydb_convert
    ydb/library/mkql_proto
    ydb/library/yql/dq/opt
    ydb/library/yql/dq/tasks
    ydb/library/yql/dq/type_ann
    ydb/library/yql/providers/dq/common
    ydb/library/yql/providers/dq/expr_nodes
    ydb/library/yql/providers/pq/proto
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
