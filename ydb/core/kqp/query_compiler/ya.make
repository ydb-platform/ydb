LIBRARY()

SRCS(
    kqp_mkql_compiler.cpp
    kqp_olap_compiler.cpp
    kqp_query_compiler.cpp
)

PEERDIR(
    ydb/core/formats
    ydb/core/kqp/common
    ydb/core/protos
    ydb/core/scheme
    ydb/library/mkql_proto
    yql/essentials/core
    yql/essentials/core/arrow_kernels/request
    yql/essentials/core/dq_integration
    ydb/library/yql/dq/opt
    ydb/library/yql/dq/type_ann
    ydb/library/yql/dq/tasks
    yql/essentials/minikql
    yql/essentials/providers/common/mkql
    ydb/library/yql/providers/dq/common
    ydb/library/yql/providers/dq/expr_nodes
    ydb/library/yql/providers/pq/proto
    ydb/library/yql/providers/s3/expr_nodes
<<<<<<< HEAD
=======
    yql/essentials/core
    yql/essentials/core/arrow_kernels/request
    yql/essentials/core/dq_integration
    yql/essentials/minikql
    yql/essentials/providers/common/mkql
    yql/essentials/utils
>>>>>>> efb8e401788 (double/float nan has been fixed (#63309))
)

YQL_LAST_ABI_VERSION()

END()
