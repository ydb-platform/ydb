YQL_LIBRARY()

PEERDIR(
    ydb/library/yql/dq/common
    ydb/library/yql/dq/expr_nodes
    ydb/library/yql/dq/proto
    yql/essentials/ast
    yql/essentials/core
    yql/essentials/core/type_ann
    yql/essentials/providers/common/provider
    yql/essentials/providers/common/transform
)

SRCS(
    dq_native_aggregation.cpp
    dq_type_ann.cpp
)

GENERATE_ENUM_SERIALIZATION(dq_type_ann.h)

END()
