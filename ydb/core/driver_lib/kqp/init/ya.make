LIBRARY()

SRCS(
    initializers.h
    kqp.cpp
)

PEERDIR(
    library/cpp/logger
    ydb/core/base
    ydb/core/driver_lib/service_initializer
    ydb/core/grpc_services
    ydb/core/kqp
    ydb/core/kqp/common/simple
    ydb/core/kqp/common/warmup
    ydb/core/kqp/compile_service
    ydb/core/kqp/federated_query
    ydb/core/kqp/proxy_service
    ydb/core/kqp/rm_service
    ydb/core/kqp/runtime/scheduler
    ydb/core/protos
    ydb/library/actors/core
    ydb/library/yql/providers/s3/actors
    ydb/services/scheme_secret
    yql/essentials/utils/log
    yt/yql/providers/yt/comp_nodes/dq/llvm16
    yt/yql/providers/yt/comp_nodes/llvm16
)

YQL_LAST_ABI_VERSION()

END()

RECURSE_FOR_TESTS(
    ut
)
