LIBRARY()

SRCS(
    grpc.cpp
    initializers.h
    udf_store.cpp
    ydb_udf.cpp
    ydb_udf.h
)

PEERDIR(
    ydb/core/base
    ydb/core/driver_lib/service_initializer
    ydb/core/grpc_services
    ydb/core/grpc_services/base
    ydb/core/grpc_services/counters
    ydb/core/grpc_streaming
    ydb/core/kqp/common/dynamic_function_registry
    ydb/core/mind
    ydb/core/protos
    ydb/core/tablet
    ydb/core/udf_api
    ydb/library/actors/core
    ydb/library/grpc/server
    ydb/public/api/grpc
    ydb/public/api/protos
    ydb/services/udf_store
    ydb/services/udf_store/compile_controller
)

YQL_LAST_ABI_VERSION()

END()

RECURSE_FOR_TESTS(
    ut
)
