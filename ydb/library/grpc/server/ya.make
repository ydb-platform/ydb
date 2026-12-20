LIBRARY()

SRCS(
    event_callback.cpp
    grpc_request.cpp
    grpc_server.cpp
    grpc_counters.cpp
)

GENERATE_ENUM_SERIALIZATION(grpc_request_base.h)

PEERDIR(
    contrib/libs/googleapis-common-protos
    ydb/library/protobuf_printer
    contrib/libs/grpc
    library/cpp/monlib/dynamic_counters/percentile
    library/cpp/time_provider
    ydb/public/api/protos
    yql/essentials/public/issue/protos
)

END()

RECURSE_FOR_TESTS(ut)
