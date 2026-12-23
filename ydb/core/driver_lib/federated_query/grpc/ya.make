LIBRARY()

SRCS(
    grpc_factory.cpp
)

PEERDIR(
    ydb/core/driver_lib/federated_query
    ydb/services/fq
)

YQL_LAST_ABI_VERSION()

END()

RECURSE_FOR_TESTS(
    ut
)
