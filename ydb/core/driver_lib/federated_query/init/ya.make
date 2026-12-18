LIBRARY()

SRCS(
    federated_query.cpp
    initializers.h
)

PEERDIR(
    ydb/core/base
    ydb/core/driver_lib/service_initializer
    ydb/core/fq/libs/config/protos
    ydb/core/fq/libs/init
    ydb/core/fq/libs/shared_resources/interface
    ydb/core/protos
    ydb/core/public_http
    ydb/library/actors/core
    ydb/library/folder_service/proto
    ydb/library/security
    ydb/library/yql/providers/pq/cm_client
    yql/essentials/minikql/computation
)

YQL_LAST_ABI_VERSION()

END()

RECURSE_FOR_TESTS(
    ut
)
