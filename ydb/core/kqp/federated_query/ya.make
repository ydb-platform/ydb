LIBRARY()

SRCS(
    kqp_federated_query_helpers.cpp
)

PEERDIR(
    ydb/core/base
    ydb/core/external_sources
    ydb/core/fq/libs/credentials
    ydb/core/fq/libs/db_id_async_resolver_impl
    ydb/core/kqp/provider
    ydb/core/local_proxy/local_pq_client
    ydb/core/protos
    ydb/library/logger
    ydb/library/yql/providers/abstract
    ydb/library/yql/providers/common/http_gateway
    ydb/library/yql/providers/generic/connector/libcpp
    ydb/library/yql/providers/pq/comp_nodes
    ydb/library/yql/providers/pq/gateway/abstract
    ydb/library/yql/providers/pq/gateway/native
    ydb/library/yql/providers/pq/transform
    ydb/library/yql/providers/s3/actors_factory
    ydb/library/yql/providers/s3/proto
    ydb/library/yql/providers/solomon/gateway
    ydb/library/yql/providers/ydb_external/common
    ydb/library/yql/providers/ydb_external/provider
    ydb/library/yql/providers/yt/gateway/clients/message_stream
    ydb/public/api/protos
    ydb/public/sdk/cpp/src/client/extensions/discovery_mutator
    yql/essentials/core/dq_integration/transform
    yql/essentials/core/file_storage/impl
    yql/essentials/providers/common/provider
    yql/essentials/public/issue
    yt/yql/providers/yt/gateway/native
    yt/yql/providers/yt/lib/yt_download
    yt/yql/providers/yt/mkql_dq
)

YQL_LAST_ABI_VERSION()

END()

RECURSE(
    actors
    streaming
)
