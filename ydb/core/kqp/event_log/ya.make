LIBRARY()

SRCS(
    base_event_log_writer.cpp
    column_shard_log_writer.cpp
)

PEERDIR(
    contrib/libs/apache/arrow
    util/charset
    ydb/core/base
    ydb/core/formats/arrow
    ydb/core/grpc_services
    ydb/core/grpc_services/local_rpc
    ydb/library/actors/core
    ydb/library/actors/struct_log
    ydb/public/api/protos
)


YQL_LAST_ABI_VERSION()

END()
