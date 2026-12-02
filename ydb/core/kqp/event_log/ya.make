LIBRARY()

SRCS(
    base_event_log_writer.cpp
    column_shard_log_writer.cpp
)

PEERDIR(
    util/charset
    ydb/core/formats/arrow
    ydb/core/grpc_services/local_rpc
    ydb/core/kqp
    ydb/core/protos
    ydb/core/tx/columnshard
    ydb/core/wrappers
    ydb/library/actors/core
    ydb/public/api/protos
)


YQL_LAST_ABI_VERSION()

END()
