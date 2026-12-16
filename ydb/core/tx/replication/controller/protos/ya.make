PROTO_LIBRARY()
PROTOC_FATAL_WARNINGS()

PEERDIR(
    ydb/core/protos
    ydb/public/api/protos
)

SRCS(
    checksum.proto
    schema_barrier.proto
)

END()
