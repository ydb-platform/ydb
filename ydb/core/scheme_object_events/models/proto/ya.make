PROTO_LIBRARY()
PROTOC_FATAL_WARNINGS()

PEERDIR(
    ydb/public/api/protos/annotations
)

SRCS(
    events.proto
)

EXCLUDE_TAGS(GO_PROTO)

END()
