PROTO_LIBRARY()
PROTOC_FATAL_WARNINGS()

PEERDIR(
    ydb/core/scheme/protos
    ydb/library/actors/protos
    ydb/public/api/protos
)

SRCS(
    column_expressions.proto
)

ONLY_TAGS(CPP_PROTO)

END()
