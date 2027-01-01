PROTO_LIBRARY()
PROTOC_FATAL_WARNINGS()

IF (OS_WINDOWS)
    NO_OPTIMIZE_PY_PROTOS()
ENDIF()

SRCS(
    events.proto
)

PEERDIR(
    ydb/core/protos
    ydb/public/api/protos
)

EXCLUDE_TAGS(GO_PROTO)

END()
