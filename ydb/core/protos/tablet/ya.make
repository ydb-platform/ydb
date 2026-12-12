PROTO_LIBRARY()
PROTOC_FATAL_WARNINGS()

SET(PROTOC_TRANSITIVE_HEADERS "no")

GRPC()

IF (OS_WINDOWS)
    NO_OPTIMIZE_PY_PROTOS()
ENDIF()

SRCDIR(ydb/core/protos)

PY_NAMESPACE(ydb.core.protos)

SRCS(
    base.proto
    tablet.proto
    tablet_counters.proto
)

PEERDIR(
    ydb/library/actors/protos
    ydb/public/api/protos/annotations
)

EXCLUDE_TAGS(GO_PROTO)

END()
