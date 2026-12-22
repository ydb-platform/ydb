LIBRARY()

SRCDIR(ydb/core/tx/schemeshard)

SRCS(
    schemeshard_describe_scheme_result.cpp
    schemeshard_describe_scheme_result.h
)

PEERDIR(
    ydb/core/base
    ydb/core/protos
    ydb/core/scheme
    ydb/library/actors/core
    ydb/library/protobuf_printer
)

END()
