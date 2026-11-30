LIBRARY()

SRCS(
    config_index.cpp
    config_index.h
    defs.h
)

PEERDIR(
    ydb/core/base
    ydb/core/protos
    ydb/library/protobuf_printer
)

END()
