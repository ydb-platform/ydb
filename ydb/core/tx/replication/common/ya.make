LIBRARY()

PEERDIR(
    contrib/libs/zstd
    ydb/core/protos
    ydb/core/scheme
    ydb/library/actors/core
    ydb/library/protobuf_printer
)

SRCS(
    family_settings.cpp
    family_settings.h
    schema_change.cpp
    schema_change.h
    sensitive_event_pb.h
    transfer_writer_stats.h
    worker_id.cpp
)

END()
