LIBRARY()

PEERDIR(
    ydb/core/control/lib
    ydb/core/protos
    ydb/core/util
    ydb/library/actors/core
    ydb/library/protobuf_printer
)

SRCS(
    adjustable_backoff.cpp
    adjustable_backoff.h
    family_settings.cpp
    family_settings.h
    schema_change.cpp
    schema_change.h
    sensitive_event_pb.h
    transfer_writer_stats.h
    worker_id.cpp
)

END()

RECURSE_FOR_TESTS(
    ut
)
