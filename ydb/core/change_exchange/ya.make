LIBRARY()

SRCS(
    binary_cdc.cpp
    change_exchange.cpp
    change_record.cpp
    change_sender.cpp
    change_sender_monitoring.cpp
    resolve_partition.cpp
    util.cpp
)

GENERATE_ENUM_SERIALIZATION(change_record.h)

PEERDIR(
    ydb/core/base
    ydb/core/protos
    ydb/core/scheme
    ydb/public/api/protos
    ydb/library/actors/core
    library/cpp/monlib/service/pages
)

END()
