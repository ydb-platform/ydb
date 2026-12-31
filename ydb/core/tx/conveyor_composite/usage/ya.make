LIBRARY()

SRCS(
    events.cpp
    service.cpp
    common.cpp
)

PEERDIR(
    ydb/core/kqp/runtime/scheduler
    ydb/core/protos
    ydb/core/resource_pools
    ydb/core/tx/conveyor/usage
    ydb/core/tx/conveyor_composite/common
    ydb/core/tx/conveyor_composite/common/config
    ydb/library/actors/core
    ydb/services/metadata/request
)

END()
