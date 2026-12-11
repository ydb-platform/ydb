LIBRARY()

SRCS(
    gc.cpp
    storage_proxy.cpp
    storage_service.cpp
    storage_settings.cpp
    ydb_checkpoint_storage.cpp
    ydb_state_storage.cpp
)

PEERDIR(
    contrib/libs/fmt
    library/cpp/streams/zstd
    ydb/core/fq/libs/checkpoint_storage/events
    ydb/core/fq/libs/checkpoint_storage/proto
    ydb/core/fq/libs/checkpointing
    ydb/core/fq/libs/checkpointing_common
    ydb/core/fq/libs/config/protos
    ydb/core/fq/libs/control_plane_storage
    ydb/core/fq/libs/shared_resources
    ydb/core/fq/libs/ydb
    ydb/library/actors/core
    ydb/library/security
    ydb/library/table_creator
    ydb/library/yql/dq/actors/compute
    ydb/library/yql/dq/proto
    ydb/library/yverify_stream
    ydb/public/sdk/cpp/adapters/issue
    ydb/public/sdk/cpp/src/client/scheme
    ydb/public/sdk/cpp/src/client/table
)

YQL_LAST_ABI_VERSION()

END()

RECURSE(
    events
)

RECURSE_FOR_TESTS(
    ut
)
