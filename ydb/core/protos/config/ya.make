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
    alloc.proto
    audit_config.proto
    auth.proto
    bind_channel_storage_pool.proto
    blob_depot_config.proto
    blobstorage.proto
    blobstorage_base.proto
    blobstorage_base3.proto
    blobstorage_config.proto
    blobstorage_ddisk.proto
    blobstorage_disk.proto
    blobstorage_disk_color.proto
    blobstorage_pdisk_config.proto
    blobstorage_vdisk_config.proto
    blockstore_config.proto
    bootstrap.proto
    bridge.proto
    change_exchange.proto
    channel_purpose.proto
    cms.proto
    compaction.proto
    compile_service_config.proto
    config.proto
    config_metrics.proto
    config_units.proto
    counters.proto
    counters_schemeshard.proto
    data_events.proto
    data_format_settings.proto
    data_integrity_trails.proto
    datashard_config.proto
    datashard_load.proto
    drivemodel.proto
    filestore_config.proto
    flat_scheme_op.proto
    follower_group.proto
    forced_compaction.proto
    fs_settings.proto
    hive.proto
    http_config.proto
    index_builder.proto
    key.proto
    kqp.proto
    kqp_compile_settings.proto
    kqp_physical.proto
    kqp_physical_types.proto
    kqp_stats.proto
    kqp_table_sink.proto
    kqp_tablemetadata.proto
    load_test.proto
    local.proto
    long_tx_service_config.proto
    memory_controller_config.proto
    memory_stats.proto
    metrics_config.proto
    msgbus_kv.proto
    netclassifier.proto
    node_broker.proto
    node_limits.proto
    node_whiteboard.proto
    pqconfig.proto
    query_stats.proto
    recoveryshard_config.proto
    replication.proto
    resource_broker.proto
    s3_settings.proto
    schemeshard_config.proto
    set_column_constraint.proto
    shared_cache.proto
    stream.proto
    subdomains.proto
    sys_view_types.proto
    table_metrics_settings.proto
    table_service_config.proto
    table_stats.proto
    tablet_database.proto
    tenant_pool.proto
    tenant_slot_broker.proto
    test_shard_control.proto
    tracing.proto
    whiteboard_disk_states.proto
    whiteboard_flags.proto
    workload_manager_config.proto
    yql_translation_settings.proto
)

PEERDIR(
    ydb/core/protos/feature_flags
    ydb/core/protos/immediate_controls
    ydb/core/protos/tablet
    ydb/core/config/protos
    ydb/core/nbs/cloud/blockstore/tools/testing/loadtest/lib/protos
    ydb/core/fq/libs/config/protos
    ydb/core/nbs/cloud/blockstore/config/protos
    ydb/core/protos/nbs
    ydb/core/protos/schemeshard
    ydb/core/scheme/protos
    ydb/core/tx/columnshard/common/protos
    ydb/core/tx/columnshard/engines/scheme/defaults/protos
    ydb/library/actors/protos
    ydb/library/formats/arrow/protos
    ydb/library/login/protos
    ydb/library/mkql_proto/protos
    ydb/library/services
    ydb/library/ydb_issue/proto
    ydb/library/yql/dq/actors/protos
    ydb/library/yql/dq/proto
    ydb/public/api/protos
    ydb/public/api/protos/annotations
    yql/essentials/core/file_storage/proto
    yql/essentials/public/issue/protos
    yql/essentials/providers/common/proto
    yql/essentials/public/issue/protos
    yql/essentials/public/types
)

CPP_PROTO_PLUGIN0(config_proto_plugin ydb/core/config/tools/protobuf_plugin)

EXCLUDE_TAGS(GO_PROTO)

END()
