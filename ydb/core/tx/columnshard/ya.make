LIBRARY()

SRCS(
    background_controller.cpp
    blob.cpp
    blob_cache.cpp
    columnshard_find_empty_history_intervals.cpp
    columnshard.cpp
    columnshard_move_data.cpp
    columnshard__init.cpp
    columnshard__locks.cpp
    columnshard__notify_tx_completion.cpp
    columnshard__overload.cpp
    columnshard__plan_step.cpp
    columnshard__progress_tx.cpp
    columnshard__propose_cancel.cpp
    columnshard__propose_transaction.cpp
    columnshard__scan.cpp
    columnshard__tx_abort.cpp
    columnshard__write.cpp
    columnshard__write_index.cpp
    columnshard_impl.cpp
    columnshard_private_events.cpp
    columnshard_schema.cpp
    columnshard_subdomain_path_id.cpp
    columnshard_view.cpp
    counters.cpp
    defs.cpp
    inflight_request_tracker.cpp
    scan_snapshot_guard.cpp
    tables_manager.cpp
    write_actor.cpp
)

GENERATE_ENUM_SERIALIZATION(columnshard.h)
GENERATE_ENUM_SERIALIZATION(columnshard_impl.h)

PEERDIR(
    library/cpp/monlib/service/pages
    ydb/core/actorlib_impl
    ydb/core/base
    ydb/core/cms/console
    ydb/core/control/lib
    ydb/core/formats
    ydb/core/kqp
    ydb/core/protos
    ydb/core/tablet
    ydb/core/tablet_flat
    ydb/core/tx/columnshard/backup
    ydb/core/tx/columnshard/blobs_action
    ydb/core/tx/columnshard/blobs_action/storages_manager
    ydb/core/tx/columnshard/blobs_reader
    ydb/core/tx/columnshard/column_fetching
    ydb/core/tx/columnshard/common
    ydb/core/tx/columnshard/counters
    ydb/core/tx/columnshard/data_accessor
    ydb/core/tx/columnshard/data_accessor/in_mem
    ydb/core/tx/columnshard/data_locks
    ydb/core/tx/columnshard/data_sharing
    ydb/core/tx/columnshard/diagnostics
    ydb/core/tx/columnshard/engines
    ydb/core/tx/columnshard/engines/reader/abstract
    ydb/core/tx/columnshard/engines/writer
    ydb/core/tx/columnshard/export
    ydb/core/tx/columnshard/loading
    ydb/core/tx/columnshard/maintenance/cut_history
<<<<<<< HEAD
=======
    ydb/core/tx/columnshard/maintenance/move_data
    ydb/core/tx/columnshard/mediator_time
>>>>>>> 2c6bdd9dd6b ([KIKIMR-26789] (+) MoveData in CS (#54566))
    ydb/core/tx/columnshard/normalizer
    ydb/core/tx/columnshard/operations
    ydb/core/tx/columnshard/overload_manager
    ydb/core/tx/columnshard/flow_control_manager
    ydb/core/tx/columnshard/resource_subscriber
    ydb/core/tx/columnshard/splitter
    ydb/core/tx/columnshard/subscriber
    ydb/core/tx/columnshard/tablet
    ydb/core/tx/columnshard/tracing
    ydb/core/tx/columnshard/transactions
    ydb/core/tx/columnshard/transactions/operators
    ydb/core/tx/columnshard/tx_reader
    ydb/core/tx/conveyor/usage
    ydb/core/tx/conveyor_composite/usage
    ydb/core/tx/general_cache/usage
    ydb/core/tx/long_tx_service/public
    ydb/core/tx/priorities/usage
    ydb/core/tx/tiering
    ydb/core/tx/time_cast
    ydb/core/tx/tracing
    ydb/core/util
    ydb/library/actors/core
    ydb/library/chunks_limiter
    ydb/library/slide_limiter/usage
    ydb/library/yql/dq/actors/compute
    ydb/public/api/protos
)

IF (OS_WINDOWS)
    CFLAGS(
        -DKIKIMR_DISABLE_S3_OPS
    )
ENDIF()

YQL_LAST_ABI_VERSION()

END()

RECURSE(
    engines
    splitter
    tools/visualize_portions
    tools/memory_tests
)

RECURSE_FOR_TESTS(
    hooks/abstract
    maintenance/cut_history
<<<<<<< HEAD
=======
    maintenance/move_data
    mediator_time
    ut_local_db_backup
>>>>>>> 2c6bdd9dd6b ([KIKIMR-26789] (+) MoveData in CS (#54566))
    ut_rw
    ut_schema
    backup
    data_accessor
    export
)
