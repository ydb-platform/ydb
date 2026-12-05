LIBRARY()

    IF (OS_WINDOWS)
        CFLAGS(
            -DKIKIMR_DISABLE_S3_OPS
        )
        SRCS(
            s3_windows_stub.cpp
            s3_router_stub.cpp
        )
    ELSE()
        PEERDIR(
            ydb/library/aws_init
        )
        SRCS(
            s3.cpp
            s3_delete.cpp
            s3_scan.cpp
            s3_upload.cpp
            s3_write.cpp
            s3_router.cpp
        )
    ENDIF()

    SRCS(
        blob_depot.cpp
        blob_depot.h
        config.cpp
        config.h
        defs.h
        types.h
        wakeup_timer.h
        events.h
        schema.h

        agent.cpp
        bridge_scan.cpp
        assimilator.cpp
        assimilator.h
        blob_depot_tablet.h
        blocks.cpp
        blocks.h
        cooling_index.cpp
        cooling_index.h
        coro_tx.cpp
        coro_tx.h
        data.cpp
        data.h
        data_decommit.cpp
        data_gc.cpp
        data_load.cpp
        data_mon.cpp
        data_resolve.cpp
        data_resolve.h
        data_trash.cpp
        data_uncertain.cpp
        data_uncertain.h
        garbage_collection.cpp
        garbage_collection.h
        given_id_range.cpp
        group_metrics_exchange.cpp
        hot_write_admission.cpp
        mon_main.cpp
        mon_main.h
        move_data.cpp
        s3.h
        s3_collection.h
        s3_error.h
        s3_request_timer.h
        s3_router.h
        s3_router_events.h
        space_monitor.cpp
        space_monitor.h
        testing.cpp
        testing.h

        # operations
        op_apply_config.cpp
        op_init_schema.cpp
        op_load.cpp
        op_commit_blob_seq.cpp
    )

    PEERDIR(
        library/cpp/openssl/crypto
        ydb/core/blobstorage/base
        ydb/core/blobstorage/groupinfo
        ydb/core/blobstorage/testing/group_overseer
        ydb/core/tablet_flat
        ydb/core/protos
        ydb/core/wrappers
        ydb/library/actors/http
    )

    GENERATE_ENUM_SERIALIZATION(schema.h)

END()

RECURSE(
    agent
)

RECURSE_FOR_TESTS(
    ut
)
