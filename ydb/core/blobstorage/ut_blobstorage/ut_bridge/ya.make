UNITTEST_FOR(ydb/core/blobstorage/ut_blobstorage)

    SIZE(MEDIUM)

    FORK_SUBTESTS()
    # the chunks of the default split come close to the timeout of MEDIUM tests
    IF (SANITIZER_TYPE)
        SPLIT_FACTOR(40)
    ELSE()
        SPLIT_FACTOR(20)
    ENDIF()

    SRCS(
        bridge_cluster_state.cpp
        bridge_check_integrity.cpp
        bridge_expected_generation.cpp
        bridge_add_pile.cpp
        bridge_backup_pile.cpp
        bridge_pile_overrides_ut.cpp
        bridge_assimilation.cpp
        bridge_block_quorum.cpp
        bridge_conversion.cpp
        bridge_data_kind.cpp
        bridge_decommit.cpp
        bridge_failover.cpp
        bridge_failover_wait.cpp
        bridge_get.cpp
        bridge_group_deletion.cpp
        bridge_hot_standby.cpp
        bridge_keep_flags.cpp
        bridge_local_leases.cpp
        bridge_mixed_storage.cpp
        bridge_piles.cpp
        bridge_pile_connectivity.cpp
        bridge_pool_mode.cpp
        bridge_remove_pile.cpp
        bridge_restart.cpp
        bridge_rollback.cpp
        bridge_routing.cpp
        bridge_stale_parts.cpp
        bridge_syncer.cpp
        bridge_static_sync_lifetime.cpp
        bridge_rejoin.cpp
    )

    PEERDIR(
        ydb/core/blobstorage/syncer
        ydb/core/blobstorage/ut_blobstorage/lib
        ydb/core/tablet_flat/test/libs/exec
    )

    YQL_LAST_ABI_VERSION()

END()

