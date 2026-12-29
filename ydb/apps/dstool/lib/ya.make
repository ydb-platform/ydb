PY3_LIBRARY(dstool_lib)

PY_SRCS(
    arg_parser.py
    auth.py
    bs_layout.py
    client_cert.py
    cluster_workload_config.py
    commands.py
    common.py
    nbs_dbg_like_load.py
    dstool_cmd_cluster_workload_nbs_dbg_like.py
    grouptool.py
    table.py

    # commands
    dstool_cmd_device_list.py

    dstool_cmd_pdisk_add_by_serial.py
    dstool_cmd_pdisk_list.py
    dstool_cmd_pdisk_readonly.py
    dstool_cmd_pdisk_remove_by_serial.py
    dstool_cmd_pdisk_restart.py
    dstool_cmd_pdisk_set.py
    dstool_cmd_pdisk_stop.py
    dstool_cmd_pdisk_move.py
    dstool_cmd_pdisk_populate.py

    dstool_cmd_vdisk_evict.py
    dstool_cmd_vdisk_list.py
    dstool_cmd_vdisk_set_read_only.py
    dstool_cmd_vdisk_remove_donor.py
    dstool_cmd_vdisk_wipe.py
    dstool_cmd_vdisk_compact.py

    dstool_cmd_group_add.py
    dstool_cmd_group_check.py
    dstool_cmd_group_decommit.py
    dstool_cmd_group_recommission.py
    dstool_cmd_group_resize.py
    dstool_cmd_group_list.py
    dstool_cmd_group_show_blob_info.py
    dstool_cmd_group_show_storage_efficiency.py
    dstool_cmd_group_show_usage_by_tablets.py
    dstool_cmd_group_state.py
    dstool_cmd_group_take_snapshot.py
    dstool_cmd_group_update_s3.py
    dstool_cmd_group_virtual_create.py
    dstool_cmd_group_virtual_cancel.py
    dstool_cmd_group_virtual_reconfigure.py

    dstool_cmd_pool_create_virtual.py
    dstool_cmd_pool_list.py
    dstool_cmd_pool_set.py
    dstool_cmd_pool_set_bridge_mode.py

    dstool_cmd_box_list.py

    dstool_cmd_node_list.py

    dstool_cmd_cluster_balance.py
    dstool_cmd_cluster_reanimate.py
    dstool_cmd_cluster_get.py
    dstool_cmd_cluster_set.py
    dstool_cmd_cluster_workload_run.py
    dstool_cmd_cluster_list.py
)

PEERDIR(
    contrib/python/PyYAML
    contrib/python/cryptography
    ydb/apps/dstool/protos
    ydb/core/protos
    ydb/public/api/protos
    ydb/public/api/protos/annotations
    ydb/public/api/grpc
    ydb/public/api/grpc/draft
)

IF (OS_LINUX)
    PEERDIR(
        ydb/core/nbs/cloud/blockstore/public/api/protos
    )
    PY_SRCS(
        dstool_cmd_nbs_partition_create.py
        dstool_cmd_nbs_partition_delete.py
        dstool_cmd_nbs_partition_resize.py
        dstool_cmd_nbs_partition_get_load_actor_adapter_actor_id.py
        dstool_cmd_nbs_partition_io.py
    )
ENDIF()

END()

RECURSE_FOR_TESTS(ut)
