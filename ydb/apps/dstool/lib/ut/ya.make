PY3TEST()

SIZE(SMALL)

TEST_SRCS(
    test_pdisk_location_filter.py
    test_pool_settings.py
    test_group_list.py
    test_group_recommission.py
    test_group_show_blob_info.py
    test_capacity_metrics.py
    test_client_cert.py
    test_connection_tokens.py
    test_nbs_dbg_like_load.py
    test_cluster_balance.py
    test_group_slots_balance.py
    test_group_virtual_reconfigure.py
    test_cluster_reanimate.py
    test_cluster_workload_config.py
    test_cluster_workload_runtime.py
    test_vdisk_list.py
)

PEERDIR(
    contrib/python/PyYAML
    contrib/python/cryptography
    contrib/python/pytest
    ydb/apps/dstool/lib
)

END()
