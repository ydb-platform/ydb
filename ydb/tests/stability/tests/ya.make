PY3TEST()

    TAG(ya:manual)

    SIZE(LARGE)
    INCLUDE(${ARCADIA_ROOT}/ydb/tests/harness_dep.inc)
    ENV(YDB_CLI_BINARY="ydb/apps/ydb/ydb")
    ENV(NEMESIS_BINARY="ydb/tests/stability/nemesis/nemesis")

    PY_SRCS(
        all_workloads.py
        topic_partition_moves.py
    )
    TEST_SRCS (
        test_workload_parallel.py
        test_per_workload.py
        test_topic_partition_moves.py
    )

    PEERDIR (
        ydb/tests/library/stability
        ydb/tests/stress/common
    )

    DEPENDS (
        ydb/tests/stability/nemesis
        ydb/tests/stability/tool
        ydb/tests/stability/tests/background_kv
    )

    IF(NOT NOT_INCLUDE_CLI)
        DEPENDS (
            ydb/apps/ydb
            ydb/tests/stress/backup
            ydb/tests/stress/simple_queue
            ydb/tests/stress/topic
            ydb/tests/stress/log
            ydb/tests/stress/mixedpy
            ydb/tests/stress/kv
            ydb/tests/stress/oltp_workload
            ydb/tests/stress/olap_workload
            ydb/tests/stress/ctas
            ydb/tests/stress/kafka
            ydb/tests/stress/node_broker
            ydb/tests/stress/topic_kafka
            ydb/tests/stress/transfer
            ydb/tests/stress/reconfig_state_storage_workload
            ydb/tests/stress/show_create/view
            ydb/tests/stress/show_create/table
            ydb/tests/stress/cdc
            ydb/tests/stress/statistics_workload
            ydb/tests/stress/viewer
            ydb/tests/stress/testshard_workload
            ydb/tests/stress/streaming
            ydb/tests/stress/kv_volume
            ydb/tests/stress/sqs_topic
            ydb/tests/stress/min_max_workload
            ydb/tests/stress/result_set_format
            ydb/tests/stress/remove_storage_groups
            ydb/tests/stress/system_tablet_backup
            ydb/tests/stress/tpcc
        )
    ENDIF()

END()
