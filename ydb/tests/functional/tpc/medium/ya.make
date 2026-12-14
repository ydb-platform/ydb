PY3TEST()
ENV(YDB_HARD_MEMORY_LIMIT_BYTES="107374182400")

TEST_SRCS(
    test_clickbench.py
    #test_workload_simple_queue.py
    #test_workload_oltp.py
    test_external.py
    test_diff_processing.py
    test_upload.py
    test_import_csv.py
    test_tpch_wm.py
    test_wm_oltp.py
    test_wm_oltp_tpch.py
    test_wm_oltp_adhoc.py
    test_clickbench_wm.py
    test_tpcc_sdk.py
    test_tpcc_legacy.py
)

FORK_TEST_FILES()

IF (SANITIZER_TYPE)
    REQUIREMENTS(ram:80 cpu:1)
    SIZE(LARGE)
    INCLUDE(${ARCADIA_ROOT}/ydb/tests/large.inc)
ELSE()
    REQUIREMENTS(ram:16 cpu:1)
    SIZE(MEDIUM)
ENDIF()

ENV(YDB_ENABLE_COLUMN_TABLES="true")
INCLUDE(${ARCADIA_ROOT}/ydb/tests/harness_dep.inc)
ENV(YDB_CLI_BINARY="ydb/apps/ydb/ydb")
ENV(NO_KUBER_LOGS="yes")
ENV(WAIT_CLUSTER_ALIVE_TIMEOUT="60")
ENV(ARCADIA_EXTERNAL_DATA=ydb/tests/functional/tpc/data)
ENV(SIMPLE_QUEUE_BINARY="ydb/tests/stress/simple_queue/simple_queue")
ENV(OLTP_WORKLOAD_BINARY="ydb/tests/stress/oltp_workload/oltp_workload")

PEERDIR(
    ydb/tests/functional/tpc/lib
    ydb/tests/workload_manager/common
)

DEPENDS(
    ydb/apps/ydb
    ydb/tests/stress/simple_queue
    ydb/tests/stress/oltp_workload
)

DATA(
    arcadia/ydb/tests/functional/clickbench/data/hits.csv
    arcadia/ydb/tests/functional/tpc/data
)
END()

RECURSE_ROOT_RELATIVE(
    ydb/tests/functional/ydb_cli/workload
)
