PY3TEST()

INCLUDE(${ARCADIA_ROOT}/ydb/tests/harness_dep.inc)

DEPENDS(
)

PEERDIR(
    ydb/tests/library
    yql/essentials/providers/common/proto
)

TEST_SRCS(
    test_delayed.py
    test_issues.py
    kikimr_config.py
    test_all_tablets_alive_liveness_warden.py
    test_bs_config_invoke.py
    test_storage_pool_binding.py
)

END()
