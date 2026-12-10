PY3TEST()

TEST_SRCS(
    test_config_migration.py
    test_config_with_metadata.py
    test_distconf.py
    test_distconf_reassign_state_storage.py
    test_distconf_self_heal.py
    test_distconf_sentinel_node_status.py
    test_generate_dynamic_config.py
    test_module_parameter.py
    test_pdisk_metadata_cli.py
    test_distconf_faulty_pdisk_remove_host.py
    test_distconf_static_group.py
)

SPLIT_FACTOR(10)

REQUIREMENTS(ram:32 cpu:32)
SIZE(LARGE)
INCLUDE(${ARCADIA_ROOT}/ydb/tests/large.inc)
IF (SANITIZER_TYPE == "thread")
    TIMEOUT(1800)
ELSE()
    TIMEOUT(600)
ENDIF()


INCLUDE(${ARCADIA_ROOT}/ydb/tests/harness_dep.inc)
ENV(YDB_CLI_BINARY="ydb/apps/ydb/ydb")
ENV(IAM_TOKEN="")
DEPENDS(
    ydb/apps/ydb
)

PEERDIR(
    contrib/python/requests
    ydb/public/api/grpc/draft
    ydb/tests/library
    ydb/tests/library/clients
    contrib/python/requests
)

FORK_SUBTESTS()
FORK_TEST_FILES()

END()

RECURSE_FOR_TESTS(
    mirror3dc_failover
)
