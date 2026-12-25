PY3TEST()

STYLE_PYTHON()

DATA(arcadia/ydb/tests/tools/kqprun/configuration/app_config.conf)

TEST_SRCS(
    test_cli.py
    test_emulation.py
    test_services.py
)

PY_SRCS(cli_fixture.py)

PEERDIR(
    contrib/python/PyYAML
    contrib/python/grpcio
    library/python/port_manager
    library/python/testing/yatest_common
    ydb/public/api/grpc
    ydb/public/api/grpc/draft
    ydb/public/api/protos
)

DEPENDS(
    ydb/tests/tools/kqprun
    yql/essentials/udfs/examples/lists
)

SIZE(MEDIUM)
REQUIREMENTS(cpu:4 ram:8)
IF (SANITIZER_TYPE == "address")
    REQUIREMENTS(cpu:2 ram:8)
ENDIF()

IF (PROFILE_MEMORY_ALLOCATIONS)
    ENV(KQPRUN_PROFILE_MEMORY=1)
ENDIF()

END()
