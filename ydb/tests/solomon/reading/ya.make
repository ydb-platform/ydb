PY3TEST()

STYLE_PYTHON()

INCLUDE(${ARCADIA_ROOT}/ydb/tests/harness_dep.inc)

FORK_TEST_FILES()

TEST_SRCS(
    backpressure_test.py
    base.py
    basic_reading.py
    data_paging.py
    listing_batching.py
    listing_paging.py
    settings_validation.py
)

SIZE(MEDIUM)
IF (SANITIZER_TYPE)
    REQUIREMENTS(cpu:2)
ENDIF()

INCLUDE(${ARCADIA_ROOT}/ydb/library/yql/tools/solomon_emulator/recipe/recipe.inc)

PEERDIR(
    contrib/python/grpcio
    ydb/library/yql/providers/solomon/solomon_accessor/grpc
    ydb/library/yql/tools/solomon_emulator/client
    ydb/tests/library
    ydb/tests/library/test_meta
)

END()
