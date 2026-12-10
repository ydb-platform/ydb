RECURSE(
    lib
    slow
)

PY3TEST()

INCLUDE(${ARCADIA_ROOT}/ydb/tests/harness_dep.inc)

TEST_SRCS(
    conftest.py
    test_describe_secret.py
    test_old_secrets_usage.py
    test_read_secret.py
    test_secrets.py
    test_secrets_usage.py
    test_secrets_monitoring.py
    test_show_create_external_data_source.py
)

SPLIT_FACTOR(20)

INCLUDE(${ARCADIA_ROOT}/ydb/tests/library/flavours/flavours_deps.inc)
INCLUDE(${ARCADIA_ROOT}/ydb/tests/tools/s3_recipe/recipe.inc)

DEPENDS(
)

PEERDIR(
    contrib/python/boto3
    contrib/python/grpcio
    contrib/python/requests
    ydb/public/api/grpc
    ydb/public/api/protos
    ydb/tests/functional/secrets/lib
    ydb/tests/functional/security/lib
    ydb/tests/library
    ydb/tests/library/fixtures
    ydb/tests/library/flavours
    ydb/tests/oss/ydb_sdk_import
)

FORK_SUBTESTS()

IF (SANITIZER_TYPE)
    SIZE(LARGE)
    INCLUDE(${ARCADIA_ROOT}/ydb/tests/large.inc)
    REQUIREMENTS(ram:10 cpu:16)
ELSE()
    SIZE(MEDIUM)
ENDIF()

END()
