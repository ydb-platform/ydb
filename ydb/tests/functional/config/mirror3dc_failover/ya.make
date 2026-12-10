PY3TEST()

TEST_SRCS(test_distconf_mirror3dc_failover.py)

SIZE(LARGE)
INCLUDE(${ARCADIA_ROOT}/ydb/tests/large.inc)
REQUIREMENTS(ram:32 cpu:9)
TIMEOUT(1200)

INCLUDE(${ARCADIA_ROOT}/ydb/tests/harness_dep.inc)
ENV(YDB_CLI_BINARY="ydb/apps/ydb/ydb")
ENV(IAM_TOKEN="")

PEERDIR(
    contrib/python/requests
    ydb/public/api/grpc/draft
    ydb/tests/library
    ydb/tests/library/clients
)

END()
