PY3TEST()

TAG(ya:manual)
SIZE(LARGE)
TIMEOUT(7200)
REQUIREMENTS(ram:32 cpu:4)
ENV(YDB_CLI_BINARY="ydb/apps/ydb/experimental/ydb/ydb")

TEST_SRCS(
    test_tpcc_btree_write_modes.py
)

PEERDIR(
    ydb/tests/library
)

DEPENDS(
    ydb/apps/ydb/experimental/ydb
    ydb/tests/library/compatibility/binaries
)

END()
