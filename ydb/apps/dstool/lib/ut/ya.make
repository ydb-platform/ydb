PY3TEST()

SIZE(SMALL)

TEST_SRCS(test_cluster_balance.py)

PEERDIR(
    contrib/python/pytest
    ydb/apps/dstool/lib
)

END()
