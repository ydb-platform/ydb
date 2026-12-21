PY3TEST()

TEST_SRCS(
    test_client.py
)

DEPENDS(
    ydb/apps/ydbd
)

PEERDIR(
    library/python/testing/yatest_common
)

END()
