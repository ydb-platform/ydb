PY3TEST()

IF (SANITIZER_TYPE == "address")
    SIZE(MEDIUM)
ENDIF()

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
