PY3TEST()

INCLUDE(${ARCADIA_ROOT}/yt/opensource.inc)

PEERDIR(
    yt/python/yt/yson
    contrib/python/requests
    library/python/port_manager
)

SIZE(MEDIUM)

TIMEOUT(600)

TEST_SRCS(
    test_solomon.py
)

DEPENDS(
    yt/yt/library/profiling/example
)

END()
