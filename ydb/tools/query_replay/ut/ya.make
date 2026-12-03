PY3TEST()

TEST_SRCS(
    test_query_replay_fallback.py
)

DEPENDS(
    ydb/tools/query_replay
    ydb/tools/query_replay_yt
)

PEERDIR(
    library/python/testing/yatest_common
)

END()
