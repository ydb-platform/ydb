PY3TEST()

PY_SRCS(
    replay_ut_lib.py
)

TEST_SRCS(
    test_query_replay_fallback.py
    test_query_replay_smoke.py
    test_query_replay_canaries.py
)

DEPENDS(
    ydb/tools/query_replay
    ydb/tools/query_replay_yt
)

PEERDIR(
    library/python/testing/yatest_common
)

END()
