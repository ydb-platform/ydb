PY3TEST()

PY_SRCS(
    helpers.py
)

TEST_SRCS(
    test_query_replay_basic.py
    test_query_replay_compile.py
    test_query_replay_fallback.py
    test_query_replay_known_fps.py
    test_query_replay_plans.py
)

DEPENDS(
    ydb/tools/query_replay
    ydb/tools/query_replay_yt
)

PEERDIR(
    contrib/python/pytest
    library/python/testing/yatest_common
)

END()
