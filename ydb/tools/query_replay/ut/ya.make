PY3TEST()

SIZE(MEDIUM)

PY_SRCS(
    TOP_LEVEL
    helpers.py
)

TEST_SRCS(
    test_query_replay_analysis.py
    test_query_replay_basic.py
    test_query_replay_compile.py
    test_query_replay_fallback.py
    test_query_replay_plans.py
    test_query_replay_udf_load.py
)

DEPENDS(
    ydb/tools/query_replay
    ydb/tools/query_replay_yt
)

PEERDIR(
    contrib/python/pytest
    library/python/testing/yatest_common
    ydb/core/protos
)

END()
