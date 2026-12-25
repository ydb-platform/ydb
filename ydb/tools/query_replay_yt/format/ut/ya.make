UNITTEST_FOR(ydb/tools/query_replay_yt/format)

SRCS(
    replay_ut.cpp
)

PEERDIR(
    library/cpp/json
    library/cpp/string_utils/base64
    library/cpp/testing/unittest
)

END()
