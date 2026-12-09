UNITTEST_FOR(ydb/core/discovery)

SRCS(discovery_ut.cpp)

PEERDIR(
    ydb/core/testlib/basics/default
    ydb/core/tx/scheme_cache
)

END()
