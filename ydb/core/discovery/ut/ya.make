UNITTEST_FOR(ydb/core/discovery)

SRCS(discovery_ut.cpp)

PEERDIR(
    ydb/core/testlib/basics/core
    ydb/core/tx/scheme_cache
    yql/essentials/sql/pg_dummy
)

END()
