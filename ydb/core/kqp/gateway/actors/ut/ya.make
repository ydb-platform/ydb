UNITTEST_FOR(ydb/core/kqp/gateway/actors)

SIZE(MEDIUM)

SRCS(
    scheme_ut.cpp
)

PEERDIR(
    ydb/core/testlib/basics/default
)

YQL_LAST_ABI_VERSION()

END()
