UNITTEST_FOR(ydb/core/persqueue/public/describer)

SIZE(SMALL)

YQL_LAST_ABI_VERSION()

SRCS(
    describer_cdc_children_ut.cpp
)

PEERDIR(
    library/cpp/testing/unittest
    ydb/core/testlib/basics
    ydb/core/testlib/basics/pg
    ydb/core/tx/scheme_cache
)

END()
