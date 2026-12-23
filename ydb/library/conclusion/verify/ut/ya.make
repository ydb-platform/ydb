UNITTEST_FOR(ydb/library/conclusion/verify)

SIZE(SMALL)

SRCS(
    verify_ut.cpp
)

PEERDIR(
    library/cpp/logger
    ydb/library/actors/testlib
)

END()
