UNITTEST_FOR(ydb/core/health_check)

FORK_SUBTESTS()
IF (SANITIZER_TYPE)
    SPLIT_FACTOR(28)
ENDIF()

SIZE(MEDIUM)

PEERDIR(
    ydb/core/testlib/default
)

SRCS(
    health_check_ut.cpp
)

YQL_LAST_ABI_VERSION()

END()
