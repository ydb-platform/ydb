UNITTEST_FOR(ydb/core/mon)

SIZE(MEDIUM)
REQUIREMENTS(cpu:1)
IF (SANITIZER_TYPE)
    FORK_SUBTESTS()
    SPLIT_FACTOR(6)
ENDIF()

IF (SANITIZER_TYPE == "thread")
    SUPPRESSIONS(tsan.supp)
ENDIF()

PEERDIR(
    library/cpp/monlib/consumers
    ydb/core/client/server
    ydb/core/mon
    ydb/core/mon/ut_utils
    ydb/core/testlib/default
    ydb/core/testlib/audit_helpers
    ydb/library/aclib
    ydb/library/actors/core
    ydb/library/security
)

SRCS(
    mon_audit_ut.cpp
    mon_ut.cpp
)

YQL_LAST_ABI_VERSION()

END()
