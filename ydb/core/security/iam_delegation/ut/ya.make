UNITTEST_FOR(ydb/core/security/iam_delegation)

FORK_SUBTESTS()

SIZE(MEDIUM)

PEERDIR(
    library/cpp/testing/common
    library/cpp/testing/unittest
    ydb/library/actors/testlib
    ydb/library/testlib/service_mocks
)

YQL_LAST_ABI_VERSION()

SRCS(
    iam_auth_failure_ut.cpp
    iam_delegation_actor_ut.cpp
    iam_delegation_ut.cpp
    iam_grpc_deadline_ut.cpp
)

END()
