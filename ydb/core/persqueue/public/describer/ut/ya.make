UNITTEST_FOR(ydb/core/persqueue/public/describer)

FORK_SUBTESTS()
SPLIT_FACTOR(4)
SIZE(MEDIUM)

YQL_LAST_ABI_VERSION()

SRCS(
    describer_ut.cpp
    describer_fake_scheme_cache_ut.cpp
)

PEERDIR(
    library/cpp/testing/unittest
    ydb/core/cms/console
    ydb/core/grpc_services/local_rpc
    ydb/core/testlib/basics
    ydb/library/aclib
    ydb/library/testlib
    ydb/public/api/grpc
    ydb/public/sdk/cpp/src/client/persqueue_public/ut/ut_utils
    ydb/public/sdk/cpp/src/client/topic/ut/ut_utils
    ydb/public/sdk/cpp/src/client/query
)

END()
