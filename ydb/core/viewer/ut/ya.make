UNITTEST_FOR(ydb/core/viewer)

ADDINCL(
    ydb/public/sdk/cpp
)

FORK_SUBTESTS()

REQUIREMENTS(cpu:1)
IF (SANITIZER_TYPE)
    SIZE(LARGE)
    INCLUDE(${ARCADIA_ROOT}/ydb/tests/large.inc)
ELSE()
    SIZE(MEDIUM)
ENDIF()

YQL_LAST_ABI_VERSION()

SRCS(
    topic_data_ut.cpp
    ut/ut_utils.cpp
    ut/viewer_query_ut.cpp
    ut/viewer_tenantinfo_ut.cpp
    viewer_subscriptions_ut.cpp
    viewer_ut.cpp
)

PEERDIR(
    library/cpp/http/misc
    library/cpp/http/simple
    ydb/core/mon
    ydb/core/mon/ut_utils
    ydb/core/persqueue/ut/common
    ydb/core/testlib/default
    ydb/core/tx/schemeshard/ut_helpers
    ydb/library/testlib/service_mocks
    ydb/public/sdk/cpp/src/client/persqueue_public/ut/ut_utils
    ydb/public/sdk/cpp/src/client/topic/ut/ut_utils
    ydb/public/sdk/cpp/src/library/kafka
)

END()
