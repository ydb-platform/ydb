UNITTEST()

INCLUDE(${ARCADIA_ROOT}/ydb/public/sdk/cpp/tests/coverage.inc)

REQUIREMENTS(cpu:1)
IF (SANITIZER_TYPE == "address")
    REQUIREMENTS(cpu:2)
ENDIF()
IF (SANITIZER_TYPE == "thread")
    SIZE(LARGE)
    INCLUDE(${ARCADIA_ROOT}/ydb/tests/large.inc)
ELSE()
    SIZE(MEDIUM)
ENDIF()

FORK_SUBTESTS()

PEERDIR(
    library/cpp/testing/gmock_in_unittest
    library/cpp/threading/future/subscription
    ydb/core/persqueue/ut/common
    ydb/core/testlib/default
    ydb/public/lib/json_value
    ydb/public/lib/yson_value
    ydb/public/sdk/cpp/src/client/driver
    ydb/public/sdk/cpp/src/client/persqueue_public
    ydb/public/sdk/cpp/src/client/persqueue_public/include
    ydb/public/sdk/cpp/src/client/persqueue_public/ut/ut_utils

    ydb/public/sdk/cpp/src/client/topic/codecs
    ydb/public/sdk/cpp/src/client/topic
    ydb/public/sdk/cpp/src/client/topic/impl

    ydb/public/sdk/cpp/src/client/federated_topic
    ydb/public/sdk/cpp/src/client/federated_topic/impl

    ydb/public/sdk/cpp/tests/integration/topic/utils
)

YQL_LAST_ABI_VERSION()

SRCS(
    basic_usage_ut.cpp
    federation_observer_deadlock_ut.cpp
    read_session_membership_ut.cpp
    read_session_wait_ut.cpp
    simple_blocking_write_session_ut.cpp
)

END()
