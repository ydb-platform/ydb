UNITTEST_FOR(ydb/core/kafka_proxy)

ADDINCL(
    ydb/public/sdk/cpp
)

IF (SANITIZER_TYPE)
    SIZE(LARGE)
    INCLUDE(${ARCADIA_ROOT}/ydb/tests/large.inc)
ELSE()
    SIZE(MEDIUM)
ENDIF()

SRCS(
    actors_ut.cpp
    metarequest_ut.cpp
    topic_location_actor_ut.cpp
    topic_offsets_actor_ut.cpp
    ut_consumer_protocol.cpp
    ut_kafka_functions.cpp
    ut_produce_actor.cpp
    ut_serialization.cpp
    ut_transaction_actor.cpp
    ut_transaction_coordinator.cpp
)

PEERDIR(
    ydb/core/kafka_proxy
    ydb/core/security/certificate_check/test_utils
    ydb/core/persqueue/public/schema
    ydb/core/persqueue/ut/common
    ydb/core/testlib/actors
    ydb/core/testlib/audit_helpers
    ydb/core/testlib/default
    ydb/library/login/sasl
    ydb/library/testlib/service_mocks
    ydb/public/sdk/cpp/src/client/persqueue_public/ut/ut_utils
    ydb/public/sdk/cpp/src/client/query
    ydb/public/sdk/cpp/src/client/topic/ut/ut_utils
    library/cpp/threading/future
)
YQL_LAST_ABI_VERSION()

ENV(INSIDE_YDB="1")

END()

RECURSE_FOR_TESTS(
    protocol
)
