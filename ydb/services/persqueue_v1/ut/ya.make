UNITTEST_FOR(ydb/services/persqueue_v1)

ADDINCL(
    ydb/public/sdk/cpp
)

CFLAGS(
    -DYDB_SDK_USE_STD_STRING
)

FORK_SUBTESTS()

IF (SANITIZER_TYPE)
    SIZE(LARGE)
    INCLUDE(${ARCADIA_ROOT}/ydb/tests/large.inc)
    REQUIREMENTS(ram:32)
ELSE()
    SIZE(MEDIUM)
ENDIF()

SRCS(
    persqueue_ut.cpp
    persqueue_common_ut.cpp
    persqueue_compat_ut.cpp
    first_class_src_ids_ut.cpp
    topic_yql_ut.cpp

    test_utils.h
    pq_data_writer.h
    api_test_setup.h
    rate_limiter_test_setup.h
    rate_limiter_test_setup.cpp
    functions_executor_wrapper.h
    functions_executor_wrapper.cpp
    topic_service_ut.cpp
    topic_deferred_publish_ut.cpp
    persqueue_v1_gaps_ut.cpp
    read_session_multi_topic_ut.cpp
    read_init_auth_actor_ut.cpp
    demo_tx.cpp

    fill_batched_data_offset_ut.cpp
)

PEERDIR(
    library/cpp/getopt
    library/cpp/svnversion
    library/cpp/digest/md5
    ydb/core/testlib/default
    ydb/library/aclib
    ydb/core/persqueue/deferred_publish
    ydb/core/persqueue/ut/common
    ydb/library/persqueue/tests
    ydb/library/persqueue/topic_parser
    ydb/public/api/grpc
    ydb/public/api/grpc/draft
    ydb/public/sdk/cpp/src/client/persqueue_public/ut/ut_utils
    ydb/public/sdk/cpp/src/client/persqueue_public
    ydb/public/sdk/cpp/src/client/table
    ydb/public/sdk/cpp/src/client/topic
    ydb/public/sdk/cpp/src/client/topic/ut/ut_utils
<<<<<<< HEAD
    ydb/public/sdk/cpp/src/client/coordination
    ydb/public/sdk/cpp/src/client/rate_limiter
    ydb/public/sdk/cpp/src/client/proto
    ydb/services/persqueue_v1
=======
    ydb/public/sdk/cpp/src/client/types
    ydb/public/sdk/cpp/src/library/kafka
    ydb/public/sdk/cpp/src/library/persqueue/obfuscate
    ydb/services/persqueue_v1/actors
>>>>>>> f4afded291a (LOGBROKER-10406 Add new batching api (#61504))
)

YQL_LAST_ABI_VERSION()

END()
