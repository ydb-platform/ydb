UNITTEST_FOR(ydb/core/persqueue)

ADDINCL(
    ydb/public/sdk/cpp
)

FORK_SUBTESTS()
SPLIT_FACTOR(200)

IF (SANITIZER_TYPE)
    SIZE(LARGE)
    INCLUDE(${ARCADIA_ROOT}/ydb/tests/large.inc)
ELSE()
    SIZE(MEDIUM)
ENDIF()

PEERDIR(
    library/cpp/getopt
    library/cpp/http/simple
    library/cpp/regex/pcre
    library/cpp/svnversion
    ydb/core/persqueue/public/mlp/ut/common
    ydb/core/persqueue/ut/common
    ydb/core/testlib/default
    ydb/public/sdk/cpp/src/library/kafka
    ydb/public/sdk/cpp/src/client/persqueue_public/ut/ut_utils
    ydb/public/sdk/cpp/src/client/topic/ut/ut_utils

    ydb/core/tx/schemeshard/ut_helpers
)

YQL_LAST_ABI_VERSION()

SRCS(
    autoscaling_ut.cpp
    describe_ut.cpp
    balancing_ut.cpp
    commitoffset_ut.cpp
    mirrorer_autoscaling_ut.cpp
    mirrorer_ut.cpp
    topic_timestamp_ut.cpp
    topic_replication_ut.cpp
    source_topic_mutate_ut.cpp
    topic_ut.cpp
<<<<<<< HEAD
=======
    write_mode_ut.cpp
    write_sessions_quoter_ut.cpp
>>>>>>> b6bd8b465f8 (LOGBROKER-10811 Add write enabled flag to pqconfig (#60081))
)

END()
