UNITTEST_FOR(ydb/core/tx/schemeshard)

FORK_SUBTESTS()

SPLIT_FACTOR(2)

IF (SANITIZER_TYPE == "thread")
    SIZE(LARGE)
    INCLUDE(${ARCADIA_ROOT}/ydb/tests/large.inc)
ELSE()
    SIZE(MEDIUM)
ENDIF()

PEERDIR(
<<<<<<< HEAD
<<<<<<< HEAD
=======
>>>>>>> 4a7e6c83ff3 ([KIKIMR-27673] [4/6] Activate CDC feeds when detaching a replica table (#60228))
    library/cpp/json
    ydb/core/persqueue/events
    ydb/core/persqueue/public
    ydb/core/persqueue/public/write_meta
<<<<<<< HEAD
=======
    ydb/core/persqueue/events
>>>>>>> 1b37033c601 ([KIKIMR-27673] [2/6] Attach a disabled CDC feed to topic replication (#60226))
=======
>>>>>>> 4a7e6c83ff3 ([KIKIMR-27673] [4/6] Activate CDC feeds when detaching a replica table (#60228))
    ydb/core/protos
    ydb/core/tx/schemeshard/ut_helpers
    ydb/core/ydb_convert
    ydb/public/lib/ydb_cli/dump/util
    ydb/public/sdk/cpp/src/client/draft
    yql/essentials/public/udf
    yql/essentials/sql/pg_dummy
)

SRCS(
    ut_replication.cpp
)

YQL_LAST_ABI_VERSION()

END()
