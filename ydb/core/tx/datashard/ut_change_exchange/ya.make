UNITTEST_FOR(ydb/core/tx/datashard)

FORK_SUBTESTS()

IF (SANITIZER_TYPE)
    SPLIT_FACTOR(6)
ELSE()
    SPLIT_FACTOR(4)
ENDIF()

IF (SANITIZER_TYPE == "thread")
    SIZE(LARGE)
    INCLUDE(${ARCADIA_ROOT}/ydb/tests/large.inc)
ELSE()
    SIZE(MEDIUM)
ENDIF()

PEERDIR(
    ydb/core/tx/datashard/ut_common
    library/cpp/getopt
    library/cpp/regex/pcre
    library/cpp/svnversion
    ydb/core/kqp/ut/common
    ydb/core/testlib/pg
    ydb/core/tx
    ydb/core/tx/schemeshard/ut_helpers
    yql/essentials/public/udf/service/exception_policy
    ydb/public/lib/yson_value
    ydb/public/sdk/cpp/src/client/datastreams
    ydb/public/sdk/cpp/src/client/topic
    ydb/public/sdk/cpp/src/client/persqueue_public
    ydb/public/sdk/cpp/src/client/result
    ydb/public/sdk/cpp/src/client/table
)

YQL_LAST_ABI_VERSION()

SRCS(
    datashard_ut_cdc_building_columns.cpp
    datashard_ut_change_exchange.cpp
)

END()
