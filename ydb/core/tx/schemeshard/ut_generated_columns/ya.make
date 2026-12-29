UNITTEST_FOR(ydb/core/tx/schemeshard)

IF (SANITIZER_TYPE == "address")
    SIZE(MEDIUM)
ENDIF()

PEERDIR(
    library/cpp/getopt
    library/cpp/regex/pcre
    library/cpp/svnversion
    ydb/core/testlib/pg
    ydb/core/tx
    ydb/core/tx/schemeshard/ut_helpers
    ydb/public/api/protos
)

YQL_LAST_ABI_VERSION()

SRCS(
    ut_generated_columns.cpp
)

END()
