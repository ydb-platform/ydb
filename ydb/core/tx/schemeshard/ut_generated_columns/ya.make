UNITTEST_FOR(ydb/core/tx/schemeshard)

# Strip debug information from this test executable at link time.
IF (OS_LINUX)
    LDFLAGS(-Wl,--strip-debug)
ENDIF()

PEERDIR(
    library/cpp/getopt
    library/cpp/regex/pcre
    library/cpp/svnversion
    ydb/core/testlib/default
    ydb/core/tx
    ydb/core/tx/schemeshard/ut_helpers
    ydb/public/api/protos
)

YQL_LAST_ABI_VERSION()

SRCS(
    ut_generated_columns.cpp
)

END()
