UNITTEST_FOR(yql/essentials/providers/common/codec)

FORK_SUBTESTS()

IF (SANITIZER_TYPE OR WITH_VALGRIND)
    SIZE(MEDIUM)
ENDIF()

SRCS(
    yql_json_codec_ut.cpp
    yql_type_codec_ut.cpp
)

PEERDIR(
    library/cpp/testing/unittest
    yql/essentials/public/udf/service/exception_policy
    yql/essentials/providers/common/schema/mkql
    yql/essentials/sql/pg_dummy
)

YQL_LAST_ABI_VERSION()

END()
