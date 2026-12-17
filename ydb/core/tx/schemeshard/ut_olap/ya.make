UNITTEST_FOR(ydb/core/tx/schemeshard)

FORK_SUBTESTS()

SPLIT_FACTOR(10)

IF (SANITIZER_TYPE == "thread")
    SIZE(LARGE)
    INCLUDE(${ARCADIA_ROOT}/ydb/tests/large.inc)
ELSE()
    SIZE(MEDIUM)
ENDIF()

PEERDIR(
    library/cpp/getopt
    library/cpp/regex/pcre
    library/cpp/svnversion
    ydb/core/testlib/pg
    ydb/core/kqp/compute_actor
    ydb/core/formats
    ydb/core/tx
    ydb/core/tx/columnshard
    ydb/core/tx/columnshard/test_helper
    ydb/core/tx/columnshard/hooks/testing
    ydb/core/tx/schemeshard/ut_helpers
    yql/essentials/public/udf/service/exception_policy
)

YQL_LAST_ABI_VERSION()

GENERATE_ENUM_SERIALIZATION(ut_olap_enums.h)

SRCS(
    ut_olap.cpp
    ut_olap_index_validation.cpp
    ut_olap_schema_entity_id.cpp
)

END()
