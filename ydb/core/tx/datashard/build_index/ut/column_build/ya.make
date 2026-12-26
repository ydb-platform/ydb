UNITTEST_FOR(ydb/core/tx/datashard)

IF (SANITIZER_TYPE == "thread")
    SIZE(LARGE)
    INCLUDE(${ARCADIA_ROOT}/ydb/tests/large.inc)
ELSE()
    SIZE(MEDIUM)
ENDIF()

PEERDIR(
    ydb/core/kqp/ut/common
    ydb/core/testlib/pg
    ydb/core/tx
    ydb/core/tx/datashard/ut_common
    ydb/library/generated_columns
    yql/essentials/parser/pg_wrapper/interface
    yql/essentials/public/decimal
    yql/essentials/public/udf/service/exception_policy
)

YQL_LAST_ABI_VERSION()

SRCS(
    ut_column_build_scan.cpp
    ut_column_build_upload.cpp
)

END()
