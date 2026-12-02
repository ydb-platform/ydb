UNITTEST_FOR(ydb/services/ydb)

FORK_SUBTESTS()

REQUIREMENTS(cpu:1)
IF (SANITIZER_TYPE)
    SIZE(LARGE)
    INCLUDE(${ARCADIA_ROOT}/ydb/tests/large.inc)
ELSE()
    SIZE(MEDIUM)
ENDIF()

SRCS(
    ydb_discovery_ut.cpp
)

PEERDIR(
    contrib/libs/apache/arrow
    ydb/core/client
    ydb/core/formats/arrow
    ydb/core/protos
    ydb/core/security/certificate_check/test_utils
    ydb/core/testlib
    ydb/core/testlib/default
    ydb/library/formats/arrow/switch
    ydb/public/api/grpc
    ydb/public/lib/base
    ydb/public/sdk/cpp/src/client/params
    ydb/public/sdk/cpp/src/client/types
    ydb/public/sdk/cpp/src/client/value
    yql/essentials/public/issue
)

YQL_LAST_ABI_VERSION()

END()
