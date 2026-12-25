UNITTEST_FOR(ydb/core/tx/tx_proxy)

FORK_SUBTESTS()
SPLIT_FACTOR(5)

IF (SANITIZER_TYPE == "address")
    SIZE(MEDIUM)
    REQUIREMENTS(cpu:2)
ELSEIF (SANITIZER_TYPE)
    SIZE(MEDIUM)
    REQUIREMENTS(cpu:4)
ELSE()
    SIZE(MEDIUM)
    REQUIREMENTS(cpu:2)
ENDIF()

PEERDIR(
    library/cpp/getopt
    library/cpp/svnversion
    library/cpp/testing/unittest
    ydb/core/blobstorage
    ydb/core/testlib/default
    ydb/core/tx
    yql/essentials/public/udf/service/exception_policy
)

YQL_LAST_ABI_VERSION()

SRCS(
    storage_tenant_ut.cpp
    proxy_ut_helpers.h
    proxy_ut_helpers.cpp
)

END()
