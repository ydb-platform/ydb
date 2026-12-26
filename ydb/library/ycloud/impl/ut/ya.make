UNITTEST_FOR(ydb/library/ycloud/impl)

SIZE(MEDIUM)

IF (SANITIZER_TYPE == "address")
    REQUIREMENTS(cpu:1)
ELSEIF (SANITIZER_TYPE)
    REQUIREMENTS(cpu:2)
ELSE()
    REQUIREMENTS(cpu:1)
ENDIF()

PEERDIR(
    library/cpp/retry
    ydb/core/security/certificate_check/test_utils
    ydb/core/testlib/default
    ydb/library/testlib/service_mocks
)

YQL_LAST_ABI_VERSION()

SRCS(
    access_service_ut.cpp
    folder_service_ut.cpp
    iam_token_service_ut.cpp
    operation_service_ut.cpp
    service_account_service_ut.cpp
    service_control_service_ut.cpp
    user_account_service_ut.cpp
    util_ut.cpp
)

END()
