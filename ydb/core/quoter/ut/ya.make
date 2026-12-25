# Disable test on windows until DEVTOOLS-5591 and DEVTOOLS-5388 will be fixed.
IF (NOT OS_WINDOWS)
    UNITTEST_FOR(ydb/core/quoter)

    PEERDIR(
        library/cpp/testing/gmock_in_unittest
        ydb/core/testlib/default
    )

    YQL_LAST_ABI_VERSION()

    SRCS(
        kesus_quoter_ut.cpp
        quoter_service_ut.cpp
        ut_helpers.cpp
    )

    SIZE(MEDIUM)
    IF (SANITIZER_TYPE == "address")
        REQUIREMENTS(cpu:2)
    ENDIF()

    END()
ENDIF()
