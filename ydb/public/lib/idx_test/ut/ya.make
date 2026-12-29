UNITTEST_FOR(ydb/public/lib/idx_test)

SIZE(MEDIUM)

PEERDIR(
    ydb/public/api/protos
    ydb/public/lib/idx_test
)

SRCS(
    idx_test_checker_ut.cpp
    idx_test_data_provider_ut.cpp
    idx_test_stress_ut.cpp
)

END()
