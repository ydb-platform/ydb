UNITTEST_FOR(ydb/library/workload/tpch)

SIZE(SMALL)

SRCS(
    float_mode_ut.cpp
    queries_ut.cpp
)

PEERDIR(
    library/cpp/regex/pcre
    library/cpp/testing/common
    ydb/public/api/grpc
    ydb/public/api/protos
)

END()
