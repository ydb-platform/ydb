UNITTEST_FOR(ydb/core/mon/detailed_metrics)

SRCS(page_ut.cpp)

PEERDIR(
    library/cpp/monlib/consumers
    library/cpp/monlib/encode/spack
)

END()
