PROGRAM()

YQL_CURRENT_ABI_VERSION()

SRCS(
    benchmark.cpp
)

PEERDIR(
    library/cpp/testing/common
    library/cpp/testing/gbenchmark
    library/cpp/yt/misc
    yql/essentials/tools/purebench/gbenchmark
)

END()
