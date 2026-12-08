PROGRAM(erasure-bench)

SRCS(
    erasure_bench.cpp
)

PEERDIR(
    library/cpp/testing/gbenchmark
    ydb/core/erasure
)

END()

RECURSE_FOR_TESTS(
    generic
    scalar
    scalar_kernel
    avx2
    avx512
)
