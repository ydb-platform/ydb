# lfalloc crashes on Windows.
NO_BUILD_IF(OS_WINDOWS)

G_BENCHMARK()

ALLOCATOR(B)

TIMEOUT(1800)

SIZE(LARGE)

TAG(ya:fat)

PEERDIR(
    yql/essentials/minikql
    library/cpp/packedtypes
)

SRCS(
    pack.cpp
    pack_num_bench.cpp
)

INCLUDE(${ARCADIA_ROOT}/yql/essentials/benchmark_common.inc)

END()
