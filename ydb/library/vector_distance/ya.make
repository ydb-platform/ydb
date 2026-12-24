LIBRARY()

SRCS(
    int4_distance.cpp
    int4_distance_simple.cpp
    int4_distance_sse.cpp
    float8_distance.cpp
    float8_distance_sse.cpp
    half_distance.cpp
    half_distance_sse.cpp
    l2_distance.cpp
)

IF (USE_SSE4 == "yes" AND OS_LINUX == "yes")
    SRC_C_AVX2(int4_distance_avx2.cpp -mno-fma)
    SRC_C_AVX2(float8_distance_avx2.cpp -mf16c -mno-fma)
    SRC_C_AVX2(half_distance_avx2.cpp -mf16c)
ELSE()
    SRC(int4_distance_avx2.cpp)
    SRC(float8_distance_avx2.cpp)
    SRC(half_distance_avx2.cpp)
ENDIF()

PEERDIR(
    library/cpp/dot_product
    library/cpp/l2_distance
    library/cpp/sse
)

END()

RECURSE_FOR_TESTS(
    ut
)
