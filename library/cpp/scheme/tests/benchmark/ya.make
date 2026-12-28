G_BENCHMARK(scheme-protobuf-benchmark)

SRCS(
    from_proto.cpp
    from_proto.proto
)

PEERDIR(
    library/cpp/protobuf/runtime
    library/cpp/scheme
)

BENCHMARK_OPTS(
    --benchmark_min_time=0.05s
)

END()
