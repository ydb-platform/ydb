UNITTEST_FOR(ydb/library/workload/benchmark_base)
    SRCS(
        data_generator_ut.cpp
        state_ut.cpp
    )
    PEERDIR(ydb/public/lib/ydb_cli/import)
END()