LIBRARY()

PEERDIR(
    library/cpp/cache
    library/cpp/monlib/dynamic_counters
    ydb/core/scheme
)

END()

RECURSE_FOR_TESTS(
    ut
)
