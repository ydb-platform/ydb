LIBRARY()

SRCS(
    consumers.cpp
    dictionary.cpp
    policy.cpp
)

PEERDIR(
    ydb/core/protos
    ydb/core/tx/columnshard/blobs_action/counters
    ydb/core/tx/columnshard/data_accessor/abstract
    ydb/core/tx/columnshard/data_accessor/cache_policy/interning
    ydb/core/tx/general_cache/usage
)

END()

RECURSE_FOR_TESTS(ut)
