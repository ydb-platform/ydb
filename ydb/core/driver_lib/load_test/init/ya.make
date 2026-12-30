LIBRARY()

SRCS(
    initializers.h
    load_test.cpp
)

PEERDIR(
    ydb/core/base
    ydb/core/base/services
    ydb/core/driver_lib/service_initializer
    ydb/core/load_test
    ydb/core/load_test/nbs
    ydb/core/mind
    ydb/core/tablet
    ydb/library/actors/core
)

YQL_LAST_ABI_VERSION()

END()

RECURSE_FOR_TESTS(
    ut
)
