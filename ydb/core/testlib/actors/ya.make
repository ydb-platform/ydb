LIBRARY()

SRCS(
    block_events.cpp
    block_events.h
    test_runtime.cpp
    test_runtime.h
    wait_events.cpp
    wait_events.h
    yellow_stop.cpp
    yellow_stop.h
)

PEERDIR(
    ydb/apps/version
    ydb/library/actors/testlib
    library/cpp/testing/unittest
    ydb/core/base
    ydb/core/mon
    ydb/core/mon_alloc
    ydb/core/persqueue/pqtablet/blob
    ydb/core/scheme
    ydb/core/tablet
    ydb/core/testlib/audit_helpers
)

IF (GCC)
    CFLAGS(
        -fno-devirtualize-speculatively
    )
ENDIF()

END()

RECURSE_FOR_TESTS(
    ut
)
