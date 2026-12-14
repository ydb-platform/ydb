LIBRARY()

SRCS(
    node.h
    test_events.h
    test_actors.h
    ic_test_cluster.h
    session_debug.h
)

PEERDIR(
    library/cpp/logger
    ydb/library/actors/interconnect/ut/lib/tls
)

END()
