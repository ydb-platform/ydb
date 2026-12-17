UNITTEST()

ALLOCATOR(J)

SIZE(SMALL)

REQUIREMENTS(ram:1 cpu:1)

PEERDIR(
    library/cpp/malloc/api
    ydb/public/sdk/cpp/src/client/federated_topic/impl
)

SRCS(
    wait_event_memory_ut.cpp
)

END()
