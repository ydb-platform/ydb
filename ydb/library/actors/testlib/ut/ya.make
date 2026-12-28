UNITTEST_FOR(ydb/library/actors/testlib)

SIZE(SMALL)

PEERDIR(
    ydb/library/actors/core
)

SRCS(
    decorator_ut.cpp
    event_collision_ut.cpp
    fast_time_ut.cpp
    shutdown_ut.cpp
    subsystem_ut.cpp
)

END()
