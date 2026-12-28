UNITTEST_FOR(ydb/library/actors/testlib)

FORK_SUBTESTS()
SIZE(SMALL)


PEERDIR(
    ydb/library/actors/core
)

SRCS(
    decorator_ut.cpp
<<<<<<< HEAD
=======
    event_collision_ut.cpp
    fast_time_ut.cpp
    shutdown_ut.cpp
    subsystem_ut.cpp
>>>>>>> 7dc224eea8e ([Actors] Drop late sends before simulated test runtime mailbox cleanup (#65184))
)

END()
