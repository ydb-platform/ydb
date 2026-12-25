UNITTEST_FOR(ydb/library/actors/util)

IF (SANITIZER_TYPE == "address")
    REQUIREMENTS(cpu:1)
    SIZE(MEDIUM)
ELSEIF (SANITIZER_TYPE)
    REQUIREMENTS(cpu:2)
    SIZE(MEDIUM)
ENDIF()

SRCS(
    cpu_load_log_ut.cpp
    cpu_topology_ut.cpp
    intrusive_funnel_queue_ut.cpp
    memory_tracker_ut.cpp
    thread_load_log_ut.cpp
    rope_ut.cpp
    rc_buf_ut.cpp
    shared_data_ut.cpp
    shared_data_rope_backend_ut.cpp
    shared_data_native_rope_backend_ut.cpp
    spinparkpad_ut.cpp
    unordered_cache_ut.cpp
)

DATA(
    arcadia/ydb/library/actors/util/testdata/cpu_topology
)

END()
