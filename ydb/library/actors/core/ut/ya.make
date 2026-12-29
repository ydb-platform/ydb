UNITTEST_FOR(ydb/library/actors/core)

FORK_SUBTESTS()
REQUIREMENTS(cpu:2)
IF (SANITIZER_TYPE)
    SIZE(LARGE)
    INCLUDE(${ARCADIA_ROOT}/ydb/tests/large.inc)
    SPLIT_FACTOR(20)
    REQUIREMENTS(ram:32)
ELSE()
    SIZE(MEDIUM)
ENDIF()

PEERDIR(
    ydb/library/actors/async
    ydb/library/actors/interconnect
    ydb/library/actors/struct_log
    ydb/library/actors/testlib
)

SRCS(
    allocation_cache_ut.cpp
    actor_basic_ut.cpp
    actor_coroutine_ut.cpp
    actor_exception_ut.cpp
    actor_shared_threads.cpp
    benchmark_ut.cpp
    actor_ut.cpp
    actorsystem_ut.cpp
    performance_ut.cpp
    process_stats_ut.cpp
    ask_ut.cpp
    event_bundle_ut.cpp
    event_flat_ut.cpp
    event_pb_payload_ut.cpp
    event_pb_ut.cpp
    executor_thread_stats_ut.cpp
    executor_pool_basic_ut.cpp
    executor_pool_semaphore_ut.cpp
    executor_pools_ut.cpp
    inmemory_metrics_ut.cpp
    metric_system_ut.cpp
    log_mon_ut.cpp
    log_contract_ut.cpp
    log_metrics_ut.cpp
    log_ut.cpp
    mon_ut.cpp
    node_location_ut.cpp
    scheduler_actor_ut.cpp
    scheduler_cookie_ut.cpp
    subsystem_ut.cpp
    stats_subsystem_ut.cpp
    mailbox_lockfree_ut.cpp
    servicemap_ut.cpp
    struct_log_ut.cpp
)

END()
