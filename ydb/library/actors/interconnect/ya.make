LIBRARY()

NO_WSHADOW()

IF (PROFILE_MEMORY_ALLOCATIONS)
    CFLAGS(-DPROFILE_MEMORY_ALLOCATIONS)
ENDIF()

IF (MUSL)
    # musl code for CMSG_NXTHDR is broken by this check
    CFLAGS(-Wno-sign-compare)
ENDIF()

SRCS(
    channel_scheduler.h
    event_destructor.h
    event_filter.h
    event_holder_pool.h
    events_local.h
    interconnect_channel.cpp
    interconnect_channel.h
    interconnect_common.cpp
    interconnect_common.h
    interconnect_counters.cpp
    interconnect.h
    interconnect_direct_session.h
    interconnect_handshake.cpp
    interconnect_handshake.h
    interconnect_metrics_aggregator.cpp
    interconnect_metrics_aggregator.h
    interconnect_impl.h
    interconnect_mon.cpp
    interconnect_mon.h
    interconnect_nameserver_dynamic.cpp
    interconnect_nameserver_table.cpp
    interconnect_proxy_wrapper.cpp
    interconnect_proxy_wrapper.h
    interconnect_resolve.cpp
    interconnect_session_iface.h
    interconnect_session_pool_mapping.cpp
    interconnect_session_pool_mapping.h
    interconnect_stream.cpp
    interconnect_stream.h
    interconnect_tcp_input_session.cpp
    interconnect_tcp_proxy.cpp
    interconnect_tcp_proxy.h
    interconnect_tcp_server.cpp
    interconnect_tcp_server.h
    interconnect_tcp_session.cpp
    interconnect_tcp_session.h
    interconnect_tcp_session_v2.cpp
    interconnect_tcp_session_v2.h
    interconnect_uring_engine.h
    interconnect_uring_engine_client.cpp
    interconnect_uring_engine_client.h
    interconnect_zc_processor.cpp
    interconnect_zc_processor.h
    load.cpp
    load.h
    packet.cpp
    packet.h
    profiler.h
    rdma_handshake.h
    rdma_sync_actor.cpp
    slowpoke_actor.h
    subscriber_liveness_checker.cpp
    subscriber_liveness_checker.h
    subscription_manager.cpp
    subscription_manager.h
    types.cpp
    types.h
    v2_probes.cpp
    v2_compression.cpp
    v2_compression.h
    v2_event_serializer.cpp
    v2_event_serializer.h
    xdc_limits.h
    v2_io_buffers.h
    v2_serialize_window.h
    watchdog_timer.h
)

PEERDIR(
    ydb/library/uring
)

IF (OS_LINUX)
    SRCS(
        uring_context.cpp
        uring_context.h
        interconnect_uring_engine.cpp
    )
ELSE()
    SRCS(
        interconnect_uring_engine_stub.cpp
    )
ENDIF()

PEERDIR(
    contrib/libs/libc_compat
    contrib/libs/openssl
    contrib/libs/xxhash
    contrib/libs/zstd
    ydb/library/actors/core
    ydb/library/actors/dnsresolver
    ydb/library/actors/helpers
    ydb/library/actors/interconnect/address
    ydb/library/actors/interconnect/poller
    ydb/library/actors/interconnect/retro_tracing
    ydb/library/actors/interconnect/rdma
    ydb/library/actors/interconnect/rdma/cq_actor
    ydb/library/actors/prof
    ydb/library/actors/protos
    ydb/library/actors/util
    ydb/library/actors/wilson
    library/cpp/digest/crc32c
    library/cpp/html/pcdata
    library/cpp/json
    library/cpp/lwtrace
    library/cpp/monlib/dynamic_counters
    library/cpp/monlib/metrics
    library/cpp/monlib/service/pages/resources
    library/cpp/monlib/service/pages/tablesorter
    library/cpp/openssl/init
)

END()

IF (OS_LINUX)
    RECURSE(
        rdma
    )

    RECURSE_FOR_TESTS(
        ut_rdma
    )
ENDIF()

RECURSE(
    bench
)

RECURSE_FOR_TESTS(
    address
    benchmark
    ut
    ut_fat
    ut_huge_cluster
    ut_kernel_liveness
)
