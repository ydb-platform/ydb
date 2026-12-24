UNITTEST()

REQUIREMENTS(cpu:6)

IF (SANITIZER_TYPE == "thread")
    SIZE(LARGE)
    TAG(ya:fat)
ELSE()
    SIZE(MEDIUM)
ENDIF()

SRCS(
    channel_scheduler_ut.cpp
    connection_checker_ut.cpp
    event_holder_pool_ut.cpp
    event_output_channel_ut.cpp
    interconnect_session_pool_mapping_ut.cpp
    interconnect_resolve_ut.cpp
    interconnect_stream_ut.cpp
    interconnect_ut.cpp
    large.cpp
    outgoing_stream_ut.cpp
    poller_actor_ut.cpp
    dynamic_proxy_ut.cpp
    sticking_ut.cpp
    xdc_shuffle_ut.cpp
)

PEERDIR(
    contrib/libs/openssl
    ydb/library/actors/core
    ydb/library/actors/interconnect
    ydb/library/actors/interconnect/ut/lib
    ydb/library/actors/interconnect/ut/lib/port_manager
    ydb/library/actors/interconnect/rdma/ut/utils
    ydb/library/actors/interconnect/ut/protos
    ydb/library/actors/testlib
    library/cpp/digest/md5
    library/cpp/logger
    library/cpp/testing/unittest
)

END()
