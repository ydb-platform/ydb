GTEST()

IF (OS_LINUX AND SANITIZER_TYPE != "memory")

REQUIREMENTS(cpu:6)
IF (SANITIZER_TYPE == "address")
    REQUIREMENTS(cpu:1)
ENDIF()

IF (SANITIZER_TYPE == "thread")
    SIZE(LARGE)
    INCLUDE(${ARCADIA_ROOT}/ydb/tests/large.inc)
ELSE()
    SIZE(MEDIUM)
ENDIF()

SRCS(
    port_manager.cpp
    rdma_send_receive_ut.cpp
    rdma_xdc_ut.cpp
    sync_actor_ut.cpp
)

PEERDIR(
    ydb/library/actors/core
    ydb/library/actors/interconnect
    ydb/library/actors/interconnect/ut/protos
    ydb/library/actors/interconnect/ut/lib
    ydb/library/actors/interconnect/rdma/ut/utils
    ydb/library/actors/testlib
)

ENDIF()

END()
