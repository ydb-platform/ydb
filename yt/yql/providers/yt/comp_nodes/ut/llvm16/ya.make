UNITTEST()

PEERDIR(
    yt/yql/providers/yt/comp_nodes/llvm16
    yql/essentials/minikql/comp_nodes/test_support/llvm16
    yt/yql/providers/yt/comp_nodes/llvm16
)

INCLUDE(../ya.make.inc)

IF (LINUX)
    SRCS(../dq_yt_rpc_helpers_ut.cpp)
    PEERDIR(
        library/cpp/testing/common
        yt/yt/client
        yt/yql/providers/yt/comp_nodes/dq/llvm16
    )
ENDIF()

END()
