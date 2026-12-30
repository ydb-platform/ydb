UNITTEST()

PEERDIR(
    yt/yql/providers/yt/comp_nodes/llvm16
    yql/essentials/minikql/comp_nodes/test_support/llvm16
    yt/yql/providers/yt/comp_nodes/llvm16
)

INCLUDE(../ya.make.inc)

IF (LINUX)
    INCLUDE(${ARCADIA_ROOT}/yql/essentials/minikql/computation/header.ya.make.inc)
    COPY(
        WITH_CONTEXT
        AUTO
        FROM ${ORIG_SRC_DIR}
        dq_yt_rpc_helpers_ut.cpp
        OUTPUT_INCLUDES
            ${BINDIR}/yql/essentials/minikql/computation/mkql_computation_node_codegen.h
    )
    PEERDIR(
        library/cpp/testing/common
        yt/yt/client
        yt/yql/providers/yt/comp_nodes/dq/llvm16
    )
ENDIF()

END()
