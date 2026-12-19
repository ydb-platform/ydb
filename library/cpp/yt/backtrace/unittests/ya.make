GTEST()

INCLUDE(${ARCADIA_ROOT}/library/cpp/yt/ya_cpp.make.inc)

PEERDIR(
    library/cpp/testing/gtest
    library/cpp/yt/backtrace
    library/cpp/yt/backtrace/absl_unwinder
    library/cpp/yt/backtrace/cursors/interop
    library/cpp/yt/backtrace/cursors/frame_pointer
    library/cpp/yt/backtrace/cursors/libunwind
    library/cpp/yt/memory
)

IF (BUILD_TYPE == "DEBUG" OR BUILD_TYPE == "PROFILE")
    SRCS(
        absl_unwinder_ut.cpp
        backtrace_ut.cpp
    )

    IF (ARCH_AARCH64 AND OS_LINUX)
        SRCS(
            backtrace_aarch64_ut.cpp
        )
    ENDIF()
ENDIF()

END()
