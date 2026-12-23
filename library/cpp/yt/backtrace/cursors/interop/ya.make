LIBRARY()

INCLUDE(${ARCADIA_ROOT}/library/cpp/yt/ya_cpp.make.inc)

IF (ARCH_X86_64 AND NOT OS_WINDOWS)
    SRCS(
        interop_x86_64.cpp
    )
ELSEIF (ARCH_AARCH64 AND OS_LINUX)
    SRCS(
        interop_aarch64.cpp
    )
ELSE()
    SRCS(
        interop_dummy.cpp
    )
ENDIF()

PEERDIR(
    library/cpp/yt/backtrace/cursors/frame_pointer
    contrib/libs/libunwind
)

END()
