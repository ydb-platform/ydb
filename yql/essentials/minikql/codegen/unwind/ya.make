LIBRARY()

SRCS(
    unwind.cpp
)

IF (OS_LINUX AND ARCH_X86_64)
    PEERDIR(
        contrib/libs/libunwind
    )
ENDIF()

END()
