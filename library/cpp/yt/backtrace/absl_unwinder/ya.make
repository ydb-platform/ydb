LIBRARY()

INCLUDE(${ARCADIA_ROOT}/library/cpp/yt/ya_cpp.make.inc)

IF (BUILD_TYPE == "DEBUG" OR BUILD_TYPE == "PROFILE")
    SRCS(
        absl_unwinder_default.cpp
    )
ELSE()
    SRCS(
        absl_unwinder.cpp
    )

    PEERDIR(
        library/cpp/yt/backtrace/cursors/libunwind
    )
ENDIF()

PEERDIR(
    contrib/libs/tcmalloc/malloc_extension
)

END()
