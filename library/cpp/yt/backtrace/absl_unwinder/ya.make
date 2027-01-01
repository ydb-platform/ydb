LIBRARY()

INCLUDE(${ARCADIA_ROOT}/library/cpp/yt/ya_cpp.make.inc)

SRCS(
    absl_unwinder.cpp
)

IF (BUILD_TYPE == "DEBUG" OR BUILD_TYPE == "PROFILE")
    CXXFLAGS(-DYT_HAS_FRAME_POINTERS)
ENDIF()

PEERDIR(
    library/cpp/yt/backtrace/cursors/libunwind
    contrib/libs/tcmalloc/malloc_extension
)

END()
