LIBRARY()

INCLUDE(${ARCADIA_ROOT}/yt/ya_cpp.make.inc)

SRCS(
    io.cpp
    tz_types.cpp
)

PEERDIR(
    library/cpp/type_info/tz
    library/cpp/yt/memory
    library/cpp/yt/error

    contrib/libs/cctz/tzdata
)

END()

RECURSE_FOR_TESTS(
    unittests
)
