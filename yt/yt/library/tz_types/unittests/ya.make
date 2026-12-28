GTEST(unittester-library-tz-types)

INCLUDE(${ARCADIA_ROOT}/yt/ya_cpp.make.inc)

SRCS(
    io_ut.cpp
    tz_ut.cpp
)

INCLUDE(${ARCADIA_ROOT}/yt/opensource.inc)

PEERDIR(
    yt/yt/core/test_framework
    yt/yt/library/tz_types

    library/cpp/type_info/tz
    library/cpp/yt/string
)

END()
