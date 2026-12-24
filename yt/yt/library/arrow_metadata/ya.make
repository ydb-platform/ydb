LIBRARY()

INCLUDE(${ARCADIA_ROOT}/yt/ya_cpp.make.inc)

SRCS(
    find_yt_type.cpp
)

PEERDIR(
    contrib/libs/apache/arrow_next
)

END()
