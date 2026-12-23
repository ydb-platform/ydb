GTEST(unittester-client-api)

INCLUDE(${ARCADIA_ROOT}/yt/ya_cpp.make.inc)

SRCS(
    client_cache_ut.cpp
    flow_client_ut.cpp
    formatted_table_reader_ut.cpp
    options_ut.cpp
)

INCLUDE(${ARCADIA_ROOT}/yt/opensource.inc)

PEERDIR(
    library/cpp/testing/common
    yt/yt/client
)

END()
