UNITTEST_FOR(yql/essentials/utils)

SRCS(
    checkpoint_map_ut.cpp
    fp_bits_ut.cpp
    md5_stream_ut.cpp
    parse_double_ut.cpp
    range_walker_ut.cpp
    retry_ut.cpp
    checked_deref_ptr_ut.cpp
    url_builder_ut.cpp
)

IF (OS_DARWIN OR OS_LINUX OR OS_ANDROID)
    SRCS(debug_info_ut.cpp)
ENDIF()

END()
