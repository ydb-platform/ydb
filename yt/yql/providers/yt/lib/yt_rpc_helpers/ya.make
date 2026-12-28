YQL_LIBRARY()

SRCS(
    dq_writer_options.cpp
    yt_rpc_writer_common.cpp
)

PEERDIR(
    library/cpp/yson/node
    yt/cpp/mapreduce/interface
    yt/cpp/mapreduce/interface/raw_io_interface
    yt/yql/providers/yt/common
)

IF (LINUX)
    SRCS(
        yt_convert_helpers.cpp
        yt_rpc_writer.cpp
    )
    PEERDIR(
        yql/essentials/utils/log
        yt/cpp/mapreduce/common
        yt/yt/client
    )
ELSE()
    SRCS(yt_rpc_writer_stub.cpp)
ENDIF()

END()

IF (LINUX)
    RECURSE_FOR_TESTS(
        ut
    )
ENDIF()
