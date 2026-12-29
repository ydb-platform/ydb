UNITTEST_FOR(yt/yql/providers/yt/lib/yt_rpc_helpers)

SRCS(
    dq_writer_options_ut.cpp
    yt_rpc_writer_ut.cpp
)

PEERDIR(
    yt/cpp/mapreduce/interface/raw_io_interface
    library/cpp/testing/common
    yt/yt/client
)

END()
