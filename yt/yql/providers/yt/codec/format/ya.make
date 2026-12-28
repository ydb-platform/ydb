YQL_LIBRARY()

SRCS(
    yt_codec_format.cpp
)

PEERDIR(
    yt/cpp/mapreduce/interface
    yt/yql/providers/yt/codec
    yt/yql/providers/yt/lib/skiff
)

END()
