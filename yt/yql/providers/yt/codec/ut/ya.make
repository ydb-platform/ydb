UNITTEST_FOR(yt/yql/providers/yt/codec)

SRCS(
    yt_codec_io_ut.cpp
)

PEERDIR(
    library/cpp/streams/brotli
    library/cpp/yson/node
    yql/essentials/minikql/computation/llvm16
    yql/essentials/public/udf/service/exception_policy
    yql/essentials/sql
    yql/essentials/sql/pg_dummy
    yql/essentials/providers/common/codec
    yql/essentials/providers/common/mkql
    yt/cpp/mapreduce/interface/raw_io_interface
    yt/yql/providers/yt/lib/yson_helpers
    yt/yql/providers/yt/codec/codegen/llvm16
)

YQL_LAST_ABI_VERSION()

IF (LINUX)
    SRCS(
        yt_codec_io_rpc_ut.cpp
    )

    PEERDIR(
        yt/yql/providers/yt/lib/yt_rpc_helpers
        yt/yt/client
    )
ENDIF()

END()
