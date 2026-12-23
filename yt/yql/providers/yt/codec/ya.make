YQL_LIBRARY()

SRCS(
    yt_arrow_converter.cpp
    yt_arrow_output_converter.cpp
    yt_codec_io.cpp
    yt_codec_io.h
    yt_codec_tz.h
    yt_codec.cpp
    yt_codec.h
)

PEERDIR(
    library/cpp/streams/brotli
    library/cpp/yson
    library/cpp/yson/node
    yt/cpp/mapreduce/interface/raw_io_interface
    contrib/libs/apache/arrow
    yql/essentials/core
    yql/essentials/minikql
    yql/essentials/minikql/computation
    yql/essentials/public/udf
    yql/essentials/utils
    yql/essentials/parser/pg_wrapper/interface
    yql/essentials/public/result_format
    yql/essentials/public/udf/arrow
    yql/essentials/providers/common/codec
    yql/essentials/providers/common/codec/arrow
    yql/essentials/providers/common/schema/mkql
    yql/essentials/providers/common/schema/parser
    yt/yql/providers/yt/common/names
    yt/yql/providers/yt/lib/mkql_helpers
    yt/yt/library/decimal
    yql/essentials/providers/common/codec/yt_arrow_converter_interface
)

IF (MKQL_DISABLE_CODEGEN)
    CFLAGS(
        -DMKQL_DISABLE_CODEGEN
    )
ENDIF()

END()

RECURSE(
    codegen
    format
)

RECURSE_FOR_TESTS(
    ut
    ut/no_llvm
)
