YQL_LIBRARY()

SRCS(
    yql_codec.cpp
    yql_codec.h
    yql_codec_buf.cpp
    yql_codec_buf.h
    yql_codec_type_flags.cpp
    yql_codec_type_flags.h
    yql_json_codec.cpp
)

PEERDIR(
    yql/essentials/providers/common/codec/type_flags
    yql/essentials/minikql/computation
    yql/essentials/parser/pg_wrapper/interface
    yql/essentials/providers/common/mkql
    yql/essentials/public/result_format
    library/cpp/yson/node
    library/cpp/yson
    library/cpp/json
    library/cpp/enumbitset
)

PEERDIR_FROM_POLICY(
    ALLOW
    quality/user_sessions/createlib/qb3/parser
    transfer_manager/go/cmd/yql/yql_serverd
)

END()

RECURSE(
    arrow
    type_flags
    yt_arrow_converter_interface
)

RECURSE_FOR_TESTS(
    ut
)
