LIBRARY()

SRCS(
    replay.cpp
)

PEERDIR(
    library/cpp/json
    library/cpp/protobuf/json
    library/cpp/string_utils/base64
    library/cpp/yson/node
    ydb/core/protos
    ydb/public/api/protos
)

END()

RECURSE_FOR_TESTS(
    ut
)
