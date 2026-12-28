UNITTEST()

PEERDIR(
    library/cpp/testing/common
    ydb/public/api/grpc
    ydb/public/api/protos
    ydb/public/sdk/cpp/src/client/cms
    ydb/public/sdk/cpp/tests/unit/client/draft/helpers
)

SRCS(
    cms_ut.cpp
)

END()
