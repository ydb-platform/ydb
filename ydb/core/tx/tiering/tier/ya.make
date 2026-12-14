LIBRARY()

SRCS(
    object.cpp
    identifier.cpp
)

PEERDIR(
    ydb/core/base
    ydb/core/util/s3_uri
    ydb/core/protos
    ydb/library/conclusion
    ydb/services/metadata/secret/accessor
    contrib/restricted/aws/aws-crt-cpp
)

END()
