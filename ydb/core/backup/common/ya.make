LIBRARY()

SRCS(
    checksum.cpp
    encryption.cpp
    export_layout.cpp
    feature_flags.cpp
    fields_wrappers.cpp
    index_metadata.cpp
    metadata.cpp
    omit_backup.cpp
    secrets.cpp
)

PEERDIR(
    contrib/libs/openssl
    library/cpp/json
    ydb/core/backup/common/proto
    ydb/core/base
    ydb/core/util
    ydb/library/yverify_stream
    ydb/public/api/protos
)

GENERATE_ENUM_SERIALIZATION(metadata.h)

END()
