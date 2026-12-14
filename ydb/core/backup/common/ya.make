LIBRARY()

SRCS(
    checksum.cpp
    encryption.cpp
    feature_flags.cpp
    fields_wrappers.cpp
    metadata.cpp
    omit_backup.cpp
    workload_manager.cpp
)

PEERDIR(
    contrib/libs/openssl
    library/cpp/json
    ydb/core/backup/common/proto
    ydb/core/base
    ydb/core/protos
    ydb/core/util
    ydb/library/sql_identifier
    ydb/library/yverify_stream
    ydb/public/api/protos
    yql/essentials/ast
)

GENERATE_ENUM_SERIALIZATION(metadata.h)

END()
