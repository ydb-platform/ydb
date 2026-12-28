LIBRARY()

SRCS(
    sql_backup.cpp
)

PEERDIR(
    ydb/core/base
    ydb/core/protos
    ydb/core/tx/schemeshard/sql_backup
    ydb/core/ydb_convert
    ydb/public/api/protos
    ydb/public/lib/ydb_cli/dump/util
    ydb/public/sdk/cpp/src/client/draft
    yql/essentials/public/issue
)

END()
