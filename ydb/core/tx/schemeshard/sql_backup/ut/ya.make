UNITTEST()

SRCS(
    sql_backup_ut.cpp
)

PEERDIR(
    ydb/core/protos
    ydb/core/tx/schemeshard/sql_backup/impl
    yql/essentials/public/issue
    yql/essentials/public/udf/service/exception_policy
    yql/essentials/sql/pg_dummy
)

YQL_LAST_ABI_VERSION()

END()
