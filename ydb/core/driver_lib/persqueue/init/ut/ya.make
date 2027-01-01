UNITTEST()

SRCS(
    persqueue_ut.cpp
)

PEERDIR(
    ydb/core/base
    ydb/core/driver_lib/persqueue/init
    ydb/core/driver_lib/service_initializer
    ydb/core/mind
    ydb/core/persqueue
    ydb/core/persqueue/common/proxy
    ydb/core/persqueue/deferred_publish
    ydb/core/persqueue/public/write_sessions_quoter
    ydb/core/protos
    ydb/library/actors/core
    yql/essentials/public/udf/service/exception_policy
    yql/essentials/sql/pg_dummy
)

YQL_LAST_ABI_VERSION()

END()
