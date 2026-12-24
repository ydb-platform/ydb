UNITTEST_FOR(ydb/core/driver_lib/http_proxy/init)

SRCS(
    http_proxy_ut.cpp
)

PEERDIR(
    yql/essentials/public/udf/service/exception_policy
    yql/essentials/sql/pg_dummy
)

YQL_LAST_ABI_VERSION()

END()
