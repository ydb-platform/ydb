UNITTEST_FOR(ydb/core/tx/schemeshard)

SIZE(MEDIUM)

PEERDIR(
    library/cpp/getopt
    library/cpp/regex/pcre
    library/cpp/svnversion
    ydb/core/grpc_services
    ydb/core/grpc_services/local_rpc
    ydb/core/testlib/pg
    ydb/core/tx
    ydb/core/tx/schemeshard/ut_helpers
    ydb/library/generated_columns
    ydb/public/api/protos
    yql/essentials/minikql
)

YQL_LAST_ABI_VERSION()

SRCS(
    ut_generated_columns.cpp
)

END()
