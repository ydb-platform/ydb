UNITTEST_FOR(ydb/core/grpc_services/alter_expression_validation)

SRCS(schema_ut.cpp)

PEERDIR(
    ydb/core/kqp/common/compilation
    ydb/core/scheme/protos
    yql/essentials/parser/pg_wrapper
    yql/essentials/public/udf/service/exception_policy
)

END()
