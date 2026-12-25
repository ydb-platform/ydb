UNITTEST_FOR(ydb/core/grpc_services/base)

SRCS(
    audit_log_ut.cpp
    local_grpc_ut.cpp
    path_aliasing_ut.cpp
)

PEERDIR(
    ydb/core/grpc_services/local_rpc
    ydb/core/protos
    ydb/core/testlib
    ydb/core/testlib/grpc_request
    yql/essentials/sql/pg_dummy
)

END()
