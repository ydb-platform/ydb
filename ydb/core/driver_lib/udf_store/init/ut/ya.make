UNITTEST()

SRCS(
    udf_store_ut.cpp
)

PEERDIR(
    ydb/core/base
    ydb/core/driver_lib/service_initializer
    ydb/core/driver_lib/udf_store/init
    ydb/core/kqp/common/dynamic_function_registry
    ydb/core/mind
    ydb/core/protos
    ydb/library/actors/core
    ydb/services/udf_store
    yql/essentials/minikql/invoke_builtins/llvm16
    yql/essentials/public/udf/service/exception_policy
    yql/essentials/sql/pg_dummy
)

YQL_LAST_ABI_VERSION()

END()
