UNITTEST()

SRCS(
    columnshard_ut.cpp
)

PEERDIR(
    ydb/core/base
    ydb/core/driver_lib/columnshard/init
    ydb/core/driver_lib/service_initializer
    ydb/core/mind
    ydb/core/protos
    ydb/core/tx/columnshard
    ydb/core/tx/columnshard/column_fetching
    ydb/core/tx/columnshard/data_accessor/cache_policy
    ydb/core/tx/columnshard/flow_control_manager
    ydb/core/tx/columnshard/overload_manager
    ydb/core/tx/conveyor_composite/usage
    ydb/core/tx/general_cache/usage
    ydb/core/tx/limiter/grouped_memory/usage
    ydb/core/tx/priorities/usage
    ydb/library/actors/core
    ydb/library/slide_limiter/usage
    yql/essentials/public/udf/service/exception_policy
    yql/essentials/sql/pg_dummy
)

YQL_LAST_ABI_VERSION()

END()
