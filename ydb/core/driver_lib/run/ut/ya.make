UNITTEST_FOR(ydb/core/driver_lib/run)

SIZE(SMALL)

PEERDIR(
    ydb/core/cms/console/validators
    ydb/core/driver_lib/columnshard/init
    ydb/core/kqp/arrow_memory_pool
    ydb/core/mind
    ydb/core/testlib/default
    ydb/library/actors/core
)

YQL_LAST_ABI_VERSION()

SRCS(
    auto_config_initializer_ut.cpp
    run_ut.cpp
)

END()
