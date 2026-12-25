UNITTEST_FOR(ydb/core/tx/columnshard/engines)

SIZE(SMALL)

PEERDIR(
    ydb/core/tablet_flat/test/libs/table
    ydb/core/tx/columnshard
    yql/essentials/sql/pg_dummy
)

YQL_LAST_ABI_VERSION()

SRCS(
    cache_address_ut.cpp
    global_dictionary_ut.cpp
)

END()
