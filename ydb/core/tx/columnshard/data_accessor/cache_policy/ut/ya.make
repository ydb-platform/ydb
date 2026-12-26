UNITTEST_FOR(ydb/core/tx/columnshard/data_accessor/cache_policy)

SRCS(
    ut_cache_contract.cpp
    ut_dictionary_policy.cpp
)

PEERDIR(
    ydb/library/actors/testlib
    yql/essentials/public/udf/service/exception_policy
    yql/essentials/sql/pg_dummy
)

YQL_LAST_ABI_VERSION()

END()
