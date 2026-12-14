YQL_LIBRARY()

SRCS(
    acl.cpp
    table_creator.cpp
)

PEERDIR(
    ydb/core/base
    ydb/core/protos
    ydb/core/tx/scheme_cache
    ydb/core/tx/schemeshard
    ydb/core/tx/tx_proxy
    ydb/library/aclib
    ydb/library/actors/core
)

END()

RECURSE_FOR_TESTS(
    ut
)
