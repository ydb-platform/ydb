LIBRARY()

SRCS(
    utils.cpp
)

PEERDIR(
    library/cpp/json/yson
    ydb/public/lib/ydb_cli/common
    ydb/public/sdk/cpp/src/client/query
)

YQL_LAST_ABI_VERSION()

END()

RECURSE_FOR_TESTS(
    ut
)
