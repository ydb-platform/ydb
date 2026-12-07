UNITTEST()

SIZE(SMALL)

SRCS(
    external_data_source_escaping_ut.cpp
    replication_utils_ut.cpp
)

PEERDIR(
    library/cpp/testing/unittest
    ydb/public/api/protos
    ydb/public/lib/ydb_cli/dump/util
    ydb/public/sdk/cpp/src/client/draft
    yql/essentials/ast
    yql/essentials/public/issue
    yql/essentials/public/udf
)

END()
