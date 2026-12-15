LIBRARY(commands)

SRCS(
    generate.cpp
    udf_package.cpp
    ydb_root.cpp
    ydb_service_experimental.cpp
    ydb_service_udf.cpp
    ydb_sql.cpp
    ydb_topic_deferred_publish.cpp
)

PEERDIR(
    contrib/libs/apache/arrow
    contrib/libs/protobuf
    contrib/libs/yaml-cpp
    library/cpp/digest/old_crc
    library/cpp/json
    library/cpp/threading/future
    ydb/apps/ydb/commands
    ydb/library/workload/imdb
    ydb/public/api/protos
    ydb/public/lib/json_value
    ydb/public/lib/operation_id
    ydb/public/lib/ydb_cli/commands
    ydb/public/lib/ydb_cli/common
    ydb/public/lib/udf/manifest
    ydb/public/lib/ydb_cli/dump
    ydb/public/lib/ydb_cli/import
    ydb/public/lib/ydb_cli/topic
    ydb/public/lib/yson_value
    ydb/public/sdk/cpp/src/client/draft
    ydb/public/sdk/cpp/src/client/driver
    ydb/public/sdk/cpp/src/client/operation
    ydb/public/sdk/cpp/src/client/proto
    ydb/public/sdk/cpp/src/client/query
    ydb/public/sdk/cpp/src/client/scheme
    ydb/public/sdk/cpp/src/client/table
    ydb/public/sdk/cpp/src/client/topic
    yql/essentials/public/issue
)

END()

RECURSE_FOR_TESTS(
    ut
)
