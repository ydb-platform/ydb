LIBRARY()

SRCS(
    idx_test_checker.cpp
    idx_test_common.cpp
    idx_test_data_provider.cpp
    idx_test_stderr_progress_tracker.cpp
    idx_test_loader.cpp
    idx_test_stress.cpp
    idx_test_stress_generator.cpp
    idx_test_upload.cpp
)

PEERDIR(
    library/cpp/string_utils/base64
    ydb/library/sql_identifier
    ydb/public/api/protos
    ydb/public/lib/yson_value
    ydb/public/sdk/cpp/src/client/proto
    ydb/public/sdk/cpp/src/client/query
    ydb/public/sdk/cpp/src/client/table
)

GENERATE_ENUM_SERIALIZATION(idx_test.h)

END()

RECURSE_FOR_TESTS(
    ut
)
