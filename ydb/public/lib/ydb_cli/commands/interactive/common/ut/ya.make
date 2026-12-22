UNITTEST_FOR(ydb/public/lib/ydb_cli/commands/interactive/common)

PEERDIR(
    library/cpp/testing/mock_server
)

SRCS(
    api_utils_ut.cpp
    interactive_config_ut.cpp
    json_utils_ut.cpp
)

END()
