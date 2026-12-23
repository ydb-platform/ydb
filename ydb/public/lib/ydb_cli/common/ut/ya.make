UNITTEST_FOR(ydb/public/lib/ydb_cli/common)

PEERDIR(
    contrib/libs/jwt-cpp
    library/cpp/testing/mock_server
    ydb/public/sdk/cpp/tests/unit/client/oauth2_token_exchange/helpers
    ydb/public/lib/ydb_cli/dump/util
)

SRCS(
    build_info_ut.cpp
    cert_format_converter_ut.cpp
    describe_ut.cpp
    config_ut.cpp
    csv_parser_ut.cpp
    download_manager_ut.cpp
    duration_ut.cpp
    format_ut.cpp
    markdown_ut.cpp
    normalize_path_ut.cpp
    oidc_ut.cpp
    oidc_config_ut.cpp
    oidc_options_ut.cpp
    oidc_token_cache_ut.cpp
    pg_dump_parser_ut.cpp
    print_utils_ut.cpp
    query_plan_ut.cpp
    recursive_remove_ut.cpp
    scheme_query_utils_ut.cpp
    sys_ut.cpp
    tabbed_table_ut.cpp
    tx_mode_utils_ut.cpp
    utf8_utils_ut.cpp
    yt_ut.cpp
)

END()
