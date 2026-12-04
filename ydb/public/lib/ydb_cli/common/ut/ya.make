UNITTEST_FOR(ydb/public/lib/ydb_cli/common)

<<<<<<< HEAD
=======
PEERDIR(
    contrib/libs/jwt-cpp
    ydb/public/sdk/cpp/tests/unit/client/oauth2_token_exchange/helpers
    ydb/public/lib/ydb_cli/dump/util
)

>>>>>>> 8345aa284fc (feat: show schema sync state in replication describe and CLI (#61692))
SRCS(
    build_info_ut.cpp
    cert_format_converter_ut.cpp
    describe_ut.cpp
    config_ut.cpp
    csv_parser_ut.cpp
    duration_ut.cpp
    markdown_ut.cpp
    normalize_path_ut.cpp
    pg_dump_parser_ut.cpp
    print_utils_ut.cpp
    query_plan_ut.cpp
    recursive_remove_ut.cpp
    scheme_query_utils_ut.cpp
    tabbed_table_ut.cpp
    tx_mode_utils_ut.cpp
    utf8_utils_ut.cpp
)

END()
