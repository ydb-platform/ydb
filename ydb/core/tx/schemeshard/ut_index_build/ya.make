UNITTEST_FOR(ydb/core/tx/schemeshard)

FORK_SUBTESTS()

SIZE(MEDIUM)

PEERDIR(
    library/cpp/getopt
    library/cpp/regex/pcre
    library/cpp/svnversion
    ydb/core/kqp/ut/common
    ydb/core/metering
    ydb/core/testlib/audit_helpers
    ydb/core/testlib/default
    ydb/core/tx
    ydb/core/tx/schemeshard/ut_helpers
    ydb/core/wrappers/ut_helpers
    ydb/library/aws_init
    ydb/public/sdk/cpp/src/client/table
)

YQL_LAST_ABI_VERSION()

SRCS(
    ut_calc_progress_percent.cpp
    ut_schemeshard_build_index_helpers.cpp
    ut_fulltext_build.cpp
    ut_index_build.cpp
    ut_index_build_info.cpp
    ut_index_shadow_data_repair.cpp
    ut_json_index_build.cpp
    ut_rebuild_index.cpp
    ut_tiering_index.cpp
    ut_vector_index_build.cpp
)

END()
