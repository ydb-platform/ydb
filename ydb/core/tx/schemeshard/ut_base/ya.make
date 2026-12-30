UNITTEST_FOR(ydb/core/tx/schemeshard)

FORK_SUBTESTS()

SIZE(MEDIUM)

PEERDIR(
    library/cpp/getopt
    library/cpp/regex/pcre
    library/cpp/svnversion
    ydb/core/kqp/ut/common
    ydb/core/testlib/pg
    ydb/core/tx
    ydb/core/tx/schemeshard/ut_helpers
    ydb/public/api/protos
    yql/essentials/public/udf/service/exception_policy
)

YQL_LAST_ABI_VERSION()

SRCS(
    ut_base.cpp
    ut_operation_registry.cpp
    ut_counters.cpp
    ut_merged_createparts_step.cpp
    ut_info_types.cpp
    ut_move_tablet_to_storage_pool.cpp
    ut_table_decimal_types.cpp
    ut_table_info.cpp
    ut_table_pg_types.cpp
    ut_tiering_policy.cpp
    ut_tiering_policy_ranges.cpp
    ut_tiering_channels.cpp
    ut_commit_redo_limit.cpp
    ut_database_schema_version.cpp
    ut_db_ref_map.cpp
    ut_copy_table_proposals.cpp
    ut_split_merge_proposals.cpp
    ut_table_describe_parts.cpp
    ut_table_description.cpp
)

END()
