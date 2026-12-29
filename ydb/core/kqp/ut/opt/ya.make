UNITTEST_FOR(ydb/core/kqp)

FORK_SUBTESTS()
IF (SANITIZER_TYPE)
    SPLIT_FACTOR(104)
ELSE()
    SPLIT_FACTOR(50)
ENDIF()

REQUIREMENTS(cpu:1)
IF (SANITIZER_TYPE == "address")
    REQUIREMENTS(cpu:2)
ENDIF()
SIZE(MEDIUM)

SRCS(
    kqp_agg_ut.cpp
    kqp_concurrent_results_ut.cpp
    kqp_extract_predicate_unpack_ut.cpp
    kqp_hash_combine_ut.cpp
    kqp_kv_ut.cpp
    kqp_merge_ut.cpp
    kqp_named_expressions_ut.cpp
    kqp_ne_ut.cpp
    kqp_not_null_ut.cpp
    kqp_ranges_ut.cpp
    kqp_returning_ut.cpp
    kqp_sort_ut.cpp
    kqp_sqlin_ut.cpp
    kqp_union_ut.cpp
    kqp_peephole_ut.cpp
    kqp_partitions_by_keys_sort_ut.cpp
    kqp_constant_folding_ut.cpp
    kqp_pg_map_join_ut.cpp
)

PEERDIR(
    ydb/core/kqp
    ydb/core/kqp/ut/common
    yql/essentials/sql/pg
    yql/essentials/parser/pg_wrapper
    yql/essentials/udfs/common/re2
)

ADDINCL(
    yql/essentials/parser/pg_wrapper/postgresql/src/include
)

NO_COMPILER_WARNINGS()

YQL_LAST_ABI_VERSION()

END()
