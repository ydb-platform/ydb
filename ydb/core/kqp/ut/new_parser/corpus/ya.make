UNITTEST_FOR(ydb/core/kqp)

FORK_SUBTESTS()
# Each fixture compiles through two independent frontends. Keep cumulative
# workload-fixture time below the medium shard limit.
IF (SANITIZER_TYPE)
    SPLIT_FACTOR(209)
ELSE()
    SPLIT_FACTOR(128)
ENDIF()
SIZE(MEDIUM)
REQUIREMENTS(cpu:2)
IF (SANITIZER_TYPE == "address")
    REQUIREMENTS(cpu:1)
ENDIF()

SRCS(
    kqp_parser_corpus_ut.cpp
    rbo_plan_comparison.cpp
    rbo_plan_comparison_ut.cpp
)

PEERDIR(
    ydb/core/kqp/ut/common
    ydb/core/kqp/opt/rbo/protos
    yql/essentials/parser/pg_wrapper
    yql/essentials/sql/pg
    yql/essentials/udfs/common/digest
    yql/essentials/udfs/common/hyperloglog
    yql/essentials/udfs/common/url_base
)

DATA(
    arcadia/ydb/core/kqp/ut/new_parser/corpus/data
)

YQL_LAST_ABI_VERSION()

END()
