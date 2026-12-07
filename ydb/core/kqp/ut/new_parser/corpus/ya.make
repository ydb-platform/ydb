UNITTEST_FOR(ydb/core/kqp)

FORK_SUBTESTS()
SPLIT_FACTOR(32)
SIZE(MEDIUM)
REQUIREMENTS(cpu:2)

SRCS(
    kqp_parser_corpus_ut.cpp
    rbo_plan_comparison.cpp
    rbo_plan_comparison_ut.cpp
)

PEERDIR(
    ydb/core/kqp/ut/common
    ydb/core/kqp/opt/rbo/verification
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
