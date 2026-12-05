G_BENCHMARK(schemeshard_ut_copy_table_bench)

SIZE(MEDIUM)

TAG(ya:manual)

SRCS(
    b_copy_table.cpp
)

PEERDIR(
    library/cpp/getopt
    library/cpp/regex/pcre
    library/cpp/svnversion
    ydb/core/kqp/ut/common
    ydb/core/testlib/pg
    ydb/core/tx
    ydb/core/tx/schemeshard
    ydb/core/tx/schemeshard/ut_helpers
    ydb/public/api/protos
    yql/essentials/public/udf/service/exception_policy
)

YQL_LAST_ABI_VERSION()

BENCHMARK_OPTS(--benchmark_min_time=1s)

END()
