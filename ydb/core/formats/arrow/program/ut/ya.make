UNITTEST_FOR(ydb/core/formats/arrow/program)

SIZE(SMALL)

PEERDIR(
    contrib/libs/apache/arrow
    ydb/core/formats/arrow/accessor/composite
    ydb/core/formats/arrow/accessor/dictionary
    ydb/core/formats/arrow/accessor/plain
    ydb/core/formats/arrow/accessor/sparsed
    ydb/core/formats/arrow/filter
    ydb/core/formats/arrow/program
    yql/essentials/public/udf/service/stub
    yql/essentials/sql/pg_dummy
)

SRCS(
<<<<<<< HEAD
    ut_kernel_logic.cpp
=======
    ut_collection.cpp
    ut_functions.cpp
    ut_graph_optimization.cpp
    ut_kernel_logic.cpp
    ut_pattern_hints.cpp
>>>>>>> fed2e1fb934 (coalesce optimizator has been fixed (#63620))
)

YQL_LAST_ABI_VERSION()

END()
