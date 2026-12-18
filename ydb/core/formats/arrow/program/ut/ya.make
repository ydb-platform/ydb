UNITTEST_FOR(ydb/core/formats/arrow/program)

SIZE(SMALL)

PEERDIR(
    ydb/core/formats/arrow/accessor/plain
    ydb/core/formats/arrow/accessor/sparsed
    ydb/core/formats/arrow/accessor/sub_columns
    ydb/core/formats/arrow/filter
    ydb/core/formats/arrow/program
    ydb/core/formats/arrow/serializer
    ydb/library/arrow_kernels
    yql/essentials/public/udf/service/stub
    yql/essentials/sql/pg_dummy
)

SRCS(
    ut_collection.cpp
    ut_functions.cpp
<<<<<<< HEAD
=======
    ut_graph_optimization.cpp
    ut_kernel_logic.cpp
    ut_pattern_hints.cpp
>>>>>>> fed2e1fb934 (coalesce optimizator has been fixed (#63620))
)

YQL_LAST_ABI_VERSION()

END()
