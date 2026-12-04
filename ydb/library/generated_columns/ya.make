YQL_LIBRARY()

SRCS(
    sql_program.cpp
)

PEERDIR(
    ydb/core/engine
    ydb/core/engine/minikql
    ydb/core/scheme
    ydb/library/yql/purecalc_compiler
    yql/essentials/minikql/computation
    yql/essentials/parser/pg_catalog
    yql/essentials/parser/pg_wrapper/interface
    yql/essentials/public/issue
)

END()

RECURSE_FOR_TESTS(ut)
