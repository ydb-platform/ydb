UNITTEST_FOR(ydb/library/generated_columns)

SRCS(row_program_ut.cpp)

PEERDIR(
    yt/yql/providers/yt/codec/codegen/no_llvm
    yql/essentials/minikql/codegen/no_llvm
    yql/essentials/minikql/comp_nodes/no_llvm
    yql/essentials/minikql/computation/no_llvm
    yql/essentials/minikql/invoke_builtins/no_llvm
    yql/essentials/parser/pg_wrapper
    yql/essentials/public/udf/service/exception_policy
    yql/essentials/sql/pg
)

YQL_LAST_ABI_VERSION()

END()
