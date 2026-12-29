G_BENCHMARK()

CXXFLAGS(-DMKQL_DISABLE_CODEGEN)

ADDINCL(
    GLOBAL yql/essentials/minikql/codegen/llvm_stub
)

INCLUDE(../ya.make.inc)

PEERDIR(
    yql/essentials/minikql/codegen/no_llvm
    yql/essentials/minikql/computation/test_support/no_llvm
    yql/essentials/minikql/invoke_builtins/no_llvm
)

END()
