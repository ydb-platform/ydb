G_BENCHMARK()

SET(MKQL_BENCHMARK_USE_LLVM yes)

INCLUDE(../ya.make.inc)

PEERDIR(
    yql/essentials/minikql/codegen/llvm16
    yql/essentials/minikql/computation/test_support/llvm16
    yql/essentials/minikql/invoke_builtins/llvm16
)

END()
