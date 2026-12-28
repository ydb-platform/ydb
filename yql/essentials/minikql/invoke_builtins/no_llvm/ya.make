YQL_LIBRARY()

CXXFLAGS(-DMKQL_DISABLE_CODEGEN)

ADDINCL(GLOBAL yql/essentials/minikql/codegen/llvm_stub)

INCLUDE(../ya.make.inc)

PEERDIR(yql/essentials/minikql/computation/no_llvm)

PEERDIR_FROM_POLICY(
    ALLOW
    yt/spark/yql-udf-plugin/native$
)

END()
