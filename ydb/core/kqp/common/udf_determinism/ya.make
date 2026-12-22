YQL_LIBRARY()

SRCS(
    udf_determinism.cpp
)

PEERDIR(
    yql/essentials/ast
    yql/essentials/core
    yql/essentials/core/langver
    yql/essentials/minikql
)

END()
