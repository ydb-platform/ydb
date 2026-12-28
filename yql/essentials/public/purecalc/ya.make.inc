SRCS(
    yql/essentials/public/purecalc/purecalc.cpp
    yql/essentials/public/purecalc/arrow.cpp
)

PEERDIR(
    library/cpp/resource
    yql/essentials/public/udf/service/exception_policy
    yql/essentials/public/purecalc/interface
    yql/essentials/public/purecalc/abi/serialization
)

PROVIDES(YQL_PURECALC)
