YQL_LIBRARY()

SRCS(
    serialization.cpp
    result.cpp
    arrow.cpp
)

PEERDIR(
    yql/essentials/public/udf/arrow
    yql/essentials/public/abi_impl
    yql/essentials/public/purecalc/interface
    yql/essentials/public/purecalc/abi/protos
)

END()
