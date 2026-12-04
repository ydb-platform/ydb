YQL_LIBRARY()

SRCS(
    udf_support.cpp
)

PEERDIR(
    yql/essentials/minikql/codegen/unwind
    yql/essentials/public/udf
)

PROVIDES(YqlUdfSdkSupport)

END()
