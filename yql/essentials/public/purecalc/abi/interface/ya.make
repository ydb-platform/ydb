YQL_LIBRARY()

SRCS(
    exception.cpp
    purecalc.cpp
    worker.cpp
)

PEERDIR(
    yql/essentials/public/mkql_alloc
    yql/essentials/public/udf
    yql/essentials/public/udf/service/dispatch
)

END()
