UNITTEST()

YQL_LAST_ABI_VERSION()

SRCS(bit_vector_ut.cpp)

PEERDIR(
    ydb/library/yql/udfs/common/knn
    yql/essentials/minikql
    yql/essentials/minikql/computation
    yql/essentials/public/udf/service/exception_policy
    yql/essentials/sql/pg_dummy
)

END()
