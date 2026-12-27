UNITTEST()

YQL_ABI_VERSION(
    2
    35
    0
)

SRCS(
    bit_vector_ut.cpp
    mmr_ut.cpp
    remote_embedder_ut.cpp
)

PEERDIR(
    library/cpp/json
    library/cpp/testing/mock_server
    library/cpp/time_provider
    ydb/library/yql/udfs/common/knn
    ydb/public/sdk/cpp/tests/unit/client/oidc/helpers
    yql/essentials/minikql
    yql/essentials/minikql/computation
    yql/essentials/public/udf/service/exception_policy
    yql/essentials/sql/pg_dummy
)

END()
