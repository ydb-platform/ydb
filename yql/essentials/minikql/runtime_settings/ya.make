YQL_LIBRARY()

SRCS(
    runtime_settings_configuration.cpp
    runtime_settings_hash.cpp
    runtime_settings_serialization.cpp
    runtime_settings.cpp
    runtime_settings_reflection.cpp
)

PEERDIR(
    yql/essentials/utils/meta
    yql/essentials/minikql/runtime_settings/proto
    yql/essentials/providers/common/config
    yql/essentials/providers/common/activation
    contrib/libs/openssl
    library/cpp/hyperloglog
)

PEERDIR_FROM_POLICY(
    ALLOW
    yt/spark/yql-udf-plugin/native$
)

END()

RECURSE_FOR_TESTS(
    benchmark
    ut
)
