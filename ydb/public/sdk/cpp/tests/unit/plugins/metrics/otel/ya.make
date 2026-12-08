GTEST()

IF (SANITIZER_TYPE == "thread")
    SIZE(LARGE)
    INCLUDE(${ARCADIA_ROOT}/ydb/tests/large.inc)
ELSE()
    SIZE(MEDIUM)
ENDIF()

SRCS(
    otel_registry_ut.cpp
)

PEERDIR(
    library/cpp/testing/gtest
    ydb/public/sdk/cpp/plugins/metrics/otel
    ydb/public/sdk/cpp/src/client/impl/observability
    ydb/public/sdk/cpp/src/client/metrics
    ydb/public/sdk/cpp/src/client/resources
    ydb/public/sdk/cpp/src/client/topic/impl
    contrib/libs/opentelemetry-cpp
    contrib/libs/opentelemetry-cpp/api
)

END()
