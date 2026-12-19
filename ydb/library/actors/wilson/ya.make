LIBRARY()

SRCS(
    wilson_actor_tracing.cpp
    wilson_event.cpp
    wilson_span.cpp
    wilson_profile_span.cpp
    wilson_trace.cpp
    wilson_uploader.cpp
)

PEERDIR(
    contrib/proto/opentelemetry
    library/cpp/string_utils/url
    ydb/library/actors/core
    ydb/library/actors/protos
)

END()

RECURSE(
    protos
)

RECURSE_FOR_TESTS(
    ut
    test_util
)
