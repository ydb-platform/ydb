UNITTEST()

SIZE(SMALL)

YQL_LAST_ABI_VERSION()

SRCS(
    builders_ut.cpp
    classification_ut.cpp
    coro_context_ut.cpp
    sender_ut.cpp
)

PEERDIR(
    library/cpp/testing/unittest
    ydb/core/base
    ydb/core/persqueue/writer
    ydb/core/protos
    ydb/core/protos/schemeshard
    ydb/core/scheme
    ydb/core/scheme_object_events/event_bus
    ydb/core/scheme_object_events/events
    ydb/core/scheme_object_events/external/coro
    ydb/core/scheme_object_events/external/coro/scheme_cache
    ydb/core/scheme_object_events/external/coro/schemeshard
    ydb/core/scheme_object_events/models
    ydb/core/scheme_object_events/publisher
    ydb/core/scheme_object_events/ut_helpers
    ydb/core/tx/scheme_cache
    ydb/library/actors/core
    ydb/library/actors/testlib
    ydb/library/services
)

END()
