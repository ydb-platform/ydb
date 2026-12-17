LIBRARY()

PEERDIR(
    library/cpp/deprecated/enum_codegen
    library/cpp/object_factory
    ydb/core/base
    ydb/core/protos
    ydb/core/scheme
    ydb/core/scheme_object_events/external/coro
    ydb/core/scheme_object_events/models
    ydb/core/tablet
    ydb/core/tx
    ydb/core/util
    ydb/library/actors/core
    ydb/library/conclusion
    ydb/library/ydb_issue
)

SRCS(
    actions.h
    runner.cpp
)

END()
