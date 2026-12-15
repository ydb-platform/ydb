YQL_LIBRARY()

SRCS(
    events.h
)

GENERATE_ENUM_SERIALIZATION(event_ids.h)

PEERDIR(
    ydb/library/actors/core
    ydb/library/yql/providers/common/db_id_async_resolver
    ydb/public/sdk/cpp/src/client/types/status
    yql/essentials/public/issue
)

END()
