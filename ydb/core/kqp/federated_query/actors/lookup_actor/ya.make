LIBRARY()

SRCS(
    kikimr_lookup_actor.cpp
    kikimr_lookup_factories.cpp
)

PEERDIR(
    ydb/core/protos
    ydb/core/base
    ydb/core/control/lib
    ydb/library/aclib/protos
    ydb/library/sql_identifier
    ydb/library/yql/dq/actors/compute
    ydb/library/yverify_stream
    ydb/public/api/protos
    yql/essentials/minikql/computation
    yql/essentials/providers/common/structured_token
    yql/essentials/public/types
)

YQL_LAST_ABI_VERSION()

END()
