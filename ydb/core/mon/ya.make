LIBRARY()

SRCS(
    mon_events.h
    mon.cpp
    mon.h
    crossref.cpp
    crossref.h
)

PEERDIR(
    library/cpp/json
    library/cpp/lwtrace/mon
    library/cpp/protobuf/json
    library/cpp/string_utils/url
    ydb/core/base
    ydb/core/grpc_services/base
    ydb/core/grpc_services/counters
    ydb/core/mon/audit
    ydb/core/mon/detailed_metrics
    ydb/core/path_aliasing
    ydb/core/protos
    ydb/library/aclib
    ydb/library/actors/core
    ydb/library/actors/http
    yql/essentials/public/issue
    ydb/public/sdk/cpp/adapters/issue
    ydb/public/sdk/cpp/src/client/types/status
)

END()

RECURSE(
    audit
    detailed_metrics
    ut_utils
)

RECURSE_FOR_TESTS(
    ut
)
