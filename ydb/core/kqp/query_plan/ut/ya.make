UNITTEST()

SRCS(
    cs_scan_stats_ut.cpp
    query_plan_ut.cpp
)

PEERDIR(
    ydb/core/kqp/query_plan
    ydb/core/protos
    ydb/library/yql/dq/actors/protos
)

END()
