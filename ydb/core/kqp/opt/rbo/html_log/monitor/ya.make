LIBRARY()

SRCS(kqp_rbo_monitor.cpp)

PEERDIR(
    ydb/core/base
    ydb/core/kqp/opt/rbo/html_log
    ydb/library/actors/core
    ydb/library/security
)

END()
