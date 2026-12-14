UNITTEST()

PEERDIR(
    ydb/core/log_backend
    ydb/library/actors/testlib
    ydb/core/audit/heartbeat_actor
)

SRCS(
    audit_log_service_ut.cpp
    audit_log_ut.cpp
)

END()
