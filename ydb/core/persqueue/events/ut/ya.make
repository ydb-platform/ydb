GTEST()

SRCS(
    serialization_diagnostics_ut.cpp
)

PEERDIR(
    ydb/core/base
    ydb/core/persqueue/events
)

YQL_LAST_ABI_VERSION()

END()
