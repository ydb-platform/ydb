UNITTEST()

SIZE(MEDIUM)

PEERDIR(
    ydb/core/scheme
    ydb/core/tablet_flat
    ydb/core/tx/datashard
)

YQL_LAST_ABI_VERSION()

SRCS(
    conflicts_cache_ut.cpp
)

END()
