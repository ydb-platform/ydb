UNITTEST()

FORK_SUBTESTS()

SIZE(MEDIUM)

PEERDIR(
    ydb/core/blobstorage/dsproxy
    ydb/core/blobstorage/bridge/proxy
    ydb/core/control/lib
    ydb/core/util/actorsys_test
)

YQL_LAST_ABI_VERSION()

SRCS(
    get_env.h
    sticky_get_acceleration_ut.cpp
)

END()
