UNITTEST()

SIZE(SMALL)

YQL_LAST_ABI_VERSION()

SRCS(
    dst_schema_changer_ut.cpp
)

PEERDIR(
    library/cpp/testing/unittest
    ydb/core/protos
    ydb/core/scheme
    ydb/core/tx/replication/controller
    ydb/library/actors/async
    ydb/library/actors/core
    ydb/library/actors/testlib
    ydb/library/services
)

END()
