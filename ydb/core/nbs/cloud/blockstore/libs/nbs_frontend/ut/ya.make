UNITTEST_FOR(ydb/core/nbs/cloud/blockstore/libs/nbs_frontend)

SRCS(
    frontend_test.cpp
    frontend_registry_ut.cpp
    blockstore_facade_ut.cpp
    icv2_loopback_ut.cpp
)

PEERDIR(
    ydb/library/actors/testlib
    ydb/library/actors/interconnect
    ydb/core/nbs/cloud/blockstore/libs/icv2/data
    ydb/core/nbs/cloud/blockstore/libs/icv2/service
    ydb/core/nbs/cloud/storage/core/libs/icv2/handshake
    ydb/core/nbs/cloud/storage/core/libs/icv2/tcp
    ydb/core/nbs/cloud/storage/core/libs/icv2/transport
    ydb/core/nbs/cloud/storage/core/libs/diagnostics
)

END()
