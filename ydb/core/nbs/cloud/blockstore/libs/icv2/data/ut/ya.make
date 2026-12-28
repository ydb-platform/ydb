UNITTEST_FOR(cloud/blockstore/libs/icv2/data)

INCLUDE(${ARCADIA_ROOT}/ydb/core/nbs/cloud/storage/core/tests/recipes/small.inc)

SRCS(
    endpoint_ut.cpp
    request_tracker_ut.cpp
)

PEERDIR(
    ydb/core/nbs/cloud/storage/core/libs/icv2/handshake
    ydb/core/nbs/cloud/storage/core/libs/icv2/tcp/testlib
    ydb/core/nbs/cloud/storage/core/libs/icv2/tcp
    ydb/core/nbs/cloud/storage/core/libs/icv2/transport/testlib
)

END()
