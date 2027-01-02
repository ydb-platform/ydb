UNITTEST_FOR(ydb/core/nbs/cloud/storage/core/libs/icv2/handshake)

INCLUDE(${ARCADIA_ROOT}/ydb/core/nbs/cloud/storage/core/tests/recipes/small.inc)

SRCS(
    handshake_ut.cpp
)

PEERDIR(
    ydb/core/nbs/cloud/storage/core/libs/icv2/handshake/protos
    ydb/core/nbs/cloud/storage/core/libs/icv2/tcp/testlib
    ydb/core/nbs/cloud/storage/core/libs/icv2/tcp
)

END()
