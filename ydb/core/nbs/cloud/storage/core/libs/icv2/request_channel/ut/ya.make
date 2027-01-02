UNITTEST_FOR(ydb/core/nbs/cloud/storage/core/libs/icv2/request_channel)

INCLUDE(${ARCADIA_ROOT}/ydb/core/nbs/cloud/storage/core/tests/recipes/small.inc)

SRCS(
    request_channel_ut.cpp
)

PEERDIR(
    ydb/core/nbs/cloud/storage/core/libs/icv2/handshake
    ydb/core/nbs/cloud/storage/core/libs/icv2/tcp/testlib
    ydb/library/actors/interconnect
    ydb/library/actors/protos
)

END()
