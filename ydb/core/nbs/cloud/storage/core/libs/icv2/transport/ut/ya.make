UNITTEST_FOR(ydb/core/nbs/cloud/storage/core/libs/icv2/transport)

INCLUDE(${ARCADIA_ROOT}/ydb/core/nbs/cloud/storage/core/tests/recipes/small.inc)

SRCS(
    transport_ut.cpp
)

PEERDIR(
    ydb/library/actors/interconnect
    ydb/library/actors/protos
)

END()
