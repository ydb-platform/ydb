UNITTEST_FOR(ydb/core/nbs/cloud/blockstore/libs/icv2/service)

INCLUDE(${ARCADIA_ROOT}/ydb/core/nbs/cloud/storage/core/tests/recipes/small.inc)

SRCS(
    config_ut.cpp
    service_ut.cpp
)

PEERDIR(
    ydb/core/nbs/nbs1_compat_api/cloud/blockstore/libs/service
)

END()
