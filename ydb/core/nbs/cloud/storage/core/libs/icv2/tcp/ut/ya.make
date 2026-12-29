UNITTEST_FOR(ydb/core/nbs/cloud/storage/core/libs/icv2/tcp)

INCLUDE(${ARCADIA_ROOT}/ydb/core/nbs/cloud/storage/core/tests/recipes/small.inc)

SRCS(
    address_resolver_ut.cpp
    connector_ut.cpp
    listener_ut.cpp
    socket_worker_ut.cpp
)

PEERDIR(
    ydb/core/nbs/cloud/storage/core/libs/icv2/tcp/testlib
    ydb/library/actors/interconnect
    ydb/library/actors/testlib
)

END()
