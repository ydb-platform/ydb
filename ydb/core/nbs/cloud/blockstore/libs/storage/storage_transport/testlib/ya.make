LIBRARY()

SRCS(
    ddisk_stub_actor.cpp
    fake_direct_session.cpp
    ic_storage_transport_test_adapter.cpp
    storage_transport_mock.cpp
    storage_transport_test_fixture.cpp
)

PEERDIR(
    ydb/core/base
    ydb/core/mind/bscontroller
    ydb/core/nbs/cloud/blockstore/libs/common
    ydb/core/nbs/cloud/blockstore/libs/storage/storage_transport
    ydb/core/nbs/cloud/storage/core/libs/coroutine
    ydb/core/testlib
    ydb/library/actors/core
    ydb/library/actors/interconnect
)

END()
