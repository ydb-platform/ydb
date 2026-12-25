#include "ic_storage_transport_actor.h"

#include <ydb/core/nbs/cloud/blockstore/libs/storage/model/disk_description.h>

#include <ydb/core/util/actorsys_test/testactorsys.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/scope.h>

#include <memory>

namespace NYdb::NBS::NBlockStore::NStorage::NTransport {
namespace {

using namespace NActors;
using namespace NKikimr;
using TStatus = NKikimrBlobStorage::NDDisk::TReplyStatus;

// Exercises the wire handshake while retaining control of each PB reply.
struct TRegistrationFixture
{
    TTestActorSystem Runtime{1};
    TActorId Peer;
    TActorId Transport;
    TActorId Service = MakeBlobStoragePersistentBufferId(1, 1, 1);
    NThreading::TFuture<NKikimrBlobStorage::NDDisk::TEvConnectResult> Future;

    NThreading::TFuture<ui32> DisconnectFuture;

    TRegistrationFixture()
    {
        Runtime.Start();
        Peer = Runtime.AllocateEdgeActor(1, __FILE__, __LINE__);
        Runtime.RegisterService(Service, Peer);
        Transport =
            Runtime.Register(new TICStorageTransportActor({}, 7, true), 1);
        StartConnection();
    }

    void StartConnection(TStatus::E connectStatus = TStatus::OK)
    {
        auto request =
            NActors::MakeEventUnique<TEvTransportPrivate::TEvConnect>(
                Service,
                NDDisk::TQueryCredentials::ToPersistentBuffer(
                    42,
                    3,
                    std::nullopt,
                    7));
        Future = request->ConnectPromise.GetFuture();
        DisconnectFuture = request->DisconnectPromise.GetFuture();
        Runtime.Send(
            IEventHandle::Create(Transport, Peer, request.release()),
            1);
        auto connect =
            Runtime.WaitForEdgeActorEvent<NDDisk::TEvConnect>(Peer, false);
        auto reply = std::make_unique<NDDisk::TEvConnectResult>();
        reply->Record.SetStatus(connectStatus);
        reply->Record.SetDDiskInstanceGuid(123);
        Runtime.Send(
            new IEventHandle(
                Transport,
                Peer,
                reply.release(),
                0,
                connect->Cookie),
            1);
    }

    ~TRegistrationFixture()
    {
        Runtime.Stop();
    }

    void IssueToken(TStatus::E status = TStatus::OK)
    {
        auto request = Runtime.WaitForEdgeActorEvent<
            NDDisk::TEvGetPersistentBufferRegistrationToken>(Peer, false);
        UNIT_ASSERT(!Future.HasValue());
        auto reply = std::make_unique<
            NDDisk::TEvGetPersistentBufferRegistrationTokenResult>(status);
        reply->Record.SetToken(42);
        Runtime.Send(
            new IEventHandle(
                Transport,
                Peer,
                reply.release(),
                0,
                request->Cookie),
            1);
    }

    void Complete(TStatus::E registrationStatus, TStatus::E listStatus)
    {
        auto registration =
            Runtime.WaitForEdgeActorEvent<NDDisk::TEvRegisterPersistentBuffer>(
                Peer,
                false);
        UNIT_ASSERT(!Future.HasValue());
        UNIT_ASSERT_VALUES_EQUAL(registration->Get()->Record.GetToken(), 42);
        Runtime.Send(
            new IEventHandle(
                Transport,
                Peer,
                new NDDisk::TEvRegisterPersistentBufferResult(
                    registrationStatus),
                0,
                registration->Cookie),
            1);
        if (registrationStatus == TStatus::OK ||
            registrationStatus == TStatus::INCORRECT_REQUEST)
        {
            auto list =
                Runtime.WaitForEdgeActorEvent<NDDisk::TEvListPersistentBuffer>(
                    Peer,
                    false);
            UNIT_ASSERT(!Future.HasValue());
            auto reply =
                std::make_unique<NDDisk::TEvListPersistentBufferResult>();
            reply->Record.SetStatus(listStatus);
            Runtime.Send(
                new IEventHandle(
                    Transport,
                    Peer,
                    reply.release(),
                    0,
                    list->Cookie),
                1);
        }
        Runtime.Sim([&] { return !Future.HasValue(); });
    }
};

}   // namespace

Y_UNIT_TEST_SUITE(TICStorageTransportRegistrationTest)
{
    Y_UNIT_TEST(PropagatesTokenFailure)
    {
        TRegistrationFixture fixture;
        fixture.IssueToken(TStatus::ERROR);
        fixture.Runtime.Sim([&] { return !fixture.Future.HasValue(); });
        UNIT_ASSERT(fixture.Future.GetValue().GetStatus() == TStatus::ERROR);
    }

    Y_UNIT_TEST(WaitsForRegistrationAndProbe)
    {
        TRegistrationFixture fixture;
        fixture.IssueToken();
        fixture.Complete(TStatus::OK, TStatus::OK);
        UNIT_ASSERT(fixture.Future.GetValue().GetStatus() == TStatus::OK);
        UNIT_ASSERT_VALUES_EQUAL(
            fixture.Future.GetValue().GetDDiskInstanceGuid(),
            123);
    }

    Y_UNIT_TEST(ExistingRegistrationMustStillBeServed)
    {
        for (auto status: {TStatus::OK, TStatus::OUTDATED}) {
            TRegistrationFixture fixture;
            fixture.IssueToken();
            fixture.Complete(TStatus::INCORRECT_REQUEST, status);
            UNIT_ASSERT(fixture.Future.GetValue().GetStatus() == status);
        }
    }

    Y_UNIT_TEST(FailsConnectWhenNodeDisconnects)
    {
        TRegistrationFixture fixture;
        fixture.Runtime.Send(
            IEventHandle::Create(
                fixture.Transport,
                fixture.Peer,
                NActors::NewEvent<TEvInterconnect::TEvNodeDisconnected>(1)),
            1);
        fixture.Runtime.Sim([&] { return !fixture.Future.HasValue(); });
        UNIT_ASSERT(fixture.Future.GetValue().GetStatus() == TStatus::ERROR);
        UNIT_ASSERT(!fixture.DisconnectFuture.HasValue());
    }

    Y_UNIT_TEST(FailsDDiskConnectWhenNodeDisconnects)
    {
        TTestActorSystem runtime{1};
        runtime.Start();
        Y_DEFER
        {
            runtime.Stop();
        };
        const auto peer = runtime.AllocateEdgeActor(1, __FILE__, __LINE__);
        const auto service = MakeBlobStorageDDiskId(1, 1, 1);
        runtime.RegisterService(service, peer);
        const auto transport =
            runtime.Register(new TICStorageTransportActor({}, 7, true), 1);

        auto request =
            NActors::MakeEventUnique<TEvTransportPrivate::TEvConnect>(
                service,
                NDDisk::TQueryCredentials::ToDDisk(42, 3, 1, std::nullopt, 7));
        auto connectFuture = request->ConnectPromise.GetFuture();
        auto disconnectFuture = request->DisconnectPromise.GetFuture();
        runtime.Send(
            IEventHandle::Create(transport, peer, request.release()),
            1);

        // The DDisk gets the connect and does not answer it.
        auto connect =
            runtime.WaitForEdgeActorEvent<NDDisk::TEvConnect>(peer, false);
        Y_UNUSED(connect);

        runtime.Send(
            IEventHandle::Create(
                transport,
                peer,
                NActors::NewEvent<TEvInterconnect::TEvNodeDisconnected>(1)),
            1);
        runtime.Sim([&] { return !connectFuture.HasValue(); });
        UNIT_ASSERT(connectFuture.GetValue().GetStatus() == TStatus::ERROR);
        UNIT_ASSERT(!disconnectFuture.HasValue());
    }

    Y_UNIT_TEST(PropagatesRegistrationFailure)
    {
        TRegistrationFixture fixture;
        fixture.IssueToken();
        fixture.Complete(TStatus::ERROR, TStatus::UNKNOWN);
        UNIT_ASSERT(fixture.Future.GetValue().GetStatus() == TStatus::ERROR);
    }

    Y_UNIT_TEST(DiscardsFailedDisconnectSubscriptions)
    {
        TRegistrationFixture fixture;
        for (unsigned attempt = 0; attempt < 4; ++attempt) {
            auto callbackState = std::make_shared<int>(0);
            const std::weak_ptr<int> retained = callbackState;
            fixture.DisconnectFuture.Subscribe(
                [callbackState = std::move(callbackState)](
                    const NThreading::TFuture<ui32>& future)
                {
                    Y_UNUSED(future);
                    Y_UNUSED(callbackState);
                });
            fixture.DisconnectFuture = {};

            if (attempt % 2 == 0) {
                fixture.IssueToken();
                fixture.Complete(TStatus::OVERFILL, TStatus::UNKNOWN);
                UNIT_ASSERT(
                    fixture.Future.GetValue().GetStatus() == TStatus::OVERFILL);
                fixture.StartConnection(TStatus::ERROR);
            } else {
                fixture.Runtime.Sim([&] { return !fixture.Future.HasValue(); });
                UNIT_ASSERT(
                    fixture.Future.GetValue().GetStatus() == TStatus::ERROR);
                if (attempt + 1 < 4) {
                    fixture.StartConnection();
                }
            }

            UNIT_ASSERT(retained.expired());
        }
    }

    Y_UNIT_TEST(NotifiesSuccessfulConnectionOnDisconnect)
    {
        TRegistrationFixture fixture;
        fixture.IssueToken();
        fixture.Complete(TStatus::OK, TStatus::OK);
        UNIT_ASSERT(!fixture.DisconnectFuture.HasValue());

        const auto nodeId = fixture.Service.NodeId();
        fixture.Runtime.Send(
            IEventHandle::Create(
                fixture.Transport,
                fixture.Peer,
                NActors::NewEvent<TEvInterconnect::TEvNodeDisconnected>(
                    nodeId)),
            1);
        fixture.Runtime.Sim([&]
                            { return !fixture.DisconnectFuture.HasValue(); });
        UNIT_ASSERT_VALUES_EQUAL(fixture.DisconnectFuture.GetValue(), nodeId);
    }

    Y_UNIT_TEST(RetriesBusyRegistrationWithoutReconnecting)
    {
        TRegistrationFixture fixture;
        fixture.IssueToken();
        auto request =
            fixture.Runtime
                .WaitForEdgeActorEvent<NDDisk::TEvRegisterPersistentBuffer>(
                    fixture.Peer,
                    false);
        fixture.Runtime.Send(
            new IEventHandle(
                fixture.Transport,
                fixture.Peer,
                new NDDisk::TEvRegisterPersistentBufferResult(TStatus::BUSY),
                0,
                request->Cookie),
            1);
        fixture.Complete(TStatus::OK, TStatus::OK);
        UNIT_ASSERT(fixture.Future.GetValue().GetStatus() == TStatus::OK);
    }
}

}   // namespace NYdb::NBS::NBlockStore::NStorage::NTransport
