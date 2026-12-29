#include "ic_storage_transport_actor.h"

#include <ydb/core/nbs/cloud/blockstore/libs/storage/model/disk_description.h>

#include <ydb/core/util/actorsys_test/testactorsys.h>

#include <library/cpp/testing/unittest/registar.h>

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

    TRegistrationFixture()
    {
        Runtime.Start();
        Peer = Runtime.AllocateEdgeActor(1, __FILE__, __LINE__);
        Runtime.RegisterService(Service, Peer);
        Transport =
            Runtime.Register(new TICStorageTransportActor({}, 7, true), 1);
        auto request = std::make_unique<TEvTransportPrivate::TEvConnect>(
            Service,
            NDDisk::TQueryCredentials::ToPersistentBuffer(
                42,
                3,
                std::nullopt,
                7));
        Future = request->ConnectPromise.GetFuture();
        Runtime.Send(new IEventHandle(Transport, Peer, request.release()), 1);
        auto connect =
            Runtime.WaitForEdgeActorEvent<NDDisk::TEvConnect>(Peer, false);
        auto reply = std::make_unique<NDDisk::TEvConnectResult>();
        reply->Record.SetStatus(TStatus::OK);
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
    Y_UNIT_TEST(RepeatedListTracksEachInterconnectSession)
    {
        TRegistrationFixture fixture;
        fixture.IssueToken();
        fixture.Complete(TStatus::OK, TStatus::OK);
        auto& runtime = fixture.Runtime;
        for (size_t i = 0; i < 2; ++i) {
            auto request =
                std::make_unique<TEvTransportPrivate::TEvListPBufferEntries>(
                    fixture.Service,
                    NDDisk::TQueryCredentials::ToPersistentBuffer(
                        fixture.Future.GetValue().GetConnectionToken()));
            auto future = request->Promise.GetFuture();
            runtime.Send(
                new IEventHandle(
                    fixture.Transport,
                    fixture.Peer,
                    request.release()),
                1);
            auto list =
                runtime.WaitForEdgeActorEvent<NDDisk::TEvListPersistentBuffer>(
                    fixture.Peer,
                    false);
            UNIT_ASSERT(list->Flags & IEventHandle::FlagSubscribeOnSession);
            runtime.Send(
                new IEventHandle(
                    fixture.Transport,
                    fixture.Peer,
                    new TEvInterconnect::TEvNodeDisconnected(
                        fixture.Service.NodeId())),
                1);
            runtime.Sim([&] { return !future.HasValue(); });
            UNIT_ASSERT(future.GetValue().GetStatus() == TStatus::OUTDATED);
        }
    }

    Y_UNIT_TEST(ListUndeliveredWithLiveSession)
    {
        TRegistrationFixture fixture;
        fixture.IssueToken();
        fixture.Complete(TStatus::OK, TStatus::OK);
        auto& runtime = fixture.Runtime;
        auto request =
            std::make_unique<TEvTransportPrivate::TEvListPBufferEntries>(
                fixture.Service,
                NDDisk::TQueryCredentials::ToPersistentBuffer(
                    fixture.Future.GetValue().GetConnectionToken()));
        auto future = request->Promise.GetFuture();
        runtime.Send(
            new IEventHandle(
                fixture.Transport,
                fixture.Peer,
                request.release()),
            1);
        auto list =
            runtime.WaitForEdgeActorEvent<NDDisk::TEvListPersistentBuffer>(
                fixture.Peer,
                false);
        UNIT_ASSERT(list->Flags & IEventHandle::FlagTrackDelivery);
        runtime.Send(
            new IEventHandle(
                fixture.Transport,
                fixture.Peer,
                new TEvents::TEvUndelivered(
                    NDDisk::TEvListPersistentBuffer::EventType,
                    TEvents::TEvUndelivered::ReasonActorUnknown),
                0,
                list->Cookie),
            1);
        runtime.Sim([&] { return !future.HasValue(); });
        UNIT_ASSERT(future.GetValue().GetStatus() == TStatus::ERROR);
    }

    Y_UNIT_TEST(RegistrationUndeliveredWithLiveSession)
    {
        TRegistrationFixture fixture;
        fixture.IssueToken();
        auto& runtime = fixture.Runtime;
        auto registration =
            runtime.WaitForEdgeActorEvent<NDDisk::TEvRegisterPersistentBuffer>(
                fixture.Peer,
                false);
        UNIT_ASSERT(registration->Flags & IEventHandle::FlagTrackDelivery);
        runtime.Send(
            new IEventHandle(
                fixture.Transport,
                fixture.Peer,
                new TEvents::TEvUndelivered(
                    NDDisk::TEvRegisterPersistentBuffer::EventType,
                    TEvents::TEvUndelivered::ReasonActorUnknown),
                0,
                registration->Cookie),
            1);
        runtime.Sim([&] { return !fixture.Future.HasValue(); });
        UNIT_ASSERT(fixture.Future.GetValue().GetStatus() == TStatus::ERROR);
    }

    Y_UNIT_TEST(DeliveredListTimesOutAndIgnoresLateReply)
    {
        TRegistrationFixture fixture;
        fixture.IssueToken();
        fixture.Complete(TStatus::OK, TStatus::OK);
        auto& runtime = fixture.Runtime;
        auto start = [&]
        {
            auto request =
                std::make_unique<TEvTransportPrivate::TEvListPBufferEntries>(
                    fixture.Service,
                    NDDisk::TQueryCredentials::ToPersistentBuffer(
                        fixture.Future.GetValue().GetConnectionToken()));
            auto future = request->Promise.GetFuture();
            runtime.Send(
                new IEventHandle(
                    fixture.Transport,
                    fixture.Peer,
                    request.release()),
                1);
            auto list =
                runtime.WaitForEdgeActorEvent<NDDisk::TEvListPersistentBuffer>(
                    fixture.Peer,
                    false);
            return std::make_pair(future, ui64(list->Cookie));
        };
        auto [first, oldCookie] = start();
        // The peer consumed List but disappeared before its deferred I/O
        // completed.
        runtime.Sim([&] { return !first.HasValue(); });
        UNIT_ASSERT(first.GetValue().GetStatus() == TStatus::ERROR);

        auto [second, cookie] = start();
        UNIT_ASSERT_VALUES_UNEQUAL(oldCookie, cookie);
        auto reply = [&](ui64 id, TStatus::E status)
        {
            auto result =
                std::make_unique<NDDisk::TEvListPersistentBufferResult>();
            result->Record.SetStatus(status);
            runtime.Send(
                new IEventHandle(
                    fixture.Transport,
                    fixture.Peer,
                    result.release(),
                    0,
                    id),
                1);
        };
        reply(oldCookie, TStatus::BLOCKED);
        reply(cookie, TStatus::OK);
        runtime.Sim([&] { return !second.HasValue(); });
        UNIT_ASSERT(second.GetValue().GetStatus() == TStatus::OK);
    }

    Y_UNIT_TEST(RegistrationProbeTimesOutAfterDelivery)
    {
        TRegistrationFixture fixture;
        fixture.IssueToken();
        auto& runtime = fixture.Runtime;
        auto registration =
            runtime.WaitForEdgeActorEvent<NDDisk::TEvRegisterPersistentBuffer>(
                fixture.Peer,
                false);
        runtime.Send(
            new IEventHandle(
                fixture.Transport,
                fixture.Peer,
                new NDDisk::TEvRegisterPersistentBufferResult(TStatus::OK),
                0,
                registration->Cookie),
            1);
        auto probe =
            runtime.WaitForEdgeActorEvent<NDDisk::TEvListPersistentBuffer>(
                fixture.Peer,
                false);
        UNIT_ASSERT_VALUES_EQUAL(registration->Cookie, probe->Cookie);
        UNIT_ASSERT(!fixture.Future.HasValue());
        runtime.Sim([&] { return !fixture.Future.HasValue(); });
        UNIT_ASSERT(fixture.Future.GetValue().GetStatus() == TStatus::ERROR);
    }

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

    Y_UNIT_TEST(PropagatesRegistrationFailure)
    {
        TRegistrationFixture fixture;
        fixture.IssueToken();
        fixture.Complete(TStatus::ERROR, TStatus::UNKNOWN);
        UNIT_ASSERT(fixture.Future.GetValue().GetStatus() == TStatus::ERROR);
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
