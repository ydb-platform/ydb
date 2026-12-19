#include "part_database.h"
#include "partition_direct_actor.h"

#include <ydb/core/base/services/blobstorage_service_id.h>
#include <ydb/core/blobstorage/ddisk/ddisk.h>

#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/core/events.h>
#include <ydb/library/actors/core/hfunc.h>

namespace NYdb::NBS::NBlockStore::NStorage::NPartitionDirect {

using namespace NActors;
using namespace NKikimr;
using namespace NKikimr::NTabletFlatExecutor;

namespace {

using TStatus = NKikimrBlobStorage::NDDisk::TReplyStatus;
using TCredentials = NDDisk::TQueryCredentials;

class TRetirePBufferActor: public TActorBootstrapped<TRetirePBufferActor>
{
    const TActorId Parent;
    const TActorId Target;
    const TCredentials ConnectCredentials;

    enum class EPhase
    {
        Connect,
        Unregister,
        Disconnect,
    };

    EPhase Phase = EPhase::Connect;
    TCredentials Credentials;
    ui64 Cookie = 0;

public:
    TRetirePBufferActor(
        TActorId parent,
        TActorId target,
        TCredentials connectCredentials)
        : Parent(parent)
        , Target(target)
        , ConnectCredentials(std::move(connectCredentials))
    {}

    void Bootstrap(const TActorContext& ctx)
    {
        Become(&TThis::StateWork);
        SendRequest(ctx);
    }

private:
    void SendRequest(const TActorContext& ctx)
    {
        std::unique_ptr<IEventBase> request;
        switch (Phase) {
            case EPhase::Connect:
                // Use a raw connect: storage transport also registers the PB.
                request = std::make_unique<NDDisk::TEvConnect>(ConnectCredentials);
                break;
            case EPhase::Unregister:
                request =
                    std::make_unique<NDDisk::TEvUnregisterPersistentBuffer>(
                        Credentials);
                break;
            case EPhase::Disconnect: {
                auto disconnect = std::make_unique<NDDisk::TEvDisconnect>();
                Credentials.SerializeForRequest(
                    disconnect->Record.MutableCredentials());
                request = std::move(disconnect);
                break;
            }
        }
        ++Cookie;
        ctx.Send(Target, request.release(), 0, Cookie);
        ctx.Schedule(TDuration::Seconds(5), new TEvents::TEvWakeup(Cookie));
    }

    void HandleRetry(
        const TEvents::TEvWakeup::TPtr& ev,
        const TActorContext& ctx)
    {
        if (ev->Get()->Tag == Cookie) {
            SendRequest(ctx);
        }
    }

    void HandleConnect(
        const NDDisk::TEvConnectResult::TPtr& ev,
        const TActorContext& ctx)
    {
        const auto& record = ev->Get()->Record;
        if (Phase != EPhase::Connect || ev->Cookie != Cookie ||
            record.GetStatus() != TStatus::OK || !record.HasConnectionToken())
        {
            return;
        }
        Credentials = TCredentials::ToPersistentBuffer(
            record.GetConnectionToken());
        Phase = EPhase::Unregister;
        SendRequest(ctx);
    }

    void HandleUnregister(
        const NDDisk::TEvUnregisterPersistentBufferResult::TPtr& ev,
        const TActorContext& ctx)
    {
        if (Phase != EPhase::Unregister || ev->Cookie != Cookie) {
            return;
        }
        switch (ev->Get()->Record.GetStatus()) {
            case TStatus::SESSION_MISMATCH:
                Phase = EPhase::Connect;
                break;
            case TStatus::OK:
            case TStatus::INCORRECT_REQUEST:   // registration already absent
                Phase = EPhase::Disconnect;
                break;
            default:
                return;
        }
        SendRequest(ctx);
    }

    void HandleDisconnect(
        const NDDisk::TEvDisconnectResult::TPtr& ev,
        const TActorContext& ctx)
    {
        if (Phase != EPhase::Disconnect || ev->Cookie != Cookie) {
            return;
        }
        const auto status = ev->Get()->Record.GetStatus();
        if (status == TStatus::OK || status == TStatus::SESSION_MISMATCH) {
            // A late unregister using this token cannot affect the next
            // connection, including one established in the same generation.
            ctx.Send(Parent, new TEvPartitionDirectPrivate::TEvPBufferRetired());
            PassAway();
        }
    }

    STFUNC(StateWork)
    {
        switch (ev->GetTypeRewrite()) {
            HFunc(NDDisk::TEvConnectResult, HandleConnect);
            HFunc(NDDisk::TEvUnregisterPersistentBufferResult, HandleUnregister);
            HFunc(NDDisk::TEvDisconnectResult, HandleDisconnect);
            HFunc(TEvents::TEvWakeup, HandleRetry);
            cFunc(TEvents::TEvPoison::EventType, PassAway);
        }
    }
};

}   // namespace

void TPartitionActor::StartPBufferRetirement(
    const TActorContext& ctx,
    ui32 dbgId,
    const TString& pbufferId)
{
    NKikimrBlobStorage::NDDisk::TDDiskId id;
    Y_ABORT_UNLESS(id.ParseFromString(pbufferId));
    const auto target = MakeBlobStoragePersistentBufferId(
        id.GetNodeId(),
        id.GetPDiskId(),
        id.GetDDiskSlotId());
    const auto actor = ctx.Register(new TRetirePBufferActor(
        ctx.SelfID,
        target,
        TCredentials::ToPersistentBuffer(
            TabletID(),
            Executor()->Generation(),
            std::nullopt,
            dbgId)));
    PBufferRetirements.emplace(actor, std::pair{dbgId, pbufferId});
}

void TPartitionActor::HandlePBufferRetired(
    const TEvPartitionDirectPrivate::TEvPBufferRetired::TPtr& ev,
    const TActorContext& ctx)
{
    if (const auto* retirement = PBufferRetirements.FindPtr(ev->Sender)) {
        ExecuteTx(
            ctx,
            CreateTx<TFinishPBufferRetirement>(
                ev->Sender,
                retirement->first,
                retirement->second));
    }
}

bool TPartitionActor::PrepareFinishPBufferRetirement(
    const TActorContext& ctx,
    TTransactionContext& tx,
    TTxPartition::TFinishPBufferRetirement& args)
{
    Y_UNUSED(ctx);
    Y_UNUSED(tx);
    Y_UNUSED(args);
    return true;
}

void TPartitionActor::ExecuteFinishPBufferRetirement(
    const TActorContext& ctx,
    TTransactionContext& tx,
    TTxPartition::TFinishPBufferRetirement& args)
{
    Y_UNUSED(ctx);
    TPartitionDatabase db(tx.DB);
    db.DeletePBufferRetirement(args.DBGIndex, args.PBufferId);
}

void TPartitionActor::CompleteFinishPBufferRetirement(
    const TActorContext& ctx,
    TTxPartition::TFinishPBufferRetirement& args)
{
    PBufferRetirements.erase(args.Actor);
    if (AddHostInFlight &&
        AddHostInFlight->DirectBlockGroupId == args.DBGIndex &&
        AddHostInFlight->WaitingForPBuffer == args.PBufferId)
    {
        AddHostInFlight->WaitingForPBuffer.reset();
        SendAllocateDDiskForAddHost(ctx, args.DBGIndex);
    }
}

}   // namespace NYdb::NBS::NBlockStore::NStorage::NPartitionDirect
