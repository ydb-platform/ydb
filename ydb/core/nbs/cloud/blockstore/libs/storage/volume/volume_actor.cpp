#include "volume_actor.h"

#include <ydb/core/nbs/cloud/blockstore/libs/storage/model/nbs1_compat/classic_volume.h>
#include <ydb/core/nbs/cloud/blockstore/libs/storage/model/nbs1_compat/mount_validation.h>

#include <ydb/core/nbs/cloud/storage/core/libs/actors/helpers.h>

#include <ydb/core/base/tablet_pipe.h>

#include <ydb/library/actors/core/events.h>

#include <util/system/hostname.h>

namespace NYdb::NBS::NStorage {

using namespace NActors;
using namespace NKikimr;

using TNbs1Volume = NNbs1CompatApi::NBlockStore::TEvVolume;
using TNbs1Service = NNbs1CompatApi::NBlockStore::TEvService;

TVolumeActor::TVolumeActor(
    const TActorId& tablet,
    NKikimr::TTabletStorageInfo* info)
    : NBlockStore::NStorage::NPartitionDirect::TPartitionActor(tablet, info)
{}

bool TVolumeActor::HandleVolumeEvent(TAutoPtr<IEventHandle>& ev)
{
    const auto& ctx = TActivationContext::AsActorContext();

    switch (ev->GetTypeRewrite()) {
        case TNbs1Service::TEvStatVolumeRequest::EventType: {
            auto event =
                IEventHandle::Downcast<TNbs1Service::TEvStatVolumeRequest>(
                    std::move(ev));
            HandleStatVolume(event, ctx);
            return true;
        }
        case TNbs1Volume::TEvWaitReadyRequest::EventType: {
            auto event =
                IEventHandle::Downcast<TNbs1Volume::TEvWaitReadyRequest>(
                    std::move(ev));
            HandleWaitReady(event, ctx);
            return true;
        }
        case TNbs1Volume::TEvAddClientRequest::EventType: {
            auto event =
                IEventHandle::Downcast<TNbs1Volume::TEvAddClientRequest>(
                    std::move(ev));
            HandleAddClient(event, ctx);
            return true;
        }
        case TNbs1Volume::TEvRemoveClientRequest::EventType: {
            auto event =
                IEventHandle::Downcast<TNbs1Volume::TEvRemoveClientRequest>(
                    std::move(ev));
            HandleRemoveClient(event, ctx);
            return true;
        }
        case TNbs1Service::TEvReadBlocksRequest::EventType: {
            auto event =
                IEventHandle::Downcast<TNbs1Service::TEvReadBlocksRequest>(
                    std::move(ev));
            HandleReadBlocks(event, ctx);
            return true;
        }
        case TNbs1Service::TEvWriteBlocksRequest::EventType: {
            auto event =
                IEventHandle::Downcast<TNbs1Service::TEvWriteBlocksRequest>(
                    std::move(ev));
            HandleWriteBlocks(event, ctx);
            return true;
        }
        case TNbs1Service::TEvZeroBlocksRequest::EventType: {
            auto event =
                IEventHandle::Downcast<TNbs1Service::TEvZeroBlocksRequest>(
                    std::move(ev));
            HandleZeroBlocks(event, ctx);
            return true;
        }
        case TEvTabletPipe::TEvServerDisconnected::EventType: {
            const auto* msg = ev->Get<TEvTabletPipe::TEvServerDisconnected>();
            RemoveClientPipe(msg->ServerId);
            return false;
        }
        case TEvTabletPipe::TEvServerDestroyed::EventType: {
            const auto* msg = ev->Get<TEvTabletPipe::TEvServerDestroyed>();
            RemoveClientPipe(msg->ServerId);
            return false;
        }
        default:
            return false;
    }
}

bool TVolumeActor::RemoveClientPipe(const TActorId& pipe)
{
    const bool removed = ClientPipes.erase(pipe) != 0;
    if (removed && ClientPipes.empty()) {
        RegisteredClientId.clear();
        RegisteredMountSeqNumber = 0;
    }

    return removed;
}

NProto::TError TVolumeActor::CheckVolume(const TString& diskId) const
{
    if (diskId.empty()) {
        return MakeError(E_ARGUMENT, "DiskId is required");
    }

    if (GetVolumeConfig().PartitionsSize() == 0) {
        return MakeError(E_REJECTED, "volume config is not loaded");
    }

    if (IsBeingDeleted()) {
        return MakeError(E_REJECTED, "volume is being deleted");
    }

    if (diskId != GetVolumeConfig().GetDiskId()) {
        return MakeError(
            E_NOT_FOUND,
            "DiskId does not match the volume tablet");
    }

    return {};
}

void TVolumeActor::HandleStatVolume(
    const NNbs1CompatApi::NBlockStore::TEvService::TEvStatVolumeRequest::TPtr&
        ev,
    const NActors::TActorContext& ctx)
{
    LOG_DEBUG(ctx, NKikimrServices::NBS_VOLUME, "Handle StatVolume request");

    auto response = std::make_unique<TNbs1Service::TEvStatVolumeResponse>(
        CheckVolume(ev->Get()->Record.GetDiskId()));
    if (!HasError(response->GetError())) {
        *response->Record.MutableVolume() =
            NBlockStore::MakeClassicVolume(GetVolumeConfig());
    }

    NYdb::NBS::Reply(ctx, *ev, std::move(response));
}

void TVolumeActor::HandleWaitReady(
    const NNbs1CompatApi::NBlockStore::TEvVolume::TEvWaitReadyRequest::TPtr& ev,
    const NActors::TActorContext& ctx)
{
    LOG_DEBUG(ctx, NKikimrServices::NBS_VOLUME, "Handle WaitReady request");

    auto response = std::make_unique<TNbs1Volume::TEvWaitReadyResponse>(
        CheckVolume(ev->Get()->Record.GetDiskId()));
    if (!HasError(response->GetError())) {
        *response->Record.MutableVolume() =
            NBlockStore::MakeClassicVolume(GetVolumeConfig());
    }

    NYdb::NBS::Reply(ctx, *ev, std::move(response));
}

void TVolumeActor::HandleAddClient(
    const TNbs1Volume::TEvAddClientRequest::TPtr& ev,
    const TActorContext& ctx)
{
    const auto& record = ev->Get()->Record;
    const auto& clientId = record.GetHeaders().GetClientId();

    auto error = CheckVolume(record.GetDiskId());
    if (clientId.empty()) {
        error = MakeError(E_ARGUMENT, "AddClient requires ClientId");
    }

    if (!HasError(error)) {
        error = NBlockStore::ValidateMountParameters(record);
    }

    const ui64 mountSeqNumber = record.GetMountSeqNumber();
    const bool sameClient = RegisteredClientId == clientId;
    if (!HasError(error) && !RegisteredClientId.empty()) {
        if (!sameClient && mountSeqNumber <= RegisteredMountSeqNumber) {
            error = MakeError(
                E_BS_MOUNT_CONFLICT,
                "NBS2 volume has another registered client");
        } else if (sameClient && mountSeqNumber < RegisteredMountSeqNumber) {
            error = MakeError(
                E_BS_MOUNT_CONFLICT,
                "Stale NBS2 mount sequence number");
        }
    }

    auto response = std::make_unique<TNbs1Volume::TEvAddClientResponse>(error);
    if (!HasError(error)) {
        if (!sameClient) {
            // Pipes of a preempted client do not hold the new registration.
            ClientPipes.clear();
        }
        RegisteredClientId = clientId;
        RegisteredMountSeqNumber = mountSeqNumber;

        // The pipe server remains in Recipient after forwarding to the tablet.
        ClientPipes.insert(ev->Recipient);

        response->Record.SetTabletId(TabletID());
        response->Record.SetClientId(clientId);
        response->Record.SetTabletHost(FQDNHostName());
        *response->Record.MutableVolume() =
            NBlockStore::MakeClassicVolume(GetVolumeConfig());
    }

    NYdb::NBS::Reply(ctx, *ev, std::move(response));
}

void TVolumeActor::HandleRemoveClient(
    const TNbs1Volume::TEvRemoveClientRequest::TPtr& ev,
    const TActorContext& ctx)
{
    const auto& record = ev->Get()->Record;
    const auto& clientId = record.GetHeaders().GetClientId();

    auto error = CheckVolume(record.GetDiskId());
    if (clientId.empty()) {
        error = MakeError(E_ARGUMENT, "RemoveClient requires ClientId");
    }

    if (!HasError(error) &&
        (clientId != RegisteredClientId || !RemoveClientPipe(ev->Recipient)))
    {
        error = MakeError(S_ALREADY, "Client is not registered on this pipe");
    }

    auto response =
        std::make_unique<TNbs1Volume::TEvRemoveClientResponse>(error);
    response->Record.SetTabletId(TabletID());
    response->Record.SetDiskId(record.GetDiskId());
    response->Record.SetClientId(clientId);

    NYdb::NBS::Reply(ctx, *ev, std::move(response));
}

void TVolumeActor::HandleReadBlocks(
    const TNbs1Service::TEvReadBlocksRequest::TPtr& ev,
    const TActorContext& ctx)
{
    NYdb::NBS::Reply(
        ctx,
        *ev,
        std::make_unique<TNbs1Service::TEvReadBlocksResponse>(MakeError(
            E_NOT_IMPLEMENTED,
            "NBS2 volume tablet I/O events handling is not implemented")));
}

void TVolumeActor::HandleWriteBlocks(
    const TNbs1Service::TEvWriteBlocksRequest::TPtr& ev,
    const TActorContext& ctx)
{
    NYdb::NBS::Reply(
        ctx,
        *ev,
        std::make_unique<TNbs1Service::TEvWriteBlocksResponse>(MakeError(
            E_NOT_IMPLEMENTED,
            "NBS2 volume tablet I/O events handling is not implemented")));
}

void TVolumeActor::HandleZeroBlocks(
    const TNbs1Service::TEvZeroBlocksRequest::TPtr& ev,
    const TActorContext& ctx)
{
    NYdb::NBS::Reply(
        ctx,
        *ev,
        std::make_unique<TNbs1Service::TEvZeroBlocksResponse>(MakeError(
            E_NOT_IMPLEMENTED,
            "NBS2 volume tablet I/O events handling is not implemented")));
}

}   // namespace NYdb::NBS::NStorage
