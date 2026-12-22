#include "volume_actor.h"

#include <ydb/core/nbs/cloud/blockstore/libs/storage/core/request_info.h>
#include <ydb/core/nbs/cloud/blockstore/libs/storage/model/nbs1_compat/mount_validation.h>

#include <ydb/core/base/tablet_pipe.h>
#include <ydb/core/node_whiteboard/node_whiteboard.h>

#include <ydb/library/actors/core/event_local.h>
#include <ydb/library/actors/core/event_pb.h>
#include <ydb/library/actors/core/events.h>

#include <util/system/hostname.h>

namespace NYdb::NBS::NStorage {

using namespace NActors;
using namespace NKikimr;

using TNbs1Volume = NNbs1CompatApi::NBlockStore::TEvVolume;
using TNbs1Service = NNbs1CompatApi::NBlockStore::TEvService;

namespace {

enum EPrivateEvents
{
    // Retry StatVolume after a transient partition error.
    EvRetryVolumeMetadata = EventSpaceBegin(TEvents::ES_PRIVATE),
};

struct TEvRetryVolumeMetadata final
    : TEventLocal<TEvRetryVolumeMetadata, EvRetryVolumeMetadata>
{
};

}   // namespace

TVolumeActor::TVolumeActor(
    const TActorId& tablet,
    NKikimr::TTabletStorageInfo* info)
    : NBlockStore::NStorage::TTabletBase<TVolumeActor>(
          tablet,
          NKikimr::TTabletStorageInfoPtr(info),
          nullptr)
{}

void TVolumeActor::Bootstrap(const TActorContext& ctx)
{
    Become(&TThis::StateWork);

    LOG_INFO(
        ctx,
        NKikimrServices::NBS_VOLUME,
        "Started NBS volume: tablet id %s",
        SelfId().ToString().data());
}

void TVolumeActor::PassAway()
{
    // The pipe client is a separate actor and can outlive the volume.
    // Close it here in case the volume stops before the last reply
    // triggers cleanup in ReleasePendingEvent.
    NTabletPipe::CloseAndForgetClient(SelfId(), PartitionPipeClient);
    TActor::PassAway();
}

void TVolumeActor::OnDetach(const TActorContext& ctx)
{
    LOG_DEBUG(ctx, NKikimrServices::NBS_VOLUME, "OnDetach");
    Die(ctx);
}

void TVolumeActor::OnTabletDead(
    TEvTablet::TEvTabletDead::TPtr& ev,
    const TActorContext& ctx)
{
    Y_UNUSED(ev);
    LOG_DEBUG(ctx, NKikimrServices::NBS_VOLUME, "OnTabletDead");
    Die(ctx);
}

void TVolumeActor::OnActivateExecutor(const TActorContext& ctx)
{
    LOG_INFO(
        ctx,
        NKikimrServices::NBS_VOLUME,
        "OnActivateExecutor: tablet id %lu",
        TabletID());

    ExecuteTx(ctx, CreateTx<TInitSchema>());

    ReportTabletState(ctx);
}

void TVolumeActor::DefaultSignalTabletActive(const TActorContext& ctx)
{
    LOG_DEBUG(ctx, NKikimrServices::NBS_VOLUME, "DefaultSignalTabletActive");
}

void TVolumeActor::ReportTabletState(const TActorContext& ctx)
{
    auto service =
        NNodeWhiteboard::MakeNodeWhiteboardServiceId(SelfId().NodeId());

    auto request =
        std::make_unique<NNodeWhiteboard::TEvWhiteboard::TEvTabletStateUpdate>(
            TabletID(),
            STATE_WORK);

    NYdb::NBS::Send(ctx, service, std::move(request));
}

STFUNC(TVolumeActor::StateWork)
{
    auto ctx = NActors::TActivationContext::AsActorContext();
    LOG_DEBUG(
        ctx,
        NKikimrServices::NBS_VOLUME,
        "Processing event: %s from sender: %lu",
        ev->GetTypeName().data(),
        ev->Sender.LocalId());

    switch (ev->GetTypeRewrite()) {
        HFunc(TEvTabletPipe::TEvServerConnected, HandleServerConnected);
        HFunc(TEvTabletPipe::TEvServerDisconnected, HandleServerDisconnected);
        HFunc(TEvTabletPipe::TEvServerDestroyed, HandleServerDestroyed);

        HFunc(TEvTabletPipe::TEvClientConnected, HandleClientConnected);
        HFunc(TEvTabletPipe::TEvClientDestroyed, HandleClientDestroyed);

        HFunc(
            NKikimr::TEvBlockStore::TEvUpdateVolumeConfig,
            HandleUpdateVolumeConfig);
        HFunc(
            NKikimr::TEvBlockStore::TEvUpdateVolumeConfigResponse,
            HandleUpdateVolumeConfigResponse);

        HFunc(
            TNbs1Service::TEvStatVolumeResponse,
            HandlePartitionStatVolumeResponse);
        SFunc(TEvRetryVolumeMetadata, RequestVolumeMetadata);

        HFunc(
            NNbs1CompatApi::NBlockStore::TEvService::TEvStatVolumeRequest,
            HandleStatVolume);
        HFunc(
            NNbs1CompatApi::NBlockStore::TEvVolume::TEvWaitReadyRequest,
            HandleWaitReady);

        HFunc(TNbs1Volume::TEvAddClientRequest, HandleAddClient);
        HFunc(TNbs1Volume::TEvRemoveClientRequest, HandleRemoveClient);

        HFunc(TNbs1Service::TEvReadBlocksRequest, HandleReadBlocks);
        HFunc(TNbs1Service::TEvWriteBlocksRequest, HandleWriteBlocks);
        HFunc(TNbs1Service::TEvZeroBlocksRequest, HandleZeroBlocks);

        default:
            if (!HandleDefaultEvents(ev, SelfId())) {
                LOG_DEBUG_S(
                    ctx,
                    NKikimrServices::NBS_VOLUME,
                    "Unhandled event type: " << ev->GetTypeRewrite()
                                             << " event: " << ev->ToString());
            }
            break;
    }
}

bool TVolumeActor::RemoveClientPipe(const TActorId& pipe)
{
    const bool removed = ClientPipes.erase(pipe) != 0;
    if (removed && ClientPipes.empty()) {
        RegisteredClientId.clear();
    }

    return removed;
}

void TVolumeActor::HandleServerConnected(
    const TEvTabletPipe::TEvServerConnected::TPtr& ev,
    const TActorContext& ctx)
{
    const auto* msg = ev->Get();

    LOG_DEBUG(
        ctx,
        NKikimrServices::NBS_VOLUME,
        "Pipe client %s server %s connected to volume",
        ToString(msg->ClientId).c_str(),
        ToString(msg->ServerId).c_str());
}

void TVolumeActor::HandleServerDisconnected(
    const TEvTabletPipe::TEvServerDisconnected::TPtr& ev,
    const TActorContext& ctx)
{
    const auto* msg = ev->Get();

    RemoveClientPipe(msg->ServerId);

    LOG_DEBUG(
        ctx,
        NKikimrServices::NBS_VOLUME,
        "Pipe client %s server %s disconnected from volume",
        ToString(msg->ClientId).c_str(),
        ToString(msg->ServerId).c_str());
}

void TVolumeActor::HandleServerDestroyed(
    const TEvTabletPipe::TEvServerDestroyed::TPtr& ev,
    const TActorContext& ctx)
{
    const auto* msg = ev->Get();

    RemoveClientPipe(msg->ServerId);

    LOG_INFO(
        ctx,
        NKikimrServices::NBS_VOLUME,
        "Pipe client %s server %s got destroyed for volume",
        ToString(msg->ClientId).c_str(),
        ToString(msg->ServerId).c_str());
}

void TVolumeActor::HandleClientConnected(
    const TEvTabletPipe::TEvClientConnected::TPtr& ev,
    const TActorContext& ctx)
{
    const auto* msg = ev->Get();
    if (msg->Status == NKikimrProto::OK) {
        return;
    }

    ResendPendingEventsToPartition(ctx, msg->ClientId);
}

void TVolumeActor::HandleClientDestroyed(
    const TEvTabletPipe::TEvClientDestroyed::TPtr& ev,
    const TActorContext& ctx)
{
    ResendPendingEventsToPartition(ctx, ev->Get()->ClientId);
}

ui64 TVolumeActor::SendPendingEventToPartition(
    const TActorContext& ctx,
    ui64 partitionTabletId,
    std::unique_ptr<IEventBase> event)
{
    TAllocChunkSerializer serializer;
    Y_ABORT_UNLESS(event->SerializeToArcadiaStream(&serializer));

    TPendingEvent pendingEvent{
        .EventType = event->Type(),
        .Data = serializer.Release(event->CreateSerializationInfo(false)),
    };

    if (PartitionTabletId == 0) {
        PartitionTabletId = partitionTabletId;
    } else {
        Y_ABORT_UNLESS(PartitionTabletId == partitionTabletId);
    }

    const ui64 pendingEventId = NextPendingEventId++;
    const auto& stored =
        PendingEvents.emplace(pendingEventId, std::move(pendingEvent))
            .first->second;

    if (!PartitionPipeClient) {
        OpenPartitionPipe(ctx);
    }

    NTabletPipe::SendData(
        ctx,
        PartitionPipeClient,
        stored.EventType,
        stored.Data,
        pendingEventId);
    return pendingEventId;
}

void TVolumeActor::OpenPartitionPipe(const TActorContext& ctx)
{
    NTabletPipe::TClientConfig clientConfig;
    clientConfig.RetryPolicy = NTabletPipe::TClientRetryPolicy::WithRetries();
    PartitionPipeClient = ctx.Register(
        NTabletPipe::CreateClient(ctx.SelfID, PartitionTabletId, clientConfig));
}

void TVolumeActor::ResendPendingEventsToPartition(
    const TActorContext& ctx,
    const TActorId& pipeClient)
{
    if (pipeClient != PartitionPipeClient) {
        LOG_DEBUG_S(
            ctx,
            NKikimrServices::NBS_VOLUME,
            "Ignoring stale partition pipe event"
                << ", tabletId: " << TabletID()
                << ", pipeClient: " << pipeClient);
        return;
    }

    LOG_WARN_S(
        ctx,
        NKikimrServices::NBS_VOLUME,
        "Resending pending events after pipe failure"
            << ", tabletId: " << TabletID() << ", partitionTabletId: "
            << PartitionTabletId << ", pendingEvents: " << PendingEvents.size()
            << ", pipeClient: " << pipeClient);

    NTabletPipe::CloseClient(ctx, PartitionPipeClient);
    PartitionPipeClient = {};

    if (PendingEvents.empty()) {
        return;
    }

    OpenPartitionPipe(ctx);
    for (const auto& [pendingEventId, pendingEvent]: PendingEvents) {
        NTabletPipe::SendData(
            ctx,
            PartitionPipeClient,
            pendingEvent.EventType,
            pendingEvent.Data,
            pendingEventId);
    }
}

void TVolumeActor::ReleasePendingEvent(
    const TActorContext& ctx,
    ui64 pendingEventId)
{
    PendingEvents.erase(pendingEventId);
    if (!PendingEvents.empty() || !PartitionPipeClient) {
        return;
    }

    NTabletPipe::CloseClient(ctx, PartitionPipeClient);
    PartitionPipeClient = {};
}

void TVolumeActor::RequestVolumeMetadata(const TActorContext& ctx)
{
    // At startup only the partition tablet id is known. StatVolume on the
    // partition identifies the disk by the target tablet, without a DiskId.
    auto request = std::make_unique<TNbs1Service::TEvStatVolumeRequest>();
    request->Record.SetNoPartition(true);
    MetadataRequestId =
        SendPendingEventToPartition(ctx, PartitionTabletId, std::move(request));
}

void TVolumeActor::HandlePartitionStatVolumeResponse(
    const TNbs1Service::TEvStatVolumeResponse::TPtr& ev,
    const TActorContext& ctx)
{
    // A reply from the previous pipe may arrive after a resend.
    if (ev->Cookie != MetadataRequestId || !PendingEvents.contains(ev->Cookie))
    {
        return;
    }

    ReleasePendingEvent(ctx, MetadataRequestId);

    const auto& error = ev->Get()->GetError();
    if (GetErrorKind(error) == EErrorKind::ErrorRetriable) {
        // The partition may acknowledge UpdateVolumeConfig before commit.
        ctx.Schedule(
            TDuration::MilliSeconds(100),
            new TEvRetryVolumeMetadata());
        return;
    }

    MetadataRequestId = 0;
    if (HasError(error)) {
        LOG_ERROR_S(
            ctx,
            NKikimrServices::NBS_VOLUME,
            "StatVolume failed for partition " << PartitionTabletId << ": "
                                               << FormatError(error));
        return;
    }

    const auto& volume = ev->Get()->Record.GetVolume();
    if (volume.GetDiskId().empty() || !volume.GetBlockSize() ||
        volume.GetPartitionsCount() != 1 || !volume.GetBlocksCount())
    {
        LOG_ERROR_S(
            ctx,
            NKikimrServices::NBS_VOLUME,
            "Invalid disk metadata from partition " << PartitionTabletId);
        return;
    }

    Volume = volume;
}

void TVolumeActor::HandleUpdateVolumeConfig(
    const NKikimr::TEvBlockStore::TEvUpdateVolumeConfig::TPtr& ev,
    const NActors::TActorContext& ctx)
{
    auto* msg = ev->Get();
    const ui64 txId = msg->Record.GetTxId();

    LOG_INFO_S(
        ctx,
        NKikimrServices::NBS_VOLUME,
        "Handle UpdateVolumeConfig request"
            << ", tabletId: " << TabletID() << ", txId: " << txId
            << ", sender: " << ev->Sender
            << ", partitions: " << msg->Record.PartitionsSize()
            << ", version: " << msg->Record.GetVolumeConfig().GetVersion());

    // Store request info
    auto requestInfo = CreateRequestInfo(
        ev->Sender,
        ev->Cookie,
        MakeIntrusive<NBlockStore::TCallContext>());

    auto [it, inserted] = UpdateVolumeConfigRequests.try_emplace(txId);
    TUpdateVolumeConfigRequest& request = it->second;
    // A repeated TxId is SchemeShard resending after its pipe broke. Reply
    // later to this latest sender and keep the pipe that is already open.
    request.RequestInfo = std::move(requestInfo);
    if (!inserted) {
        LOG_INFO_S(
            ctx,
            NKikimrServices::NBS_VOLUME,
            "Repeated UpdateVolumeConfig for the pending request"
                << ", tabletId: " << TabletID() << ", txId: " << txId
                << ", sender: " << ev->Sender);
        return;
    }

    request.TxId = txId;

    Y_ABORT_UNLESS(msg->Record.GetPartitions().size() == 1);

    const ui64 partitionTabletId = msg->Record.GetPartitions(0).GetTabletId();
    ExecuteTx(
        ctx,
        CreateTx<TStorePartitionTabletId>(
            partitionTabletId,
            std::move(msg->Record)));
}

void TVolumeActor::ForwardUpdateVolumeConfig(
    const NActors::TActorContext& ctx,
    const NKikimrBlockStore::TUpdateVolumeConfig& record)
{
    const ui64 txId = record.GetTxId();
    auto it = UpdateVolumeConfigRequests.find(txId);
    if (it == UpdateVolumeConfigRequests.end()) {
        LOG_WARN_S(
            ctx,
            NKikimrServices::NBS_VOLUME,
            "UpdateVolumeConfig already answered, txId: " << txId);
        return;
    }
    TUpdateVolumeConfigRequest& request = it->second;

    // Forward the event to all partitions
    for (const auto& partition: record.GetPartitions()) {
        ui64 partitionTabletId = partition.GetTabletId();

        LOG_INFO_S(
            ctx,
            NKikimrServices::NBS_VOLUME,
            "Forwarding UpdateVolumeConfig to partition"
                << ", partitionId: " << partition.GetPartitionId()
                << ", tabletId: " << partitionTabletId);

        auto event =
            std::make_unique<NKikimr::TEvBlockStore::TEvUpdateVolumeConfig>();
        event->Record.CopyFrom(record);
        request.PendingEventId = SendPendingEventToPartition(
            ctx,
            partitionTabletId,
            std::move(event));
    }
}

void TVolumeActor::HandleUpdateVolumeConfigResponse(
    const NKikimr::TEvBlockStore::TEvUpdateVolumeConfigResponse::TPtr& ev,
    const NActors::TActorContext& ctx)
{
    const auto* msg = ev->Get();
    const ui64 txId = msg->Record.GetTxId();
    const ui64 partitionTabletId = msg->Record.GetOrigin();

    LOG_INFO_S(
        ctx,
        NKikimrServices::NBS_VOLUME,
        "Handle UpdateVolumeConfigResponse"
            << ", tabletId: " << TabletID() << ", txId: " << txId
            << ", partitionTabletId: " << partitionTabletId
            << ", status: " << static_cast<int>(msg->Record.GetStatus()));

    auto it = UpdateVolumeConfigRequests.find(txId);
    if (it == UpdateVolumeConfigRequests.end()) {
        LOG_WARN_S(
            ctx,
            NKikimrServices::NBS_VOLUME,
            "Received UpdateVolumeConfigResponse for unknown txId" << ", txId: "
                                                                   << txId);
        return;
    }

    TUpdateVolumeConfigRequest& request = it->second;

    // Reuse the open pipe before releasing the configuration request.
    if (msg->Record.GetStatus() == NKikimrBlockStore::OK && !Volume &&
        !MetadataRequestId)
    {
        RequestVolumeMetadata(ctx);
    }

    ReleasePendingEvent(ctx, request.PendingEventId);

    // Send response to original sender
    auto response = std::make_unique<
        NKikimr::TEvBlockStore::TEvUpdateVolumeConfigResponse>();
    response->Record.SetTxId(txId);
    response->Record.SetOrigin(TabletID());
    response->Record.SetStatus(msg->Record.GetStatus());

    LOG_INFO_S(
        ctx,
        NKikimrServices::NBS_VOLUME,
        "Sending UpdateVolumeConfig response"
            << ", tabletId: " << TabletID() << ", txId: " << txId
            << ", status: " << static_cast<int>(msg->Record.GetStatus()));

    NYdb::NBS::Reply(ctx, *request.RequestInfo, std::move(response));

    // Cleanup request
    UpdateVolumeConfigRequests.erase(it);
}

NProto::TError TVolumeActor::CheckVolume(const TString& diskId) const
{
    if (diskId.empty()) {
        return MakeError(E_ARGUMENT, "DiskId is required");
    }

    if (!Volume) {
        return MakeError(E_REJECTED, "NBS2 volume metadata is not ready");
    }

    if (diskId != Volume->GetDiskId()) {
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
        *response->Record.MutableVolume() = *Volume;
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
        *response->Record.MutableVolume() = *Volume;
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

    if (!HasError(error) && !RegisteredClientId.empty() &&
        RegisteredClientId != clientId)
    {
        error = MakeError(
            E_BS_MOUNT_CONFLICT,
            "NBS2 volume has another registered client");
    }

    auto response = std::make_unique<TNbs1Volume::TEvAddClientResponse>(error);
    if (!HasError(error)) {
        RegisteredClientId = clientId;

        // The pipe server remains in Recipient after forwarding to the tablet.
        ClientPipes.insert(ev->Recipient);

        response->Record.SetTabletId(TabletID());
        response->Record.SetClientId(clientId);
        response->Record.SetTabletHost(FQDNHostName());
        *response->Record.MutableVolume() = *Volume;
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
            "NBS2 volume tablet I/O is not connected to the partition "
            "backend")));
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
            "NBS2 volume tablet I/O is not connected to the partition "
            "backend")));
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
            "NBS2 volume tablet I/O is not connected to the partition "
            "backend")));
}

}   // namespace NYdb::NBS::NStorage
