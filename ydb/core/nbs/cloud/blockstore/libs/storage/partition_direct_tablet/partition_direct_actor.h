#pragma once

#include "part_counters.h"

#include <ydb/core/nbs/cloud/blockstore/config/public.h>
#include <ydb/core/nbs/cloud/blockstore/libs/storage/api/service.h>
#include <ydb/core/nbs/cloud/blockstore/libs/storage/core/tablet.h>
#include <ydb/core/nbs/cloud/blockstore/libs/storage/model/disk_description.h>
#include <ydb/core/nbs/cloud/blockstore/libs/storage/model/log_title.h>
#include <ydb/core/nbs/cloud/blockstore/libs/storage/partition_direct/direct_block_group.h>
#include <ydb/core/nbs/cloud/blockstore/libs/storage/partition_direct/model/host.h>
#include <ydb/core/nbs/cloud/blockstore/libs/storage/partition_direct/mon_page/mon_model.h>
#include <ydb/core/nbs/cloud/blockstore/libs/storage/partition_direct/partition_direct_events_private.h>
#include <ydb/core/nbs/cloud/blockstore/libs/storage/partition_direct/session/events.h>
#include <ydb/core/nbs/cloud/blockstore/libs/storage/partition_direct/session/public.h>
#include <ydb/core/nbs/cloud/blockstore/libs/storage/partition_direct_tablet/model/touched_vchunks.h>
#include <ydb/core/nbs/cloud/blockstore/libs/storage/storage_transport/public.h>

#include <ydb/core/nbs/cloud/storage/core/libs/common/error.h>
#include <ydb/core/nbs/cloud/storage/core/libs/coroutine/executor_pool.h>

#include <ydb/core/base/tablet_pipe.h>
#include <ydb/core/blobstorage/base/blobstorage_events.h>
#include <ydb/core/blockstore/core/blockstore.h>
#include <ydb/core/engine/minikql/flat_local_tx_factory.h>
#include <ydb/core/mind/bscontroller/types.h>
#include <ydb/core/nbs/nbs1_compat_api/cloud/blockstore/libs/storage/api/service.h>
#include <ydb/core/protos/blockstore_config.pb.h>
#include <ydb/core/tablet_flat/tablet_flat_executed.h>

#include <ydb/library/actors/core/mon.h>
#include <ydb/library/services/services.pb.h>

#include <util/generic/hash.h>
#include <util/generic/ptr.h>

#include <optional>

namespace NYdb::NBS::NBlockStore::NStorage::NPartitionDirect {

////////////////////////////////////////////////////////////////////////////////

class TPartitionActor
    : public NKikimr::NTabletFlatExecutor::TTabletActor<
          NActors::TActor<TPartitionActor>>
    , public TTabletBase<TPartitionActor>
{
    using TDirectBlockGroupsConnections =
        ::NYdb::NBS::PartitionDirect::NProto::TDirectBlockGroupsConnections;

    enum EState
    {
        STATE_BOOT,
        STATE_INIT,
        STATE_WORK,
        STATE_ZOMBIE,
        STATE_MAX,
    };

private:
    TLogTitle LogTitle;
    TDiskDescription DiskDescription;
    TStorageConfigPtr StorageConfig;
    NKikimrBlockStore::TVolumeConfig VolumeConfig;

    NActors::TActorId BscProxy;

    // Which operation sent a BSC request. The reply carries the cookie back.
    enum class EBscRequest
    {
        // First bulk allocation that creates the direct block groups.
        InitialAllocation,
        // Add one host to an existing direct block group.
        AddHost,
        // Remove one host from an existing direct block group.
        RemoveHost,
    };

    // Cookie on the next BSC request.
    ui64 NextBscCookie = 1;
    // BSC requests waiting for a reply, by cookie. Up to two: the proxy
    // rejects a second send with TRYLATER while the first is still in flight.
    THashMap<ui64, EBscRequest> BscRequestsInFlight;

    NActors::TActorId LoadActorAdapter;
    bool DDiskBlockGroupAllocated = false;
    TFastPathServicePtr FastPathService;
    TPartitionSessionPtr Session;
    // A queued Ready event must not republish metadata after backend shutdown.
    bool FrontendRegistrationClosed = false;

    TDirectBlockGroupsConnections DirectBlockGroupsConnections;

    struct TDeleteWaiter
    {
        NActors::TActorId Sender;
        ui64 Cookie = 0;
    };

    TVector<TDeleteWaiter> InflightDeleteRequests;
    NActors::TActorId CleanupActor;
    THashMap<NActors::TActorId, std::pair<ui32, TString>> PBufferRetirements;

    struct TAddHostInFlight
    {
        size_t DirectBlockGroupId = 0;
        ui32 LiveHostCount = 0;
        ui32 DBGConnectionsConfigGeneration = 0;
        std::optional<TString> WaitingForPBuffer;
    };

    // At most one add-host runs at a time across the whole partition.
    std::optional<TAddHostInFlight> AddHostInFlight;

    struct TRemoveHostInFlight
    {
        size_t DirectBlockGroupId = 0;
        NKikimrBlobStorage::NDDisk::TDDiskId DDiskId;
        NKikimrBlobStorage::NDDisk::TDDiskId PBufferId;
        ui32 DBGConnectionsConfigGeneration = 0;
    };

    // At most one remove-host runs at a time; mutually exclusive with
    // AddHostInFlight.
    std::optional<TRemoveHostInFlight> RemoveHostInFlight;

    // Batch persisting of vChunk configs and behind fields. Both kinds of
    // updates share one queue so a combined update cannot overwrite a newer
    // dirty-map state.
    bool ExecutingUpdateVChunkState = false;
    TVector<TPersistResultPromise> ExecutingUpdateVChunkStatePromises;
    TTxPartition::TUpdateVChunkState::TUpdateStateRequests
        PendingUpdateVChunkStateRequests;
    // Persisted vchunk config overrides, keyed by vchunk index.
    TVChunkConfigs VChunkConfigs;

    // A bit is set after its vchunk is touched and is never cleared.
    TTouchedVChunks TouchedVChunks;

public:
    TPartitionActor(
        const NActors::TActorId& tablet,
        NKikimr::TTabletStorageInfo* info);

    ~TPartitionActor() override;

    static constexpr ui32 LogComponent = NKikimrServices::NBS_PARTITION;
    using TCounters = TPartitionCounters;

private:
    void StateInit(TAutoPtr<NActors::IEventHandle>& ev);
    STFUNC(StateWork);
    // Remove tablet and wipe disk
    STFUNC(StateDelete);

    // Sends request through the BSC proxy (created on first use). kind is
    // recorded under a fresh cookie so the reply is delivered to that
    // operation. Skipped in StateDelete.
    void SendToBsc(
        const NActors::TActorContext& ctx,
        EBscRequest kind,
        THolder<NActors::IEventBase> request);

    // Poison the BSC proxy and drop the id. Outstanding BSC cookies are
    // forgotten, so replies already on the way are dropped as unknown. No-op
    // on the proxy if it was never created.
    void StopBscProxy(const NActors::TActorContext& ctx);

    // Common handlers in different states
    void HandleCommonEvents(TAutoPtr<NActors::IEventHandle>& ev);

    void PassAway() override;

    // The tablet's own monitoring page, reached via the standard tablet page's
    // "App" link. The base class passes a null event to ask whether that link
    // should appear - it always should.
    bool OnRenderAppHtmlPage(
        NActors::NMon::TEvRemoteHttpInfo::TPtr ev,
        const NActors::TActorContext& ctx) override;

    void OnDetach(const NActors::TActorContext& ctx) override;
    void OnTabletDead(
        NKikimr::TEvTablet::TEvTabletDead::TPtr& ev,
        const NActors::TActorContext& ctx) override;
    void OnActivateExecutor(const NActors::TActorContext& ctx) override;
    void DefaultSignalTabletActive(const NActors::TActorContext& ctx) override;

    void CleanupResources(const NActors::TActorContext& ctx);
    void UnregisterFrontendVolume(const NActors::TActorContext& ctx);
    void DetachEndpointAddDie(const NActors::TActorContext& ctx);

    void HandleConnect(
        NKikimr::TEvTabletPipe::TEvClientConnected::TPtr& ev,
        const NActors::TActorContext& ctx);
    void HandleDisconnect(
        NKikimr::TEvTabletPipe::TEvClientDestroyed::TPtr& ev,
        const NActors::TActorContext& ctx);

    void HandleServerConnected(
        const NKikimr::TEvTabletPipe::TEvServerConnected::TPtr& ev,
        const NActors::TActorContext& ctx);
    void HandleServerDisconnected(
        const NKikimr::TEvTabletPipe::TEvServerDisconnected::TPtr& ev,
        const NActors::TActorContext& ctx);
    void HandleServerDestroyed(
        const NKikimr::TEvTabletPipe::TEvServerDestroyed::TPtr& ev,
        const NActors::TActorContext& ctx);

    // Publish volume identity without changing the tablet health state.
    void ReportDiskId(const NActors::TActorContext& ctx);

    void AllocateDDiskBlockGroup(const NActors::TActorContext& ctx);

    [[nodiscard]] std::unique_ptr<
        NKikimr::TEvBlobStorage::TEvControllerAllocateDDiskBlockGroup>
    MakeAllocateDDiskBlockGroupRequest() const;

    // Delivers a BSC reply to the operation that sent the request, found by
    // cookie. A reply whose cookie is not outstanding is logged and dropped.
    void HandleControllerAllocateDDiskBlockGroupResult(
        const NKikimr::TEvBlobStorage::
            TEvControllerAllocateDDiskBlockGroupResult::TPtr& ev,
        const NActors::TActorContext& ctx);

    // Sets up the group from the first (bulk) allocation response. Ignores a
    // later one from a repeated request.
    void HandleInitialAllocationResult(
        const NKikimr::TEvBlobStorage::
            TEvControllerAllocateDDiskBlockGroupResult::TPtr& ev,
        const NActors::TActorContext& ctx);

    // Applies a single add-host allocation response: validate, append the new
    // connection, and persist it via TAddHostToDBG.
    void HandleAddHostAllocationResult(
        const NKikimr::TEvBlobStorage::
            TEvControllerAllocateDDiskBlockGroupResult::TPtr& ev,
        const NActors::TActorContext& ctx);

    void StartPBufferRetirement(
        const NActors::TActorContext& ctx,
        ui32 dbgId,
        const TString& pbufferId);
    void HandlePBufferRetired(
        const TEvPartitionDirectPrivate::TEvPBufferRetired::TPtr& ev,
        const NActors::TActorContext& ctx);

    // Sends the in-flight remove's deletion to BSController.
    void SendRemoveHostRequest(const NActors::TActorContext& ctx);

    // Applies the deletion response; NOT_FOUND means already applied.
    void HandleRemoveHostAllocationResult(
        const NKikimr::TEvBlobStorage::
            TEvControllerAllocateDDiskBlockGroupResult::TPtr& ev,
        const NActors::TActorContext& ctx);

    void HandleGetLoadActorAdapterActorId(
        const NYdb::NBS::NBlockStore::TEvService::
            TEvGetLoadActorAdapterActorIdRequest::TPtr& ev,
        const NActors::TActorContext& ctx);

    // Replies to the volume with the outcome of its UpdateVolumeConfig request.
    // The volume matches the reply against TxId and Origin; without them it
    // drops the reply as belonging to an unknown transaction and never
    // completes the request.
    void ReplyUpdateVolumeConfig(
        const NActors::TActorContext& ctx,
        const NKikimr::TEvBlockStore::TEvUpdateVolumeConfig::TPtr& ev,
        NKikimrBlockStore::EStatus status);

    void HandleUpdateVolumeConfig(
        const NKikimr::TEvBlockStore::TEvUpdateVolumeConfig::TPtr& ev,
        const NActors::TActorContext& ctx);

    // Answers NBS1 StatVolume from the stored VolumeConfig. Volume gets
    // DiskId, BlockSize, BlocksCount (partition 0), StorageMediaKind,
    // ConfigVersion (VolumeConfig.Version), and ProjectId, FolderId, CloudId
    // when the config has them. Clients stays empty. Before VolumeConfig is
    // known (PartitionsSize() == 0): E_REJECTED, "volume config is not
    // loaded". NoPartition is ignored: the reply never waits for IO
    // readiness. The reply keeps the request cookie.
    void HandleStatVolume(
        const NNbs1CompatApi::NBlockStore::TEvService::TEvStatVolumeRequest::
            TPtr& ev,
        const NActors::TActorContext& ctx);

    void HandleUpdateVChunkConfig(
        const TEvPartitionDirectPrivate::TEvUpdateVChunkConfig::TPtr& ev,
        const NActors::TActorContext& ctx);

    // Mount/unmount mutate the session only on the partition actor thread.
    void HandleMountSession(
        const TEvPartitionSession::TEvMount::TPtr& ev,
        const NActors::TActorContext& ctx);
    void HandleUnmountSession(
        const TEvPartitionSession::TEvUnmount::TPtr& ev,
        const NActors::TActorContext& ctx);

    void HandleUpdateDirtyMapState(
        const TEvPartitionDirectPrivate::TEvUpdateDirtyMapState::TPtr& ev,
        const NActors::TActorContext& ctx);

    void EnqueueUpdateVChunkState(
        TTxPartition::TUpdateVChunkState::TUpdateStateRequest request,
        const NActors::TActorContext& ctx);

    void HandleSetVChunkTouched(
        const TEvPartitionDirectPrivate::TEvSetVChunkTouched::TPtr& ev,
        const NActors::TActorContext& ctx);

    void HandleFastPathServiceReady(
        const TEvPartitionDirectPrivate::TEvFastPathServiceReady::TPtr& ev,
        const NActors::TActorContext& ctx);

    void HandleRenderMonPage(
        const TEvPartitionDirectPrivate::TEvRenderMonPage::TPtr& ev,
        const NActors::TActorContext& ctx);

    void HandleFastPathServiceShutdown(
        const TEvPartitionDirectPrivate::TEvFastPathServiceShutdown::TPtr& ev,
        const NActors::TActorContext& ctx);

    void HandleFastPathServiceStopped(
        const TEvPartitionDirectPrivate::TEvFastPathServiceStopped::TPtr& ev,
        const NActors::TActorContext& ctx);

    void HandlePoisonByBlockedGeneration(
        const TEvPartitionDirectPrivate::TEvPoison::TPtr& ev,
        const NActors::TActorContext& ctx);

    void HandleAddHostToDBG(
        const TEvPartitionDirectPrivate::TEvAddHostToDBG::TPtr& ev,
        const NActors::TActorContext& ctx);

    void HandlePersistHostHealth(
        const TEvPartitionDirectPrivate::TEvPersistHostHealth::TPtr& ev,
        const NActors::TActorContext& ctx);

    void HandleDeletePartition(
        const NYdb::NBS::NBlockStore::TEvService::TEvDeletePartitionRequest::
            TPtr& ev,
        const NActors::TActorContext& ctx);

    void StartPartitionTeardown(const NActors::TActorContext& ctx);

    void HandleFastPathServiceStoppedDuringDelete(
        const TEvPartitionDirectPrivate::TEvFastPathServiceStopped::TPtr& ev,
        const NActors::TActorContext& ctx);

    void StartCleanupActor(
        const NActors::TActorContext& ctx,
        TDirectBlockGroupsConnections connections);

    void HandlePartitionCleanupCompleted(
        const TEvPartitionDirectPrivate::TEvPartitionCleanupCompleted::TPtr& ev,
        const NActors::TActorContext& ctx);

    void HandleAllocateResultDuringDelete(
        const NKikimr::TEvBlobStorage::
            TEvControllerAllocateDDiskBlockGroupResult::TPtr& ev,
        const NActors::TActorContext& ctx);

    void HandleUpdateVolumeConfigDuringDelete(
        const NKikimr::TEvBlockStore::TEvUpdateVolumeConfig::TPtr& ev,
        const NActors::TActorContext& ctx);

    // StatVolume during delete: E_REJECTED, "partition is being deleted".
    // The reply keeps the request cookie and does not wait for IO readiness.
    void HandleStatVolumeDuringDelete(
        const NNbs1CompatApi::NBlockStore::TEvService::TEvStatVolumeRequest::
            TPtr& ev,
        const NActors::TActorContext& ctx);

    void HandleUpdateVChunkConfigDuringDelete(
        const TEvPartitionDirectPrivate::TEvUpdateVChunkConfig::TPtr& ev,
        const NActors::TActorContext& ctx);

    void HandleUpdateDirtyMapStateDuringDelete(
        const TEvPartitionDirectPrivate::TEvUpdateDirtyMapState::TPtr& ev,
        const NActors::TActorContext& ctx);

    void HandleSetVChunkTouchedDuringDelete(
        const TEvPartitionDirectPrivate::TEvSetVChunkTouched::TPtr& ev,
        const NActors::TActorContext& ctx);

    void HandleFastPathServiceShutdownDuringDelete(
        const TEvPartitionDirectPrivate::TEvFastPathServiceShutdown::TPtr& ev,
        const NActors::TActorContext& ctx);

    void HandleAddHostToDBGDuringDelete(
        const TEvPartitionDirectPrivate::TEvAddHostToDBG::TPtr& ev,
        const NActors::TActorContext& ctx);

    void HandlePersistHostHealthDuringDelete(
        const TEvPartitionDirectPrivate::TEvPersistHostHealth::TPtr& ev,
        const NActors::TActorContext& ctx);

    void HandleRemoveHostFromDBGDuringDelete(
        const TEvPartitionDirectPrivate::TEvRemoveHostFromDBG::TPtr& ev,
        const NActors::TActorContext& ctx);

    void ReplyToDeleteWaiters(
        const NActors::TActorContext& ctx,
        const NProto::TError& error);

    void FinishDelete(const NActors::TActorContext& ctx);

    // Rejects (logs + notifies the DBG) and returns false if the AddHost
    // request is invalid; true if it may proceed.
    bool ValidateAddHostToDBGRequest(
        const NActors::TActorContext& ctx,
        size_t dbgId,
        ui32 dbgConnectionsConfigGeneration);
    void RejectAddHost(
        const NActors::TActorContext& ctx,
        size_t dbgId,
        const TString& message);
    void SendAllocateDDiskForAddHost(
        const NActors::TActorContext& ctx,
        size_t dbgId);

    void HandleRemoveHostFromDBG(
        const TEvPartitionDirectPrivate::TEvRemoveHostFromDBG::TPtr& ev,
        const NActors::TActorContext& ctx);

    bool ValidateRemoveHostFromDBGRequest(
        const NActors::TActorContext& ctx,
        size_t dbgId,
        size_t hostIndex,
        ui32 dbgConnectionsConfigGeneration);

    void RejectRemoveHost(
        const NActors::TActorContext& ctx,
        size_t dbgId,
        size_t hostIndex,
        const TString& message);

    // Mon-page related methods.
    [[nodiscard]] TTabletInfo MakeMonTabletInfo() const;

    [[nodiscard]] TString GetSocketPath() const;

    TFastPathServicePtr CreateFastPathService(
        const TVChunkConfigs& vChunkConfigs,
        const TDirtyMapStateProtos& dirtyMapStates);

    void Start(
        const NActors::TActorContext& ctx,
        TDirectBlockGroupsConnections directBlockGroupsConnections,
        const TVChunkConfigs& vChunkConfigs,
        const TDirtyMapStateProtos& dirtyMapStates);

    BLOCKSTORE_PARTITION_TRANSACTIONS(
        BLOCKSTORE_IMPLEMENT_TRANSACTION,
        TTxPartition)
};

////////////////////////////////////////////////////////////////////////////////

struct TAllocationResponse
{
    NProto::TError Error;
    const NKikimrBlobStorage::TEvControllerAllocateDDiskBlockGroupResult::
        TDirectBlockGroup* Group = nullptr;
};

[[nodiscard]] TAllocationResponse ValidateAllocationResponse(
    const NKikimr::TEvBlobStorage::TEvControllerAllocateDDiskBlockGroupResult&
        msg,
    size_t dbgId,
    size_t expectedHostCount);

// Hosts that are not marked RemovedFromBSC.
[[nodiscard]] size_t LiveHostCount(
    const ::NYdb::NBS::PartitionDirect::NProto::TDirectBlockGroupConnections&
        connections);

}   // namespace NYdb::NBS::NBlockStore::NStorage::NPartitionDirect
