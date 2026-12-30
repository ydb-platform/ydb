#include "sys_view.h"
#include "group_geometry_info.h"
#include "storage_stats_calculator.h"
#include "group_layout_checker.h"

#include <ydb/core/base/feature_flags.h>
#include <ydb/core/base/counters.h>
#include <ydb/core/blobstorage/base/utility.h>
#include <ydb/core/blobstorage/pdisk/blobstorage_pdisk_util_space_color.h>

#include <ydb/core/protos/whiteboard_flags.pb.h>
#include <ydb/core/protos/whiteboard_disk_states.pb.h>

namespace NKikimr::NBsController {

using namespace NSysView;

TPDiskId TransformKey(const NKikimrSysView::TPDiskKey& key) {
    return TPDiskId(key.GetNodeId(), key.GetPDiskId());
}

void FillKey(NKikimrSysView::TPDiskKey* key, const TPDiskId& id) {
    key->SetNodeId(id.NodeId);
    key->SetPDiskId(id.PDiskId);
}

TVSlotId TransformKey(const NKikimrSysView::TVSlotKey& key) {
    return TVSlotId(key.GetNodeId(), key.GetPDiskId(), key.GetVSlotId());
}

void FillKey(NKikimrSysView::TVSlotKey* key, const TVSlotId& id) {
    key->SetNodeId(id.NodeId);
    key->SetPDiskId(id.PDiskId);
    key->SetVSlotId(id.VSlotId);
}

TGroupId TransformKey(const NKikimrSysView::TGroupKey& key) {
    return TGroupId::FromProto(&key, &NKikimrSysView::TGroupKey::GetGroupId);
}

void FillKey(NKikimrSysView::TGroupKey* key, const TGroupId& id) {
    key->SetGroupId(id.GetRawId());
}

TBoxStoragePoolId TransformKey(const NKikimrSysView::TStoragePoolKey& key) {
    return std::make_tuple(key.GetBoxId(), key.GetStoragePoolId());
}

void FillKey(NKikimrSysView::TStoragePoolKey* key, const TBoxStoragePoolId& id) {
    key->SetBoxId(std::get<0>(id));
    key->SetStoragePoolId(std::get<1>(id));
}

void CalculateGroupUsageStats(NKikimrSysView::TGroupInfo *info, const std::vector<TGroupDiskInfo>& disks,
        TBlobStorageGroupType type, ui32 groupSizeInUnits) {
    if (disks.empty()) {
        return;
    }
    ui64 allocatedSize = 0;
    std::optional<ui64> totalSize;
    for (const TGroupDiskInfo& disk : disks) {
        const auto& metrics = *disk.VDiskMetrics;
        if (metrics.HasAllocatedSize()) {
            allocatedSize = Max(allocatedSize, metrics.GetAllocatedSize());
        }

        const auto& pdiskMetrics = *disk.PDiskMetrics;
        ui64 slotSize = 0;
        if (pdiskMetrics.HasEnforcedDynamicSlotSize()) {
            slotSize = pdiskMetrics.GetEnforcedDynamicSlotSize();
        } else if (disk.ExpectedSlotSize) {
            slotSize = disk.ExpectedSlotSize;
        } else if (pdiskMetrics.GetTotalSize() && disk.ExpectedSlotCount) {
            slotSize = pdiskMetrics.GetTotalSize() / disk.ExpectedSlotCount;
        }

        slotSize = TPDiskConfig::GetOwnerQuota(
            slotSize, groupSizeInUnits, pdiskMetrics.GetSlotSizeInUnits(), disk.ExpectedSlotSize,
            pdiskMetrics.HasUserChunkPoolSize() ? std::make_optional(pdiskMetrics.GetUserChunkPoolSize()) : std::nullopt);
        if (slotSize || (disk.ExpectedSlotSize && pdiskMetrics.HasUserChunkPoolSize())) {
            totalSize = Min(totalSize.value_or(Max<ui64>()), slotSize);
        }
    }
    const unsigned __int128 scaledTotalSize = TBlobStorageController::TGroupInfo::ScaleGroupResource(totalSize.value_or(0), disks.size(), type);
    const unsigned __int128 scaledAllocatedSize = TBlobStorageController::TGroupInfo::ScaleGroupResource(allocatedSize, disks.size(), type);
    const unsigned __int128 scaledAvailableSize = scaledAllocatedSize < scaledTotalSize ? scaledTotalSize - scaledAllocatedSize : 0;
    info->SetAllocatedSize(static_cast<ui64>(Min<unsigned __int128>(scaledAllocatedSize, Max<ui64>())));
    info->SetAvailableSize(static_cast<ui64>(Min<unsigned __int128>(scaledAvailableSize, Max<ui64>())));
}

class TSystemViewsCollector : public TActorBootstrapped<TSystemViewsCollector> {
    TControllerSystemViewsState State;
    std::map<TPDiskId, const NKikimrSysView::TPDiskInfo*> PDiskIndex;
    std::map<TVSlotId, const NKikimrSysView::TVSlotInfo*> VSlotIndex;
    std::map<TGroupId, const NKikimrSysView::TGroupInfo*> GroupIndex;
    std::map<TBoxStoragePoolId, const NKikimrSysView::TStoragePoolInfo*> StoragePoolIndex;
    THostRecordMap HostRecords;
    ui32 GroupReserveMin = 0;
    ui32 GroupReservePart = 0;
    ::NMonitoring::TDynamicCounterPtr Counters;
    std::unordered_set<std::tuple<TString>> PDiskFilterCounters;
    std::unordered_set<std::tuple<TString, TString>> ErasureCounters;

    std::vector<NKikimrSysView::TStorageStatsEntry> StorageStats;
    TActorId StorageStatsCalculatorId;
    bool InitialCalculation = true;
    bool StorageStatsCalculationPending = false;
    static constexpr TDuration StorageStatsUpdatePeriod = TDuration::Minutes(10);

public:
    static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
        return NKikimrServices::TActivity::BSC_SYSTEM_VIEWS_COLLECTOR;
    }

    TSystemViewsCollector(::NMonitoring::TDynamicCounterPtr counters)
        : Counters(std::move(counters))
    {}

    ~TSystemViewsCollector() {
        Counters->RemoveSubgroup("subsystem", "storage_stats");
    }

    void Bootstrap(const TActorContext&) {
        Become(&TThis::StateWork);
    }

    STRICT_STFUNC(StateWork,
        hFunc(TEvControllerUpdateSystemViews, Handle);
        hFunc(TEvSysView::TEvGetPDisksRequest, Handle);
        hFunc(TEvSysView::TEvGetVSlotsRequest, Handle);
        hFunc(TEvSysView::TEvGetGroupsRequest, Handle);
        hFunc(TEvSysView::TEvGetStoragePoolsRequest, Handle);
        hFunc(TEvSysView::TEvGetStorageStatsRequest, Handle);
        hFunc(TEvCalculateStorageStatsRequest, Handle);
        hFunc(TEvCalculateStorageStatsResponse, Handle);
        cFunc(TEvents::TSystem::Poison, PassAway);
    )

    void Handle(TEvControllerUpdateSystemViews::TPtr& ev) {
        auto *msg = ev->Get();
        auto& newState = msg->State;

        // Recalculate promptly when a PDisk, a group or a storage pool is added or removed, so that a cluster
        // that is being set up or extended does not show stale stats until the periodic recalculation.
        // Changes within existing entities, such as metrics or statuses, wait for the periodic recalculation.
        // So do VSlot changes on their own: the slots of a new group arrive together with the group, and a slot
        // that moves between PDisks affects the stats too little to recalculate for.
        bool entitiesChanged = Merge(State.PDisks, newState.PDisks, msg->DeletedPDisks, PDiskIndex);
        Merge(State.VSlots, newState.VSlots, msg->DeletedVSlots, VSlotIndex);
        entitiesChanged |= Merge(State.Groups, newState.Groups, msg->DeletedGroups, GroupIndex);
        entitiesChanged |= Merge(State.StoragePools, newState.StoragePools, msg->DeletedStoragePools, StoragePoolIndex);
        HostRecords = std::move(msg->HostRecords);
        GroupReserveMin = msg->GroupReserveMin;
        GroupReservePart = msg->GroupReservePart;

        if (HostRecords && (InitialCalculation || entitiesChanged)) {
            // Empty collections are valid, so the first calculation does not wait for them to be filled.
            if (InitialCalculation) {
                InitialCalculation = false;
                Schedule(StorageStatsUpdatePeriod, NActors::NewEvent<TEvCalculateStorageStatsRequest>());
            }
            RunStorageStatsCalculator();
        }
    }

    void PassAway() override {
        if (StorageStatsCalculatorId) {
            TActivationContext::Send(new IEventHandle(TEvents::TSystem::Poison, 0, StorageStatsCalculatorId, {}, nullptr, 0));
        }

        TActorBootstrapped::PassAway();
    }

    // Returns true if the number of entities has changed. Sizes are compared instead of tracking keys because
    // static entities are reported as deleted and added in the same update. An update that adds and removes
    // the same number of entities is not detected and is left to the periodic recalculation.
    template<typename TDest, typename TSrc, typename TDeleted, typename TIndex>
    bool Merge(TDest& dest, TSrc& src, const TDeleted& deleted, TIndex& index) {
        const size_t sizeBefore = dest.size();
        for (const auto& key : deleted) {
            dest.erase(key);
            index.erase(key);
        }
        for (auto& [key, value] : src) {
            dest.erase(key);
            index[key] = &value;
        }
        dest.merge(std::move(src));

#ifndef NDEBUG
        for (const auto& [key, value] : dest) {
            Y_DEBUG_ABORT_UNLESS(index.contains(key) && index[key] == &value);
        }
        Y_DEBUG_ABORT_UNLESS(index.size() == dest.size());
#endif
        return dest.size() != sizeBefore;
    }

    template <typename TResponse, typename TRequest, typename TIndex>
    THolder<TResponse> BuildResponse(const TRequest& record, const TIndex& index) {
        auto response = MakeHolder<TResponse>();

        auto begin = index.begin();
        auto end = index.end();

        if (record.HasFrom()) {
            auto from = TransformKey(record.GetFrom());
            begin = index.lower_bound(from);
            if (begin != index.end() && begin->first == from && record.HasInclusiveFrom() && !record.GetInclusiveFrom()) {
                ++begin;
            }
        }

        if (record.HasTo()) {
            auto to = TransformKey(record.GetTo());
            end = index.lower_bound(to);
            if (end != index.end() && end->first == to && record.GetInclusiveTo()) {
                ++end;
            }
        }

        for (; begin != index.end(); ++begin) {
            if (end != index.end() && !(begin->first < end->first)) {
                break;
            }
            auto* entry = response->Record.AddEntries();
            FillKey(entry->MutableKey(), begin->first);
            entry->MutableInfo()->CopyFrom(*begin->second);
        }

        return response;
    }

    void Handle(TEvSysView::TEvGetPDisksRequest::TPtr& ev) {
        Send(ev->Sender, BuildResponse<TEvSysView::TEvGetPDisksResponse>(ev->Get()->Record, PDiskIndex).Release());
    }

    void Handle(TEvSysView::TEvGetVSlotsRequest::TPtr& ev) {
        const auto& request = ev->Get()->Record;
        auto response = BuildResponse<TEvSysView::TEvGetVSlotsResponse>(request, VSlotIndex);
        if (request.GetIncludeDDiskPoolNames()) {
            for (auto& entry : *response->Record.MutableEntries()) {
                auto* slot = entry.MutableInfo();
                if (!slot->GetDDisk()) {
                    continue;
                }
                const auto group = GroupIndex.find(TGroupId::FromValue(slot->GetGroupId()));
                if (group == GroupIndex.end()) {
                    continue;
                }
                const TBoxStoragePoolId poolId(group->second->GetBoxId(), group->second->GetStoragePoolId());
                if (const auto pool = StoragePoolIndex.find(poolId); pool != StoragePoolIndex.end() && pool->second->HasName()) {
                    slot->SetStoragePoolName(pool->second->GetName());
                }
            }
        }
        Send(ev->Sender, response.Release());
    }

    void Handle(TEvSysView::TEvGetGroupsRequest::TPtr& ev) {
        Send(ev->Sender, BuildResponse<TEvSysView::TEvGetGroupsResponse>(ev->Get()->Record, GroupIndex).Release());
    }

    void Handle(TEvSysView::TEvGetStoragePoolsRequest::TPtr& ev) {
        Send(ev->Sender, BuildResponse<TEvSysView::TEvGetStoragePoolsResponse>(ev->Get()->Record, StoragePoolIndex).Release());
    }

    void Handle(TEvSysView::TEvGetStorageStatsRequest::TPtr& ev) {
        auto response = std::make_unique<TEvSysView::TEvGetStorageStatsResponse>();
        auto& r = response->Record;
        for (const auto& item : StorageStats) {
            auto *e = r.AddEntries();
            e->CopyFrom(item);
        }
        Send(ev->Sender, response.release());
    }

    void Handle(TEvCalculateStorageStatsRequest::TPtr&) {
        // A calculation in progress works on a copy of the state taken when it started, which may be stale by now,
        // so RunStorageStatsCalculator() requests a rerun right after it. The request is a flag: however many
        // ticks and updates arrive meanwhile, there is at most one calculation running and one pending.
        RunStorageStatsCalculator();
        Schedule(StorageStatsUpdatePeriod, NActors::NewEvent<TEvCalculateStorageStatsRequest>());
    }

    void RunStorageStatsCalculator() {
        if (!HostRecords) {
            return; // The calculator needs host records to place PDisks; the periodic recalculation retries.
        }
        if (StorageStatsCalculatorId) {
            StorageStatsCalculationPending = true;
            return;
        }

        auto& ctx = TActivationContext::AsActorContext();
        auto actor = CreateStorageStatsCoroCalculator(
            State,
            HostRecords,
            GroupReserveMin,
            GroupReservePart);

        StorageStatsCalculatorId = RunInBatchPool(ctx, actor.release());
    }

    void Handle(TEvCalculateStorageStatsResponse::TPtr& ev) {
        auto& response = *(ev->Get());
        StorageStats = std::move(response.StorageStats);
        UpdateStorageStatsCounters(StorageStats);
        StorageStatsCalculatorId = TActorId();
        if (std::exchange(StorageStatsCalculationPending, false)) {
            RunStorageStatsCalculator();
        }
    }

    void UpdateStorageStatsCounters(const std::vector<NKikimrSysView::TStorageStatsEntry>& storageStats) {
        auto pdiskFilterCountersToDelete = std::exchange(PDiskFilterCounters, {});
        auto erasureCountersToDelete = std::exchange(ErasureCounters, {});

        for (const auto& entry : storageStats) {
            auto g = Counters->GetSubgroup("subsystem", "storage_stats");

            PDiskFilterCounters.emplace(entry.GetPDiskFilter());
            pdiskFilterCountersToDelete.erase({entry.GetPDiskFilter()});
            auto pdiskFilterGroup = g->GetSubgroup("pdiskFilter", entry.GetPDiskFilter());

            ErasureCounters.emplace(entry.GetPDiskFilter(), entry.GetErasureSpecies());
            erasureCountersToDelete.erase({entry.GetPDiskFilter(), entry.GetErasureSpecies()});
            auto erasureGroup = pdiskFilterGroup->GetSubgroup("erasureSpecies", entry.GetErasureSpecies());

            erasureGroup->GetCounter("CurrentGroupsCreated")->Set(entry.GetCurrentGroupsCreated());
            erasureGroup->GetCounter("CurrentAllocatedSize")->Set(entry.GetCurrentAllocatedSize());
            erasureGroup->GetCounter("CurrentAvailableSize")->Set(entry.GetCurrentAvailableSize());
            erasureGroup->GetCounter("AvailableGroupsToCreate")->Set(entry.GetAvailableGroupsToCreate());
            erasureGroup->GetCounter("AvailableSizeToCreate")->Set(entry.GetAvailableSizeToCreate());
            erasureGroup->GetCounter("ImmediateGroupsToCreate")->Set(entry.HasImmediateGroupsToCreate()
                    ? entry.GetImmediateGroupsToCreate() : 0);
            erasureGroup->GetCounter("ImmediateSizeToCreate")->Set(entry.HasImmediateSizeToCreate()
                    ? entry.GetImmediateSizeToCreate() : 0);
        }

        // remove no longer present entries
        for (const auto& item : erasureCountersToDelete) {
            Counters
                ->GetSubgroup("subsystem", "storage_stats")
                ->GetSubgroup("pdiskFilter", std::get<0>(item))
                ->RemoveSubgroup("erasureSpecies", std::get<1>(item));
        }

        for (const auto& item : pdiskFilterCountersToDelete) {
            Counters
                ->GetSubgroup("subsystem", "storage_stats")
                ->RemoveSubgroup("pdiskFilter", std::get<0>(item));
        }
    }
};

IActor* CreateSystemViewsCollector(::NMonitoring::TDynamicCounterPtr counters) {
    return new TSystemViewsCollector(std::move(counters));
}

IActor* TBlobStorageController::CreateSystemViewsCollector() {
    return NBsController::CreateSystemViewsCollector(GetServiceCounters(AppData()->Counters, "storage_pool_stat"));
}

void TBlobStorageController::ForwardToSystemViewsCollector(STATEFN_SIG) {
    if (ev->GetTypeRewrite() == TEvSysView::EvGetStoragePoolsRequest &&
            ev->Get<TEvSysView::TEvGetStoragePoolsRequest>()->Record.GetNbsDiscoveryOnly()) {
        auto response = std::make_unique<TEvSysView::TEvGetStoragePoolsResponse>();
        response->Record.SetHasDDiskPools(std::ranges::any_of(StoragePools, [](const auto& entry) {
            return entry.second.DDisk;
        }));
        Send(ev->Sender, response.release(), 0, ev->Cookie);
        return;
    }
    TActivationContext::Forward(ev, SystemViewsCollectorId);
}

void TBlobStorageController::Handle(TEvPrivate::TEvUpdateSystemViews::TPtr& ev) {
    UpdateSystemViews();
    if (ev->Get()->Periodic) {
        ScheduleSystemViewsUpdate();
    } else {
        SystemViewsUpdateRequested = false;
    }
}

void TBlobStorageController::ScheduleSystemViewsUpdate() {
    Schedule(UpdateSystemViewsPeriod, NActors::NewEvent<TEvPrivate::TEvUpdateSystemViews>(true));
}

void TBlobStorageController::RequestSystemViewsUpdate() {
    if (!std::exchange(SystemViewsUpdateRequested, true)) {
        Send(SelfId(), NActors::NewEvent<TEvPrivate::TEvUpdateSystemViews>(false));
    }
}

void CopyInfo(NKikimrSysView::TPDiskInfo* info, const THolder<TBlobStorageController::TPDiskInfo>& pDiskInfo,
        const TBlobStorageController::TGroupInfo::TGroupFinder& /*finder*/, const TBridgeInfo* /*bridgeInfo*/) {
    TPDiskCategory category(pDiskInfo->Kind);
    info->SetType(category.TypeStrShort());
    info->SetKind(category.Kind());
    info->SetCategory(category);
    info->SetPath(pDiskInfo->Path);
    info->SetGuid(pDiskInfo->Guid);
    info->SetBoxId(pDiskInfo->BoxId);
    if (pDiskInfo->SharedWithOs) {
        info->SetSharedWithOs(*pDiskInfo->SharedWithOs);
    }
    if (pDiskInfo->ReadCentric) {
        info->SetReadCentric(*pDiskInfo->ReadCentric);
    }
    info->SetAvailableSize(pDiskInfo->Metrics.GetAvailableSize());
    info->SetTotalSize(pDiskInfo->Metrics.GetTotalSize());
    if (auto s = pDiskInfo->Metrics.GetState(); pDiskInfo->Operational || s != NKikimrBlobStorage::TPDiskState::Normal) {
        info->SetState(NKikimrBlobStorage::TPDiskState::E_Name(s));
    }
    info->SetStatusV2(NKikimrBlobStorage::EDriveStatus_Name(pDiskInfo->Status));
    if (pDiskInfo->StatusTimestamp != TInstant::Zero()) {
        info->SetStatusChangeTimestamp(pDiskInfo->StatusTimestamp.GetValue());
    }
    if (pDiskInfo->Metrics.HasEnforcedDynamicSlotSize()) {
        info->SetEnforcedDynamicSlotSize(pDiskInfo->Metrics.GetEnforcedDynamicSlotSize());
    }
    if (pDiskInfo->Metrics.HasUserChunkPoolSize()) {
        info->SetUserChunkPoolSize(pDiskInfo->Metrics.GetUserChunkPoolSize());
    }
    ui32 expectedSlotCount = 0;
    ui32 slotSizeInUnits = 0;
    pDiskInfo->ExtractInferredPDiskSettings(expectedSlotCount, slotSizeInUnits);
    info->SetExpectedSlotCount(expectedSlotCount);
    info->SetExpectedSlotSize(pDiskInfo->GetEffectiveExpectedSlotSize());
    info->SetNumActiveSlots(pDiskInfo->NumActiveDynamicSlots + pDiskInfo->StaticSlotUsage);
    info->SetStaticSlotUsage(pDiskInfo->StaticSlotUsage);
    info->SetDecommitStatus(NKikimrBlobStorage::EDecommitStatus_Name(pDiskInfo->DecommitStatus));
    info->SetMaintenanceStatus(NKikimrBlobStorage::TMaintenanceStatus::E_Name(pDiskInfo->MaintenanceStatus));
    info->SetSlotSizeInUnits(slotSizeInUnits);
}

void SerializeVSlotInfo(NKikimrSysView::TVSlotInfo *pb, const TVDiskID& vdiskId, const NKikimrBlobStorage::TVDiskMetrics& m,
        std::optional<NKikimrBlobStorage::EVDiskStatus> status, NKikimrBlobStorage::TVDiskKind::EVDiskKind kind,
        bool isBeingDeleted, bool phantomOnly)
{
    pb->SetGroupId(vdiskId.GroupID.GetRawId());
    pb->SetGroupGeneration(vdiskId.GroupGeneration);
    pb->SetFailRealm(vdiskId.FailRealm);
    pb->SetFailDomain(vdiskId.FailDomain);
    pb->SetVDisk(vdiskId.VDisk);
    if (m.HasAllocatedSize()) {
        pb->SetAllocatedSize(m.GetAllocatedSize());
    }
    if (m.HasAvailableSize()) {
        pb->SetAvailableSize(m.GetAvailableSize());
    }
    if (status) {
        // PhantomOnly is still reported, so the real state of the VDisk is visible anyway
        const bool reportAsReady = phantomOnly && AppData()->FeatureFlags.GetReportPhantomsOnlyVDisksAsReady();
        pb->SetStatusV2(NKikimrBlobStorage::EVDiskStatus_Name(reportAsReady ? NKikimrBlobStorage::READY : *status));
    }
    if (m.HasState()) {
        pb->SetState(NKikimrWhiteboard::EVDiskState_Name(m.GetState()));
    }
    if (m.HasReplicated()) {
        pb->SetReplicated(m.GetReplicated());
    }
    if (m.HasDiskSpace()) {
        pb->SetDiskSpace(NKikimrWhiteboard::EFlag_Name(m.GetDiskSpace()));
    }
    if (m.HasIsThrottling()) {
        pb->SetIsThrottling(m.GetIsThrottling());
    }
    if (m.GetThrottlingRate()) {
        pb->SetThrottlingRate(m.GetThrottlingRate());
    }
    pb->SetKind(NKikimrBlobStorage::TVDiskKind::EVDiskKind_Name(kind));
    if (isBeingDeleted) {
        pb->SetIsBeingDeleted(true);
    }
    pb->SetPhantomOnly(phantomOnly);
}

void CopyInfo(NKikimrSysView::TVSlotInfo* info, const THolder<TBlobStorageController::TVSlotInfo>& vSlotInfo,
        const TBlobStorageController::TGroupInfo::TGroupFinder& finder, const TBridgeInfo* /*bridgeInfo*/) {
    SerializeVSlotInfo(info, vSlotInfo->GetVDiskId(), vSlotInfo->Metrics, vSlotInfo->VDiskStatus,
        vSlotInfo->Kind, vSlotInfo->IsBeingDeleted(), vSlotInfo->IsReplicatingWithPhantomsOnly());
    if (const auto* group = finder(vSlotInfo->GroupId)) {
        info->SetDDisk(group->DDisk);
    }
}

static void SetSpaceColor(NKikimrSysView::TGroupInfo *info, TStorageStatusFlags flags) {
    // flags are merged over VDisks of the group, so this is the color of the worst one
    if (const auto color = StatusFlagToValidSpaceColor(flags.Raw)) {
        info->SetSpaceColor(NKikimrBlobStorage::TPDiskSpaceColor::E_Name(*color));
    }
}

void CopyInfo(NKikimrSysView::TGroupInfo* info, const THolder<TBlobStorageController::TGroupInfo>& groupInfo,
        const TBlobStorageController::TGroupInfo::TGroupFinder& finder, const TBridgeInfo *bridgeInfo) {
    info->SetGeneration(groupInfo->Generation);
    info->SetDDisk(groupInfo->DDisk);
    SetSpaceColor(info, groupInfo->StatusFlags);
    info->SetErasureSpeciesV2(TErasureType::ErasureSpeciesName(groupInfo->ErasureSpecies));
    info->SetBoxId(std::get<0>(groupInfo->StoragePoolId));
    info->SetStoragePoolId(std::get<1>(groupInfo->StoragePoolId));
    if (groupInfo->EncryptionMode) {
        info->SetEncryptionMode(*groupInfo->EncryptionMode);
    }
    if (groupInfo->LifeCyclePhase) {
        info->SetLifeCyclePhase(*groupInfo->LifeCyclePhase);
    }

    std::vector<TGroupDiskInfo> disks;
    for (const auto& vslot : groupInfo->VDisksInGroup) {
        disks.push_back({
            &vslot->PDisk->Metrics,
            &vslot->Metrics,
            vslot->PDisk->GetEffectiveExpectedSlotCount(),
            vslot->PDisk->GetEffectiveExpectedSlotSize(),
        });
    }
    CalculateGroupUsageStats(info, disks, TBlobStorageGroupType(groupInfo->ErasureSpecies), groupInfo->GroupSizeInUnits);

    info->SetSeenOperational(groupInfo->SeenOperational);
    const auto& latencyStats = groupInfo->LatencyStats;
    if (latencyStats.PutTabletLog) {
        info->SetPutTabletLogLatency(latencyStats.PutTabletLog->MicroSeconds());
    }
    if (latencyStats.PutUserData) {
        info->SetPutUserDataLatency(latencyStats.PutUserData->MicroSeconds());
    }
    if (latencyStats.GetFast) {
        info->SetGetFastLatency(latencyStats.GetFast->MicroSeconds());
    }

    groupInfo->BridgePileId.CopyToProto(info, &std::decay_t<decltype(*info)>::SetBridgePileId);

    if (groupInfo->BridgeProxyGroupId && !groupInfo->IsInlinePile()) { // inline pile is shown as an ordinary group
        groupInfo->BridgeProxyGroupId->CopyToProto(info, &std::decay_t<decltype(*info)>::SetProxyGroupId);
    }

    info->SetLayoutCorrect(groupInfo->IsLayoutCorrect(finder));
    const auto& status = groupInfo->GetStatus(finder, bridgeInfo);
    info->SetOperatingStatus(NKikimrBlobStorage::TGroupStatus::E_Name(status.OperatingStatus));
    info->SetExpectedStatus(NKikimrBlobStorage::TGroupStatus::E_Name(status.ExpectedStatus));
    info->SetGroupSizeInUnits(groupInfo->GroupSizeInUnits);
}

void CopyInfo(NKikimrSysView::TStoragePoolInfo* info, const TBlobStorageController::TStoragePoolInfo& poolInfo,
        const TBlobStorageController::TGroupInfo::TGroupFinder& /*finder*/, const TBridgeInfo* /*bridgeInfo*/) {
    info->SetName(poolInfo.Name);
    if (poolInfo.Generation) {
        info->SetGeneration(*poolInfo.Generation);
    }
    info->SetErasureSpeciesV2(TErasureType::ErasureSpeciesName(poolInfo.ErasureSpecies));
    info->SetVDiskKindV2(NKikimrBlobStorage::TVDiskKind::EVDiskKind_Name(poolInfo.VDiskKind));
    info->SetKind(poolInfo.Kind);
    info->SetBridgeMode(poolInfo.BridgeMode);
    info->SetNumGroups(poolInfo.NumGroups);
    if (poolInfo.EncryptionMode) {
        info->SetEncryptionMode(*poolInfo.EncryptionMode);
    }
    if (poolInfo.SchemeshardId) {
        info->SetSchemeshardId(*poolInfo.SchemeshardId);
    }
    if (poolInfo.PathItemId) {
        info->SetPathId(*poolInfo.PathItemId);
    }

    // StorageStats groups pools by the effective disk filter, including a dedicated pool's ownership constraint.
    using TPool = TBlobStorageController::TStoragePoolInfo;
    TPool::TPlacementFilters filters = poolInfo.GetPlacementFilters();
    if (poolInfo.BackupPileName) {
        TPool::TPDiskFilters dedicatedFilters;
        for (TPool::TPDiskFilter filter : filters.Configured) {
            NActorsInterconnect::TNodeLocation location;
            if (filter.RequiredLocation) {
                filter.RequiredLocation->Serialize(&location, false);
            }
            location.SetBridgePileName(*poolInfo.BackupPileName);
            filter.SetLocation(TNodeLocation(location).GetSerializedLocation());
            dedicatedFilters.insert(std::move(filter));
        }
        filters.Configured.swap(dedicatedFilters);
    }
    info->SetPDiskFilter(filters.ToString());
    info->SetPDiskFilterData(filters.Serialize());
    info->SetDefaultGroupSizeInUnits(poolInfo.DefaultGroupSizeInUnits);
}

template<typename TDstMap, typename TDeletedSet, typename TSrcMap, typename TChangedSet>
void CopyInfo(TDstMap& dst, TDeletedSet& deleted, const TSrcMap& src, TChangedSet& changed,
        const TBlobStorageController::TGroupInfo::TGroupFinder& finder, const TBridgeInfo *bridgeInfo) {
    for (const auto& key : changed) {
        if (const auto it = src.find(key); it != src.end()) {
            CopyInfo(&dst[key], it->second, finder, bridgeInfo);
        } else {
            deleted.insert(key);
        }
    }
}

void TBlobStorageController::UpdateSystemViews() {
    const TMonotonic now = TActivationContext::Monotonic();
    const TDuration expiration = TDuration::Seconds(15);
    TPoolResourceMap poolResources;
    for (auto& [key, value] : VSlots) {
        if (!value->VDiskStatus && value->VDiskStatusTimestamp + expiration <= now) {
            value->VDiskStatus = NKikimrBlobStorage::ERROR;
            value->OnlyPhantomsRemain = false;
            SysViewChangedVSlots.insert(key);
        }
        if (value->Group && !value->Group->DDisk && IsDynamicGroup(value->GroupId)) {
            TPoolResources& total = poolResources[value->Group->StoragePoolId];
            ++total.Expected;
            const auto& metrics = value->Metrics;
            if (metrics.GetDiskResourceValid()) {
                ++total.Reporting;
                total.DiskResourceAvailable += Min(metrics.GetDiskResourceAvailable(), Max<ui64>() - total.DiskResourceAvailable);
                total.DiskResourceConsumed += Min(metrics.GetDiskResourceConsumed(), Max<ui64>() - total.DiskResourceConsumed);
                total.BurstDurationRatio += Min(metrics.GetBurstDurationRatio(), Max<ui64>() - total.BurstDurationRatio);
            }
        }
    }
    for (const auto& [poolId, pool] : StoragePools) {
        if (pool.DDisk) {
            continue;
        }
        // Include empty pools so removing the last assigned slot publishes zero coverage.
        const TPoolResources& total = poolResources[poolId];
        const auto it = LastPoolResources.find(poolId);
        if (it == LastPoolResources.end() || it->second != total) {
            SysViewChangedStoragePools.insert(poolId);
        }
    }
    LastPoolResources.swap(poolResources);
    for (auto& [key, value] : StaticVSlots) {
        if (!value.VDiskStatus && value.VDiskStatusTimestamp + expiration <= now) {
            value.VDiskStatus = NKikimrBlobStorage::ERROR;
            value.OnlyPhantomsRemain = false;
            SysViewChangedVSlots.insert(key);
        }
        if (SysViewChangedPDisks.contains(key.ComprisingPDiskId())) { // PDisk under static VSlot has been changed
            SysViewChangedVSlots.insert(key);
        }
    }
    for (TVSlotId vslotId : SysViewChangedVSlots) { // changing static VSlot leads to changing group in sys view
        if (const auto it = StaticVSlots.find(vslotId); it != StaticVSlots.end()) {
            SysViewChangedGroups.insert(it->second.VDiskId.GroupID);
        }
    }

    // add bridge proxy groups to update parent groups' status too
    std::vector<TGroupId> groupsToAdd;
    for (TGroupId groupId : SysViewChangedGroups) {
        if (const TGroupInfo *group = FindGroup(groupId)) {
            if (group->BridgeProxyGroupId) {
                groupsToAdd.push_back(*group->BridgeProxyGroupId);
            }
        } else if (const auto it = StaticGroups.find(groupId); it != StaticGroups.end()) {
            if (it->second.Info && it->second.Info->Group && it->second.Info->Group->HasBridgeProxyGroupId()) {
                groupsToAdd.push_back(TGroupId::FromProto(&it->second.Info->Group.value(),
                    &NKikimrBlobStorage::TGroupInfo::GetBridgeProxyGroupId));
            }
        }
    }
    SysViewChangedGroups.insert(groupsToAdd.begin(), groupsToAdd.end());

    if (!SysViewChangedPDisks.empty() || !SysViewChangedVSlots.empty() || !SysViewChangedGroups.empty() ||
            !SysViewChangedStoragePools.empty() || SysViewChangedSettings) {
        auto update = NActors::MakeEventUnique<TEvControllerUpdateSystemViews>();
        update->HostRecords = HostRecords;
        update->GroupReserveMin = GroupReserveMin;
        update->GroupReservePart = GroupReservePart;

        TBlobStorageController::TGroupInfo::TGroupFinder finder = [&](TGroupId groupId) { return FindGroup(groupId); };

        for (const auto& [groupId, group] : GroupMap) {
            if (SysViewChangedGroups.contains(groupId)) {
                if (group->BridgeProxyGroupId) {
                    SysViewChangedGroups.insert(*group->BridgeProxyGroupId);
                }
                if (group->BridgeGroupInfo) {
                    NBridge::ForEachGroupPile(group->BridgeGroupInfo->GetBridgeGroupState(), [&](TBridgePileId,
                            const NKikimrBridge::TGroupState::TPile& pile) {
                        SysViewChangedGroups.insert(TGroupId::FromProto(&pile, &NKikimrBridge::TGroupState::TPile::GetGroupId));
                    });
                }
            }
        }

        auto& state = update->State;
        CopyInfo(state.PDisks, update->DeletedPDisks, PDisks, SysViewChangedPDisks, finder, BridgeInfo.get());
        CopyInfo(state.VSlots, update->DeletedVSlots, VSlots, SysViewChangedVSlots, finder, BridgeInfo.get());
        CopyInfo(state.Groups, update->DeletedGroups, GroupMap, SysViewChangedGroups, finder, BridgeInfo.get());
        CopyInfo(state.StoragePools, update->DeletedStoragePools, StoragePools, SysViewChangedStoragePools, finder,
            BridgeInfo.get());
        for (auto& [poolId, pb] : state.StoragePools) {
            if (const auto it = LastPoolResources.find(poolId); it != LastPoolResources.end()) {
                const TPoolResources& total = it->second;
                pb.SetExpectedVDiskCount(total.Expected);
                pb.SetReportingVDiskCount(total.Reporting);
                if (total.Reporting) {
                    pb.SetDiskResourceAvailable(total.DiskResourceAvailable);
                    pb.SetDiskResourceConsumed(total.DiskResourceConsumed);
                    pb.SetBurstDurationRatio(total.BurstDurationRatio);
                }
            } else {
                pb.SetExpectedVDiskCount(0);
                pb.SetReportingVDiskCount(0);
            }
            if (!pb.GetReportingVDiskCount()) {
                pb.ClearDiskResourceAvailable();
                pb.ClearDiskResourceConsumed();
                pb.ClearBurstDurationRatio();
            }
            if (const auto poolState = DatabaseSpace.GetPoolState(poolId)) {
                if (poolState->BestColor) {
                    pb.SetBestSpaceColor(NKikimrBlobStorage::TPDiskSpaceColor::E_Name(*poolState->BestColor));
                }
                if (poolState->WorstColor) {
                    pb.SetWorstSpaceColor(NKikimrBlobStorage::TPDiskSpaceColor::E_Name(*poolState->WorstColor));
                }
                pb.SetSpaceExhausted(poolState->Exhausted);
            }
        }

        // process static slots and static groups
        for (const auto& [pdiskId, pdisk] : StaticPDisks) {
            if (SysViewChangedPDisks.count(pdiskId) && !FindPDisk(pdiskId)) {
                auto *pb = &state.PDisks[pdiskId];
                TPDiskCategory category(pdisk.Category);
                pb->SetType(category.TypeStrShort());
                pb->SetKind(category.Kind());
                pb->SetCategory(category);
                pb->SetPath(pdisk.Path);
                pb->SetGuid(pdisk.Guid);
                if (pdisk.PDiskMetrics) {
                    pb->SetAvailableSize(pdisk.PDiskMetrics->GetAvailableSize());
                    pb->SetTotalSize(pdisk.PDiskMetrics->GetTotalSize());
                    pb->SetState(NKikimrBlobStorage::TPDiskState::E_Name(pdisk.PDiskMetrics->GetState()));
                    if (pdisk.PDiskMetrics->HasEnforcedDynamicSlotSize()) {
                        pb->SetEnforcedDynamicSlotSize(pdisk.PDiskMetrics->GetEnforcedDynamicSlotSize());
                    }
                    if (pdisk.PDiskMetrics->HasUserChunkPoolSize()) {
                        pb->SetUserChunkPoolSize(pdisk.PDiskMetrics->GetUserChunkPoolSize());
                    }
                }
                pb->SetStatusV2(NKikimrBlobStorage::EDriveStatus_Name(NKikimrBlobStorage::EDriveStatus::ACTIVE));
                pb->SetDecommitStatus(NKikimrBlobStorage::EDecommitStatus_Name(NKikimrBlobStorage::EDecommitStatus::DECOMMIT_NONE));
                pb->SetMaintenanceStatus(NKikimrBlobStorage::TMaintenanceStatus::E_Name(
                        NKikimrBlobStorage::TMaintenanceStatus::NO_REQUEST));

                ui32 expectedSlotCount = 0;
                ui32 slotSizeInUnits = 0;
                pdisk.ExtractInferredPDiskSettings(expectedSlotCount, slotSizeInUnits);

                pb->SetExpectedSlotCount(expectedSlotCount);
                pb->SetExpectedSlotSize(pdisk.GetEffectiveExpectedSlotSize());
                pb->SetSlotSizeInUnits(slotSizeInUnits);
                pb->SetNumActiveSlots(pdisk.StaticSlotUsage);
                pb->SetStaticSlotUsage(pdisk.StaticSlotUsage);
            }
        }
        for (const auto& [vslotId, vslot] : StaticVSlots) {
            if (SysViewChangedVSlots.count(vslotId)) {
                static const NKikimrBlobStorage::TVDiskMetrics zero;
                SerializeVSlotInfo(&state.VSlots[vslotId], vslot.VDiskId, vslot.VDiskMetrics ? *vslot.VDiskMetrics : zero,
                    vslot.VDiskStatus, vslot.VDiskKind, false, vslot.IsReplicatingWithPhantomsOnly());
            }
        }
        TStaticGroupInfo::TStaticGroupFinder staticFinder = [this](TGroupId groupId) {
            const auto it = StaticGroups.find(groupId);
            return it != StaticGroups.end() ? &it->second : nullptr;
        };
        for (auto& [groupId, group] : StaticGroups) {
            group.UpdateStatus(now, this);
            group.UpdateLayoutCorrect(this);
        }
        for (const auto& [groupId, group] : StaticGroups) {
            if (const auto& info = group.Info; info && SysViewChangedGroups.count(groupId)) {
                auto *pb = &state.Groups[groupId];
                pb->SetGeneration(info->GroupGeneration);
                pb->SetEncryptionMode(info->GetEncryptionMode());
                pb->SetLifeCyclePhase(info->GetLifeCyclePhase());
                pb->SetSeenOperational(true);
                pb->SetErasureSpeciesV2(TBlobStorageGroupType::ErasureSpeciesName(info->Type.GetErasure()));

                const NKikimrBlobStorage::TVDiskMetrics zero;
                std::vector<TGroupDiskInfo> disks;
                std::vector<TPDiskId> pdiskIds;
                TStorageStatusFlags statusFlags;
                for (TActorId actorId : info->GetDynamicInfo().ServiceIdForOrderNumber) {
                    const auto& [nodeId, pdiskId, vdiskSlotId] = DecomposeVDiskServiceId(actorId);
                    const TVSlotId vslotId(nodeId, pdiskId, vdiskSlotId);
                    TGroupDiskInfo disk{nullptr, nullptr, 0, 0};
                    if (const auto it = StaticVSlots.find(vslotId); it != StaticVSlots.end()) {
                        disk.VDiskMetrics = it->second.VDiskMetrics ? &*it->second.VDiskMetrics : &zero;
                        if (disk.VDiskMetrics->HasStatusFlags() &&
                                (info->IsInNormalState() || info->IsFailRealmIncluded(it->second.VDiskId.FailRealm))) {
                            statusFlags.Merge(disk.VDiskMetrics->GetStatusFlags());
                        }
                    }
                    if (const auto it = PDisks.find(vslotId.ComprisingPDiskId()); it != PDisks.end()) {
                        disk.PDiskMetrics = &it->second->Metrics;
                        disk.ExpectedSlotCount = it->second->GetEffectiveExpectedSlotCount();
                        disk.ExpectedSlotSize = it->second->GetEffectiveExpectedSlotSize();
                    }
                    if (disk.VDiskMetrics && disk.PDiskMetrics) {
                        disks.push_back(std::move(disk));
                    }
                    pdiskIds.emplace_back(nodeId, pdiskId);
                }
                CalculateGroupUsageStats(pb, disks, info->Type.GetErasure(), info->GroupSizeInUnits);
                SetSpaceColor(pb, statusFlags);

                pb->SetLayoutCorrect(group.IsLayoutCorrect(staticFinder));

                const auto& status = group.GetStatus(staticFinder, BridgeInfo.get());
                pb->SetOperatingStatus(NKikimrBlobStorage::TGroupStatus::E_Name(status.OperatingStatus));
                pb->SetExpectedStatus(NKikimrBlobStorage::TGroupStatus::E_Name(status.ExpectedStatus));

                info->GetBridgePileId().CopyToProto(pb, &NKikimrSysView::TGroupInfo::SetBridgePileId);

                if (const auto& proxyGroupId = info->GetBridgeProxyGroupId(); proxyGroupId && !info->IsInlinePile()) {
                    proxyGroupId->CopyToProto(pb, &NKikimrSysView::TGroupInfo::SetProxyGroupId);
                }
            }
        }

        // aggregate allocated/available size for bridged groups
        auto aggr = [&](auto& pb, auto&& ids) {
            for (auto i : ids) {
                TGroupId bridgeGroupId;
                if constexpr (std::is_same_v<decltype(i), TGroupId>) {
                    bridgeGroupId = i;
                } else {
                    bridgeGroupId = TGroupId::FromValue(i);
                }
                if (const auto it = state.Groups.find(bridgeGroupId); it != state.Groups.end()) {
                    if (it->second.HasAllocatedSize()) {
                        pb.SetAllocatedSize(Max<ui64>(pb.HasAllocatedSize() ? pb.GetAllocatedSize() : Min<ui64>(),
                            it->second.GetAllocatedSize()));
                    }
                    if (it->second.HasAvailableSize()) {
                        pb.SetAvailableSize(Min<ui64>(pb.HasAvailableSize() ? pb.GetAvailableSize() : Max<ui64>(),
                            it->second.GetAvailableSize()));
                    }
                }
            }
        };

        for (auto& [groupId, g] : state.Groups) {
            if (const TGroupInfo *group = FindGroup(groupId); group && group->BridgeGroupInfo) {
                std::vector<TGroupId> pileGroupIds;
                NBridge::ForEachGroupPile(group->BridgeGroupInfo->GetBridgeGroupState(), [&](TBridgePileId,
                        const NKikimrBridge::TGroupState::TPile& pile) {
                    pileGroupIds.push_back(TGroupId::FromProto(&pile, &NKikimrBridge::TGroupState::TPile::GetGroupId));
                });
                aggr(g, pileGroupIds);
            } else if (const auto it = StaticGroups.find(groupId); it != StaticGroups.end()) {
                aggr(g, it->second.Info->GetBridgeGroupIds());
            }
        }

        for (auto& [groupId, g] : state.Groups) {
            g.SetBridgeSyncStatus(GetBridgeSyncStatus(groupId));
            if (const auto timestamp = GetBridgeSyncLastProgressTimestamp(groupId)) {
                g.SetBridgeSyncLastProgressTimestamp(timestamp->GetValue());
            }
            if (const auto it = BridgeSyncState.find(groupId); it != BridgeSyncState.end() && it->second.ErrorCount) {
                TBridgeSyncState& state = it->second;
                g.SetBridgeSyncLastError(state.LastError);
                g.SetBridgeSyncLastErrorTimestamp(state.LastErrorTimestamp.GetValue());
                g.SetBridgeSyncFirstErrorTimestamp(state.FirstErrorTimestamp.GetValue());
                g.SetBridgeSyncErrorCount(state.ErrorCount);
            }
            ui64 currentRound = 0;
            if (const auto* pile = FindBridgeSyncPile(groupId, &currentRound)) {
                g.SetBridgeSyncStage(NKikimrBridge::TGroupState::EStage_Name(pile->GetStage()));
                if (pile->GetStage() != NKikimrBridge::TGroupState::SYNCED && pile->GetBecameUnsyncedGeneration() == currentRound) {
                    if (const auto remaining = GetBridgeSyncRemaining(*pile)) {
                        g.SetBridgeSyncRemainingBytes(remaining->Bytes);
                        g.SetBridgeSyncRemainingBytesComplete(remaining->Complete);
                    }
                }
            }
            if (const auto it = TargetGroupToSyncerState.find(groupId); it != TargetGroupToSyncerState.end()) {
                TSyncerState& syncerState = it->second;
                g.SetBridgeSyncCopyBytesPerSecond(syncerState.CopyRate);
                for (const auto& perNodeInfo : syncerState.NodeIds | std::views::values) {
                    if (perNodeInfo.Progress.BytesTotal) {
                        const auto bytesDone = Min(perNodeInfo.Progress.BytesDone, perNodeInfo.Progress.BytesTotal);
                        const double progress = static_cast<double>(bytesDone) / perNodeInfo.Progress.BytesTotal;
                        if (!g.HasBridgeDataSyncProgress() || g.GetBridgeDataSyncProgress() < progress) {
                            g.SetBridgeDataSyncProgress(progress);
                        }
                    }
                    if (perNodeInfo.Progress.BlobsError) {
                        g.SetBridgeDataSyncErrors(true);
                    }
                }
                g.SetBridgeSyncRunning(static_cast<bool>(syncerState.NodeIds));
            }
        }

        SysViewChangedPDisks.clear();
        SysViewChangedVSlots.clear();
        SysViewChangedGroups.clear();
        SysViewChangedStoragePools.clear();
        SysViewChangedSettings = false;

        Send(SystemViewsCollectorId, update.release());
    }
}

} // NKikimr::NBsController
