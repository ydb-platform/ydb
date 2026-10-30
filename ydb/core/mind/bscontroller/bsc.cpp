#include "impl.h"
#include "config.h"
#include "self_heal.h"
#include "sys_view.h"
#include "cluster_balancing.h"
#include "console_interaction.h"
#include "group_geometry_info.h"
#include "group_layout_checker.h"
#include "layout_helpers.h"
#include "util.h"

#include <ydb/core/base/feature_flags.h>
#include <ydb/core/blobstorage/base/data_center_states.h>
#include <ydb/core/blobstorage/base/storage_pool_pile_override.h>
#include <ydb/core/blobstorage/nodewarden/distconf.h>
#include <ydb/core/blobstorage/nodewarden/node_warden_impl.h>
#include <ydb/core/blobstorage/pdisk/blobstorage_pdisk_util_space_color.h>
#include <ydb/core/engine/minikql/flat_local_tx_factory.h>
#include <ydb/core/protos/blobstorage_pdisk_kind.pb.h>
#include <ydb/core/tablet/tablet_counters_protobuf.h>

#include <ydb/library/yaml_config/public/yaml_config.h>

#include <library/cpp/streams/zstd/zstd.h>

#define YDB_LOG_THIS_FILE_COMPONENT BS_CONTROLLER

namespace NKikimr {

TString TGroupID::ToString() const {
    TStringStream str;
    str << "{TGroupID ConfigurationType# ";
    switch (ConfigurationType()) {
        case EGroupConfigurationType::Static: str << "Static"; break;
        case EGroupConfigurationType::Dynamic: str << "Dynamic"; break;
        case EGroupConfigurationType::Virtual: str << "Virtual"; break;
    }
    str << " GroupLocalID# " << GroupLocalID();
    str << "}";
    return str.Str();
}

IActor* CreateFlatBsController(const TActorId &tablet, TTabletStorageInfo *info) {
    return new NBsController::TBlobStorageController(tablet, info);
}

namespace NBsController {

TBlobStorageController::TVSlotInfo::TVSlotInfo(TVSlotId vSlotId, TPDiskInfo *pdisk, TGroupId groupId,
        Table::GroupGeneration::Type groupPrevGeneration, Table::GroupGeneration::Type groupGeneration,
        Table::Category::Type kind, Table::RingIdx::Type ringIdx, Table::FailDomainIdx::Type failDomainIdx,
        Table::VDiskIdx::Type vDiskIdx, Table::Mood::Type mood, TGroupInfo *group,
        TVSlotReadyTimestampQ *vslotReadyTimestampQ, TInstant lastSeenReady, TDuration replicationTime,
        Table::DDiskNumVChunksClaimed::Type ddiskNumVChunksClaimed, Table::PersistentBufferRefs::Type persistentBufferRefs)
    : VSlotId(vSlotId)
    , PDisk(pdisk)
    , GroupId(groupId)
    , GroupPrevGeneration(groupPrevGeneration)
    , GroupGeneration(groupGeneration)
    , Kind(kind)
    , RingIdx(ringIdx)
    , FailDomainIdx(failDomainIdx)
    , VDiskIdx(vDiskIdx)
    , Mood(mood)
    , LastSeenReady(lastSeenReady)
    , ReplicationTime(replicationTime)
    , DDiskNumVChunksClaimed(ddiskNumVChunksClaimed)
    , PersistentBufferRefs(persistentBufferRefs)
    , VSlotReadyTimestampQ(*vslotReadyTimestampQ)
{
    Y_ABORT_UNLESS(pdisk);
    const auto& [it, inserted] = pdisk->VSlotsOnPDisk.emplace(VSlotId.VSlotId, this);
    Y_ABORT_UNLESS(inserted);

    if (!IsBeingDeleted()) {
        if (Mood != TMood::Donor) {
            Y_ABORT_UNLESS(group);
            Group = group;
            group->AddVSlot(this);
        }
        pdisk->NumActiveDynamicSlots += pdisk->GetOwnerWeight(group->GroupSizeInUnits);
    }
}

bool TBlobStorageController::TGroupInfo::CalculateGroupStatus() {
    const TGroupStatus prev = Status;
    Status = {NKikimrBlobStorage::TGroupStatus::FULL, NKikimrBlobStorage::TGroupStatus::FULL};

    // virtual group without working BlobDepot can't serve anything, unless it has physical part; for bridge proxy group
    // the physical part is in its piles, its status is derived from them
    if ((VirtualGroupState == NKikimrBlobStorage::EVirtualGroupState::CREATE_FAILED ||
            VirtualGroupState == NKikimrBlobStorage::EVirtualGroupState::NEW) && VDisksInGroup.empty() &&
            !BridgeGroupInfo) {
        Status.MakeWorst(NKikimrBlobStorage::TGroupStatus::DISINTEGRATED, NKikimrBlobStorage::TGroupStatus::DISINTEGRATED);
    }

    if (VDisksInGroup) {
        TBlobStorageGroupInfo::TGroupVDisks failed(Topology.get());
        TBlobStorageGroupInfo::TGroupVDisks failedByPDisk(Topology.get());
        for (const TVSlotInfo *slot : VDisksInGroup) {
            if (!slot->IsReady) {
                failed |= {Topology.get(), slot->GetShortVDiskId()};
            } else if (!slot->PDisk->HasGoodExpectedStatus()) {
                failedByPDisk |= {Topology.get(), slot->GetShortVDiskId()};
            }
        }
        Status.MakeWorst(DeriveStatus(failed), DeriveStatus(failed | failedByPDisk));
    }

    return Status != prev;
}

void TBlobStorageController::TGroupInfo::CalculateLayoutStatus(TBlobStorageController* self,
        const std::function<TGroupGeometryInfo()>& getGeom) {
    if (VDisksInGroup) {
        NLayoutChecker::TDomainMapper mapper;
        const TGroupGeometryInfo geom = getGeom();
        TGroupMapper::TGroupDefinition group;
        geom.ResizeGroup(group);
        std::unordered_map<TPDiskId, NLayoutChecker::TPDiskLayoutPosition> pdisks;

        for (const TVSlotInfo* slot : VDisksInGroup) {
            const TPDiskId pdiskId = slot->VSlotId.ComprisingPDiskId();
            const TNodeLocation* location = self->HostRecords->FindLocation(pdiskId.NodeId);
            if (!location) {
                self->GroupLayoutsAwaitHostRecords = true;
                return;
            }
            std::optional<TString> diskScope;
            if (slot->PDisk) {
                diskScope = slot->PDisk->DiskScope;
            }
            const TVDiskIdShort vdiskId = slot->GetShortVDiskId();
            group[vdiskId.FailRealm][vdiskId.FailDomain][vdiskId.VDisk] = pdiskId;
            pdisks.emplace(pdiskId, NLayoutChecker::TPDiskLayoutPosition(mapper, *location, diskScope, pdiskId, geom));
        }

        TString error;
        LayoutCorrect = CheckLayoutByGroupDefinition(group, pdisks, geom, self->AllowMultipleRealmsOccupation, error);
    } else {
        LayoutCorrect = true;
    }
}

void TBlobStorageController::UpdateGroupLayoutStatus() {
    GroupLayoutsAwaitHostRecords = false;
    for (const auto& [groupId, group] : GroupMap) {
        group->CalculateLayoutStatus(this, [&] {
            return TGroupGeometryInfo::FromStoragePool(group->Topology->GType,
                GetStoragePoolForPile(group->StoragePoolId, group->BridgePileId));
        });
        SysViewChangedGroups.insert(groupId);
    }
    for (auto& [groupId, group] : StaticGroups) {
        group.UpdateLayoutCorrect(this);
        SysViewChangedGroups.insert(groupId);
    }
}

// A bridged write consumes capacity in every required member. Fold reported depot metrics the
// same way physical members' metrics are folded, regardless of the order of the piles.
static void MergeBackupGroupResources(NKikimrBlobStorage::TGroupMetrics::TGroupParameters& result,
        const NKikimrBlobStorage::TGroupMetrics::TGroupParameters& depot) {
    auto merge = [](auto& to, const auto& from) {
        if (from.HasSpace()) {
            to.SetSpace(to.HasSpace() ? Min(to.GetSpace(), from.GetSpace()) : from.GetSpace());
        }
        if (from.HasIOPS()) {
            to.SetIOPS(to.HasIOPS() ? Min(to.GetIOPS(), from.GetIOPS()) : from.GetIOPS());
        }
        if (from.HasReadThroughput()) {
            to.SetReadThroughput(to.HasReadThroughput() ? Min(to.GetReadThroughput(), from.GetReadThroughput())
                : from.GetReadThroughput());
        }
        if (from.HasWriteThroughput()) {
            to.SetWriteThroughput(to.HasWriteThroughput() ? Min(to.GetWriteThroughput(), from.GetWriteThroughput())
                : from.GetWriteThroughput());
        }
        if (from.HasOccupancy()) {
            to.SetOccupancy(Max(to.GetOccupancy(), from.GetOccupancy()));
        }
    };
    if (depot.HasAssuredResources()) {
        merge(*result.MutableAssuredResources(), depot.GetAssuredResources());
    }
    if (depot.HasCurrentResources()) {
        merge(*result.MutableCurrentResources(), depot.GetCurrentResources());
    }
    if (depot.HasAvailableSize()) {
        result.SetAvailableSize(result.HasAvailableSize() ? Min(result.GetAvailableSize(), depot.GetAvailableSize())
            : depot.GetAvailableSize());
    }
    if (depot.HasAllocatedSize()) {
        result.SetAllocatedSize(Max(result.GetAllocatedSize(), depot.GetAllocatedSize()));
    }
    if (depot.HasSpaceColor()) {
        result.SetSpaceColor(result.HasSpaceColor() ? Max(result.GetSpaceColor(), depot.GetSpaceColor()) : depot.GetSpaceColor());
    }
}

bool TBlobStorageController::TGroupInfo::FillInGroupParameters(NKikimrBlobStorage::TGroupMetrics::TGroupParameters *params,
        TBlobStorageController *self) const {
    if (IsBackupPileMember()) {
        if (!params->HasGroupSizeInUnits()) {
            params->SetGroupSizeInUnits(GroupSizeInUnits);
        }
        if (!GroupMetrics) {
            return false;
        }
        const auto& metrics = GroupMetrics->GetGroupParameters();
        MergeBackupGroupResources(*params, metrics);
        return metrics.HasSpaceColor();
    } else if (GroupMetrics) {
        params->MergeFrom(GroupMetrics->GetGroupParameters());
        return true;
    } else if (BridgeGroupInfo) {
        Y_ABORT_UNLESS(self->BridgeInfo);
        bool res = true;
        NBridge::ForEachGroupPile(BridgeGroupInfo->GetBridgeGroupState(), [&](TBridgePileId,
                const NKikimrBridge::TGroupState::TPile& pile) {
            const auto groupId = TGroupId::FromProto(&pile, &NKikimrBridge::TGroupState::TPile::GetGroupId);
            if (TGroupInfo *groupInfo = self->FindGroup(groupId)) {
                Y_ABORT_UNLESS(groupInfo->BridgePileId);
                const bool available = groupInfo->IsBackupPileMember()
                    ? self->CanRunBackupPileSetup(groupInfo->BridgePileId)
                    : NBridge::PileStateTraits(self->BridgeInfo->GetPile(groupInfo->BridgePileId)->State).AllowsConnection;
                if (!available) {
                    return; // a suspended backup cannot provision new members or report their resources
                }
                res &= groupId == ID
                    ? FillInOwnGroupParameters(params) // inline pile
                    : groupInfo->FillInGroupParameters(params, self);
            } else {
                Y_DEBUG_ABORT();
            }
        });
        return res;
    } else {
        return FillInOwnGroupParameters(params);
    }
}

bool TBlobStorageController::TGroupInfo::FillInOwnGroupParameters(
        NKikimrBlobStorage::TGroupMetrics::TGroupParameters *params) const {
    bool res = true;
    params->SetGroupSizeInUnits(GroupSizeInUnits);
    if (VDisksInGroup.empty()
        || !Topology
        || !Topology->GetTotalVDisksNum()
        || !Topology->GetTotalFailDomainsNum()) {
        return false;
    }
    res &= FillInResources(params->MutableAssuredResources(), true);
    res &= FillInResources(params->MutableCurrentResources(), false);
    res &= FillInVDiskResources(params);
    return res;
}

ui64 TBlobStorageController::TGroupInfo::ScaleGroupResource(ui64 value) const {
    const unsigned __int128 scaled = ScaleGroupResource(value, VDisksInGroup.size(), TBlobStorageGroupType(ErasureSpecies));
    return scaled > Max<ui64>() ? Max<ui64>() : static_cast<ui64>(scaled);
}

unsigned __int128 TBlobStorageController::TGroupInfo::ScaleGroupResource(ui64 value, size_t numVDisks, TBlobStorageGroupType type) {
    return static_cast<unsigned __int128>(value) * numVDisks * type.DataParts() / type.TotalPartCount();
}

bool TBlobStorageController::TGroupInfo::FillInResources(NKikimrBlobStorage::TGroupMetrics::TGroupParameters::TResources *pb,
        bool useExpectedSlotCount) const {
    // count minimum params for each of slots assuming they are shared fairly between all the slots (expected or currently created)
    std::optional<ui64> size;
    std::optional<double> iops;
    std::optional<ui64> readThroughput;
    std::optional<ui64> writeThroughput;
    std::optional<double> occupancy;

    Y_ABORT_UNLESS(Topology);
    TBlobStorageGroupInfo::TGroupVDisks vdisksWithAllMetrics(Topology.get());

    for (const TVSlotInfo *vslot : VDisksInGroup) {
        const TPDiskInfo *pdisk = vslot->PDisk;
        const auto& metrics = pdisk->Metrics;

        const ui32 expectedSlotCount = pdisk->GetEffectiveExpectedSlotCount();
        const ui64 expectedSlotSize = pdisk->GetEffectiveExpectedSlotSize();

        // Fixed quotas are per capacity unit; otherwise use the disk's fair share.
        ui64 baseSlotSize = 0;
        if (metrics.HasEnforcedDynamicSlotSize()) {
            baseSlotSize = metrics.GetEnforcedDynamicSlotSize();
        } else if (expectedSlotSize) {
            baseSlotSize = expectedSlotSize;
        } else if (metrics.GetTotalSize()) {
            const ui32 shareFactor = (useExpectedSlotCount && expectedSlotCount)
                ? expectedSlotCount
                : pdisk->NumActiveDynamicSlots + pdisk->StaticSlotUsage;
            baseSlotSize = metrics.GetTotalSize() / shareFactor;
        }

        const ui64 vdiskSlotSize = TPDiskConfig::GetOwnerQuota(
            baseSlotSize, GroupSizeInUnits, pdisk->SlotSizeInUnits, expectedSlotSize,
            metrics.HasUserChunkPoolSize() ? std::make_optional(metrics.GetUserChunkPoolSize()) : std::nullopt);
        if (vdiskSlotSize || (expectedSlotSize && metrics.HasUserChunkPoolSize())) {
            size = Min(size.value_or(Max<ui64>()), vdiskSlotSize);
        }

        const ui32 shareFactor = (useExpectedSlotCount && expectedSlotCount)
            ? expectedSlotCount
            : pdisk->VSlotsOnPDisk.size() + pdisk->StaticSlotUsage;
        if (metrics.HasMaxIOPS()) {
            iops = Min(iops.value_or(Max<double>()), metrics.GetMaxIOPS() * 100 / shareFactor * 0.01);
        }
        if (metrics.HasMaxReadThroughput()) {
            readThroughput = Min(readThroughput.value_or(Max<ui64>()), metrics.GetMaxReadThroughput() / shareFactor);
        }
        if (metrics.HasMaxWriteThroughput()) {
            writeThroughput = Min(writeThroughput.value_or(Max<ui64>()), metrics.GetMaxWriteThroughput() / shareFactor);
        }
        if (const auto& vm = vslot->Metrics; vm.HasNormalizedOccupancy()) {
            occupancy = Max(occupancy.value_or(0), vm.GetNormalizedOccupancy());
        }

        const bool hasAllMetrics = pdisk->HasFullMetrics() && vslot->Metrics.HasNormalizedOccupancy();
        if (hasAllMetrics) {
            vdisksWithAllMetrics |= {Topology.get(), vslot->GetShortVDiskId()};
        }
    }

    // and recalculate it to the total size of the group according to the erasure
    TBlobStorageGroupType type(ErasureSpecies);
    if (size) {
        pb->SetSpace(Min<ui64>(pb->HasSpace() ? pb->GetSpace() : Max<ui64>(), ScaleGroupResource(*size)));
    }
    if (iops) {
        pb->SetIOPS(Min<double>(pb->HasIOPS() ? pb->GetIOPS() : Max<double>(), *iops * VDisksInGroup.size() / type.TotalPartCount()));
    }
    if (readThroughput) {
        pb->SetReadThroughput(Min<ui64>(pb->HasReadThroughput() ? pb->GetReadThroughput() : Max<ui64>(), ScaleGroupResource(*readThroughput)));
    }
    if (writeThroughput) {
        pb->SetWriteThroughput(Min<ui64>(pb->HasWriteThroughput() ? pb->GetWriteThroughput() : Max<ui64>(), ScaleGroupResource(*writeThroughput)));
    }
    if (occupancy) {
        pb->SetOccupancy(Max<double>(pb->HasOccupancy() ? pb->GetOccupancy() : Min<double>(), *occupancy));
    }

    return TBlobStorageGroupInfo::CheckGeometryQuorumForGroup(vdisksWithAllMetrics);
}

bool TBlobStorageController::TGroupInfo::FillInVDiskResources(NKikimrBlobStorage::TGroupMetrics::TGroupParameters *pb) const {
    Y_ABORT_UNLESS(Topology);
    TBlobStorageGroupInfo::TGroupVDisks vdisksWithAllMetrics(Topology.get());

    for (const TVSlotInfo *vslot : VDisksInGroup) {
        const auto& m = vslot->Metrics;
        if (m.HasAvailableSize()) {
            pb->SetAvailableSize(Min<ui64>(pb->HasAvailableSize() ? pb->GetAvailableSize() : Max<ui64>(), ScaleGroupResource(m.GetAvailableSize())));
        }
        if (m.HasAllocatedSize()) {
            pb->SetAllocatedSize(Max<ui64>(pb->HasAllocatedSize() ? pb->GetAllocatedSize() : 0, ScaleGroupResource(m.GetAllocatedSize())));
        }
        if (m.HasCapacityAlert()) {
            pb->SetSpaceColor(pb->HasSpaceColor() ? Max(pb->GetSpaceColor(), m.GetCapacityAlert()) : m.GetCapacityAlert());
        }

        const bool hasAllMetrics = m.HasAvailableSize() && m.HasAllocatedSize();
        if (hasAllMetrics) {
            vdisksWithAllMetrics |= {Topology.get(), vslot->GetShortVDiskId()};
        }
    }

    return TBlobStorageGroupInfo::CheckGeometryQuorumForGroup(vdisksWithAllMetrics);
}

NKikimrBlobStorage::TGroupStatus::E TBlobStorageController::DeriveStatus(
        const TBlobStorageGroupInfo::TGroupVDisks& failed) {
    if (!failed.GetNumSetItems()) { // all disks of group are operational
        return NKikimrBlobStorage::TGroupStatus::FULL;
    } else if (!TBlobStorageGroupInfo::CheckGeometryFailModelForGroup(failed)) { // fail model exceeded
        return NKikimrBlobStorage::TGroupStatus::DISINTEGRATED;
    } else if (TBlobStorageGroupInfo::IsDegraded(failed)) { // group degraded
        return NKikimrBlobStorage::TGroupStatus::DEGRADED;
    } else if (failed.GetNumSetItems()) { // group partially available, but not degraded
        return NKikimrBlobStorage::TGroupStatus::PARTIAL;
    } else {
        Y_ABORT("unexpected case");
    }
}

void TBlobStorageController::OnActivateExecutor(const TActorContext& ctx) {
    Y_UNUSED(ctx);
    StartConsoleInteraction();

    // create stat processor
    StatProcessorActorId = Register(CreateStatProcessorActor());

    // create system views collector
    SystemViewsCollectorId = Register(CreateSystemViewsCollector());

    Executor()->RegisterExternalTabletCounters(TabletCountersPtr);
    if (!ResponsivenessPinger) {
        ResponsivenessPinger = new TTabletResponsivenessPinger(TabletCounters->Simple()[NBlobStorageController::COUNTER_RESPONSE_TIME_USEC], TDuration::Seconds(1));
        ResponsivenessActorID = RegisterWithSameMailbox(ResponsivenessPinger);
    }

    // create storage pool stats monitor
    StoragePoolStat = std::make_unique<TStoragePoolStat>(GetServiceCounters(AppData()->Counters, "storage_pool_stat"));
    BridgeSyncCounters = std::make_unique<TBridgeSyncCounters>(GetServiceCounters(AppData()->Counters, "bridge"));

    // initiate timer
    ScrubState.HandleTimer();

    // initialize not-ready histograms
    VSlotNotReadyHistogramUpdate();

    // request static group configuration
    Send(MakeBlobStorageNodeWardenID(SelfId().NodeId()), new TEvNodeWardenQueryStorageConfig(true), IEventHandle::FlagTrackDelivery);
}

void TBlobStorageController::Handle(TEvNodeWardenStorageConfig::TPtr ev) {
    const bool isFirstStorageConfig = !StorageConfig;
    Y_DEBUG_ABORT_UNLESS(!isFirstStorageConfig || CurrentStateFunc() == &TThis::StateInit);

    auto prevStorageConfig = std::exchange(StorageConfig, std::move(ev->Get()->Config));
    auto prevBridgeInfo = std::exchange(BridgeInfo, std::move(ev->Get()->BridgeInfo));
    SelfManagementEnabled = ev->Get()->SelfManagementEnabled;

    auto prevStaticPDisks = std::exchange(StaticPDisks, {});
    auto prevStaticVSlots = std::exchange(StaticVSlots, {});
    auto prevStaticGroups = std::exchange(StaticGroups, {});
    StaticStorageMode = NKikimrBridge::STORAGE_MODE_UNSPECIFIED;
    StaticVDiskMap.clear();

    // static entities may go away (e.g. along with the pile removed), so that they are deleted from system views
    for (const auto& [pdiskId, _] : prevStaticPDisks) {
        SysViewChangedPDisks.insert(pdiskId);
    }
    for (const auto& [vslotId, _] : prevStaticVSlots) {
        SysViewChangedVSlots.insert(vslotId);
    }
    for (const auto& [groupId, _] : prevStaticGroups) {
        SysViewChangedGroups.insert(groupId);
    }

    const TMonotonic mono = TActivationContext::Monotonic();

    if (StorageConfig->HasBlobStorageConfig()) {
        const auto& bsConfig = StorageConfig->GetBlobStorageConfig();

        if (bsConfig.HasServiceSet()) {
            const auto& ss = bsConfig.GetServiceSet();
            for (const auto& pdisk : ss.GetPDisks()) {
                const TPDiskId pdiskId(pdisk.GetNodeID(), pdisk.GetPDiskID());
                StaticPDisks.try_emplace(pdiskId, pdisk, prevStaticPDisks);
                SysViewChangedPDisks.insert(pdiskId);
            }
            for (const auto& vslot : ss.GetVDisks()) {
                const auto& location = vslot.GetVDiskLocation();
                const TPDiskId pdiskId(location.GetNodeID(), location.GetPDiskID());
                const TVSlotId vslotId(pdiskId, location.GetVDiskSlotID());
                StaticVSlots.try_emplace(vslotId, vslot, prevStaticVSlots, mono);
                const TVDiskID& vdiskId = VDiskIDFromVDiskID(vslot.GetVDiskID());
                StaticVDiskMap.emplace(vdiskId, vslotId);
                StaticVDiskMap.emplace(TVDiskID(vdiskId.GroupID, 0, vdiskId), vslotId);
                ++StaticPDisks.at(pdiskId).StaticSlotUsage;
                SysViewChangedVSlots.insert(vslotId);
            }
            for (const auto& group : ss.GetGroups()) {
                const auto groupId = TGroupId::FromProto(&group, &NKikimrBlobStorage::TGroupInfo::GetGroupID);
                StaticGroups.try_emplace(groupId, group, prevStaticGroups);
                if (group.HasBridgeGroupState() || !group.HasBridgeProxyGroupId()) {
                    StaticStorageMode = NBridgeStorage::MergeStorageMode(StaticStorageMode, group.HasBridgeGroupState());
                }
                SysViewChangedGroups.insert(groupId);
            }

            // static VDisks may be placed on (or moved away from) PDisks managed by BSC too, as it happens when static
            // group gets its part in the pile being added or its disk reassigned
            for (const auto& [pdiskId, pdisk] : PDisks) {
                const auto it = StaticPDisks.find(pdiskId);
                const ui32 staticSlotUsage = it != StaticPDisks.end() ? it->second.StaticSlotUsage : 0;
                if (pdisk->StaticSlotUsage != staticSlotUsage) {
                    pdisk->StaticSlotUsage = staticSlotUsage;
                    SysViewChangedPDisks.insert(pdiskId);
                }
            }
        } else {
            Y_FAIL("no storage configuration provided");
        }
    }

    // if bridge info has changed, then add any dynamic groups to sys view changed list
    THashSet<TGroupId> groupsToCheck;
    if (BridgeInfo) {
        bool changed = false;
        if (!prevBridgeInfo) {
            changed = true;
        } else {
            changed = prevBridgeInfo->IsImplicit != BridgeInfo->IsImplicit ||
                std::size(prevBridgeInfo->Piles) != std::size(BridgeInfo->Piles); // list of piles has changed
            for (size_t k = 0; !changed && k < std::size(BridgeInfo->Piles); ++k) {
                const auto& pile = BridgeInfo->Piles[k];
                changed = prevBridgeInfo->Piles[k].State != pile.State ||
                    prevBridgeInfo->Piles[k].IsFreeSlot != pile.IsFreeSlot;
                const NKikimrBridge::TClusterStateDetails::TPileSyncState* previousSync = nullptr;
                if (prevStorageConfig) {
                    for (const auto& sync : prevStorageConfig->GetClusterStateDetails().GetPileSyncState()) {
                        if (TBridgePileId::FromProto(&sync,
                                &NKikimrBridge::TClusterStateDetails::TPileSyncState::GetBridgePileId) == pile.BridgePileId) {
                            previousSync = &sync;
                            break;
                        }
                    }
                }
                const auto* currentSync = FindPileSyncState(pile.BridgePileId);
                changed |= bool(previousSync) != bool(currentSync) || (previousSync && currentSync &&
                    previousSync->GetBecameUnsyncedGeneration() != currentSync->GetBecameUnsyncedGeneration());
            }
        }
        if (changed) {
            for (const auto& [groupId, group] : GroupMap) {
                SysViewChangedGroups.insert(groupId);
                if (Loaded && group->IsBackupPileMember() && group->NeedAlter.GetOrElse(false) &&
                        !group->VirtualGroupSetupMachineId && CanRunBackupPileSetup(group->BridgePileId)) {
                    StartVirtualGroupSetupMachine(group.Get());
                }
            }
            for (const auto& [groupId, iter] : GroupToWaitingSelectGroupsItem) {
                groupsToCheck.insert(groupId);
            }
            if (Loaded) {
                UpdateDatabaseSpaceOnPileChanges();
            }
        }
    } else if (prevBridgeInfo) {
        for (const auto& [groupId, group] : GroupMap) {
            SysViewChangedGroups.insert(groupId);
        }
    }

    if (SelfManagementEnabled) {
        // assuming that in autoconfig mode HostRecords are managed by the distconf; we need to apply it here to
        // avoid race with box autoconfiguration and node list change
        SetHostRecords(std::make_shared<THostRecordMap::element_type>(*StorageConfig));
    }

    // switch console interaction state based on new information
    if (Loaded) {
        if (SelfManagementEnabled) {
            ConsoleInteraction->Stop(); // distconf manages the Console
        } else {
            ConsoleInteraction->Start(); // we manage the Console now
        }
    }

    if (Loaded) {
        // Adopt rules before subsequent operations, or defer to the configuration transaction if the catalog changes.
        UpdatePileOverrides();
    }

    if (!isFirstStorageConfig) {
        // this isn't the first configuration change, we just update static groups information in self heal actor now
        PushStaticGroupsToSelfHeal();
    } else if (!SelfManagementEnabled) {
        // this is the first time we get StorageConfig in this instance of BSC; tablet is not yet initialized, and
        // self management is disabled, so we need to query nodes explicitly in the old way: through nameservice and
        // Console tablet, which is the source of truth for this case
        Send(GetNameserviceActorId(), new TEvInterconnect::TEvListNodes(true));
    }

    if (Loaded) {
        ApplyStorageConfig();
        ReconcileDataCenterStates();
    }

    ApplyStaticGroupUpdateForSyncers(prevStaticGroups);
    ScheduleSyncers();
    UpdateWaitingGroups(groupsToCheck);

    if (Loaded && BridgeInfo && (!prevStorageConfig || prevStorageConfig->GetClusterState().GetGeneration() <
            StorageConfig->GetClusterState().GetGeneration())) {
        // cluster state has changed -- we need to recheck groups
        RecheckUnsyncedBridgePiles = true;
        CheckUnsyncedBridgePiles();
    }

    UpdateBackupPileConfigs();
    CheckBridgeConversion();
    CheckBridgePileOperation();
    CheckBridgeGroupModes(); // groups may wait for their piles to get synchronized
}

void TBlobStorageController::Handle(TEvents::TEvUndelivered::TPtr ev) {
    if (ev->Get()->SourceType == TEvNodeWardenQueryStorageConfig::EventType) {
        Y_DEBUG_ABORT_UNLESS(false);
    }
}

bool TBlobStorageController::HostConfigEquals(const THostConfigInfo& left, const NKikimrBlobStorage::TDefineHostConfig& right) const {
    if (left.Name != right.GetName()) {
        return false;
    }

    THashMap<TStringBuf, const THostConfigInfo::TDriveInfo*> driveMap;
    for (const auto& [key, info] : left.Drives) {
        driveMap.emplace(key.Path, &info);
    }

    TMaybe<TString> defaultPDiskConfig;
    if (right.HasDefaultHostPDiskConfig()) {
        const bool success = right.GetDefaultHostPDiskConfig().SerializeToString(&defaultPDiskConfig.ConstructInPlace());
        Y_ABORT_UNLESS(success);
    }

    auto checkDrive = [&](const auto& drive) {
        const auto it = driveMap.find(drive.GetPath());
        if (it == driveMap.end()) {
            return false;
        }

        if (drive.GetType() != it->second->Type ||
                drive.GetSharedWithOs() != it->second->SharedWithOs ||
                drive.GetReadCentric() != it->second->ReadCentric ||
                drive.GetKindName() != it->second->KindName.GetOrElse(TString())) {
            return false;
        }

        ui64 kind = drive.GetKind();
        if (const auto& kindName = drive.GetKindName(); kindName) {
            const auto kindIt = PDiskKinds.find(kindName);
            if (kindIt == PDiskKinds.end() || (kind && kind != kindIt->second.KindId)) {
                return false;
            }
            kind = kindIt->second.KindId;
        }
        if (kind != it->second->Kind) {
            return false;
        }

        std::optional<TString> diskScope;
        if (drive.HasDiskScope()) {
            diskScope = drive.GetDiskScope();
        }
        if (diskScope != it->second->DiskScope) {
            return false;
        }

        TMaybe<TString> pdiskConfig;
        if (drive.HasPDiskConfig()) {
            const bool success = drive.GetPDiskConfig().SerializeToString(&pdiskConfig.ConstructInPlace());
            Y_ABORT_UNLESS(success);
        } else if (!drive.GetKindName()) {
            pdiskConfig = defaultPDiskConfig;
        }
        const auto& source = it->second->KindName ? it->second->SourcePDiskConfig : it->second->PDiskConfig;
        if (pdiskConfig != source) {
            return false;
        }

        driveMap.erase(it);
        return true;
    };

    for (const auto& drive : right.GetDrive()) {
        if (!checkDrive(drive)) {
            return false;
        }
    }

    auto addDrives = [&](const auto& field, NKikimrBlobStorage::EPDiskType type) {
        NKikimrBlobStorage::THostConfigDrive drive;
        drive.SetType(type);
        for (const auto& path : field) {
            if (drive.SetPath(path); !checkDrive(drive)) {
                return false;
            }
        }
        return true;
    };
    if (!addDrives(right.GetRot(), NKikimrBlobStorage::EPDiskType::ROT) ||
            !addDrives(right.GetSsd(), NKikimrBlobStorage::EPDiskType::SSD) ||
            !addDrives(right.GetNvme(), NKikimrBlobStorage::EPDiskType::NVME)) {
        return false;
    }

    return driveMap.empty();
}

void TBlobStorageController::ApplyBscSettings(const NKikimrConfig::TBlobStorageConfig& bsConfig) {
    if (!bsConfig.HasBscSettings()) {
        return;
    }

    auto ev = std::make_unique<TEvBlobStorage::TEvControllerConfigRequest>();
    auto& r = ev->Record;
    auto *request = r.MutableRequest();
    auto* command = request->AddCommand();

    command->MutableUpdateSettings()->CopyFrom(FromBscConfig(bsConfig.GetBscSettings()));

    YDB_LOG_DEBUG("ApplyBSCSettings",
        {"marker", "BSC39"},
        {"request", r});
    Send(SelfId(), ev.release());
}

std::unique_ptr<TEvBlobStorage::TEvControllerConfigRequest> TBlobStorageController::BuildConfigRequestFromStorageConfig(
        const NKikimrBlobStorage::TStorageConfig& storageConfig, const THostRecordMap& hostRecords, bool validationMode) {
    if (Boxes.size() > 1 || !storageConfig.HasBlobStorageConfig()) {
        return nullptr;
    }

    const auto& bsConfig = storageConfig.GetBlobStorageConfig();

    ui64 expectedBoxId = 1;
    std::optional<ui64> generation;
    bool needToDefineBox = true;
    if (!Boxes.empty()) {
        const auto& [boxId, box] = *Boxes.begin();

        expectedBoxId = boxId;
        generation = box.Generation.GetOrElse(1);
        needToDefineBox = false;

        // put all existing hosts of a singular box into the set
        THashSet<std::tuple<TString, ui32, ui64, TMaybe<ui32>>> hosts;
        for (const auto& [key, value] : box.Hosts) {
            hosts.emplace(key.Fqdn, key.IcPort, value.HostConfigId, value.EnforcedNodeId);
        }

        // drop matching entries from the new set
        for (const auto& host : bsConfig.GetDefineBox().GetHost()) {
            const auto& resolved = hostRecords->GetHostId(host.GetEnforcedNodeId());
            Y_ABORT_UNLESS(resolved);
            const auto& [fqdn, port] = *resolved;

            if (!hosts.erase(std::make_tuple(fqdn, port, host.GetHostConfigId(), Nothing()))) {
                needToDefineBox = true;
                break;
            }
        }

        if (!hosts.empty()) {
            needToDefineBox = true;
        }
    }

    auto ev = std::make_unique<TEvBlobStorage::TEvControllerConfigRequest>();
    auto& r = ev->Record;
    auto *request = r.MutableRequest();

    if (validationMode) {
        ev->EnforceHostRecords.emplace(hostRecords);
    }

    for (const auto& pdiskKind : bsConfig.GetPDiskKinds()) {
        const auto it = PDiskKinds.find(pdiskKind.GetName());
        if (it != PDiskKinds.end() && pdiskKind.HasPDiskConfig() == bool(it->second.PDiskConfig)) {
            NKikimrBlobStorage::TPDiskConfig config;
            if (!it->second.PDiskConfig ||
                    (config.ParseFromString(*it->second.PDiskConfig) &&
                     google::protobuf::util::MessageDifferencer::Equals(config, pdiskKind.GetPDiskConfig()))) {
                continue;
            }
        }
        auto* definePDiskKind = request->AddCommand()->MutableDefinePDiskKind();
        definePDiskKind->CopyFrom(pdiskKind);
        if (it != PDiskKinds.end()) {
            definePDiskKind->SetItemConfigGeneration(it->second.Generation.GetOrElse(1));
        }
    }

    for (const auto& hostConfig : bsConfig.GetDefineHostConfig()) {
        const auto it = HostConfigs.find(hostConfig.GetHostConfigId());
        if (it != HostConfigs.end() && HostConfigEquals(it->second, hostConfig)) {
            continue;
        }

        auto *cmd = request->AddCommand();
        auto *defineHostConfig = cmd->MutableDefineHostConfig();
        defineHostConfig->CopyFrom(hostConfig);
        if (it != HostConfigs.end()) {
            defineHostConfig->SetItemConfigGeneration(it->second.Generation.GetOrElse(1));
        }
    }

    if (needToDefineBox) {
        auto *cmd = request->AddCommand();
        auto *defineBox = cmd->MutableDefineBox();
        defineBox->CopyFrom(bsConfig.GetDefineBox());
        defineBox->SetBoxId(expectedBoxId);
        for (auto& host : *defineBox->MutableHost()) {
            const ui32 nodeId = host.GetEnforcedNodeId();
            host.ClearEnforcedNodeId();
            auto *key = host.MutableKey();
            const auto& resolved = hostRecords->GetHostId(nodeId);
            Y_ABORT_UNLESS(resolved);
            const auto& [fqdn, port] = *resolved;
            key->SetFqdn(fqdn);
            key->SetIcPort(port);
        }
        if (generation) {
            defineBox->SetItemConfigGeneration(*generation);
        }
    }

    THashMap<THostConfigId, ui64> unusedHostConfigs;
    for (const auto& [hostConfigId, value] : HostConfigs) {
        unusedHostConfigs.emplace(hostConfigId, value.Generation.GetOrElse(1));
    }
    for (const auto& hostConfig : bsConfig.GetDefineHostConfig()) {
        unusedHostConfigs.erase(hostConfig.GetHostConfigId());
    }
    for (const auto& [hostConfigId, generation] : unusedHostConfigs) {
        auto *cmd = request->AddCommand();
        auto *del = cmd->MutableDeleteHostConfig();
        del->SetHostConfigId(hostConfigId);
        del->SetItemConfigGeneration(generation);
    }

    THashMap<TString, ui64> unusedPDiskKinds;
    for (const auto& [name, kind] : PDiskKinds) {
        unusedPDiskKinds.emplace(name, kind.Generation.GetOrElse(1));
    }
    for (const auto& kind : bsConfig.GetPDiskKinds()) {
        unusedPDiskKinds.erase(kind.GetName());
    }
    for (const auto& [name, generation] : unusedPDiskKinds) {
        auto* del = request->AddCommand()->MutableDeletePDiskKind();
        del->SetName(name);
        del->SetItemConfigGeneration(generation);
    }

    if (validationMode) {
        request->SetRollback(true);
    }

    request->MutableStorageConfig()->PackFrom(storageConfig);

    if (request->CommandSize() || validationMode) {
        return ev;
    }

    return nullptr;
}

void TBlobStorageController::RetryDataCenterStates() {
    DataCenterRetryScheduled = false;
    ReconcileDataCenterStates();
}

void TBlobStorageController::ReconcileDataCenterStates() {
    if (!SelfManagementEnabled || !StorageConfig || !StorageConfig->HasDataCenterStates()) {
        return;
    }
    std::expected<TDataCenterStates, TString> desired = ParseDataCenterStates(StorageConfig->GetDataCenterStates());
    if (!desired || (HasDataCenterPolicy && *desired == DataCenterStates)) {
        return;
    }
    auto request = std::make_unique<TEvBlobStorage::TEvControllerConfigRequest>();
    auto *command = request->Record.MutableRequest()->AddCommand()->MutableDefineDataCenterStates();
    command->MutableDataCenter()->CopyFrom(StorageConfig->GetDataCenterStates().GetDataCenter());
    Send(SelfId(), request.release());
    if (!DataCenterRetryScheduled) {
        DataCenterRetryScheduled = true;
        TActivationContext::Schedule(TDuration::Seconds(5), new IEventHandle(TEvPrivate::EvReconcileDataCenterStates,
            0, SelfId(), {}, nullptr, 0));
    }
}

void TBlobStorageController::ApplyStorageConfig(bool ignoreDistconf) {
    if (!StorageConfig->HasBlobStorageConfig()) {
        return;
    }
    const auto& bsConfig = StorageConfig->GetBlobStorageConfig();

    ApplyBscSettings(bsConfig);

    if (!ignoreDistconf && (!SelfManagementEnabled || !StorageConfig->GetSelfManagementConfig().GetAutomaticBoxManagement())) {
        return; // not expected to be managed by BSC
    }

    if (auto ev = BuildConfigRequestFromStorageConfig(*StorageConfig, HostRecords, false)) {
        YDB_LOG_DEBUG("ApplyStorageConfig",
            {"marker", "BSC14"},
            {"request", ev->Record});
        Send(SelfId(), ev.release());
    }
}

void TBlobStorageController::Handle(TEvBlobStorage::TEvControllerConfigResponse::TPtr ev) {
    if (const auto it = PendingValidationRequests.find(ev->Cookie); it != PendingValidationRequests.end()) {
        auto req = std::move(it->second);
        PendingValidationRequests.erase(it);

        const auto& resp = ev->Get()->Record.GetResponse();
        const bool rollbackSuccess = resp.GetRollbackSuccess();
        TString errorReason;
        if (!rollbackSuccess) {
            TStringStream s;
            s << resp.GetErrorDescription();
            for (const auto& group : resp.GetGroupsGetDegraded()) {
                s << " GroupGetDegraded# " << group;
            }
            for (const auto& group : resp.GetGroupsGetDisintegrated()) {
                s << " GroupGetDisintegrated# " << group;
            }
            for (const auto& group : resp.GetGroupsGetDisintegratedByExpectedStatus()) {
                s << " GroupGetDisintegratedByExpectedStatus# " << group;
            }
            errorReason = s.Str();
        }

        switch (req.Source) {
            case TConfigValidationInfo::ESource::Distconf: {
                auto response = std::make_unique<TEvBlobStorage::TEvControllerDistconfResponse>();
                auto& record = response->Record;

                if (rollbackSuccess) {
                    record.SetStatus(NKikimrBlobStorage::TEvControllerDistconfResponse::OK);
                } else {
                    record.SetStatus(NKikimrBlobStorage::TEvControllerDistconfResponse::Error);
                    record.SetErrorReason(errorReason);
                }

                auto h = std::make_unique<IEventHandle>(req.Sender, SelfId(), response.release(), 0, req.Cookie);
                if (req.InterconnectSession) {
                    h->Rewrite(TEvInterconnect::EvForward, req.InterconnectSession);
                }
                TActivationContext::Send(h.release());
                break;
            }

            case TConfigValidationInfo::ESource::ConsoleInteraction:
                if (!ConsoleInteraction) {
                    YDB_LOG_ERROR("Received console interaction validation response, but ConsoleInteraction is not set",
                        {"marker", "BSC38"});
                    return;
                }
                ConsoleInteraction->ProcessDryRunResponse(rollbackSuccess, std::move(errorReason));
                break;
        }

        return;
    }

    auto& record = ev->Get()->Record;
    auto& response = record.GetResponse();
    YDB_LOG(response.GetSuccess() ? PRI_DEBUG : PRI_ERROR, "TEvControllerConfigResponse",
        {"marker", "BSC15"},
        {"response", response});
}

void TBlobStorageController::Handle(TEvBlobStorage::TEvControllerDistconfRequest::TPtr ev) {
    const auto& record = ev->Get()->Record;
    YDB_LOG_DEBUG("Received TEvControllerDistconfRequest",
        {"marker", "BSC52"},
        {"operation", record.GetOperation()});

    // prepare the response
    auto response = std::make_unique<TEvBlobStorage::TEvControllerDistconfResponse>();
    auto& rr = response->Record;
    auto h = std::make_unique<IEventHandle>(ev->Sender, SelfId(), response.release(), 0, ev->Cookie);
    if (ev->InterconnectSession) {
        h->Rewrite(TEvInterconnect::EvForward, ev->InterconnectSession);
    }

    if (record.GetDedicatedConfigMode() || record.HasCompressedStorageConfig()) {
        rr.SetStatus(NKikimrBlobStorage::TEvControllerDistconfResponse::Error);
        rr.SetErrorReason("Dedicated storage configuration (storage.yaml) is no longer supported");
        TActivationContext::Send(h.release());
        return;
    }

    rr.SetStatus(NKikimrBlobStorage::TEvControllerDistconfResponse::OK);

    std::optional<TString> mainYaml = record.HasCompressedMainConfig()
        ? std::make_optional(NYamlConfig::DecompressYamlString(record.GetCompressedMainConfig()))
        : std::nullopt;

    switch (record.GetOperation()) {
        case NKikimrBlobStorage::TEvControllerDistconfRequest::EnableDistconf:
            if (ConsoleInteraction->RequestIsBeingProcessed()) {
                rr.SetStatus(NKikimrBlobStorage::TEvControllerDistconfResponse::Error);
                rr.SetErrorReason("a request is being processed right now");
            } else {
                if (YamlConfig) {
                    rr.SetCompressedMainConfig(CompressSingleConfig(*YamlConfig));
                    rr.SetExpectedMainConfigVersion(GetVersion(*YamlConfig) + 1);
                }
                ConfigLock.insert(ev->Recipient);
            }
            break;

        case NKikimrBlobStorage::TEvControllerDistconfRequest::DisableDistconf: {
            // commit new configuration to the local database and then reply
            if (!mainYaml) {
                rr.SetStatus(NKikimrBlobStorage::TEvControllerDistconfResponse::Error);
                rr.SetErrorReason("missing main config yaml while disabling distconf");
                break;
            }

            // create full yaml config
            auto metadata = NYamlConfig::GetMainMetadata(*mainYaml);
            const ui64 mainYamlVersion = metadata.Version.value_or(0);
            auto updatedMetadata = metadata;
            updatedMetadata.Version.emplace(mainYamlVersion + 1);
            TYamlConfig yamlConfig(*mainYaml, mainYamlVersion, NYamlConfig::ReplaceMetadata(*mainYaml, updatedMetadata));

            // in dry run mode, skip the actual commit and return success
            if (record.GetDryRun()) {
                rr.SetStatus(NKikimrBlobStorage::TEvControllerDistconfResponse::OK);
                break;
            }

            // commit it
            Execute(CreateTxCommitConfig(std::move(yamlConfig), std::nullopt, std::exchange(h, {}), std::nullopt,
                TAuditLogInfo{record.GetPeerName(), NACLib::TUserToken{record.GetUserToken()}}));
            break;
        }

        case NKikimrBlobStorage::TEvControllerDistconfRequest::ValidateAddBridgePile: {
            const auto pileId = TBridgePileId::FromProto(&record,
                &NKikimrBlobStorage::TEvControllerDistconfRequest::GetBridgePileId);
            NKikimrBlobStorage::TStorageConfig storageConfig;
            if (!BridgeInfo || !BridgeInfo->FindPile(pileId)) {
                rr.SetStatus(NKikimrBlobStorage::TEvControllerDistconfResponse::Error);
                rr.SetErrorReason("unknown pile");
                break;
            } else if (!record.HasStorageConfig() || !record.GetStorageConfig().UnpackTo(&storageConfig)) {
                rr.SetStatus(NKikimrBlobStorage::TEvControllerDistconfResponse::Error);
                rr.SetErrorReason("missing proposed storage config");
                break;
            }
            // the transaction replies when it is done
            Execute(CreateTxValidateAddBridgePile(pileId, std::move(storageConfig), std::exchange(h, {})));
            return;
        }

        case NKikimrBlobStorage::TEvControllerDistconfRequest::ValidateRemoveBridgePile: {
            const auto pileId = TBridgePileId::FromProto(&record,
                &NKikimrBlobStorage::TEvControllerDistconfRequest::GetBridgePileId);
            if (!BridgeInfo || !BridgeInfo->FindPile(pileId)) {
                rr.SetStatus(NKikimrBlobStorage::TEvControllerDistconfResponse::Error);
                rr.SetErrorReason("unknown pile");
                break;
            }
            // the transaction replies when it is done
            Execute(CreateTxValidateRemoveBridgePile(pileId, std::exchange(h, {})));
            return;
        }

        case NKikimrBlobStorage::TEvControllerDistconfRequest::ValidateBridgeRollback: {
            const auto pileId = TBridgePileId::FromProto(&record,
                &NKikimrBlobStorage::TEvControllerDistconfRequest::GetBridgePileId);
            if (!BridgeInfo || !BridgeInfo->FindPile(pileId)) {
                rr.SetStatus(NKikimrBlobStorage::TEvControllerDistconfResponse::Error);
                rr.SetErrorReason("unknown pile");
                break;
            }
            // the transaction replies when it is done
            Execute(CreateTxValidateBridgeRollback(pileId, std::exchange(h, {})));
            return;
        }

        case NKikimrBlobStorage::TEvControllerDistconfRequest::ValidateConfig: {
            if (!mainYaml) {
                rr.SetStatus(NKikimrBlobStorage::TEvControllerDistconfResponse::Error);
                rr.SetErrorReason("missing main config yaml while validating distconf");
                break;
            }

            NKikimrBlobStorage::TStorageConfig storageConfig;
            if (record.HasStorageConfig()) {
                record.GetStorageConfig().UnpackTo(&storageConfig);
            } else {
                try {
                    NKikimrConfig::TAppConfig appConfig = NYaml::Parse(*mainYaml);
                    TString errorReason;
                    if (!NKikimr::NStorage::DeriveStorageConfig(appConfig, &storageConfig, &errorReason)) {
                        rr.SetStatus(NKikimrBlobStorage::TEvControllerDistconfResponse::Error);
                        rr.SetErrorReason("failed to derive storage config: " + errorReason);
                        break;
                    }
                } catch (const std::exception& ex) {
                    rr.SetStatus(NKikimrBlobStorage::TEvControllerDistconfResponse::Error);
                    rr.SetErrorReason(TStringBuilder() << "failed to parse YAML: " << ex.what());
                    break;
                }
            }

            if (auto error = ValidateStoragePoolPileOverrides(storageConfig)) {
                rr.SetStatus(NKikimrBlobStorage::TEvControllerDistconfResponse::Error);
                rr.SetErrorReason(*error);
                break;
            }

            const ui64 cookie = NextValidationCookie++;
            PendingValidationRequests.emplace(cookie, TConfigValidationInfo{
                .Sender = ev->Sender,
                .Cookie = ev->Cookie,
                .InterconnectSession = ev->InterconnectSession,
                .Source = TConfigValidationInfo::ESource::Distconf,
            });

            auto tempHostRecords = std::make_shared<THostRecordMap::element_type>(storageConfig);
            if (auto ev = BuildConfigRequestFromStorageConfig(storageConfig, tempHostRecords, true)) {
                Send(SelfId(), ev.release(), 0, cookie);
                return;
            } else {
                rr.SetStatus(NKikimrBlobStorage::TEvControllerDistconfResponse::OK);
                PendingValidationRequests.erase(cookie);
            }
            break;
        }
    }

    TActivationContext::Send(h.release());
}

void TBlobStorageController::Handle(TEvBlobStorage::TEvControllerUpdateGroupStat::TPtr& ev) {
    TActivationContext::Send(ev->Forward(StatProcessorActorId));
}

void TBlobStorageController::Handle(TEvInterconnect::TEvNodesInfo::TPtr &ev) {
    YDB_LOG_DEBUG("Handle TEvInterconnect::TEvNodesInfo",
        {"marker", "BSC01"});
    SetHostRecords(std::make_shared<THostRecordMap::element_type>(ev->Get()));
}

void TBlobStorageController::SetHostRecords(THostRecordMap hostRecords) {
    if (std::exchange(HostRecords, std::move(hostRecords))) {
        // we already had some host records, so this isn't the first time this function called
        Send(SelfHealId, new TEvPrivate::TEvUpdateHostRecords(HostRecords));
        if (Loaded && GroupLayoutsAwaitHostRecords) {
            UpdateGroupLayoutStatus();
        }
        if (GroupStateActorId && !DataCenterStates.empty()) {
            for (const auto& [groupId, group] : GroupMap) {
                if (group->ErasureSpecies == TErasureType::ErasureMirror3dc) {
                    UpdateGroupStateActor(groupId);
                }
            }
        }
        return;
    }

    // there were no host records, this is the first call, so we must initialize SelfHeal now and start booting tablet
    if (auto *appData = AppData()) {
        if (appData->Icb) {
            EnableSelfHealWithDegraded = std::make_shared<TControlWrapper>(0, 0, 1);
            TControlBoard::RegisterSharedControl(*EnableSelfHealWithDegraded,
                appData->Icb->BlobStorageControllerControls.EnableSelfHealWithDegraded);
        }
    }
    Y_ABORT_UNLESS(!SelfHealId);

    SelfHealSettings = ParseSelfHealSettings(StorageConfig);
    SelfHealId = Register(CreateSelfHealActor());

    ClusterBalancingSettings = ParseClusterBalancingSettings(StorageConfig);
    if (ClusterBalancingSettings.Enable) {
        ClusterBalanceActorId = Register(CreateClusterBalancingActor(SelfId(), ClusterBalancingSettings));
    }

    Execute(CreateTxInitScheme());
}

void TBlobStorageController::IssueInitialGroupContent() {
    auto ev = MakeHolder<TEvControllerNotifyGroupChange>();
    for (const auto& kv : GroupMap) {
        ev->Created.push_back(kv.first);
    }
    Send(StatProcessorActorId, ev.Release());
}

void TBlobStorageController::ValidateInternalState() {
    // here we compare different structures to ensure that the memory state is sane
#ifndef NDEBUG
    for (const auto& [pdiskId, pdisk] : PDisks) {
        ui32 numActiveDynamicSlots = 0;
        for (const auto& [vslotId, vslot] : pdisk->VSlotsOnPDisk) {
            Y_ABORT_UNLESS(vslot == FindVSlot(TVSlotId(pdiskId, vslotId)));
            Y_ABORT_UNLESS(vslot->PDisk == pdisk.Get());
            if (!vslot->IsBeingDeleted()) {
                const TGroupInfo* group = FindGroup(vslot->GroupId);
                Y_ABORT_UNLESS(group);
                numActiveDynamicSlots += pdisk->GetOwnerWeight(group->GroupSizeInUnits);
            }
        }
        Y_ABORT_UNLESS(pdisk->NumActiveDynamicSlots == numActiveDynamicSlots);
    }
    for (const auto& [vslotId, vslot] : VSlots) {
        Y_ABORT_UNLESS(vslot->VSlotId == vslotId);
        Y_ABORT_UNLESS(vslot->PDisk == FindPDisk(vslot->VSlotId.ComprisingPDiskId()));
        const auto it = vslot->PDisk->VSlotsOnPDisk.find(vslotId.VSlotId);
        Y_ABORT_UNLESS(it != vslot->PDisk->VSlotsOnPDisk.end());
        Y_ABORT_UNLESS(it->second == vslot.Get());
        const TGroupInfo *group = FindGroup(vslot->GroupId);
        if (!vslot->IsBeingDeleted() && vslot->Mood != TMood::Donor) {
            Y_ABORT_UNLESS(group);
            Y_ABORT_UNLESS(vslot->Group == group);
        } else {
            Y_ABORT_UNLESS(!vslot->Group);
        }
        if (vslot->Mood == TMood::Donor) {
            const TVSlotInfo *acceptor = FindAcceptor(*vslot);
            Y_ABORT_UNLESS(!acceptor->IsBeingDeleted());
            Y_ABORT_UNLESS(acceptor->Mood != TMood::Donor);
            Y_ABORT_UNLESS(acceptor->Donors.contains(vslotId));
        }
        for (const TVSlotId& donorVSlotId : vslot->Donors) {
            const TVSlotInfo *donor = FindVSlot(donorVSlotId);
            Y_ABORT_UNLESS(donor);
            Y_ABORT_UNLESS(donor->Mood == TMood::Donor);
            Y_ABORT_UNLESS(donor->GroupId == vslot->GroupId);
            Y_ABORT_UNLESS(donor->GroupGeneration < vslot->GroupGeneration);
            Y_ABORT_UNLESS(donor->GetShortVDiskId() == vslot->GetShortVDiskId());
        }
        if (vslot->Group) {
            if (vslot->GetStatus() == NKikimrBlobStorage::EVDiskStatus::READY) {
                Y_DEBUG_ABORT_UNLESS(vslot->IsReady || vslot->IsInVSlotReadyTimestampQ());
            } else {
                Y_DEBUG_ABORT_UNLESS(!vslot->IsReady && !vslot->IsInVSlotReadyTimestampQ());
            }
        } else {
            Y_DEBUG_ABORT_UNLESS(!vslot->IsInVSlotReadyTimestampQ());
        }
    }
    for (const auto& [groupId, group] : GroupMap) {
        Y_ABORT_UNLESS(groupId == group->ID);
        Y_ABORT_UNLESS(FindGroup(groupId) == group.Get());
        for (const TVSlotInfo *vslot : group->VDisksInGroup) {
            Y_ABORT_UNLESS(FindVSlot(vslot->VSlotId) == vslot);
            Y_ABORT_UNLESS(vslot->Group == group.Get());
            Y_ABORT_UNLESS(vslot->GroupId == groupId);
            Y_ABORT_UNLESS(vslot->GroupGeneration == group->Generation);
        }
    }
    for (const auto& [key, value] : GroupLookup) {
        const auto it = GroupMap.find(key);
        Y_ABORT_UNLESS(it != GroupMap.end());
        Y_ABORT_UNLESS(value == it->second.Get());
    }
    Y_ABORT_UNLESS(GroupLookup.size() == GroupMap.size());
#endif
}

void TBlobStorageController::Handle(TEvTabletPipe::TEvClientConnected::TPtr& ev) {
    ConsoleInteraction->Handle(ev);
}

void TBlobStorageController::Handle(TEvTabletPipe::TEvClientDestroyed::TPtr& ev) {
    if (ev->Get()->ClientId == CmsPipe) {
        // The CMS pipe actor has died (e.g. exhausted its retry policy after
        // a CMS tablet restart). Drop the stale actor id so that the next
        // revision-change notification recreates the pipe instead of
        // silently sending data to a dead actor forever.
        CmsPipe = TActorId();
        return;
    }
    ConsoleInteraction->Handle(ev);
}

STFUNC(TBlobStorageController::StateWork) {
    const ui32 type = ev->GetTypeRewrite();
    THPTimer timer;

    switch (type) {
        fFunc(TEvBlobStorage::EvControllerRegisterNode, EnqueueIncomingEvent);
        fFunc(TEvBlobStorage::EvControllerGetGroup, EnqueueIncomingEvent);
        fFunc(TEvBlobStorage::EvControllerQueryBridgeStorage, EnqueueIncomingEvent);
        fFunc(TEvBlobStorage::EvControllerSetBackupCredentials, EnqueueIncomingEvent);
        fFunc(TEvBlobStorage::EvControllerSelectGroups, EnqueueIncomingEvent);
        fFunc(TEvBlobStorage::EvControllerUpdateDiskStatus, EnqueueIncomingEvent);
        fFunc(TEvBlobStorage::EvControllerUpdateGroupStat, EnqueueIncomingEvent);
        fFunc(TEvBlobStorage::EvControllerGroupMetricsExchange, EnqueueIncomingEvent);
        fFunc(TEvBlobStorage::EvControllerUpdateNodeDrives, EnqueueIncomingEvent);
        fFunc(TEvControllerCommitGroupLatencies::EventType, EnqueueIncomingEvent);
        fFunc(TEvBlobStorage::EvRequestControllerInfo, EnqueueIncomingEvent);
        fFunc(TEvBlobStorage::EvControllerNodeReport, EnqueueIncomingEvent);
        fFunc(TEvBlobStorage::EvControllerConfigRequest, EnqueueIncomingEvent);
        fFunc(NGroupSyncer::TEvGroupState::EvPropose, EnqueueIncomingEvent);
        fFunc(TEvBlobStorage::EvControllerProposeGroupKey, EnqueueIncomingEvent);
        fFunc(NSysView::TEvSysView::EvGetPDisksRequest, ForwardToSystemViewsCollector);
        fFunc(NSysView::TEvSysView::EvGetVSlotsRequest, ForwardToSystemViewsCollector);
        fFunc(NSysView::TEvSysView::EvGetGroupsRequest, ForwardToSystemViewsCollector);
        fFunc(NSysView::TEvSysView::EvGetStoragePoolsRequest, ForwardToSystemViewsCollector);
        fFunc(NSysView::TEvSysView::EvGetStorageStatsRequest, ForwardToSystemViewsCollector);
        fFunc(TEvPrivate::EvUpdateSystemViews, EnqueueIncomingEvent);
        hFunc(TEvInterconnect::TEvNodesInfo, Handle);
        hFunc(TEvTabletPipe::TEvServerConnected, Handle);
        hFunc(TEvTabletPipe::TEvServerDisconnected, Handle);
        fFunc(TEvPrivate::EvUpdateSelfHealCounters, EnqueueIncomingEvent);
        fFunc(TEvPrivate::EvDropDonor, EnqueueIncomingEvent);
        fFunc(TEvBlobStorage::EvControllerScrubQueryStartQuantum, EnqueueIncomingEvent);
        fFunc(TEvBlobStorage::EvControllerScrubQuantumFinished, EnqueueIncomingEvent);
        fFunc(TEvBlobStorage::EvControllerScrubReportQuantumInProgress, EnqueueIncomingEvent);
        fFunc(TEvBlobStorage::EvControllerGroupDecommittedNotify, EnqueueIncomingEvent);
        fFunc(TEvPrivate::EvScrub, EnqueueIncomingEvent);
        fFunc(TEvPrivate::EvVSlotReadyUpdate, EnqueueIncomingEvent);
        cFunc(TEvPrivate::EvVSlotNotReadyHistogramUpdate, VSlotNotReadyHistogramUpdate);
        cFunc(TEvPrivate::EvProcessIncomingEvent, ProcessIncomingEvent);
        hFunc(TEvNodeWardenStorageConfig, Handle);
        hFunc(TEvBlobStorage::TEvControllerConfigResponse, Handle);
        hFunc(TEvBlobStorage::TEvControllerProposeConfigResponse, ConsoleInteraction->Handle);
        hFunc(TEvBlobStorage::TEvControllerConsoleCommitResponse, ConsoleInteraction->Handle);
        fFunc(TConsoleInteraction::TEvPrivate::EvValidationTimeout, ConsoleInteraction->HandleValidationTimeout);
        hFunc(TEvBlobStorage::TEvControllerReplaceConfigRequest, ConsoleInteraction->Handle);
        hFunc(TEvBlobStorage::TEvControllerFetchConfigRequest, ConsoleInteraction->Handle);
        hFunc(TEvBlobStorage::TEvControllerValidateConfigResponse, ConsoleInteraction->Handle);
        hFunc(TEvTabletPipe::TEvClientConnected, Handle);
        hFunc(TEvTabletPipe::TEvClientDestroyed, Handle);
        hFunc(TEvBlobStorage::TEvGetBlockResult, ConsoleInteraction->Handle);
        hFunc(TEvBlobStorage::TEvControllerDistconfRequest, Handle);
        fFunc(TEvBlobStorage::EvControllerShredRequest, EnqueueIncomingEvent);
        fFunc(TEvBlobStorage::EvControllerSubscribeDatabaseSpace, EnqueueIncomingEvent);
        cFunc(TEvPrivate::EvUpdateShredState, ShredState.HandleUpdateShredState);
        hFunc(NStorage::TEvNodeConfigInvokeOnRootResult, Handle);
        cFunc(TEvPrivate::EvCheckSyncerDisconnectedNodes, CheckSyncerDisconnectedNodes);
        cFunc(TEvPrivate::EvRetryBridgeConversion, HandleRetryBridgeConversion);
        cFunc(TEvPrivate::EvRetryBridgePileOperation, HandleRetryBridgePileOperation);
        cFunc(TEvPrivate::EvRetryBridgeGroupModes, HandleRetryBridgeGroupModes);
        cFunc(TEvPrivate::EvCheckBridgeGroupModes, HandleCheckBridgeGroupModes);
        cFunc(TEvPrivate::EvProcessSyncers, HandleProcessSyncers);
        cFunc(TEvPrivate::EvRetrySyncers, HandleRetrySyncers);
        cFunc(TEvPrivate::EvReconcileDataCenterStates, RetryDataCenterStates);
        hFunc(TEvBlobStorage::TEvControllerUpdateSyncerState, Handle);
        hFunc(TEvBlobStorage::TEvBlockResult, Handle);
        hFunc(TEvBlobStorage::TEvControllerAllocateDDiskBlockGroup, Handle);
        hFunc(TEvBlobStorage::TEvControllerDDiskInfoListTablets, Handle);
        hFunc(TEvBlobStorage::TEvControllerDDiskInfoGetTablet, Handle);
        hFunc(TEvFeatureFlags::TEvChanged, Handle);
        default:
            if (!HandleDefaultEvents(ev, SelfId())) {
                YDB_LOG_ERROR("StateWork unexpected event",
                    {"marker", "BSC06"},
                    {"type", type},
                    {"event", ev->ToString()});
            }
        break;
    }

    if (const TDuration time = TDuration::Seconds(timer.Passed()); time >= TDuration::MilliSeconds(100)) {
        YDB_LOG_ERROR("StateWork event processing took too much time",
            {"marker", "BSC00"},
            {"type", type},
            {"duration", time});
    }
}

void TBlobStorageController::SubscribeToFeatureFlags() {
    ReportPhantomsOnlyVDisksAsReady = AppData()->FeatureFlags.GetReportPhantomsOnlyVDisksAsReady();
    Send(MakeFeatureFlagsServiceID(), new TEvFeatureFlags::TEvSubscribe("BS_CONTROLLER"));
}

void TBlobStorageController::Handle(TEvFeatureFlags::TEvChanged::TPtr /*ev*/) {
    const bool value = AppData()->FeatureFlags.GetReportPhantomsOnlyVDisksAsReady();
    if (std::exchange(ReportPhantomsOnlyVDisksAsReady, value) == value) {
        return;
    }
    // status of these VSlots in system views depends on the flag
    for (const auto& [vslotId, vslot] : VSlots) {
        if (vslot->IsReplicatingWithPhantomsOnly()) {
            SysViewChangedVSlots.insert(vslotId);
        }
    }
    for (const auto& [vslotId, vslot] : StaticVSlots) {
        if (vslot.IsReplicatingWithPhantomsOnly()) {
            SysViewChangedVSlots.insert(vslotId);
        }
    }
}

void TBlobStorageController::PassAway() {
    if (Loaded) {
        Send(MakeFeatureFlagsServiceID(), new TEvFeatureFlags::TEvUnsubscribe);
    }
    if (ResponsivenessPinger) {
        ResponsivenessPinger->Detach(TActivationContext::ActorContextFor(ResponsivenessActorID));
        ResponsivenessPinger = nullptr;
    }
    for (TActorId *ptr : {&SelfHealId, &GroupStateActorId, &StatProcessorActorId, &SystemViewsCollectorId, &ClusterBalanceActorId}) {
        if (const TActorId actorId = std::exchange(*ptr, {})) {
            TActivationContext::Send(new IEventHandle(TEvents::TSystem::Poison, 0, actorId, SelfId(), nullptr, 0));
        }
    }
    for (const auto& [id, info] : GroupMap) {
        if (const auto& actorId = info->VirtualGroupSetupMachineId) {
            TActivationContext::Send(new IEventHandle(TEvents::TSystem::Poison, 0, actorId, SelfId(), nullptr, 0));
        }
    }
    for (const auto& [groupId, info] : BlobDepotDeleteQueue) {
        if (const auto& actorId = info.VirtualGroupSetupMachineId) {
            TActivationContext::Send(new IEventHandle(TEvents::TSystem::Poison, 0, actorId, SelfId(), nullptr, 0));
        }
    }
    if (CmsPipe) {
        NTabletPipe::CloseAndForgetClient(SelfId(), CmsPipe);
    }
    TActivationContext::Send(new IEventHandle(TEvents::TSystem::Unsubscribe, 0, GetNameserviceActorId(), SelfId(),
        nullptr, 0));
    TActivationContext::Send(new IEventHandle(TEvents::TSystem::Unsubscribe, 0, MakeBlobStorageNodeWardenID(SelfId().NodeId()),
        SelfId(), nullptr, 0));
    if (ConsoleInteraction) {
        ConsoleInteraction->Stop();
    }
    TActor::PassAway();
}

TBlobStorageController::TBlobStorageController(const TActorId &tablet, TTabletStorageInfo *info)
        : TTabletActor(&TThis::StateInit)
        , TTabletExecutedFlat(info, tablet, new NMiniKQL::TMiniKQLFactory)
        , ResponsivenessPinger(nullptr)
        , ScrubState(this)
    {
        using namespace NBlobStorageController;
        TabletCountersPtr.Reset(new TProtobufTabletCounters<
            ESimpleCounters_descriptor,
            ECumulativeCounters_descriptor,
            EPercentileCounters_descriptor,
            ETxTypes_descriptor
        >());
        TabletCounters = TabletCountersPtr.Get();
    }

TBlobStorageController::~TBlobStorageController() = default;

ui32 TBlobStorageController::GetEventPriority(IEventHandle *ev) {
    switch (ev->GetTypeRewrite()) {
        // essential NodeWarden messages (also includes SelfHeal-generated commands and UpdateDiskStatus when status gets worse than last reported)
        case TEvBlobStorage::EvControllerRegisterNode:                 return 1;
        case TEvBlobStorage::EvControllerNodeReport:                   return 1;
        case TEvBlobStorage::EvControllerProposeGroupKey:              return 1;
        case TEvBlobStorage::EvControllerGetGroup:                     return 1;
        case TEvBlobStorage::EvControllerGroupDecommittedNotify:       return 1;
        case TEvBlobStorage::EvControllerSubscribeDatabaseSpace:       return 1;

        // auxiliary messages that are not usually urgent (also includes RW transactions in TConfigRequest and UpdateDiskStatus)
        case TEvPrivate::EvDropDonor:                                  return 2;
        case TEvBlobStorage::EvControllerScrubQueryStartQuantum:       return 2;
        case TEvBlobStorage::EvControllerScrubQuantumFinished:         return 2;
        case TEvBlobStorage::EvControllerScrubReportQuantumInProgress: return 2;
        case TEvBlobStorage::EvControllerUpdateNodeDrives:             return 2;
        case TEvBlobStorage::EvControllerShredRequest:                 return 2;
        case NGroupSyncer::TEvGroupState::EvPropose:                   return 2;

        // hive-related commands
        case TEvBlobStorage::EvControllerSelectGroups:                 return 4;
        case TEvBlobStorage::EvControllerGroupMetricsExchange:         return 4;

        // timers and different observation (also includes RO transactions in TConfigRequest)
        case TEvPrivate::EvScrub:                                      return 5;
        case TEvPrivate::EvVSlotReadyUpdate:                           return 5;

        // external observation and non-latency-bound activities
        case TEvPrivate::EvUpdateSystemViews:                          return 10;
        case TEvBlobStorage::EvControllerUpdateGroupStat:              return 10;
        case TEvControllerCommitGroupLatencies::EventType:             return 10;
        case TEvBlobStorage::EvRequestControllerInfo:                  return 10;
        case TEvBlobStorage::EvControllerSetBackupCredentials:
        case TEvBlobStorage::EvControllerQueryBridgeStorage:           return 10;
        case TEvPrivate::EvUpdateSelfHealCounters:                     return 10;

        case TEvBlobStorage::EvControllerUpdateDiskStatus: {
            auto *msg = ev->Get<TEvBlobStorage::TEvControllerUpdateDiskStatus>();
            const auto& record = msg->Record;
            for (const auto& item : record.GetVDiskStatus()) {
                const TVSlotId vslotId(item.GetNodeId(), item.GetPDiskId(), item.GetVSlotId());
                if (TVSlotInfo *slot = FindVSlot(vslotId); slot && slot->GetStatus() > item.GetStatus()) {
                    return 1;
                } else if (const auto it = StaticVSlots.find(vslotId); it != StaticVSlots.end() && it->second.VDiskStatus > item.GetStatus()) {
                    return 1;
                }
            }
            for (const auto& m : record.GetVDisksMetrics()) {
                // space color getting worse is essential for blocking database writes in time
                if (!m.HasStatusFlags()) {
                    continue;
                } else if (const TVSlotInfo *slot = FindVSlot(VDiskIDFromVDiskID(m.GetVDiskId())); slot &&
                        StatusFlagToSpaceColor(m.GetStatusFlags()) > StatusFlagToSpaceColor(slot->Metrics.GetStatusFlags())) {
                    return 1;
                }
            }
            return 2;
        }

        case TEvBlobStorage::EvControllerConfigRequest: {
            auto *msg = ev->Get<TEvBlobStorage::TEvControllerConfigRequest>();
            if (msg->SelfHeal) {
                return 2; // locally-generated self-heal commands
            }
            const auto& record = msg->Record;
            const auto& request = record.GetRequest();
            if (request.GetCito()) {
                return 0; // user-generated commands explicitly marked as OOB
            }
            for (const auto& cmd : request.GetCommand()) {
                switch (cmd.GetCommandCase()) {
                    case NKikimrBlobStorage::TConfigRequest::TCommand::kDefineHostConfig:
                    case NKikimrBlobStorage::TConfigRequest::TCommand::kDeleteHostConfig:
                    case NKikimrBlobStorage::TConfigRequest::TCommand::kDefinePDiskKind:
                    case NKikimrBlobStorage::TConfigRequest::TCommand::kDeletePDiskKind:
                    case NKikimrBlobStorage::TConfigRequest::TCommand::kDefineBox:
                    case NKikimrBlobStorage::TConfigRequest::TCommand::kDeleteBox:
                    case NKikimrBlobStorage::TConfigRequest::TCommand::kDefineStoragePool:
                    case NKikimrBlobStorage::TConfigRequest::TCommand::kDeleteStoragePool:
                    case NKikimrBlobStorage::TConfigRequest::TCommand::kUpdateDriveStatus:
                    case NKikimrBlobStorage::TConfigRequest::TCommand::kProposeStoragePools:
                    case NKikimrBlobStorage::TConfigRequest::TCommand::kMergeBoxes:
                    case NKikimrBlobStorage::TConfigRequest::TCommand::kMoveGroups:
                    case NKikimrBlobStorage::TConfigRequest::TCommand::kChangeGroupSizeInUnits:
                    case NKikimrBlobStorage::TConfigRequest::TCommand::kAddMigrationPlan:
                    case NKikimrBlobStorage::TConfigRequest::TCommand::kDeleteMigrationPlan:
                    case NKikimrBlobStorage::TConfigRequest::TCommand::kEnableSelfHeal:
                    case NKikimrBlobStorage::TConfigRequest::TCommand::kDeclareIntent:
                    case NKikimrBlobStorage::TConfigRequest::TCommand::kEnableDonorMode:
                    case NKikimrBlobStorage::TConfigRequest::TCommand::kDropDonorDisk:
                    case NKikimrBlobStorage::TConfigRequest::TCommand::kSetScrubPeriodicity:
                    case NKikimrBlobStorage::TConfigRequest::TCommand::kAddDriveSerial:
                    case NKikimrBlobStorage::TConfigRequest::TCommand::kRemoveDriveSerial:
                    case NKikimrBlobStorage::TConfigRequest::TCommand::kForgetDriveSerial:
                    case NKikimrBlobStorage::TConfigRequest::TCommand::kMigrateToSerial:
                    case NKikimrBlobStorage::TConfigRequest::TCommand::kSetPDiskSpaceMarginPromille:
                    case NKikimrBlobStorage::TConfigRequest::TCommand::kUpdateSettings:
                    case NKikimrBlobStorage::TConfigRequest::TCommand::kReassignGroupDisk:
                    case NKikimrBlobStorage::TConfigRequest::TCommand::kAllocateVirtualGroup:
                    case NKikimrBlobStorage::TConfigRequest::TCommand::kDecommitGroups:
                    case NKikimrBlobStorage::TConfigRequest::TCommand::kWipeVDisk:
                    case NKikimrBlobStorage::TConfigRequest::TCommand::kSanitizeGroup:
                    case NKikimrBlobStorage::TConfigRequest::TCommand::kCancelVirtualGroup:
                    case NKikimrBlobStorage::TConfigRequest::TCommand::kSetVDiskReadOnly:
                    case NKikimrBlobStorage::TConfigRequest::TCommand::kRestartPDisk:
                    case NKikimrBlobStorage::TConfigRequest::TCommand::kSetPDiskReadOnly:
                    case NKikimrBlobStorage::TConfigRequest::TCommand::kStopPDisk:
                    case NKikimrBlobStorage::TConfigRequest::TCommand::kGetInterfaceVersion:
                    case NKikimrBlobStorage::TConfigRequest::TCommand::kMovePDisk:
                    case NKikimrBlobStorage::TConfigRequest::TCommand::kUpdateBridgeGroupInfo:
                    case NKikimrBlobStorage::TConfigRequest::TCommand::kUpdateBlobDepotS3:
                    case NKikimrBlobStorage::TConfigRequest::TCommand::kReconfigureVirtualGroup:
                    case NKikimrBlobStorage::TConfigRequest::TCommand::kRecommissionGroups:
                    case NKikimrBlobStorage::TConfigRequest::TCommand::kDefineDDiskPool:
                    case NKikimrBlobStorage::TConfigRequest::TCommand::kReadDDiskPool:
                    case NKikimrBlobStorage::TConfigRequest::TCommand::kDeleteDDiskPool:
                    case NKikimrBlobStorage::TConfigRequest::TCommand::kMoveDDisk:
                    case NKikimrBlobStorage::TConfigRequest::TCommand::kPopulatePDisk:
                    case NKikimrBlobStorage::TConfigRequest::TCommand::kDeleteSpecificGroups:
                    case NKikimrBlobStorage::TConfigRequest::TCommand::kDefineDataCenterStates:
                    case NKikimrBlobStorage::TConfigRequest::TCommand::kDefineGroupState:
                    case NKikimrBlobStorage::TConfigRequest::TCommand::kUpdateStoragePoolSettings:
                    case NKikimrBlobStorage::TConfigRequest::TCommand::kChangeStoragePoolBridgeMode:
                    case NKikimrBlobStorage::TConfigRequest::TCommand::kUpdateStoragePoolPDiskFilters:
                        return 2; // read-write commands go with higher priority as they are needed to keep cluster intact

                    case NKikimrBlobStorage::TConfigRequest::TCommand::kReadHostConfig:
                    case NKikimrBlobStorage::TConfigRequest::TCommand::kReadBox:
                    case NKikimrBlobStorage::TConfigRequest::TCommand::kReadStoragePool:
                    case NKikimrBlobStorage::TConfigRequest::TCommand::kReadDriveStatus:
                    case NKikimrBlobStorage::TConfigRequest::TCommand::kReadSettings:
                    case NKikimrBlobStorage::TConfigRequest::TCommand::kQueryBaseConfig:
                    case NKikimrBlobStorage::TConfigRequest::TCommand::kReadIntent:
                    case NKikimrBlobStorage::TConfigRequest::TCommand::COMMAND_NOT_SET:
                        // handle explicitly these commands to prevent forgetting priority handling when adding a new one
                        break;
                }
            }
            return 5; // no read-write commands were in the query, so lower the priority for observation requests
        }
    }

    Y_ABORT();
}

void TBlobStorageController::TStaticGroupInfo::UpdateStatus(TMonotonic mono, TBlobStorageController *controller) {
    if (!Info || (Info->IsBridged() && !Info->IsInlinePile())) {
        return;
    }

    const auto *topology = &Info->GetTopology();

    TBlobStorageGroupInfo::TGroupVDisks failed(topology);
    TBlobStorageGroupInfo::TGroupVDisks failedByPDisk(topology);

    for (const auto& vdisk : Info->GetVDisks()) {
        const TVDiskIdShort& vdiskId = vdisk.VDiskIdShort;
        const auto& [nodeId, pdiskId, vdiskSlotId] = DecomposeVDiskServiceId(
            Info->GetDynamicInfo().ServiceIdForOrderNumber[vdisk.OrderNumber]);
        const TVSlotId vslotId(nodeId, pdiskId, vdiskSlotId);

        if (const auto it = controller->StaticVSlots.find(vslotId); it != controller->StaticVSlots.end()) {
            if (mono <= it->second.ReadySince) { // VDisk can't be treated as READY one
                failed |= {topology, vdiskId};
            } else if (const TPDiskInfo *pdisk = controller->FindPDisk(vslotId.ComprisingPDiskId()); pdisk && !pdisk->HasGoodExpectedStatus()) {
                failedByPDisk |= {topology, vdiskId};
            }
        } else {
            failed |= {topology, vdiskId};
        }
    }

    Status = {
        .OperatingStatus = DeriveStatus(failed),
        .ExpectedStatus = DeriveStatus(failed | failedByPDisk),
    };
}

TGroupGeometryInfo TBlobStorageController::GetStaticGroupGeometry(TBlobStorageGroupType type, TBridgePileId pileId) const {
    auto selfManagementConfig = StorageConfig->GetSelfManagementConfig();
    if (BridgeInfo) {
        if (const TBridgeInfo::TPile* pile = BridgeInfo->FindPile(pileId)) {
            if (const auto* rule = FindStoragePoolPileOverride(StorageConfig->GetBlobStorageConfig(),
                    pile->Name, std::nullopt)) {
                ApplyStoragePoolPileOverride(selfManagementConfig, *rule);
            }
        }
    }
    return TGroupGeometryInfo(type, selfManagementConfig.GetGeometry());
}

void TBlobStorageController::TStaticGroupInfo::UpdateLayoutCorrect(TBlobStorageController* controller) {
    if (!Info || (Info->IsBridged() && !Info->IsInlinePile()) || !controller->SelfManagementEnabled) {
        LayoutCorrect = true;
        return;
    }

    NLayoutChecker::TDomainMapper mapper;
    const TGroupGeometryInfo geom = controller->GetStaticGroupGeometry(Info->Type, Info->GetBridgePileId());
    TGroupMapper::TGroupDefinition group;
    geom.ResizeGroup(group);
    std::unordered_map<TPDiskId, NLayoutChecker::TPDiskLayoutPosition> pdisks;

    for (ui32 orderNumber = 0; orderNumber < Info->GetTotalVDisksNum(); ++orderNumber) {
        const auto [nodeId, pdiskId, vslotId] = DecomposeVDiskServiceId(
            Info->GetDynamicInfo().ServiceIdForOrderNumber[orderNumber]);
        const TPDiskId fullPDiskId(nodeId, pdiskId);
        const TNodeLocation* location = controller->HostRecords->FindLocation(nodeId);
        if (!location) {
            controller->GroupLayoutsAwaitHostRecords = true;
            return;
        }
        std::optional<TString> diskScope;
        if (const TPDiskInfo* pdiskInfo = controller->FindPDisk(fullPDiskId)) {
            diskScope = pdiskInfo->DiskScope;
        } else if (const auto it = controller->StaticPDisks.find(fullPDiskId); it != controller->StaticPDisks.end()) {
            diskScope = it->second.DiskScope;
        }
        const TVDiskIdShort vdiskId = Info->GetTopology().GetVDiskId(orderNumber);
        group[vdiskId.FailRealm][vdiskId.FailDomain][vdiskId.VDisk] = fullPDiskId;
        pdisks.emplace(fullPDiskId, NLayoutChecker::TPDiskLayoutPosition(mapper, *location, diskScope, fullPDiskId, geom));
    }

    TString error;
    LayoutCorrect = CheckLayoutByGroupDefinition(group, pdisks, geom, controller->AllowMultipleRealmsOccupation, error);
}

namespace {

    template<typename T, typename TFinder>
    TBlobStorageController::TGroupInfo::TGroupStatus GetGroupStatus(const T& entity, TFinder&& finder,
            const TBridgeInfo *bridgeInfo) {
        const NKikimrBlobStorage::TGroupInfo *groupInfo = nullptr;
        TGroupId selfGroupId;
        if constexpr (std::is_same_v<T, TBlobStorageController::TGroupInfo>) {
            groupInfo = entity.BridgeGroupInfo
                ? &entity.BridgeGroupInfo.value()
                : nullptr;
            selfGroupId = entity.ID;
        } else {
            Y_DEBUG_ABORT_UNLESS(entity.Info);
            Y_DEBUG_ABORT_UNLESS(entity.Info->Group);
            groupInfo = entity.Info && entity.Info->Group && entity.Info->Group->HasBridgeGroupState()
                ? &entity.Info->Group.value()
                : nullptr;
            if (groupInfo) {
                selfGroupId = entity.Info->GroupID;
            }
        }

        if (groupInfo) {
            Y_ABORT_UNLESS(bridgeInfo);
            Y_ABORT_UNLESS(groupInfo->HasBridgeGroupState());

            std::optional<TBlobStorageController::TGroupInfo::TGroupStatus> res;
            NBridge::ForEachGroupPile(groupInfo->GetBridgeGroupState(), [&](TBridgePileId bridgePileId,
                    const NKikimrBridge::TGroupState::TPile& pile) {
                if (const auto *bridgePile = bridgeInfo->FindPile(bridgePileId);
                        bridgePile && NBridge::PileStateTraits(bridgePile->State).RequiresDataQuorum) {
                    const auto groupId = TGroupId::FromProto(&pile, &NKikimrBridge::TGroupState::TPile::GetGroupId);
                    std::optional<TBlobStorageController::TGroupInfo::TGroupStatus> s;
                    if (groupId == selfGroupId) { // inline pile, the status is derived from own VDisks
                        s.emplace(entity.Status);
                    } else if (const auto *group = finder(groupId)) {
                        s.emplace(group->GetStatus(finder, bridgeInfo));
                    }
                    if (s && res) {
                        res->MakeWorst(s->OperatingStatus, s->ExpectedStatus);
                    } else if (s) {
                        res = s;
                    }
                }
            });

            return res.value_or(TBlobStorageController::TGroupInfo::TGroupStatus());
        } else {
            return entity.Status;
        }
    }

}

TBlobStorageController::TGroupInfo::TGroupStatus TBlobStorageController::TGroupInfo::GetStatus(
        const TGroupFinder& finder, const TBridgeInfo *bridgeInfo) const {
    return GetGroupStatus(*this, finder, bridgeInfo);
}

TBlobStorageController::TGroupInfo::TGroupStatus TBlobStorageController::TStaticGroupInfo::GetStatus(
        const TStaticGroupFinder& finder, const TBridgeInfo *bridgeInfo) const {
    return GetGroupStatus(*this, finder, bridgeInfo);
}

bool TBlobStorageController::TStaticGroupInfo::IsLayoutCorrect(const TStaticGroupFinder& finder) const {
    if (Info && Info->IsBridged()) {
        for (TGroupId groupId : Info->GetBridgeGroupIds()) {
            if (groupId == Info->GroupID) { // inline pile
                if (!LayoutCorrect) {
                    return false;
                }
            } else if (TStaticGroupInfo *g = finder(groupId)) {
                if (!g->IsLayoutCorrect(finder)) {
                    return false;
                }
            } else {
                Y_DEBUG_ABORT();
            }
        }
        return true;
    } else {
        return LayoutCorrect;
    }
}

void TBlobStorageController::InvokeOnRoot(NKikimrBlobStorage::TEvNodeConfigInvokeOnRoot&& request,
        std::function<void(NKikimrBlobStorage::TEvNodeConfigInvokeOnRootResult&)>&& callback) {
    const ui64 cookie = NextInvokeOnRootCookie++;
    YDB_LOG_DEBUG("InvokeOnRoot",
        {"marker", "BSC42"},
        {"request", request},
        {"cookie", cookie});
    const auto [it, inserted] = InvokeOnRootCommands.emplace(cookie, TInvokeOnRootCommand{
        .Request = std::move(request),
        .Callback = std::move(callback),
        .StartedAt = TActivationContext::Monotonic(),
    });
    auto ev = std::make_unique<NStorage::TEvNodeConfigInvokeOnRoot>();
    ev->Record.CopyFrom(it->second.Request);
    Send(MakeBlobStorageNodeWardenID(SelfId().NodeId()), ev.release(), 0, cookie);
}

void TBlobStorageController::Handle(NStorage::TEvNodeConfigInvokeOnRootResult::TPtr ev) {
    const auto it = InvokeOnRootCommands.find(ev->Cookie);
    Y_ABORT_UNLESS(it != InvokeOnRootCommands.end());
    TInvokeOnRootCommand& cmd = it->second;
    auto& record = ev->Get()->Record;
    const auto status = record.GetStatus();
    const bool success = status == NKikimrBlobStorage::TEvNodeConfigInvokeOnRootResult::OK;
    const bool retriable =
        status == NKikimrBlobStorage::TEvNodeConfigInvokeOnRootResult::RACE ||
        status == NKikimrBlobStorage::TEvNodeConfigInvokeOnRootResult::NO_QUORUM;
    YDB_LOG(retriable ? PRI_INFO : success ? PRI_DEBUG : PRI_WARN, "TEvNodeConfigInvokeOnRootResult",
        {"marker", "BSC41"},
        {"cookie", ev->Cookie},
        {"response", ev->Get()->Record},
        {"success", success},
        {"retriable", retriable});
    if (retriable) {
        // retrying is right, as the root is expected to come back, but its staying away has to be noticed
        if (!cmd.Alarmed && cmd.StartedAt + InvokeOnRootAlarmTimeout <= TActivationContext::Monotonic()) {
            cmd.Alarmed = true;
            YDB_LOG_CRIT("distconf root keeps failing the command",
                {"marker", "BSC53"},
                {"cookie", ev->Cookie},
                {"request", cmd.Request},
                {"response", record});
        }
        auto ev = std::make_unique<NStorage::TEvNodeConfigInvokeOnRoot>();
        ev->Record.CopyFrom(cmd.Request);
        TActivationContext::Schedule(cmd.Timer.Next(), new IEventHandle(
            MakeBlobStorageNodeWardenID(SelfId().NodeId()), SelfId(), ev.release(), 0, it->first));
    } else {
        if (cmd.Alarmed) {
            YDB_LOG_NOTICE("distconf root has answered the command at last",
                {"marker", "BSC54"},
                {"cookie", ev->Cookie},
                {"success", success});
        }
        cmd.Callback(record);
        InvokeOnRootCommands.erase(it);
    }
}

} // NBsController

} // NKikimr

template<>
void Out<NKikimr::NBsController::TPDiskId>(IOutputStream &str, const NKikimr::NBsController::TPDiskId &value) {
    str << value.ToString();
}

template<>
void Out<NKikimr::NBsController::TVSlotId>(IOutputStream &str, const NKikimr::NBsController::TVSlotId &value) {
    str << value.ToString();
}

template<>
void Out<NKikimr::NBsController::TResourceNormalizedValues>(IOutputStream &str, const NKikimr::NBsController::TResourceNormalizedValues &value) {
    str << value.ToString();
}

template<>
void Out<NKikimr::NBsController::TResourceRawValues>(IOutputStream &str, const NKikimr::NBsController::TResourceRawValues &value) {
    str << value.ToString();
}
