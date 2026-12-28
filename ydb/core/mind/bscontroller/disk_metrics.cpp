#include "impl.h"

#include <ydb/core/blobstorage/pdisk/blobstorage_pdisk_data.h>

#include <util/generic/algorithm.h>
#include <util/generic/ylimits.h>

#include <cmath>

#define YDB_LOG_THIS_FILE_COMPONENT BS_CONTROLLER

namespace NKikimr::NBsController {

void TStoragePoolStat::UpdateAvailableSize(const TBoxStoragePoolId& id, i64 increment) {
    if (increment) {
        *Map.at(ConvertId(id)).AvailableSize += increment;
    }
}

static ui64 GetLightYellowLimitBytes(const NKikimrBlobStorage::TVDiskMetrics& metrics) {
    if (metrics.HasLightYellowLimitBytes()) {
        return metrics.GetLightYellowLimitBytes();
    }

    // Legacy PDisks report 100 * used / LightYellow limit. Free space is clamped
    // to zero after a quota reduction, so used + free is only an upper bound.
    const ui64 allocated = metrics.GetAllocatedSize();
    const double usage = metrics.GetVDiskSlotUsage();
    if (!metrics.HasAvailableSize() || !allocated || !std::isfinite(usage) || usage <= 0.0) {
        return 0;
    }
    if (usage == 100.0) {
        const ui64 quota = allocated + metrics.GetAvailableSize();
        if (quota <= allocated) {
            return 0;
        }
        // Legacy PDisks also report 100% for a zero limit. TQuotaRecord::ForceHardLimit
        // reaches zero at 8 chunks with ordinary reserves or 20 with tight floors.
        // Count zero only if either quota fits the sample with a valid physical chunk size.
        for (const ui32 quotaChunks : {8u, 20u}) {
            if (quota % quotaChunks != 0) {
                continue;
            }
            const ui64 chunkSize = quota / quotaChunks;
            if (chunkSize > Max<ui32>() || chunkSize % NPDisk::ChunkSizeAlignment != 0) {
                continue;
            }
            if (allocated % chunkSize == 0) {
                return 0;
            }
        }
        return allocated;
    }
    const double limit = std::round(100.0 * static_cast<double>(allocated) / usage);
    const double upperBound = static_cast<double>(allocated) + static_cast<double>(metrics.GetAvailableSize());
    if (limit >= upperBound || limit > MaxFloor<ui64>()) {
        return 0;
    }
    return static_cast<ui64>(limit);
}

i64 TBlobStorageController::TGroupInfo::CalculatePoolAvailableSize() const {
    if (VDisksInGroup.empty()) {
        return 0;
    }

    ui64 minLimit = Max<ui64>();
    for (const TVSlotInfo* slot : VDisksInGroup) {
        minLimit = Min(minLimit, GetLightYellowLimitBytes(slot->Metrics));
    }
    const size_t count = VDisksInGroup.size();
    if (minLimit > static_cast<ui64>(Max<i64>()) / count) {
        return Max<i64>();
    }
    return static_cast<i64>(minLimit * count);
}

void TBlobStorageController::UpdateGroupAvailableSize(const TGroupInfo* previous, const TGroupInfo* current) {
    // The old layout may already point at replacement slots. Subtract exactly what we published.
    i64 accounted = 0;
    if (previous) {
        if (current && previous->StoragePoolId == current->StoragePoolId) {
            accounted = previous->PoolAvailableSize;
        } else {
            StoragePoolStat->UpdateAvailableSize(previous->StoragePoolId, -previous->PoolAvailableSize);
        }
    }
    if (current) {
        current->PoolAvailableSize = current->CalculatePoolAvailableSize();
        StoragePoolStat->UpdateAvailableSize(current->StoragePoolId, current->PoolAvailableSize - accounted);
    }
}

class TBlobStorageController::TTxUpdateDiskMetrics : public TTransactionBase<TBlobStorageController> {
    std::vector<TPDiskId> PDiskIds;
    std::vector<TVSlotId> VSlotIds;
    std::map<TBoxStoragePoolId, bool> DatabaseSpaceLatches; // changed by these metrics

public:
    TTxUpdateDiskMetrics(TBlobStorageController *controller, std::vector<TPDiskId> pdiskIds,
            std::vector<TVSlotId> vslotIds, std::map<TBoxStoragePoolId, bool> databaseSpaceLatches)
        : TBase(controller)
        , PDiskIds(std::move(pdiskIds))
        , VSlotIds(std::move(vslotIds))
        , DatabaseSpaceLatches(std::move(databaseSpaceLatches))
    {}

    TTxType GetTxType() const override { return NBlobStorageController::TXTYPE_UPDATE_DISK_METRICS; }

    bool Execute(TTransactionContext &txc, const TActorContext&) override {
        TRequestCounter counter(Self->TabletCounters, NBlobStorageController::COUNTER_UPDATE_DISK_METRICS_USEC);

        NIceDb::TNiceDb db(txc.DB);

        for (const TPDiskId& pdiskId : PDiskIds) {
            if (TPDiskInfo *pdisk = Self->FindPDisk(pdiskId)) {
                using T = Schema::PDiskMetrics;
                db.Table<T>().Key(pdiskId.GetKey()).Update<T::Metrics>(pdisk->PersistedMetrics);
            }
        }

        for (const TVSlotId& vslotId : VSlotIds) {
            auto updateVSlot = [&](TVDiskID vdiskId, const NKikimrBlobStorage::TVDiskMetrics& metrics) {
                using T = Schema::VDiskMetrics;
                db.Table<T>().Key(vdiskId.GroupID.GetRawId(), vdiskId.GroupGeneration, vdiskId.FailRealm,
                    vdiskId.FailDomain, vdiskId.VDisk).Update<T::Metrics>(metrics);
            };

            if (TVSlotInfo *vslot = Self->FindVSlot(vslotId)) {
                updateVSlot(vslot->GetVDiskId(), vslot->PersistedMetrics);
            } else if (const auto it = Self->StaticVSlots.find(vslotId); it != Self->StaticVSlots.end()) {
                TStaticVSlotInfo& vslot = it->second;
                if (const auto& m = vslot.PersistedVDiskMetrics) {
                    updateVSlot(vslot.VDiskId, *m);
                } else {
                    Y_DEBUG_ABORT();
                }
            }
        }

        // hysteresis latches are persisted along with the metrics they follow from; the transactions queued before
        // this one might have changed them further or deleted the pools meanwhile
        Self->PersistChangedDatabaseSpaceLatches(db, DatabaseSpaceLatches);

        return true;
    }

    void Complete(const TActorContext&) override {}
};

void TBlobStorageController::RecomputePDiskNumActiveDynamicSlots(TPDiskInfo *pdisk) {
    pdisk->NumActiveDynamicSlots = pdisk->ComputeNumActiveDynamicSlots([this](TGroupId groupId) {
        return FindGroup(groupId);
    });
}

void TBlobStorageController::Handle(TEvBlobStorage::TEvControllerUpdateDiskStatus::TPtr &ev) {
    TabletCounters->Cumulative()[NBlobStorageController::COUNTER_UPDATE_DISK_METRICS_COUNT].Increment(1);
    TRequestCounter counter(TabletCounters, NBlobStorageController::COUNTER_UPDATE_DISK_METRICS_USEC);

    const TInstant now = TActivationContext::Now();
    const TNodeId nodeId = ev->Sender.NodeId();
    auto& record = ev->Get()->Record;
    THashSet<TGroupId> groupsToCheck;
    std::vector<TPDiskId> pdiskIds;
    std::vector<TVSlotId> vslotIds;

    YDB_LOG_DEBUG("Updating disk status",
        {"marker", "BSCTXUDM01"},
        {"record", record});

    // apply VDisk metrics update
    std::set<const TGroupInfo*> dirtyGroups;
    for (const auto& m : record.GetVDisksMetrics()) {
        const TVDiskID vdiskId = VDiskIDFromVDiskID(m.GetVDiskId());
        if (const auto *slot = FindVSlot(vdiskId)) {
            if (slot->VSlotId.NodeId != nodeId || (m.HasVSlotId() && TVSlotId(m.GetVSlotId()) != slot->VSlotId)) {
                continue;
            }
            // incoming events are processed by priority, so a newer report may have overtaken this one
            if (const ui64 sequence = record.GetMetricsSequence()) {
                if (sequence < slot->LastMetricsSequence) {
                    YDB_LOG_DEBUG("Ignoring outdated VDisk metrics",
                        {"marker", "BSCTXUDM04"},
                        {"VDiskId", vdiskId},
                        {"sequence", sequence},
                        {"lastSequence", slot->LastMetricsSequence});
                    continue;
                }
                slot->LastMetricsSequence = sequence;
            }

            // process persistent metrics
            NKikimrBlobStorage::TVDiskMetrics newMetrics(slot->PersistedMetrics);
            // A complete size sample replaces both sources of the limit. Don't mix
            // its allocation with an older usage percentage or explicit limit.
            if (m.HasAllocatedSize() && m.HasAvailableSize()) {
                newMetrics.ClearLightYellowLimitBytes();
                slot->Metrics.ClearLightYellowLimitBytes();
                newMetrics.ClearVDiskSlotUsage();
                slot->Metrics.ClearVDiskSlotUsage();
            }
            newMetrics.MergeFrom(m);
            newMetrics.DiscardUnknownFields();
            // A quota change can fall below the normal usage persistence threshold.
            if (CompareMetrics(slot->PersistedMetrics, newMetrics, slot->MetricsCommitted) ||
                    GetLightYellowLimitBytes(slot->PersistedMetrics) != GetLightYellowLimitBytes(newMetrics)) {
                newMetrics.Swap(&slot->PersistedMetrics);
                slot->MetricsCommitted = true;
                vslotIds.push_back(slot->VSlotId);
            }

            // update in-memory metrics
            i64 allocatedSizeIncrement;
            bool statusFlagsChanged;
            slot->UpdateVDiskMetrics(m, &allocatedSizeIncrement, &statusFlagsChanged);
            if (statusFlagsChanged && slot->Group) {
                dirtyGroups.insert(slot->Group);
            }
            if (slot->Group) {
                groupsToCheck.insert(slot->Group->ID);
            }
            if (allocatedSizeIncrement && !slot->IsBeingDeleted()) {
                const TGroupInfo *group = FindGroup(slot->GroupId); // we don't refer to slot->Group because we account donors too
                Y_ABORT_UNLESS(group);
                StoragePoolStat->UpdateAllocatedSize(TStoragePoolStat::ConvertId(group->StoragePoolId), allocatedSizeIncrement);
            }

            // mark vslots and groups as changed in sysviews
            SysViewChangedVSlots.insert(slot->VSlotId);
            SysViewChangedGroups.insert(slot->GroupId);
        } else if (const auto it = StaticVDiskMap.find(vdiskId); it != StaticVDiskMap.end()) {
            if (it->second.NodeId != nodeId) {
                continue;
            }
            TStaticVSlotInfo& info = StaticVSlots.at(it->second);

            NKikimrBlobStorage::TVDiskMetrics metrics;
            if (info.PersistedVDiskMetrics) {
                metrics.CopyFrom(*info.PersistedVDiskMetrics);
            }
            metrics.MergeFrom(m);
            metrics.DiscardUnknownFields();
            if (!info.PersistedVDiskMetrics || CompareMetrics(*info.PersistedVDiskMetrics, metrics, info.MetricsCommitted)) {
                info.PersistedVDiskMetrics = std::move(metrics);
                info.MetricsCommitted = true;
                vslotIds.push_back(it->second);
            }

            if (!info.VDiskMetrics) {
                info.VDiskMetrics.emplace(std::move(m));
            } else {
                info.VDiskMetrics->MergeFrom(m);
            }
            info.VDiskMetrics->DiscardUnknownFields();

            SysViewChangedVSlots.insert(it->second);
            SysViewChangedGroups.insert(vdiskId.GroupID);
        } else {
            YDB_LOG_NOTICE("VDisk not found",
                {"marker", "BSCTXUDM02"},
                {"VDiskId", vdiskId});
        }
    }
    for (const TGroupId groupId : groupsToCheck) {
        const TGroupInfo* group = FindGroup(groupId);
        UpdateGroupAvailableSize(group, group);
    }
    {
        TDatabaseSpaceTracker::TBatch batch(DatabaseSpace);
        for (const TGroupInfo *group : dirtyGroups) {
            const TStorageStatusFlags flags = group->GetStorageStatusFlags();
            StoragePoolStat->Update(TStoragePoolStat::ConvertId(group->StoragePoolId), group->StatusFlags, flags);
            group->StatusFlags = flags;
            UpdateDatabaseSpaceGroup(*group);
        }
    }
    auto databaseSpaceLatches = PublishDatabaseSpaceChanges();

    // apply PDisk metrics update
    for (const auto& m : record.GetPDisksMetrics()) {
        const TPDiskId pdiskId(nodeId, m.GetPDiskId());
        if (auto *pdisk = FindPDisk(pdiskId)) {
            if (CompareMetrics(pdisk->PersistedMetrics, m, pdisk->MetricsCommitted)) {
                pdisk->PersistedMetrics.CopyFrom(m);
                pdisk->MetricsCommitted = true;
                pdiskIds.push_back(pdiskId);
            }

            const ui32 oldSlotSizeInUnits = pdisk->GetEffectiveSlotSizeInUnits();
            if (pdisk->UpdatePDiskMetrics(m, now)) {
                // this PDisk just did obtain full metrics set, we can unblock any pending SelectGroups operations
                for (auto& [id, slot] : pdisk->VSlotsOnPDisk) {
                    if (slot->Group) {
                        groupsToCheck.insert(slot->Group->ID);
                    }
                }
            }
            if (pdisk->GetEffectiveSlotSizeInUnits() != oldSlotSizeInUnits) {
                RecomputePDiskNumActiveDynamicSlots(pdisk);
            }
            pdisk->UpdateOperational(true);

            SysViewChangedPDisks.insert(pdiskId);
        } else if (const auto it = StaticPDisks.find(pdiskId); it != StaticPDisks.end()) {
            it->second.PDiskMetrics = m;
            it->second.PDiskMetricsUpdateTimestamp = now;
        } else {
            YDB_LOG_NOTICE("PDisk not found",
                {"marker", "BSCTXUDM03"},
                {"PDiskId", pdiskId});
        }
    }

    UpdateWaitingGroups(groupsToCheck);

    // process VDisk status
    ProcessVDiskStatus(nodeId, record.GetVDiskStatus());

    Execute(new TTxUpdateDiskMetrics(this, std::move(pdiskIds), std::move(vslotIds), std::move(databaseSpaceLatches)));
}

bool TBlobStorageController::CompareMetrics(const NKikimrBlobStorage::TPDiskMetrics& prev,
        const NKikimrBlobStorage::TPDiskMetrics& cur, bool committedAtLeastOnce) {
    if (prev.HasPDiskUsage() != cur.HasPDiskUsage()) {
        return true; // PDiskUsage field has been set or unset
    } else if (prev.HasPDiskUsage() && abs(prev.GetPDiskUsage() - cur.GetPDiskUsage()) >= 1.0) {
        return true; // significant change to persist
    }

    if (prev.HasAvailableSize() != cur.HasAvailableSize() || prev.HasTotalSize() != cur.HasTotalSize()) {
        return true;
    } else if (prev.HasTotalSize() && prev.HasAvailableSize() && prev.GetTotalSize() && cur.GetTotalSize()) {
        const double r1 = (double)prev.GetAvailableSize() / prev.GetTotalSize();
        const double r2 = (double)cur.GetAvailableSize() / cur.GetTotalSize();
        if (abs(r1 - r2) >= 0.01) {
            return true;
        }
    }

    google::protobuf::util::MessageDifferencer diff;
    if (committedAtLeastOnce) {
        diff.IgnoreField(prev.GetDescriptor()->FindFieldByNumber(NKikimrBlobStorage::TPDiskMetrics::kAvailableSizeFieldNumber));
        diff.IgnoreField(prev.GetDescriptor()->FindFieldByNumber(NKikimrBlobStorage::TPDiskMetrics::kPDiskUsageFieldNumber));
    }
    return !diff.Compare(prev, cur);
}

bool TBlobStorageController::CompareMetrics(const NKikimrBlobStorage::TVDiskMetrics& prev,
        const NKikimrBlobStorage::TVDiskMetrics& cur, bool committedAtLeastOnce) {
#define COMPARE_FIELD(NAME, MARGIN) \
    if (prev.Has##NAME() != cur.Has##NAME() || (prev.Has##NAME() && abs(prev.Get##NAME() - cur.Get##NAME()) >= MARGIN)) { \
        return true; \
    }
    COMPARE_FIELD(NormalizedOccupancy, 0.01)
    COMPARE_FIELD(VDiskSlotUsage, 1.0)
    COMPARE_FIELD(VDiskRawUsage, 1.0)
#undef COMPARE_FIELD

    if (prev.HasAvailableSize() != cur.HasAvailableSize() || prev.HasAllocatedSize() != cur.HasAllocatedSize()) {
        return true;
    }
    const ui64 prevTotalSize = prev.GetAvailableSize() + prev.GetAllocatedSize();
    const ui64 curTotalSize = cur.GetAvailableSize() + cur.GetAllocatedSize();
    if (prevTotalSize != curTotalSize) {
        return true;
    }
    if (prevTotalSize && curTotalSize) {
        const double r1 = (double)prev.GetAllocatedSize() / prevTotalSize;
        const double r2 = (double)cur.GetAllocatedSize() / curTotalSize;
        if (abs(r1 - r2) >= 0.01) {
            return true;
        }
    }

    if (prev.HasSatisfactionRank() != cur.HasSatisfactionRank()) {
        return true;
    }

    google::protobuf::util::MessageDifferencer diff;
    if (committedAtLeastOnce) {
        auto *desc = prev.GetDescriptor();
        diff.IgnoreField(desc->FindFieldByNumber(NKikimrBlobStorage::TVDiskMetrics::kSatisfactionRankFieldNumber));
        diff.IgnoreField(desc->FindFieldByNumber(NKikimrBlobStorage::TVDiskMetrics::kAvailableSizeFieldNumber));
        diff.IgnoreField(desc->FindFieldByNumber(NKikimrBlobStorage::TVDiskMetrics::kAllocatedSizeFieldNumber));
        diff.IgnoreField(desc->FindFieldByNumber(NKikimrBlobStorage::TVDiskMetrics::kNormalizedOccupancyFieldNumber));
        diff.IgnoreField(desc->FindFieldByNumber(NKikimrBlobStorage::TVDiskMetrics::kVDiskSlotUsageFieldNumber));
        diff.IgnoreField(desc->FindFieldByNumber(NKikimrBlobStorage::TVDiskMetrics::kVDiskRawUsageFieldNumber));
    }
    return !diff.Compare(prev, cur);
}

} // NKikimr::NBsController
