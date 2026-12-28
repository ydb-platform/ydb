#include "impl.h"

#include <algorithm>
#include <set>

namespace NKikimr::NBsController {

    namespace {
        using TVSlotInfo = TBlobStorageController::TVSlotInfo;

        bool IsReadyForMigration(const TVSlotInfo& slot) {
            const TBlobStorageController::TPDiskInfo& disk = *slot.PDisk;
            return slot.IsReady && slot.Mood == TMood::Normal && slot.Donors.empty()
                && disk.Operational && disk.Mood == TPDiskMood::Normal && disk.Status == NKikimrBlobStorage::ACTIVE;
        }

        bool NeedsEvacuation(const TVSlotInfo* slot) {
            return slot->PDisk->DecommitStatus == NKikimrBlobStorage::DECOMMIT_IMMINENT;
        }

        // A matching peer may need evacuation too. Prefer its realm only if that realm has work.
        ui32 SelectRealm(const TBlobStorageController::TGroupInfo& group, const std::vector<const TVSlotInfo*>& misplaced) {
            std::set<ui32> evacuatingRealms;
            for (const TVSlotInfo* slot : group.VDisksInGroup) {
                if (NeedsEvacuation(slot)) {
                    evacuatingRealms.insert(slot->RingIdx);
                }
            }
            for (const TVSlotInfo* slot : misplaced) {
                if (evacuatingRealms.contains(slot->RingIdx)) {
                    return slot->RingIdx;
                }
            }
            return misplaced.front()->RingIdx;
        }
    }

    void TBlobStorageController::TTargetLocationPlan::TMove::Add(const TVSlotInfo* slot) {
        Slots.push_back(slot->VSlotId);
        if (NeedsEvacuation(slot)) {
            Spares = ESparePolicy::Evacuation;
        }
    }

    bool TBlobStorageController::TTargetLocationPlan::HasMoves() const {
        return !Preferred.Slots.empty();
    }

    TBlobStorageController::TTargetLocationPlan TBlobStorageController::PlanTargetLocationMigration(
            const TGroupInfo& group, const TStoragePoolInfo::TPDiskFilters& targets) const {
        if (targets.empty() || !IsDynamicGroup(group.ID) || group.DDisk || group.Down || !group.IsPhysicalGroup()) {
            return {};
        }
        if (group.GetMirror3dcConfiguration() != TMirror3dcGroupConfiguration{}) {
            return {};
        }

        std::vector<const TVSlotInfo*> misplaced;
        for (const TVSlotInfo* slot : group.VDisksInGroup) {
            const TNodeLocation* location = HostRecords->FindLocation(slot->VSlotId.NodeId);
            if (!location || !IsReadyForMigration(*slot)) {
                return {};
            }
            const bool matches = std::ranges::any_of(targets, [&](const TStoragePoolInfo::TPDiskFilter& filter) {
                return filter.MatchPDisk(*slot->PDisk, *location);
            });
            if (!matches) {
                misplaced.push_back(slot);
            }
        }
        if (misplaced.empty()) {
            return {};
        }

        TTargetLocationPlan plan;
        if (group.ErasureSpecies != TBlobStorageGroupType::ErasureMirror3dc) {
            // Move one disk at a time. An ordinary move can free the rack needed for evacuation.
            const auto urgent = std::ranges::find_if(misplaced, NeedsEvacuation);
            if (urgent == misplaced.end()) {
                plan.Preferred.Add(misplaced.front());
                return plan;
            }

            plan.Preferred.Add(*urgent);
            const auto ordinary = std::ranges::find_if_not(misplaced, NeedsEvacuation);
            if (ordinary != misplaced.end()) {
                // Use a DECOMMIT_REJECTED spare so the rack's unrestricted spare stays available.
                plan.Fallback.Add(*ordinary);
                plan.Fallback.Spares = TTargetLocationPlan::ESparePolicy::ReserveForEvacuation;
            }
            return plan;
        }

        // Keep two realms intact until replication and donor cleanup finish.
        const ui32 realm = SelectRealm(group, misplaced);
        std::erase_if(misplaced, [realm](const TVSlotInfo* slot) { return slot->RingIdx != realm; });
        // Evacuations require DECOMMIT_NONE destinations. Ordinary moves can use other spares later.
        const bool evacuating = std::ranges::any_of(misplaced, NeedsEvacuation);
        for (const TVSlotInfo* slot : misplaced) {
            if (!evacuating || NeedsEvacuation(slot)) {
                plan.Preferred.Add(slot);
            }
        }

        // A retained disk may pin the realm to the old datacenter.
        for (const TVSlotInfo* slot : group.VDisksInGroup) {
            if (slot->RingIdx == realm) {
                plan.Fallback.Add(slot);
            }
        }
        if (plan.Fallback.Slots.size() == plan.Preferred.Slots.size()) {
            plan.Fallback = {};
        }
        return plan;
    }

    void TBlobStorageController::CheckTargetLocations() {
        Schedule(TDuration::Seconds(10), NActors::NewEvent<TEvPrivate::TEvCheckTargetLocations>());

        // The pool index can be replaced between activations. Resume after the last key,
        // including after a failed placement, so one blocked group cannot stall the scan.
        constexpr size_t scanLimit = 128;
        auto it = StoragePoolGroups.begin();
        if (TargetLocationCursor) {
            it = StoragePoolGroups.upper_bound(*TargetLocationCursor);
        }
        std::optional<TBoxStoragePoolId> currentPool;
        TStoragePoolInfo::TPDiskFilters targets;
        for (size_t scanned = 0; scanned < scanLimit && it != StoragePoolGroups.end(); ++scanned) {
            const auto& [poolId, groupId] = *it++;
            TargetLocationCursor.emplace(poolId, groupId);
            if (currentPool != poolId) {
                currentPool = poolId;
                targets = StoragePools.at(poolId).GetTargetLocationFilters();
                if (targets.empty()) {
                    // An absent policy needs no moves. An empty list permits no destinations.
                    TargetLocationCursor.emplace(poolId, TGroupId::FromValue(Max<ui32>()));
                    it = StoragePoolGroups.upper_bound(*TargetLocationCursor);
                    continue;
                }
            }

            const TTargetLocationPlan plan = PlanTargetLocationMigration(*FindGroup(groupId), targets);
            if (plan.HasMoves()) {
                std::unique_ptr<TEvControllerUpdateSelfHealInfo> update = NActors::MakeEventUnique<TEvControllerUpdateSelfHealInfo>();
                update->TargetLocationCandidate = FindVSlot(plan.Preferred.Slots.front())->GetVDiskId();
                Send(SelfHealId, update.release());
                break;
            }
        }
        if (it == StoragePoolGroups.end()) {
            TargetLocationCursor.reset();
        }
    }

} // namespace NKikimr::NBsController
