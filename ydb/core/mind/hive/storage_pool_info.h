#pragma once

#include "hive.h"
#include "storage_group_info.h"

#include <algorithm>
#include <unordered_set>

namespace NKikimr {
namespace NHive {

using namespace NKikimrBlobStorage;

class THive;

struct TStoragePoolInfo {
    struct TStats {
        double MinUsage;
        TStorageGroupId MinUsageGroupId;
        double MaxUsage;
        TStorageGroupId MaxUsageGroupId;
        double Scatter = 0;
    };

    struct THistoryEntry {
        TTabletId Tablet;
        ui32 Channel;
        ui32 Generation;

        std::strong_ordering operator<=>(const THistoryEntry& other) const = default;
    };

    struct THistoryHash {
        size_t operator ()(const THistoryEntry& a) const {
            return hash_combiner::hash_val(a.Tablet, a.Channel, a.Generation);
        }
    };

    THiveSharedSettings* Settings;

    NKikimrConfig::THiveConfig::EHiveStorageBalanceStrategy GetBalanceStrategy() const {
        return Settings->GetStorageBalanceStrategy();
    }

    NKikimrConfig::THiveConfig::EHiveStorageSelectStrategy GetSelectStrategy() const {
        return Settings->GetStorageSelectStrategy();
    }

    bool GetSafeMode() const {
        return Settings->GetStorageSafeMode();
    }

    double GetOvercommit() const {
        return Settings->GetStorageOvercommit();
    }

    double GetOvercommitIOPS() const {
        return GetOvercommit();
    }

    double GetOvercommitThroughput() const {
        return GetOvercommit();
    }

    double GetOvercommitSize() const {
        return GetOvercommit();
    }


    TString Name;
    THashMap<TStorageGroupId, TStorageGroupInfo> Groups;
    TInstant LastUpdate;
    ui64 RefreshRevision = 0;
    ui64 BackupPileAddedGeneration = 0;
    TVector<TTabletId> TabletsWaiting;
    ui32 ConfigurationGeneration = 0; // used to discard cache across configuration changes
    std::unordered_set<TStorageGroupId> InactiveGroups; // persisted shrink decisions
    TVector<TStorageGroupId> GroupsToRemove; // inactive groups confirmed in this pool
    bool ResumeShrinkOnRefresh = false;
    ui64 ConsoleVersion = 0;
    TSubDomainKey ShrinkDomain;
    ui64 ConfirmationCookie = 0;
    // Execute removes history from the live tablet. Keep Done behind its commit,
    // including when a new shrink starts between Execute and Complete.
    THashMap<TStorageGroupId, size_t> PendingHistoryRemovals;

    void BeginHistoryRemoval(const THistoryEntry& entry, TStorageGroupId group, THashSet<TStorageGroupId>& removedGroups) {
        RemainingHistory.erase(entry);
        if (removedGroups.insert(group).second) {
            ++PendingHistoryRemovals[group];
        }
    }

    bool FinishHistoryRemoval(TStorageGroupId group) {
        auto it = PendingHistoryRemovals.find(group);
        Y_ABORT_UNLESS(it != PendingHistoryRemovals.end());
        if (--it->second) {
            return false;
        }
        PendingHistoryRemovals.erase(it);
        return InactiveGroups.contains(group);
    }
    THashSet<THistoryEntry, THistoryHash> RemainingHistory;
    bool ShrinkRequestPending = false;
    bool NeedShrinkFromTenant = false;
    std::optional<std::unordered_set<TStorageGroupId>> PendingTenantDone;
    std::optional<std::unordered_set<TStorageGroupId>> TenantGroupsToRemove;
    ui64 ShrinkRevision = 0;
    bool ShrinkHistoryInitialized = false;

    bool IsShrinkHistoryCommitted() const {
        return !ShrinkRequestPending && ShrinkHistoryInitialized && !ResumeShrinkOnRefresh && RemainingHistory.empty() &&
            std::ranges::none_of(PendingHistoryRemovals, [&](const auto& item) {
                return InactiveGroups.contains(item.first);
            });
    }

    ui64 BeginShrink() {
        RemainingHistory.clear();
        ShrinkHistoryInitialized = false;
        return ++ShrinkRevision;
    }
    TEvHive::TEvShrinkStoragePool::TPtr ShrinkRequest;

    TStoragePoolInfo(const TString& name, THiveSharedSettings* hive);
    TStoragePoolInfo(const TStoragePoolInfo&) = delete;
    TStoragePoolInfo(TStoragePoolInfo&&) = delete;
    TStoragePoolInfo& operator =(const TStoragePoolInfo&) = delete;
    TStoragePoolInfo& operator =(TStoragePoolInfo&&) = delete;
    bool AcquireAllocationUnit(const TLeaderTabletInfo* tablet, ui32 channel, TStorageGroupId groupId);
    bool ReleaseAllocationUnit(const TLeaderTabletInfo* tablet, ui32 channel, TStorageGroupId groupId);
    TStorageGroupInfo& GetStorageGroup(TStorageGroupId groupId);
    void UpdateStorageGroup(TStorageGroupId groupId, const TGroupMetrics::TGroupParameters& groupParameters);
    void RemoveUnreportedGroup(TStorageGroupId groupId);
    // Guarantees to first call filter on all groups, then call calculateUsage on ones that passed the filter
    const TGroupMetrics::TGroupParameters* FindFreeAllocationUnit(std::function<bool(const TStorageGroupInfo&)> filter,
                                                                                    std::function<double(const TStorageGroupInfo*)> calculateUsage = [](const TStorageGroupInfo* group) {
                                                                                        return group->GetUsage();
                                                                                    });
    bool IsBalanceByIOPS() const;
    bool IsBalanceByThroughput() const;
    bool IsBalanceBySize() const;
    bool IsFresh() const;
    void SetAsFresh();
    void Invalidate();
    THolder<TEvControllerSelectGroups::TGroupParameters> BuildRefreshRequest() const;
    bool AddTabletToWait(TTabletId tabletId);
    bool SetShrinkRequest(TEvHive::TEvShrinkStoragePool::TPtr ev);
    TVector<TTabletId> PullWaitingTablets();
    template <NKikimrConfig::THiveConfig::EHiveStorageSelectStrategy Strategy>
    size_t SelectGroup(const TVector<double>& groupCandidateUsages);
    TStats GetStats() const;

private:
    size_t RoundRobinPos = 0;
};

}
}
