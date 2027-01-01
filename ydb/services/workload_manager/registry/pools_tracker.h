#pragma once

#include "tracker_context.h"

#include <util/generic/hash.h>
#include <util/generic/hash_set.h>

namespace NKikimr::NWorkloadManager::NPrivate {

// Watches resource pools in one database, notifies subscribers of changes,
// and requests CPU scheduler registration for pools discovered in the directory.
class TPoolsTracker {
public:
    TPoolsTracker(ITrackerContext& ctx, const TString& databaseId);

    void Track(const TString& poolId, TPathId pathId);
    void Untrack(const TString& poolId);
    void Subscribe(const TString& poolId, TActorId subscriber);
    void StartWatching(TPathId domainKey, ui64 schemeShardId);
    void ClearPools();

    void OnPoolUpdate(const TString& poolId, TPathId domainKey, TPathId pathId, const NResourcePool::TPoolSettings& config);
    void OnPoolDelete(const TString& poolId, TPathId pathId);

    const NResourcePool::TPoolSettings* GetRegistrationConfig(const TString& poolId, TPathId pathId) const;

    const TString& GetDatabaseId() const noexcept {
        return DatabaseId;
    }

    TPathId GetDomainKey() const noexcept {
        return DomainKey;
    }

    ui64 GetSchemeShardId() const noexcept {
        return SchemeShardId;
    }

    bool Empty() const noexcept {
        return Pools.empty();
    }

private:
    struct TPool {
        TActorId Watcher;
        TPathId PathId;
        std::optional<NResourcePool::TPoolSettings> Config;
        THashSet<TActorId> Subscribers;
        TPathId ListedPathId;
        bool Deleted = false;

        void Clear() {
            Watcher = {};
            PathId = {};
            Config.reset();
            Deleted = false;
        }
    };

    TPool& GetOrCreate(const TString& poolId);
    void StopWatcher(TPool& pool);
    void NotifyPoolSettingsChanged(const TString& poolId, const TPool& pool);

    ITrackerContext& Ctx;
    const TString DatabaseId;
    TPathId DomainKey;
    ui64 SchemeShardId = 0;
    THashMap<TString, TPool> Pools;
};

}   // namespace NKikimr::NWorkloadManager::NPrivate
