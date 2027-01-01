#pragma once

#include "pools_tracker.h"

#include <util/generic/map.h>

namespace NKikimr::NWorkloadManager::NPrivate {

// A name subscription survives a missing directory and its recreation.
class TPoolsDirectoryTracker {
public:
    using TListing = THashMap<TString, TPathId>;

    TPoolsDirectoryTracker(ITrackerContext& ctx, const TString& databaseId);

    void StartWatching(TPathId domainKey, ui64 schemeShardId, bool trackDirectory);
    void WatchDirectory();
    void Clear();
    bool CheckPoolExists(const TPoolCheck& check);
    void ExpireChecks(TMonotonic now);
    void OnUpdate(TPathId domainKey, TPathId pathId, TListing listing);
    void OnDelete(TPathId pathId);

    TPoolsTracker& GetPoolsTracker() noexcept {
        return Pools;
    }

private:
    ITrackerContext& Ctx;
    TPoolsTracker Pools;
    TActorId Watcher;
    TPathId PathId;
    // A confirmed missing directory has an empty listing. Before the first notification it is unknown.
    std::optional<TListing> Children;
    TMultiMap<TMonotonic, TPoolCheck> PendingChecks;
};

}   // namespace NKikimr::NWorkloadManager::NPrivate
