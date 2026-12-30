#include "pools_directory_tracker.h"

namespace NKikimr::NWorkloadManager::NPrivate {

TPoolsDirectoryTracker::TPoolsDirectoryTracker(ITrackerContext& ctx, const TString& databaseId)
    : Ctx(ctx)
    , Pools(ctx, databaseId)
{
}

void TPoolsDirectoryTracker::StartWatching(TPathId domainKey, ui64 schemeShardId, bool trackDirectory) {
    if (Watcher && Pools.GetSchemeShardId() != schemeShardId) {
        // A replacement watcher must establish its own listing before answering checks.
        if (Children) {
            for (const auto& [name, _] : *Children) {
                Pools.Untrack(name);
            }
            Children.reset();
        }
        Ctx.StopWatcher(Watcher);
        Watcher = {};
        PathId = {};
    }
    Pools.StartWatching(domainKey, schemeShardId);
    if (trackDirectory) {
        WatchDirectory();
    }
}

void TPoolsDirectoryTracker::WatchDirectory() {
    if (!Watcher && Pools.GetSchemeShardId()) {
        Watcher = Ctx.WatchPoolsDirectory(Pools.GetDatabaseId(), Pools.GetSchemeShardId());
    }
}

void TPoolsDirectoryTracker::Clear() {
    if (Watcher) {
        Ctx.StopWatcher(Watcher);
        Watcher = {};
    }
    PathId = {};
    Children.reset();
    for (const auto& [_, check] : PendingChecks) {
        Ctx.ReplyPoolCheck(check, std::nullopt);
    }
    PendingChecks.clear();
    Pools.ClearPools();
}

bool TPoolsDirectoryTracker::CheckPoolExists(const TPoolCheck& check) {
    if (Children) {
        Ctx.ReplyPoolCheck(check, Children->contains(check.PoolId));
        return false;
    }
    PendingChecks.emplace(check.Deadline, check);
    return true;
}

void TPoolsDirectoryTracker::ExpireChecks(TMonotonic now) {
    while (!PendingChecks.empty() && PendingChecks.begin()->first <= now) {
        auto it = PendingChecks.begin();
        Ctx.ReplyPoolCheck(it->second, std::nullopt);
        PendingChecks.erase(it);
    }
}

void TPoolsDirectoryTracker::OnUpdate(TPathId domainKey, TPathId pathId, TListing listing) {
    if (domainKey != Pools.GetDomainKey()) {
        return;
    }
    if (PathId && pathId.OwnerId == PathId.OwnerId && pathId.LocalPathId < PathId.LocalPathId) {
        return;
    }
    PathId = pathId;
    if (!Children) {
        Children.emplace();
    }
    for (const auto& [name, id] : listing) {
        const auto* previous = Children->FindPtr(name);
        if (!previous || *previous != id) {
            Pools.Track(name, id);
        }
    }
    for (const auto& [name, _] : *Children) {
        if (!listing.contains(name)) {
            Pools.Untrack(name);
        }
    }
    Children = std::move(listing);
    for (const auto& [_, check] : PendingChecks) {
        Ctx.ReplyPoolCheck(check, Children->contains(check.PoolId));
    }
    PendingChecks.clear();
}

void TPoolsDirectoryTracker::OnDelete(TPathId pathId) {
    if (pathId && PathId && pathId.OwnerId != PathId.OwnerId) {
        return;
    }
    OnUpdate(Pools.GetDomainKey(), pathId ? pathId : PathId, {});
}

}   // namespace NKikimr::NWorkloadManager::NPrivate
