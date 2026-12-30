#pragma once

#include "pools_directory_tracker.h"

#include <optional>

namespace NKikimr::NWorkloadManager::NPrivate {

// Watches database lifecycles and manages pool tracking for each database.
class TDatabasesTracker {
public:
    explicit TDatabasesTracker(ITrackerContext& ctx);

    struct TPoolEnableSettings {
        bool Enabled = true;
        bool EnabledOnServerless = false;

        bool IsEnabled(const TString& databaseId) const;
        bool operator==(const TPoolEnableSettings&) const = default;
    };

    struct TDatabaseInfo {
        TString DatabaseId;
        TPathId DomainKey;
        ui64 SchemeShardId;
    };

    void UpdateSettings(TPoolEnableSettings settings);
    TPoolsDirectoryTracker& TrackDatabase(const TString& databaseId);
    // Returns true if the check needs a timeout.
    bool CheckPoolExists(const TString& databaseId, const TPoolCheck& check);
    void ExpireChecks(const TString& databaseId, TMonotonic now);
    void Subscribe(const TString& databaseId, const TString& poolId, TActorId subscriber);
    // nullopt means the watched path now belongs to a different kind of object.
    void OnDatabaseUpdate(const TString& databaseId, std::optional<TDatabaseInfo> info);
    void OnDatabaseDelete(const TString& databaseId, TPathId pathId);

    TPoolsDirectoryTracker& GetPoolsDirectoryTracker(const TString& databaseId);

    TPoolsTracker& GetPoolsTracker(const TString& databaseId) {
        return GetPoolsDirectoryTracker(databaseId).GetPoolsTracker();
    }

    void Clear();

private:
    struct TDatabase {
        TDatabase(ITrackerContext& ctx, const TString& databaseId)
            : Watcher(ctx.WatchDatabase(databaseId))
            , Directory(ctx, databaseId)
        {
        }

        TActorId Watcher;
        TPoolsDirectoryTracker Directory;
    };

    ITrackerContext& Ctx;
    TPoolEnableSettings Settings;
    THashMap<TString, TDatabase> Databases;
};

}   // namespace NKikimr::NWorkloadManager::NPrivate
