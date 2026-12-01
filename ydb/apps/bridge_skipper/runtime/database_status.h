#pragma once

#include <ydb/apps/bridge_skipper/domain/types.h>
#include <library/cpp/json/json_value.h>
#include <memory>

namespace NBridgeSkipper {

// A missing pile name denotes unknown placement. The empty name is a real pile.
struct TDatabaseCopy {
    TString Mode;
    TString Sync;
    bool operator==(const TDatabaseCopy&) const = default;
};

using TDatabaseCopies = std::map<std::optional<TString>, TDatabaseCopy>;

struct TDatabaseStorage {
    ui64 Generation = 0;
    TInstant ObservedAt;
    TMonotonic SentAt;
    std::map<TString, TDatabaseCopies> Owners;
    bool Unattributed = false;
};

// A serverless database can also have pools of its own.
struct TDatabaseOwner {
    std::optional<TString> Path;
    TMonotonic CheckedAt;
};
using TDatabaseCatalog = std::map<TString, TDatabaseOwner>;

struct TDatabaseStatus {
    std::shared_ptr<const TDatabaseStorage> Storage;
    std::shared_ptr<const TDatabaseCatalog> Catalog;
    TMonotonic CatalogSentAt;
    TString StorageError;
    TString CatalogError;

    TString Coverage(std::optional<ui64> generation, TMonotonic now, TDuration ttl) const;
    NJson::TJsonValue ToJson(std::optional<ui64> generation, TMonotonic now, TDuration ttl) const;
};

} // namespace NBridgeSkipper
