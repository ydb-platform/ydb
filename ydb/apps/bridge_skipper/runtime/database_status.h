#pragma once

#include <ydb/apps/bridge_skipper/domain/types.h>
#include <library/cpp/json/json_value.h>
#include <memory>
#include <utility>

namespace NBridgeSkipper {

enum class EStorageMode { Unspecified, Ordinary, Bridged, Mixed };
enum class ESynchronizationStatus { Unknown, NotRequired, Pending, Syncing, Synced };

inline constexpr auto DatabaseDirectoryTtl = TDuration::Minutes(1);

// A missing pile name denotes unknown placement. The empty name is a real pile.
struct TDatabaseCopy {
    EStorageMode Mode = EStorageMode::Unspecified;
    ESynchronizationStatus Sync = ESynchronizationStatus::Unknown;

    bool HasOrdinaryPools() const {
        return Mode == EStorageMode::Ordinary || Mode == EStorageMode::Mixed;
    }

    bool HasBridgedPools() const {
        return Mode == EStorageMode::Bridged || Mode == EStorageMode::Mixed;
    }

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
    TMonotonic ValidUntil;
    TString FailedEndpoint = {};
};
using TDatabaseCatalog = std::map<TString, TDatabaseOwner>;

struct TDatabaseDirectory {
    explicit TDatabaseDirectory(const TDatabaseCatalog& owners);
    TDatabaseCatalog Owners;
    std::vector<TMonotonic> OwnerExpirations;
};

std::optional<TString> EffectivePrimaryAfter(const TClusterView& view, const TPlan& plan);

struct TDatabaseImpact {
    TMonotonic ValidUntil = TMonotonic::Max();
    TString CoverageIssue;
    // Identifies the missing evidence independently of raw RPC status text.
    TString CoverageKind;
    std::map<TString, std::set<TString>> Warnings;
    bool RequiresAcknowledgement() const {
        return !CoverageIssue.empty() || !Warnings.empty();
    }

    NJson::TJsonValue ToJson() const;
};

struct TDatabaseStatus {
    std::shared_ptr<const TDatabaseStorage> Storage;
    std::shared_ptr<const TDatabaseDirectory> Catalog;
    ui64 Revision = 0;
    TMonotonic CatalogSentAt;
    TString StorageError;
    TString CatalogError;

    TDatabaseImpact Assess(const TDatabaseCatalog& owners, const TClusterView& view, const TPlan& plan, EOperationKind kind,
        TMonotonic now, TDuration ttl) const;
    TMonotonic NextExpiry(TMonotonic now, TDuration ttl) const;
    TString Coverage(std::optional<ui64> generation, TMonotonic now, TDuration ttl) const;
    NJson::TJsonValue ToJson(std::optional<ui64> generation, TMonotonic now, TDuration ttl) const;

private:
    TMonotonic NextReportExpiry(TMonotonic now, TDuration ttl) const;
    // {kinds, issues}: comma-separated kinds and "; "-separated issues, both empty when coverage is complete.
    std::pair<TString, TString> CoverageState(std::optional<ui64> generation, TMonotonic now, TDuration ttl) const;

    struct TEntry {
        const TDatabaseOwner* Owner = nullptr;
        std::map<TString, const TDatabaseCopies*> Owners;
        bool Incomplete = false;
    };
    std::map<TString, TEntry> DatabaseEntries(const TDatabaseCatalog* catalog, TMonotonic now) const;
};

} // namespace NBridgeSkipper
