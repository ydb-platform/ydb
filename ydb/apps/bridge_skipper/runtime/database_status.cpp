#include "database_status.h"

#include <util/string/cast.h>

#include <algorithm>
#include <tuple>

namespace NBridgeSkipper {

namespace {

TString StorageModeName(EStorageMode mode) {
    switch (mode) {
        case EStorageMode::Ordinary: return "ORDINARY";
        case EStorageMode::Bridged: return "BRIDGED";
        case EStorageMode::Mixed: return "MIXED";
        default: return "UNKNOWN";
    }
}

TString SyncName(ESynchronizationStatus sync) {
    switch (sync) {
        case ESynchronizationStatus::Synced: return "SYNCED";
        case ESynchronizationStatus::Syncing: return "SYNCING";
        case ESynchronizationStatus::NotRequired: return "NOT_REQUIRED";
        case ESynchronizationStatus::Pending: return "PENDING";
        default: return "UNKNOWN";
    }
}

} // namespace

TDatabaseDirectory::TDatabaseDirectory(const TDatabaseCatalog& owners)
    : Owners(owners) {
    for (const auto& [path, owner] : Owners) {
        if (owner.Path && owner.ValidUntil) {
            OwnerExpirations.push_back(owner.ValidUntil);
        }
    }
    std::sort(OwnerExpirations.begin(), OwnerExpirations.end());
}

TMonotonic TDatabaseStatus::NextReportExpiry(TMonotonic now, TDuration ttl) const {
    auto next = TMonotonic::Max();
    if (Storage && StorageError.empty() && now < Storage->SentAt + ttl) {
        next = Storage->SentAt + ttl;
    }
    if (Catalog) {
        const auto expires = CatalogSentAt + DatabaseDirectoryTtl;
        if (now < expires) {
            next = std::min(next, expires);
        }
    }
    return next;
}

TMonotonic TDatabaseStatus::NextExpiry(TMonotonic now, TDuration ttl) const {
    auto next = NextReportExpiry(now, ttl);
    if (Catalog) {
        const auto& owners = Catalog->OwnerExpirations;
        const auto it = std::upper_bound(owners.begin(), owners.end(), now);
        if (it != owners.end()) {
            next = std::min(next, *it);
        }
    }
    return next;
}

std::pair<TString, TString> TDatabaseStatus::CoverageState(
    std::optional<ui64> generation,
    TMonotonic now,
    TDuration ttl) const
{
    // Every independent gap is reported, so a new one cannot hide behind an existing one.
    TString kinds;
    TString issues;
    auto gap = [&](TStringBuf kind, const TString& issue) {
        kinds += (kinds.empty() ? "" : ",") + TString(kind);
        issues += (issues.empty() ? "" : "; ") + issue;
    };
    if (!StorageError.empty()) {
        gap("STORAGE_UNAVAILABLE", StorageError);
    } else if (!Storage) {
        gap("STORAGE_AWAITING", "Awaiting storage report");
    } else if (Storage->Generation != generation || now >= Storage->SentAt + ttl) {
        gap("STORAGE_STALE", "Stale storage report");
    }
    if (!Catalog || now >= CatalogSentAt + DatabaseDirectoryTtl) {
        if (CatalogError.empty()) {
            gap("DIRECTORY_STALE", "Database directory unavailable or stale");
        } else {
            gap("DIRECTORY_UNAVAILABLE", CatalogError);
        }
    }
    if (Storage && Storage->Unattributed) {
        gap("UNATTRIBUTED_POOLS", "Some storage pools have no known database");
    }
    return {kinds, issues};
}

TString TDatabaseStatus::Coverage(std::optional<ui64> generation, TMonotonic now, TDuration ttl) const {
    return CoverageState(generation, now, ttl).second;
}

std::map<TString, TDatabaseStatus::TEntry> TDatabaseStatus::DatabaseEntries(
    const TDatabaseCatalog* catalog, TMonotonic now) const
{
    std::map<TString, TEntry> entries;
    if (Storage) {
        for (const auto& [path, copies] : Storage->Owners) {
            entries[path].Owners.emplace(path, &copies);
        }
    }
    if (catalog) {
        for (const auto& [path, owner] : *catalog) {
            auto& entry = entries[path];
            if (!owner.Path || now >= owner.ValidUntil) {
                entry.Incomplete = true;
                continue;
            }
            entry.Owner = &owner;
            if (Storage) {
                const auto it = Storage->Owners.find(*owner.Path);
                if (it != Storage->Owners.end()) {
                    entry.Owners.emplace(it->first, &it->second);
                    continue;
                }
            }
            entry.Incomplete = true;
        }
    }
    return entries;
}

NJson::TJsonValue TDatabaseStatus::ToJson(std::optional<ui64> generation, TMonotonic now, TDuration ttl) const {
    using namespace NJson;
    TJsonValue result(JSON_MAP);
    result["coverage_issue"] = Coverage(generation, now, ttl);
    result["databases"] = TJsonValue(JSON_ARRAY);
    if (Storage) {
        result["generation"] = ::ToString(Storage->Generation);
        result["observed_at"] = Storage->ObservedAt.ToString();
    }
    ui64 unprotected = 0;
    ui64 unknownProtection = 0;
    for (const auto& [path, entry] : DatabaseEntries(Catalog ? &Catalog->Owners : nullptr, now)) {
        TJsonValue database(JSON_MAP);
        database["path"] = path;
        if (entry.Owner) {
            database["storage_owner"] = *entry.Owner->Path;
        }
        database["copies"] = TJsonValue(JSON_ARRAY);
        bool hasOrdinary = false;
        for (const auto& [owner, copies] : entry.Owners) {
            for (const auto& [pile, copy] : *copies) {
                TJsonValue row(JSON_MAP);
                row["owner"] = owner;
                row["pile"] = pile ? TJsonValue(*pile) : TJsonValue(JSON_NULL);
                row["mode"] = StorageModeName(copy.Mode);
                row["sync"] = SyncName(copy.Sync);
                database["copies"].AppendValue(std::move(row));
                hasOrdinary |= copy.HasOrdinaryPools();
            }
        }
        unprotected += hasOrdinary;
        unknownProtection += entry.Incomplete && !hasOrdinary;
        database["incomplete"] = entry.Incomplete;
        result["databases"].AppendValue(std::move(database));
    }
    result["without_full_bridge_protection"] = unprotected;
    result["unknown_bridge_protection"] = unknownProtection;
    TString summary = ::ToString(result["databases"].GetArray().size()) + " databases · "
        + ::ToString(unprotected) + " without full bridge protection";
    if (unknownProtection) {
        summary += " · " + ::ToString(unknownProtection) + " with unknown bridge protection";
    }
    const auto& issue = result["coverage_issue"].GetString();
    if (!issue.empty()) {
        summary += " · " + issue;
    }
    result["summary"] = std::move(summary);
    return result;
}

std::optional<TString> EffectivePrimaryAfter(const TClusterView& view, const TPlan& plan) {
    std::optional<TString> primary;
    for (const auto& [pile, before] : view.Piles) {
        const auto update = plan.Update.find(pile);
        const auto after = update == plan.Update.end() ? before : update->second;
        if (after == EPileState::Promoted) {
            return pile;
        }
        if (after == EPileState::Primary) {
            primary = pile;
        }
    }
    return primary;
}

TDatabaseImpact TDatabaseStatus::Assess(const TDatabaseCatalog& owners, const TClusterView& view, const TPlan& plan,
    EOperationKind kind, TMonotonic now, TDuration ttl) const
{
    TDatabaseImpact impact;
    if (kind == EOperationKind::Rejoin) {
        return impact;
    }
    impact.ValidUntil = NextReportExpiry(now, ttl);
    std::tie(impact.CoverageKind, impact.CoverageIssue) = CoverageState(plan.ExpectedGeneration, now, ttl);
    const auto target = EffectivePrimaryAfter(view, plan);
    // Losing a PROMOTED pile moves the effective primary without naming the new one in the update.
    const bool primaryChanges = target != EffectivePrimaryAfter(view, TPlan{}) || (target && plan.Update.contains(*target));
    std::set<TString> removed;
    for (const auto& [pile, after] : plan.Update) {
        if (after == EPileState::Disconnected || after == EPileState::Suspended) {
            removed.insert(pile);
        }
    }
    for (const auto& [path, entry] : DatabaseEntries(&owners, now)) {
        if (entry.Owner) {
            impact.ValidUntil = std::min(impact.ValidUntil, entry.Owner->ValidUntil);
        }
        auto warn = [&](TString message) { impact.Warnings[path].insert(std::move(message)); };
        if (entry.Incomplete) {
            warn("Storage owner or pool information is incomplete");
        }
        for (const auto& [owner, copies] : entry.Owners) {
            bool bridged = false;
            for (const auto& [pile, copy] : *copies) {
                if (copy.Mode == EStorageMode::Mixed) {
                    warn(owner + " has ordinary pools whose availability is not covered by bridge synchronization");
                } else if (copy.Mode == EStorageMode::Ordinary) {
                    if (!pile) {
                        warn(owner + " has ordinary storage with unknown placement");
                    } else if (removed.contains(*pile)) {
                        warn(owner + " has ordinary storage on the pile being taken out of service (" + *pile + ")");
                    } else if (primaryChanges) {
                        warn(owner + " has ordinary storage on pile [" + *pile + "]; availability after promotion is unverified");
                    } else if (!removed.empty()) {
                        // BSC may omit ordinary groups that are still draining on another pile.
                        warn(owner + " has ordinary storage; placement on a pile being taken out of service cannot be ruled out");
                    }
                } else if (copy.Mode != EStorageMode::Bridged) {
                    warn(owner + " has unknown storage mode");
                }
                bridged |= copy.HasBridgedPools();
            }
            if (bridged) {
                const auto it = copies->find(target);
                if (!target || it == copies->end() || it->second.Sync != ESynchronizationStatus::Synced) {
                    const TString state = it == copies->end() ? TString("no copy reported") : SyncName(it->second.Sync);
                    warn(owner + " on the effective primary [" + target.value_or("?") + "]: " + state);
                }
            }
        }
    }
    return impact;
}

NJson::TJsonValue TDatabaseImpact::ToJson() const {
    NJson::TJsonValue result(NJson::JSON_MAP);
    result["coverage_issue"] = CoverageIssue;
    result["coverage_kind"] = CoverageKind;
    result["requires_acknowledgement"] = RequiresAcknowledgement();
    result["warnings"] = NJson::TJsonValue(NJson::JSON_ARRAY);
    for (const auto& [path, reasons] : Warnings) {
        NJson::TJsonValue database(NJson::JSON_MAP);
        database["path"] = path;
        for (const auto& reason : reasons) {
            database["reasons"].AppendValue(reason);
        }
        result["warnings"].AppendValue(std::move(database));
    }
    return result;
}

} // namespace NBridgeSkipper
