#include "database_status.h"

#include <util/string/cast.h>

#include <algorithm>

namespace NBridgeSkipper {

TDatabaseDirectory::TDatabaseDirectory(const TDatabaseCatalog& owners)
    : Owners(owners) {
    for (const auto& [path, owner] : Owners) {
        if (owner.Path && owner.ValidUntil) {
            OwnerExpirations.push_back(owner.ValidUntil);
        }
    }
    std::sort(OwnerExpirations.begin(), OwnerExpirations.end());
}

TMonotonic TDatabaseStatus::NextExpiry(TMonotonic now, TDuration ttl) const {
    auto next = TMonotonic::Max();
    if (Storage && StorageError.empty() && now < Storage->SentAt + ttl) {
        next = Storage->SentAt + ttl;
    }
    if (Catalog) {
        const auto expires = CatalogSentAt + TDuration::Minutes(1);
        if (CatalogError.empty() && now < expires) {
            next = std::min(next, expires);
        }
        const auto& owners = Catalog->OwnerExpirations;
        const auto it = std::upper_bound(owners.begin(), owners.end(), now);
        if (it != owners.end()) {
            next = std::min(next, *it);
        }
    }
    return next;
}

TString TDatabaseStatus::Coverage(std::optional<ui64> generation, TMonotonic now, TDuration ttl) const {
    if (!StorageError.empty()) {
        return StorageError;
    }
    if (!Storage) {
        return "Awaiting storage report";
    }
    if (Storage->Generation != generation || now >= Storage->SentAt + ttl) {
        return "Stale storage report";
    }
    if (!CatalogError.empty()) {
        return CatalogError;
    }
    if (!Catalog || now >= CatalogSentAt + TDuration::Minutes(1)) {
        return "Database directory unavailable or stale";
    }
    if (Storage->Unattributed) {
        return "Some storage pools have no known database";
    }
    return {};
}

std::map<TString, TDatabaseStatus::TEntry> TDatabaseStatus::DatabaseEntries(TMonotonic now) const {
    std::map<TString, TEntry> entries;
    if (Storage) {
        for (const auto& [path, copies] : Storage->Owners) {
            entries[path].Owners.emplace(path, &copies);
        }
    }
    if (Catalog) {
        for (const auto& [path, owner] : Catalog->Owners) {
            auto& entry = entries[path];
            entry.StorageOwner = owner.Path;
            entry.Incomplete = now >= owner.ValidUntil;
            if (owner.Path && Storage && Storage->Owners.contains(*owner.Path)) {
                entry.Owners.emplace(*owner.Path, &Storage->Owners.at(*owner.Path));
            } else {
                entry.Incomplete = true;
            }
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
    for (const auto& [path, entry] : DatabaseEntries(now)) {
        TJsonValue database(JSON_MAP);
        database["path"] = path;
        if (entry.StorageOwner) {
            database["storage_owner"] = *entry.StorageOwner;
        }
        database["copies"] = TJsonValue(JSON_ARRAY);
        bool hasOrdinary = false;
        for (const auto& [owner, copies] : entry.Owners) {
            for (const auto& [pile, copy] : *copies) {
                TJsonValue row(JSON_MAP);
                row["owner"] = owner;
                row["pile"] = pile ? TJsonValue(*pile) : TJsonValue(JSON_NULL);
                row["mode"] = copy.Mode;
                row["sync"] = copy.Sync;
                database["copies"].AppendValue(std::move(row));
                hasOrdinary |= copy.Mode == "ORDINARY" || copy.Mode == "MIXED";
            }
        }
        unprotected += hasOrdinary;
        database["incomplete"] = entry.Incomplete;
        result["databases"].AppendValue(std::move(database));
    }
    result["without_full_bridge_protection"] = unprotected;
    TString summary = ::ToString(result["databases"].GetArray().size()) + " databases · "
        + ::ToString(unprotected) + " without full bridge protection";
    if (Storage) {
        summary += " · Observed " + Storage->ObservedAt.ToString();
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

TDatabaseImpact TDatabaseStatus::Assess(const TClusterView& view, const TPlan& plan, EOperationKind kind,
    TMonotonic now, TDuration ttl) const {
    TDatabaseImpact impact;
    if (kind == EOperationKind::Rejoin) {
        return impact;
    }
    impact.CoverageIssue = Coverage(plan.ExpectedGeneration, now, ttl);
    const auto target = EffectivePrimaryAfter(view, plan);
    std::set<TString> removed;
    for (const auto& [pile, after] : plan.Update) {
        if (after == EPileState::Disconnected || after == EPileState::Suspended) {
            removed.insert(pile);
        }
    }
    for (const auto& [path, entry] : DatabaseEntries(now)) {
        auto warn = [&](TString message) { impact.Warnings[path].insert(std::move(message)); };
        if (entry.Incomplete) {
            warn("Storage owner or pool information is incomplete");
        }
        for (const auto& [owner, copies] : entry.Owners) {
            bool bridged = false;
            for (const auto& [pile, copy] : *copies) {
                if (copy.Mode == "MIXED") {
                    warn(owner + " has ordinary pools whose availability is not covered by bridge synchronization");
                } else if (copy.Mode == "ORDINARY") {
                    if (!pile) {
                        warn(owner + " has ordinary storage with unknown placement");
                    } else if (removed.contains(*pile)) {
                        warn(owner + " has ordinary storage on the pile being taken out of service (" + *pile + ")");
                    } else if (kind == EOperationKind::Switchover || (target && plan.Update.contains(*target))) {
                        warn(owner + " has ordinary storage on pile [" + *pile + "]; availability after promotion is unverified");
                    }
                } else if (copy.Mode != "BRIDGED") {
                    warn(owner + " has unknown storage mode");
                }
                bridged |= copy.Mode == "BRIDGED" || copy.Mode == "MIXED";
            }
            if (bridged) {
                const auto it = copies->find(target);
                if (!target || it == copies->end() || it->second.Sync != "SYNCED") {
                    const TString state = it == copies->end() ? TString("no copy reported") : it->second.Sync;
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
