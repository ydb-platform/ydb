#include "database_status.h"

#include <util/string/cast.h>

namespace NBridgeSkipper {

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

NJson::TJsonValue TDatabaseStatus::ToJson(std::optional<ui64> generation, TMonotonic now, TDuration ttl) const {
    using namespace NJson;
    TJsonValue result(JSON_MAP);
    result["coverage_issue"] = Coverage(generation, now, ttl);
    result["databases"] = TJsonValue(JSON_ARRAY);
    if (Storage) {
        result["generation"] = ::ToString(Storage->Generation);
        result["observed_at"] = Storage->ObservedAt.ToString();
    }
    std::set<TString> paths;
    if (Storage) {
        for (const auto& [path, copies] : Storage->Owners) {
            paths.insert(path);
        }
    }
    if (Catalog) {
        for (const auto& [path, owner] : *Catalog) {
            paths.insert(path);
        }
    }
    ui64 unprotected = 0;
    for (const auto& path : paths) {
        TJsonValue database(JSON_MAP);
        database["path"] = path;
        std::set<TString> owners{path};
        bool unresolved = false;
        if (Catalog && Catalog->contains(path)) {
            const auto& owner = Catalog->at(path);
            if (owner.Path) {
                owners.insert(*owner.Path);
                database["storage_owner"] = *owner.Path;
            } else {
                unresolved = true;
            }
        }
        database["copies"] = TJsonValue(JSON_ARRAY);
        bool hasOrdinary = false;
        for (const auto& owner : owners) {
            if (!Storage || !Storage->Owners.contains(owner)) {
                if (owner != path || owners.size() == 1) {
                    unresolved = true;
                }
                continue;
            }
            for (const auto& [pile, copy] : Storage->Owners.at(owner)) {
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
        database["incomplete"] = unresolved;
        result["databases"].AppendValue(std::move(database));
    }
    result["without_full_bridge_protection"] = unprotected;
    return result;
}

} // namespace NBridgeSkipper
