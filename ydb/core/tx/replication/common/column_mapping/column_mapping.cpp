#include "column_mapping.h"

#include <util/generic/hash_set.h>
#include <util/string/builder.h>

namespace NKikimr::NReplication {

std::variant<TColumnHistory, TString> AdvanceColumns(const TColumnHistory* previous, const TColumnSchema& schema) {
    if (schema.PrimaryKey.empty()) {
        return TString("Missing CDC primary key");
    }
    TColumnHistory next;
    next.Version = schema.Version;
    next.PrimaryKey = schema.PrimaryKey;
    if (previous) {
        if (next.Version < previous->Version) {
            return TString("CDC schema version went backwards");
        }
        if (next.PrimaryKey != previous->PrimaryKey) {
            return TString("CDC primary key changed");
        }
        next.MaxId = previous->MaxId;
    }

    THashSet<ui32> ids;
    for (const auto& column : schema.Columns) {
        if (!column.Id || !column.Name || !column.Type || !ids.insert(column.Id).second
            || !next.Columns.emplace(column.Name, TColumnHistory::TIdentity{column.Id, column.Type}).second)
        {
            return TStringBuilder() << "Invalid or duplicate CDC column '" << column.Name << "'";
        }
        if (previous) {
            if (const auto* old = previous->Columns.FindPtr(column.Name)) {
                if (old->Id != column.Id || old->Type != column.Type) {
                    return TStringBuilder() << "CDC column '" << column.Name << "' changed identity from "
                        << old->Id << " (" << old->Type << ") to " << column.Id << " (" << column.Type << ")";
                }
            } else if (column.Id <= previous->MaxId) {
                return TStringBuilder() << "CDC column '" << column.Name << "' reused id " << column.Id;
            } else if (next.Version == previous->Version) {
                return TString("CDC column added without a schema version change");
            }
        }
        next.MaxId = Max(next.MaxId, column.Id);
    }
    if (previous && next.Version == previous->Version && next.Columns.size() != previous->Columns.size()) {
        return TString("CDC column dropped without a schema version change");
    }
    THashSet<TString> keys;
    for (const auto& name : next.PrimaryKey) {
        if (!next.Columns.contains(name) || !keys.insert(name).second) {
            return TStringBuilder() << "Invalid CDC key column '" << name << "'";
        }
    }
    return next;
}

std::variant<TColumnMapping, TString> BuildMapping(const TColumnMapping* previous,
        const TColumnSchema& source, const TColumnSchema& destination)
{
    auto src = AdvanceColumns(previous ? &previous->Source : nullptr, source);
    if (const auto* error = std::get_if<TString>(&src)) {
        return TStringBuilder() << "Source: " << *error;
    }
    auto dst = AdvanceColumns(previous ? &previous->Destination : nullptr, destination);
    if (const auto* error = std::get_if<TString>(&dst)) {
        return TStringBuilder() << "Destination: " << *error;
    }
    TColumnMapping next;
    next.Source = std::get<TColumnHistory>(std::move(src));
    next.Destination = std::get<TColumnHistory>(std::move(dst));
    if (source.PrimaryKey != destination.PrimaryKey || source.Columns.size() != destination.Columns.size()) {
        return TString("Incompatible CDC primary key or column count");
    }

    THashSet<ui32> keys;
    for (const auto& name : source.PrimaryKey) {
        const auto id = next.Source.Columns.at(name).Id;
        keys.insert(id);
        next.KeyTags.push_back(id);
    }
    for (const auto& column : source.Columns) {
        const auto* target = next.Destination.Columns.FindPtr(column.Name);
        if (!target || target->Type != column.Type) {
            return TStringBuilder() << "Cannot map CDC column '" << column.Name << "' (" << column.Type << ")";
        }
        if (!keys.contains(column.Id)) {
            next.Values.emplace(column.Id, TColumnMapping::TValue{target->Id, next.Values.size()});
        }
    }
    return next;
}

} // namespace NKikimr::NReplication
