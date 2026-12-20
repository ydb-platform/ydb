#include "index_metadata_scheme.h"

#include <ydb/core/base/table_index.h>

#include <util/generic/hash.h>
#include <util/generic/hash_set.h>
#include <util/string/builder.h>
#include <util/string/printf.h>

#include <algorithm>

namespace NKikimr::NBackup {

bool RequiresIndexRebuild(NKikimrSchemeOp::EIndexType type) {
    // Async index data can lag behind the base table
    return type == NKikimrSchemeOp::EIndexTypeGlobalAsync;
}

TVector<TBackupIndex> GetBackupIndexes(const Ydb::Table::CreateTableRequest& scheme) {
    TVector<TBackupIndex> result;
    result.reserve(scheme.indexes_size());
    for (const auto& index : scheme.indexes()) {
        // Before per-table settings, all relevance indexes had a dictionary.
        const auto& relevance = index.global_fulltext_relevance_index();
        const bool compact = !relevance.has_dict_table_settings()
            && (relevance.has_docs_table_settings() || relevance.has_stats_table_settings());
        const auto type = NTableIndex::TryConvertIndexType(index.type_case(), compact);
        if (!type) {
            continue;
        }
        auto& entry = result.emplace_back();
        entry.Name = index.name();
        if (!RequiresIndexRebuild(*type)) {
            const TVector<TString> keys(index.index_columns().begin(), index.index_columns().end());
            entry.ImplTables = NTableIndex::GetImplTables(*type, keys);
        }
    }
    return result;
}

TVector<TIndexMetadata> MakeIndexesMetadata(
    std::span<const TBackupIndex> indexes,
    ui32 firstExportPrefixNumber,
    bool encrypted) {
    TVector<TIndexMetadata> result;
    ui32 exportPrefixNumber = firstExportPrefixNumber;
    for (const auto& index : indexes) {
        for (const auto& implTable : index.ImplTables) {
            TString implTablePrefix = TStringBuilder() << index.Name << "/" << implTable;
            result.push_back(
                TIndexMetadata{
                    .ExportPrefix =
                        encrypted ? Sprintf("%03u", exportPrefixNumber++) : implTablePrefix,
                    .ImplTablePrefix = std::move(implTablePrefix),
                });
        }
    }
    return result;
}

TString GetIndexMetadataIssue(
    std::span<const TBackupIndex> indexes,
    std::span<const TIndexMetadata> materialized) {
    THashMap<TStringBuf, THashSet<TStringBuf>> listedTables;
    for (const auto& entry : materialized) {
        const TStringBuf path(entry.ImplTablePrefix);
        listedTables[path.Before('/')].insert(path.After('/'));
    }
    for (const auto& index : indexes) {
        const auto* listed = listedTables.FindPtr(index.Name);
        if (!listed) {
            // Definition-only indexes have no entries and can be rebuilt.
            continue;
        }
        const auto expected = index.ImplTables;
        if (expected.empty()) {
            continue;
        }
        for (const auto& table : expected) {
            if (!listed->contains(table)) {
                return TStringBuilder()
                    << "materialized index data is missing from the backup: "
                    << index.Name
                    << "/"
                    << table;
            }
        }
        for (const auto& table : *listed) {
            if (std::find(expected.begin(), expected.end(), std::string_view(table))
                == expected.end()) {
                return TStringBuilder()
                    << "unexpected materialized index table in the backup: "
                    << index.Name
                    << "/"
                    << table;
            }
        }
    }
    return {};
}

} // namespace NKikimr::NBackup
