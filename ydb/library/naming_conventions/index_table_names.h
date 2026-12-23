#pragma once

#include <string_view>

namespace NKikimr::NTableIndex {

inline constexpr const char* ImplTable = "indexImplTable";

namespace NKMeans {
inline constexpr const char* LevelTable = "indexImplLevelTable";
inline constexpr const char* PostingTable = "indexImplPostingTable";
inline constexpr const char* PrefixTable = "indexImplPrefixTable";
}

namespace NFulltext {
inline constexpr const char* DocsTable = "indexImplDocsTable";
inline constexpr const char* DictTable = "indexImplDictTable";
inline constexpr const char* StatsTable = "indexImplStatsTable";
}

// Only persistent implementation tables have backup data. Transient
// build tables are internal to the index creation operation.
inline constexpr bool IsPersistentImplTable(std::string_view name) {
    return name == ImplTable
        || name == NKMeans::LevelTable || name == NKMeans::PostingTable || name == NKMeans::PrefixTable
        || name == NFulltext::DocsTable || name == NFulltext::DictTable || name == NFulltext::StatsTable;
}

} // namespace NKikimr::NTableIndex
