#pragma once

#include <ydb/core/tx/columnshard/common/path_id.h>

#include <ydb/library/conclusion/result.h>

#include <util/generic/hash.h>
#include <util/generic/string.h>

#include <optional>
#include <vector>

namespace NKikimrConfig {
class TColumnShardConfig;
}

namespace NKikimr::NTable {
class TDatabase;
}

namespace NKikimr::NOlap::NGlobalDictionary {

using TDictionaryIds = THashMap<ui64, THashMap<ui32, ui64>>;

struct TDictionaryAddress {
    TInternalPathId InternalPathId;
    ui32 ColumnId = 0;
    ui64 DictionaryId = 0;

    bool IsValid() const;
    TString DebugString() const;
};

class TDb {
private:
    NTable::TDatabase& Database;

public:
    explicit TDb(NTable::TDatabase& database);

    bool LoadValues(const TDictionaryAddress& address, const std::vector<ui64>& entityIds, std::vector<std::optional<TString>>& result);

    TConclusion<bool> RegisterValues(const TDictionaryAddress& address, const std::vector<TString>& values,
        const NKikimrConfig::TColumnShardConfig& config, std::vector<ui64>& entityIds);
};

}   // namespace NKikimr::NOlap::NGlobalDictionary
