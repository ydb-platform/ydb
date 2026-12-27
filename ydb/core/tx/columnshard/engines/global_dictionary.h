#pragma once

#include <ydb/core/tx/columnshard/common/dictionary_address.h>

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

struct TDictionaryInfo {
    TString Metadata;
    ui64 LastEntityId = 0;
    ui64 TotalValueBytes = 0;
};

class TDb {
private:
    NTable::TDatabase& Database;

public:
    explicit TDb(NTable::TDatabase& database);

    TConclusion<bool> CreateDictionary(const TDictionaryAddress& address, const TString& metadata);
    bool LoadDictionary(const TDictionaryAddress& address, std::optional<TDictionaryInfo>& result);

    bool FindEntityId(const TDictionaryAddress& address, const TString& value, std::optional<ui64>& result);
    bool FindEntityIds(const TDictionaryAddress& address, const std::vector<TString>& values, std::vector<std::optional<ui64>>& result);

    bool LoadValue(const TDictionaryAddress& address, ui64 entityId, std::optional<TString>& result);
    bool LoadValues(const TDictionaryAddress& address, const std::vector<ui64>& entityIds, std::vector<std::optional<TString>>& result);

    TConclusion<bool> RegisterValue(
        const TDictionaryAddress& address, const TString& value, const NKikimrConfig::TColumnShardConfig& config, ui64& entityId);
    TConclusion<bool> RegisterValues(const TDictionaryAddress& address, const std::vector<TString>& values,
        const NKikimrConfig::TColumnShardConfig& config, std::vector<ui64>& entityIds);
};

}   // namespace NKikimr::NOlap::NGlobalDictionary
