#pragma once

#include <ydb/core/tx/columnshard/common/path_id.h>

#include <ydb/library/conclusion/result.h>

#include <util/generic/string.h>

#include <optional>
#include <vector>

namespace NKikimr::NTable {
class TDatabase;
}

namespace NKikimr::NOlap::NGlobalDictionary {

struct TDictionaryAddress {
    TInternalPathId InternalPathId;
    ui32 ColumnId = 0;
    ui64 DictionaryId = 0;
};

struct TDictionaryInfo {
    TString Metadata;
    ui64 LastEntityId = 0;
};

class TDb {
private:
    NTable::TDatabase& Database;

public:
    explicit TDb(NTable::TDatabase& database)
        : Database(database)
    {
    }

    TConclusion<bool> CreateDictionary(TInternalPathId pathId, ui32 columnId, const TString& metadata, ui64& dictionaryId);
    bool LoadDictionary(const TDictionaryAddress& address, std::optional<TDictionaryInfo>& result);

    bool FindEntityId(const TDictionaryAddress& address, const TString& value, std::optional<ui64>& result);
    bool FindEntityIds(const TDictionaryAddress& address, const std::vector<TString>& values, std::vector<std::optional<ui64>>& result);

    bool LoadValue(const TDictionaryAddress& address, ui64 entityId, std::optional<TString>& result);
    bool LoadValues(const TDictionaryAddress& address, const std::vector<ui64>& entityIds, std::vector<std::optional<TString>>& result);

    TConclusion<bool> RegisterValue(const TDictionaryAddress& address, const TString& value, ui64& entityId);
    TConclusion<bool> RegisterValues(const TDictionaryAddress& address, const std::vector<TString>& values, std::vector<ui64>& entityIds);
};

}   // namespace NKikimr::NOlap::NGlobalDictionary
