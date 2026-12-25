#include "global_dictionary.h"

#include <ydb/core/tx/columnshard/columnshard_schema.h>

#include <util/generic/hash.h>
#include <util/generic/strbuf.h>

#include <limits>

namespace NKikimr::NOlap::NGlobalDictionary {

namespace {

using TSchema = NColumnShard::Schema;
using TEntries = TSchema::DictionaryEntries;
using TLookup = TSchema::DictionaryLookup;

void ValidateAddress(const TDictionaryAddress& address) {
    YDB_LOG_VERIFY(address.InternalPathId.IsValid());
    YDB_LOG_VERIFY(address.ColumnId);
    YDB_LOG_VERIFY(address.DictionaryId);
}

}   // namespace

TConclusion<bool> TDb::CreateDictionary(const TInternalPathId pathId, const ui32 columnId, const TString& metadata, ui64& dictionaryId) {
    YDB_LOG_VERIFY(pathId.IsValid());
    YDB_LOG_VERIFY(columnId);
    NIceDb::TNiceDb db(Database);
    ui64 lastDictionaryId = 0;
    if (!TSchema::GetSpecialValueOpt(db, TSchema::EValueIds::LastDictionaryId, lastDictionaryId)) {
        return false;
    }
    if (lastDictionaryId == std::numeric_limits<ui64>::max()) {
        return TConclusionStatus::Fail("Global dictionary ID space is exhausted");
    }
    const ui64 nextDictionaryId = lastDictionaryId + 1;
    db.Table<TEntries>().Key(pathId.GetRawValue(), columnId, nextDictionaryId, ui64(0)).Update(NIceDb::TUpdate<TEntries::Data>(metadata),
        NIceDb::TUpdate<TEntries::LastEntityId>(ui64(0)));
    TSchema::SaveSpecialValue(db, TSchema::EValueIds::LastDictionaryId, nextDictionaryId);
    dictionaryId = nextDictionaryId;
    return true;
}

bool TDb::LoadDictionary(const TDictionaryAddress& address, std::optional<TDictionaryInfo>& result) {
    ValidateAddress(address);
    NIceDb::TNiceDb db(Database);
    auto row = db.Table<TEntries>()
                   .Key(address.InternalPathId.GetRawValue(), address.ColumnId, address.DictionaryId, ui64(0))
                   .Select<TEntries::Data, TEntries::LastEntityId>();
    if (!row.IsReady()) {
        return false;
    }
    if (row.IsValid()) {
        result = TDictionaryInfo{ row.GetValue<TEntries::Data>(), row.GetValue<TEntries::LastEntityId>() };
    } else {
        result.reset();
    }
    return true;
}

bool TDb::FindEntityId(const TDictionaryAddress& address, const TString& value, std::optional<ui64>& result) {
    std::vector<std::optional<ui64>> ids;
    if (!FindEntityIds(address, { value }, ids)) {
        return false;
    }
    result = ids.front();
    return true;
}

bool TDb::FindEntityIds(const TDictionaryAddress& address, const std::vector<TString>& values, std::vector<std::optional<ui64>>& result) {
    ValidateAddress(address);
    NIceDb::TNiceDb db(Database);
    std::vector<std::optional<ui64>> ids(values.size());
    bool ready = true;
    for (size_t i = 0; i < values.size(); ++i) {
        auto row = db.Table<TLookup>()
                       .Key(address.InternalPathId.GetRawValue(), address.ColumnId, address.DictionaryId, values[i])
                       .Select<TLookup::EntityId>();
        if (!row.IsReady()) {
            ready = false;
        } else if (row.IsValid()) {
            const ui64 id = row.GetValue<TLookup::EntityId>();
            YDB_LOG_VERIFY(id);
            ids[i] = id;
        }
    }
    if (!ready) {
        return false;
    }
    result = std::move(ids);
    return true;
}

bool TDb::LoadValue(const TDictionaryAddress& address, const ui64 entityId, std::optional<TString>& result) {
    std::vector<std::optional<TString>> values;
    if (!LoadValues(address, { entityId }, values)) {
        return false;
    }
    result = std::move(values.front());
    return true;
}

bool TDb::LoadValues(const TDictionaryAddress& address, const std::vector<ui64>& entityIds, std::vector<std::optional<TString>>& result) {
    ValidateAddress(address);
    NIceDb::TNiceDb db(Database);
    std::vector<std::optional<TString>> values(entityIds.size());
    bool ready = true;
    for (size_t i = 0; i < entityIds.size(); ++i) {
        YDB_LOG_VERIFY(entityIds[i]);
        auto row = db.Table<TEntries>()
                       .Key(address.InternalPathId.GetRawValue(), address.ColumnId, address.DictionaryId, entityIds[i])
                       .Select<TEntries::Data>();
        if (!row.IsReady()) {
            ready = false;
        } else if (row.IsValid()) {
            values[i] = row.GetValue<TEntries::Data>();
        }
    }
    if (!ready) {
        return false;
    }
    result = std::move(values);
    return true;
}

TConclusion<bool> TDb::RegisterValue(const TDictionaryAddress& address, const TString& value, ui64& entityId) {
    std::vector<ui64> ids;
    auto result = RegisterValues(address, { value }, ids);
    if (result.IsSuccess() && result.GetResult()) {
        entityId = ids.front();
    }
    return result;
}

TConclusion<bool> TDb::RegisterValues(const TDictionaryAddress& address, const std::vector<TString>& values, std::vector<ui64>& entityIds) {
    ValidateAddress(address);
    std::optional<TDictionaryInfo> info;
    const bool headerReady = LoadDictionary(address, info);

    THashMap<TStringBuf, size_t> valueIndexes;
    std::vector<TString> uniqueValues;
    std::vector<size_t> positions;
    positions.reserve(values.size());
    for (const auto& value : values) {
        const auto [it, inserted] = valueIndexes.emplace(TStringBuf(value), uniqueValues.size());
        if (inserted) {
            uniqueValues.emplace_back(value);
        }
        positions.emplace_back(it->second);
    }

    std::vector<std::optional<ui64>> ids;
    const bool valuesReady = FindEntityIds(address, uniqueValues, ids);
    if (!headerReady || !valuesReady) {
        return false;
    }
    if (!info) {
        return TConclusionStatus::Fail("Global dictionary does not exist");
    }

    ui64 lastEntityId = info->LastEntityId;
    std::vector<size_t> newValues;
    for (size_t i = 0; i < ids.size(); ++i) {
        if (ids[i]) {
            YDB_LOG_VERIFY(*ids[i] <= info->LastEntityId);
        } else {
            if (lastEntityId == std::numeric_limits<ui64>::max()) {
                return TConclusionStatus::Fail("Global dictionary entity ID space is exhausted");
            }
            ids[i] = ++lastEntityId;
            newValues.emplace_back(i);
        }
    }

    std::vector<ui64> result;
    result.reserve(positions.size());
    for (const auto position : positions) {
        result.emplace_back(*ids[position]);
    }

    NIceDb::TNiceDb db(Database);
    for (const auto i : newValues) {
        db.Table<TEntries>()
            .Key(address.InternalPathId.GetRawValue(), address.ColumnId, address.DictionaryId, *ids[i])
            .Update(NIceDb::TUpdate<TEntries::Data>(uniqueValues[i]));
        db.Table<TLookup>()
            .Key(address.InternalPathId.GetRawValue(), address.ColumnId, address.DictionaryId, uniqueValues[i])
            .Update(NIceDb::TUpdate<TLookup::EntityId>(*ids[i]));
    }
    if (!newValues.empty()) {
        db.Table<TEntries>()
            .Key(address.InternalPathId.GetRawValue(), address.ColumnId, address.DictionaryId, ui64(0))
            .Update(NIceDb::TUpdate<TEntries::LastEntityId>(lastEntityId));
    }
    entityIds = std::move(result);
    return true;
}

}   // namespace NKikimr::NOlap::NGlobalDictionary
