#include "global_dictionary.h"

#include <ydb/core/protos/config.pb.h>
#include <ydb/core/tx/columnshard/columnshard_schema.h>

#include <util/generic/hash.h>
#include <util/generic/strbuf.h>
#include <util/string/builder.h>

namespace NKikimr::NOlap::NGlobalDictionary {

namespace {

using TSchema = NColumnShard::Schema;
using TEntries = TSchema::DictionaryEntries;
using TLookup = TSchema::DictionaryLookup;
using TMetadata = TSchema::DictionaryMetadata;

TConclusionStatus CheckLimit(const TDictionaryAddress& address, TStringBuf name, ui64 current, ui64 additional, ui64 limit) {
    if (current > limit || additional > limit - current) {
        return TConclusionStatus::Fail(TStringBuilder()
                                       << "GlobalDictionary limit exceeded (" << name << "): path=" << address.InternalPathId.GetRawValue()
                                       << ", column=" << address.ColumnId << ", dictionary_id=" << address.DictionaryId
                                       << ", current=" << current << ", additional=" << additional << ", limit=" << limit);
    }
    return TConclusionStatus::Success();
}

}   // namespace

TDb::TDb(NTable::TDatabase& database)
    : Database(database)
{
}

TConclusion<bool> TDb::CreateDictionary(const TDictionaryAddress& address, const TString& metadata) {
    std::optional<TDictionaryInfo> info;
    if (!LoadDictionary(address, info)) {
        return false;
    }
    if (info) {
        return TConclusionStatus::Fail("Global dictionary already exists");
    }
    NIceDb::TNiceDb db(Database);
    db.Table<TMetadata>()
        .Key(address.InternalPathId.GetRawValue(), address.ColumnId, address.DictionaryId)
        .Update(NIceDb::TUpdate<TMetadata::Metadata>(metadata), NIceDb::TUpdate<TMetadata::LastEntityId>(ui64(0)),
            NIceDb::TUpdate<TMetadata::TotalValueBytes>(ui64(0)));
    return true;
}

bool TDb::LoadDictionary(const TDictionaryAddress& address, std::optional<TDictionaryInfo>& result) {
    YDB_LOG_ENSURE(address.IsValid());
    NIceDb::TNiceDb db(Database);
    auto row = db.Table<TMetadata>()
                   .Key(address.InternalPathId.GetRawValue(), address.ColumnId, address.DictionaryId)
                   .Select<TMetadata::Metadata, TMetadata::LastEntityId, TMetadata::TotalValueBytes>();
    if (!row.IsReady()) {
        return false;
    }
    if (row.IsValid()) {
        result = TDictionaryInfo{ row.GetValue<TMetadata::Metadata>(), row.GetValue<TMetadata::LastEntityId>(),
            row.GetValue<TMetadata::TotalValueBytes>() };
    } else {
        result.reset();
    }
    return true;
}

bool TDb::FindEntityId(const TDictionaryAddress& address, const TString& value, std::optional<ui64>& result) {
    YDB_LOG_ENSURE(address.IsValid());
    NIceDb::TNiceDb db(Database);
    auto row =
        db.Table<TLookup>().Key(address.InternalPathId.GetRawValue(), address.ColumnId, address.DictionaryId, value).Select<TLookup::EntityId>();
    if (!row.IsReady()) {
        return false;
    }
    if (row.IsValid()) {
        const ui64 id = row.GetValue<TLookup::EntityId>();
        YDB_LOG_ENSURE(id);
        result = id;
    } else {
        result.reset();
    }
    return true;
}

bool TDb::FindEntityIds(const TDictionaryAddress& address, const std::vector<TString>& values, std::vector<std::optional<ui64>>& result) {
    YDB_LOG_ENSURE(address.IsValid());
    std::vector<std::optional<ui64>> ids(values.size());
    bool ready = true;
    for (size_t i = 0; i < values.size(); ++i) {
        if (!FindEntityId(address, values[i], ids[i])) {
            ready = false;
        }
    }
    if (ready) {
        result = std::move(ids);
    }
    return ready;
}

bool TDb::LoadValue(const TDictionaryAddress& address, const ui64 entityId, std::optional<TString>& result) {
    YDB_LOG_ENSURE(address.IsValid());
    YDB_LOG_ENSURE(entityId);
    NIceDb::TNiceDb db(Database);
    auto row = db.Table<TEntries>()
                   .Key(address.InternalPathId.GetRawValue(), address.ColumnId, address.DictionaryId, entityId)
                   .Select<TEntries::Data>();
    if (!row.IsReady()) {
        return false;
    }
    if (row.IsValid()) {
        result = row.GetValue<TEntries::Data>();
    } else {
        result.reset();
    }
    return true;
}

bool TDb::LoadValues(const TDictionaryAddress& address, const std::vector<ui64>& entityIds, std::vector<std::optional<TString>>& result) {
    YDB_LOG_ENSURE(address.IsValid());
    std::vector<std::optional<TString>> values(entityIds.size());
    bool ready = true;
    for (size_t i = 0; i < entityIds.size(); ++i) {
        if (!LoadValue(address, entityIds[i], values[i])) {
            ready = false;
        }
    }
    if (ready) {
        result = std::move(values);
    }
    return ready;
}

TConclusion<bool> TDb::RegisterValue(
    const TDictionaryAddress& address, const TString& value, const NKikimrConfig::TColumnShardConfig& config, ui64& entityId) {
    std::vector<ui64> ids;
    auto result = RegisterValues(address, { value }, config, ids);
    if (result.IsSuccess() && result.GetResult()) {
        entityId = ids.front();
    }
    return result;
}

TConclusion<bool> TDb::RegisterValues(const TDictionaryAddress& address, const std::vector<TString>& values,
    const NKikimrConfig::TColumnShardConfig& config, std::vector<ui64>& entityIds) {
    if (!address.IsValid()) {
        return TConclusionStatus::Fail("Invalid global dictionary registration address");
    }
    if (values.empty()) {
        entityIds.clear();
        return true;
    }
    std::optional<TDictionaryInfo> info;
    if (!LoadDictionary(address, info)) {
        return false;
    }

    THashMap<TString, ui64> ids;
    std::vector<TString> newValues;
    bool ready = true;
    for (const auto& value : values) {
        auto [it, inserted] = ids.emplace(value, 0);
        if (!inserted) {
            continue;
        }
        std::optional<ui64> id;
        if (info && !FindEntityId(address, value, id)) {
            ready = false;
            continue;
        }
        if (id) {
            if (*id > info->LastEntityId) {
                return TConclusionStatus::Fail("Global dictionary lookup exceeds its entity allocator");
            }
            it->second = *id;
        } else {
            newValues.emplace_back(value);
        }
    }
    if (!ready) {
        return false;
    }

    auto updated = info.value_or(TDictionaryInfo{});
    for (const auto& value : newValues) {
        if (const auto status = CheckLimit(address, "entries count", updated.LastEntityId, 1, config.GetGlobalDictionaryMaxEntriesCount());
            status.IsFail()) {
            return status;
        }
        if (const auto status =
                CheckLimit(address, "value bytes", updated.TotalValueBytes, value.size(), config.GetGlobalDictionaryMaxSizeBytes());
            status.IsFail()) {
            return status;
        }
        ids.at(value) = ++updated.LastEntityId;
        updated.TotalValueBytes += value.size();
    }

    std::vector<ui64> result;
    result.reserve(values.size());
    for (const auto& value : values) {
        result.emplace_back(ids.at(value));
    }
    NIceDb::TNiceDb db(Database);
    for (const auto& value : newValues) {
        const ui64 id = ids.at(value);
        db.Table<TEntries>()
            .Key(address.InternalPathId.GetRawValue(), address.ColumnId, address.DictionaryId, id)
            .Update(NIceDb::TUpdate<TEntries::Data>(value));
        db.Table<TLookup>()
            .Key(address.InternalPathId.GetRawValue(), address.ColumnId, address.DictionaryId, value)
            .Update(NIceDb::TUpdate<TLookup::EntityId>(id));
    }
    if (!newValues.empty()) {
        db.Table<TMetadata>()
            .Key(address.InternalPathId.GetRawValue(), address.ColumnId, address.DictionaryId)
            .Update(NIceDb::TUpdate<TMetadata::Metadata>(updated.Metadata), NIceDb::TUpdate<TMetadata::LastEntityId>(updated.LastEntityId),
                NIceDb::TUpdate<TMetadata::TotalValueBytes>(updated.TotalValueBytes));
    }
    entityIds = std::move(result);
    return true;
}

}   // namespace NKikimr::NOlap::NGlobalDictionary
