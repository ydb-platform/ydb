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

bool TDictionaryAddress::IsValid() const {
    return InternalPathId.IsValid() && ColumnId && DictionaryId;
}

TString TDictionaryAddress::DebugString() const {
    return TStringBuilder() << "path: " << InternalPathId << ", column: " << ColumnId << ", dictionary: " << DictionaryId;
}

TDb::TDb(NTable::TDatabase& database)
    : Database(database)
{
}

bool TDb::LoadValues(const TDictionaryAddress& address, const std::vector<ui64>& entityIds, std::vector<std::optional<TString>>& result) {
    YDB_LOG_ENSURE(address.IsValid());
    NIceDb::TNiceDb db(Database);
    std::vector<std::optional<TString>> values(entityIds.size());
    bool ready = true;
    for (size_t i = 0; i < entityIds.size(); ++i) {
        YDB_LOG_ENSURE(entityIds[i]);
        auto row = db.Table<TEntries>()
                       .Key(address.InternalPathId.GetRawValue(), address.ColumnId, address.DictionaryId, entityIds[i])
                       .Select<TEntries::Data>();
        if (!row.IsReady()) {
            ready = false;
        } else if (row.IsValid()) {
            values[i] = row.GetValue<TEntries::Data>();
        }
    }
    if (ready) {
        result = std::move(values);
    }
    return ready;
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
    NIceDb::TNiceDb db(Database);
    auto metadata = db.Table<TMetadata>()
                        .Key(address.InternalPathId.GetRawValue(), address.ColumnId, address.DictionaryId)
                        .Select<TMetadata::LastEntityId, TMetadata::TotalValueBytes>();
    if (!metadata.IsReady()) {
        return false;
    }
    ui64 lastEntityId = metadata.IsValid() ? metadata.GetValue<TMetadata::LastEntityId>() : 0;
    ui64 totalValueBytes = metadata.IsValid() ? metadata.GetValue<TMetadata::TotalValueBytes>() : 0;

    THashMap<TString, ui64> ids;
    std::vector<TString> newValues;
    bool ready = true;
    for (const auto& value : values) {
        auto [it, inserted] = ids.emplace(value, 0);
        if (!inserted) {
            continue;
        }
        if (metadata.IsValid()) {
            auto row = db.Table<TLookup>()
                           .Key(address.InternalPathId.GetRawValue(), address.ColumnId, address.DictionaryId, value)
                           .Select<TLookup::EntityId>();
            if (!row.IsReady()) {
                ready = false;
                continue;
            }
            if (row.IsValid()) {
                it->second = row.GetValue<TLookup::EntityId>();
                YDB_LOG_ENSURE(it->second);
                if (it->second > lastEntityId) {
                    return TConclusionStatus::Fail("Global dictionary lookup exceeds its entity allocator");
                }
            }
        }
        if (!it->second) {
            newValues.emplace_back(value);
        }
    }
    if (!ready) {
        return false;
    }

    for (const auto& value : newValues) {
        if (const auto status = CheckLimit(address, "entries count", lastEntityId, 1, config.GetGlobalDictionaryMaxEntriesCount());
            status.IsFail()) {
            return status;
        }
        if (const auto status = CheckLimit(address, "value bytes", totalValueBytes, value.size(), config.GetGlobalDictionaryMaxSizeBytes());
            status.IsFail()) {
            return status;
        }
        ids.at(value) = ++lastEntityId;
        totalValueBytes += value.size();
    }

    std::vector<ui64> result;
    result.reserve(values.size());
    for (const auto& value : values) {
        result.emplace_back(ids.at(value));
    }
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
            .Update(NIceDb::TUpdate<TMetadata::LastEntityId>(lastEntityId), NIceDb::TUpdate<TMetadata::TotalValueBytes>(totalValueBytes));
    }
    entityIds = std::move(result);
    return true;
}

}   // namespace NKikimr::NOlap::NGlobalDictionary
