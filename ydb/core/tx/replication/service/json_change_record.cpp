#include "json_change_record.h"

#include <ydb/core/io_formats/cell_maker/cell_maker.h>
#include <ydb/core/io_formats/json/json.h>
#include <ydb/core/protos/base.pb.h>
#include <ydb/core/protos/replication.pb.h>
#include <ydb/core/protos/tx_datashard.pb.h>
#include <ydb/core/tx/replication/common/family_settings.h>

#include <contrib/libs/zstd/include/zstd.h>

#include <library/cpp/json/json_writer.h>
#include <library/cpp/string_utils/base64/base64.h>

#include <util/generic/algorithm.h>
#include <util/generic/hash_set.h>
#include <util/generic/vector.h>

namespace NKikimr::NReplication::NService {

namespace {

bool IsSupportedSetting(TStringBuf setting) {
    return setting == "data"
        || setting == "compression"
        || setting == "compressionLevel"
        || setting == "cacheMode";
}

class TSchemaKeyParser: public NJson::TParserCallbacks {
public:
    explicit TSchemaKeyParser(NJson::TJsonValue& value)
        : TParserCallbacks(value)
    {
    }

    bool OnOpenMap() override {
        const bool isSchemaMap = CurrentState == AFTER_MAP_KEY && (Key == "columnFamilies" || Key == "indexes");
        const TString mapKind = isSchemaMap ? Key : TString();
        if (!TParserCallbacks::OnOpenMap()) {
            return false;
        }

        if (isSchemaMap) {
            SchemaMaps.push_back(ValuesStack.back());
            MapKind = mapKind;
        }

        return true;
    }

    bool OnMapKey(const TStringBuf& key) override {
        if (!SchemaMaps.empty() && ValuesStack.back()->Has(key)) {
            if (SchemaMaps.back() == ValuesStack.back()) {
                DuplicateName = key;
            } else {
                DuplicateSetting = key;
            }
            return false;
        }

        return TParserCallbacks::OnMapKey(key);
    }

    bool OnCloseMap() override {
        if (!SchemaMaps.empty() && SchemaMaps.back() == ValuesStack.back()) {
            SchemaMaps.pop_back();
        }

        return TParserCallbacks::OnCloseMap();
    }

    TString DuplicateName;
    TString DuplicateSetting;
    TString MapKind;

private:
    TVector<const NJson::TJsonValue*> SchemaMaps;
};

} // namespace

static bool ValidateYsonMetadata(const NJson::TJsonValue& json, TString& error) {
    if (!json.Has("yson")) {
        return true;
    }

    error = "invalid YSON metadata";
    if (!json["yson"].IsMap()) {
        return false;
    }

    for (const auto& [section, columns] : json["yson"].GetMap()) {
        const bool knownSection = section == "update" || section == "reset"
            || section == "oldImage" || section == "newImage";
        if (!knownSection || !columns.IsMap() || !json[section].IsMap()) {
            return false;
        }

        for (const auto& [column, value] : columns.GetMap()) {
            if (!json[section].Has(column) || !value.IsString()) {
                return false;
            }

            try {
                const auto bytes = Base64StrictDecode(value.GetString());
                const TCell cell(bytes.data(), bytes.size());
                if (bytes.empty() || !NFormats::CheckCellValue(cell, NScheme::TTypeInfo(NScheme::NTypeIds::Yson))) {
                    return false;
                }
            } catch (const yexception&) {
                return false;
            }
        }
    }

    error.clear();
    return true;
}

bool TChangeRecordBuilder::ParseJsonBody(TStringBuf body, NJson::TJsonValue& json, TString& error) {
    TSchemaKeyParser parser(json);
    if (NFormats::ReadJsonWithFullPrecision(body, parser)) {
        return ValidateYsonMetadata(json, error);
    }

    if (parser.DuplicateName) {
        error = TStringBuilder() << (parser.MapKind == "indexes" ? "duplicate index: " : "duplicate column family: ")
            << parser.DuplicateName;
    } else if (parser.DuplicateSetting) {
        error = TStringBuilder() << (parser.MapKind == "indexes" ? "duplicate index setting: " : "duplicate column family setting: ")
            << parser.DuplicateSetting;
    } else {
        error = "cannot parse JSON";
    }
    return false;
}

ui64 TChangeRecord::GetGroup() const {
    return 0;
}

ui64 GetVitualTsComponent(const NJson::TJsonValue& json, TStringBuf key, size_t index) {
    static constexpr TStringBuf paths[] = {"[0]", "[1]"};
    Y_ABORT_UNLESS(index < std::size(paths));

    if (!json.Has(key)) {
        return 0;
    }

    if (const auto* step = json[key].GetValueByPath(paths[index])) {
        return step->GetUIntegerRobust();
    }

    return 0;
}

ui64 GetStep(const NJson::TJsonValue& json, TStringBuf key) {
    return GetVitualTsComponent(json, key, 0);
}

ui64 GetTxId(const NJson::TJsonValue& json, TStringBuf key) {
    return GetVitualTsComponent(json, key, 1);
}

ui64 TChangeRecord::GetStep() const {
    switch (GetKind()) {
        case EKind::CdcDataChange: return NService::GetStep(JsonBody, "ts");
        case EKind::CdcHeartbeat: return NService::GetStep(JsonBody, "resolved");
        case EKind::CdcSchemaChange: return NService::GetStep(JsonBody, "ts");
        default: Y_ABORT("unreachable");
    }
}

ui64 TChangeRecord::GetTxId() const {
    switch (GetKind()) {
        case EKind::CdcDataChange: return NService::GetTxId(JsonBody, "ts");
        case EKind::CdcHeartbeat: return NService::GetTxId(JsonBody, "resolved");
        case EKind::CdcSchemaChange: return NService::GetTxId(JsonBody, "ts");
        default: Y_ABORT("unreachable");
    }
}

bool TChangeRecord::IsValidJson(TString& error) const {
    if (JsonParsed) {
        return true;
    }
    error = JsonError;
    return false;
}

NChangeExchange::IChangeRecord::EKind TChangeRecord::GetKind() const {
    if (JsonBody.Has("resolved")) {
        return EKind::CdcHeartbeat;
    }
    if (JsonBody.Has("tableChanges")) {
        return EKind::CdcSchemaChange;
    }
    return EKind::CdcDataChange;
}

using TCellDecoder = bool (*)(TCell&, const NJson::TJsonValue&, const NScheme::TTypeInfo&, TMemoryPool&, TString&);

static bool DecodeKey(TMaybe<TOwnedCellVec>& key, const NJson::TJsonValue& value, const TLightweightSchema& schema,
        TCellDecoder decode, TMemoryPool& pool, TString& error)
{
    if (!value.IsArray() || value.GetArray().size() != schema.KeyColumns.size()) {
        error = "key does not match the primary key schema";
        return false;
    }
    TVector<TCell> cells(schema.KeyColumns.size());
    for (size_t i = 0; i < cells.size(); ++i) {
        if (!decode(cells[i], value.GetArray()[i], schema.KeyColumns[i], pool, error)) {
            error = TStringBuilder() << "invalid key component " << i << ": " << error;
            return false;
        }
    }
    key.ConstructInPlace(cells);
    return true;
}

static bool DecodeOperation(NKikimrTxDataShard::TEvApplyReplicationChanges_TChange& record,
        const NJson::TJsonValue& json, const TLightweightSchema& schema, TCellDecoder decode,
        TMemoryPool& pool, TString& error)
{
    const bool upsert = json["update"].IsMap();
    const auto section = upsert ? "update" : "reset";
    if (!upsert && !json["reset"].IsMap()) {
        if (json.Has("erase")) {
            record.MutableErase();
            return true;
        }
        error = "missing row operation";
        return false;
    }
    auto& updates = upsert ? *record.MutableUpsert() : *record.MutableReset();
    const auto& values = json[section].GetMap();
    const auto& yson = json["yson"][section];
    TVector<TCell> cells(Reserve(values.size()));
    for (const auto& [name, value] : values) {
        const auto it = schema.ValueColumns.find(name);
        if (it == schema.ValueColumns.end()) {
            error = TStringBuilder() << "unknown column " << name;
            return false;
        }
        const auto& column = it->second;
        updates.AddTags(column.Tag);
        if (column.Type.GetTypeId() == NScheme::NTypeIds::Yson && yson.Has(name)) {
            const auto bytes = Base64StrictDecode(yson[name].GetString());
            cells.emplace_back(pool.Append(bytes.data(), bytes.size()), bytes.size());
        } else if (!decode(cells.emplace_back(), value, column.Type, pool, error)) {
            error = TStringBuilder() << "invalid value for column " << name << ": " << error;
            return false;
        }
    }
    updates.SetData(TSerializedCellVec::Serialize(cells));
    return true;
}

TIntrusivePtr<TChangeRecord> TChangeRecordBuilder::Build() {
    auto record = TBase::Build();
    if (!record->JsonParsed || !record->JsonBody.Has("jsonValueEncoding")
            || record->JsonBody["jsonValueEncoding"].GetString() == "standard") {
        return record;
    }
    const auto& json = record->JsonBody;
    if (json["jsonValueEncoding"].GetString() != NFormats::InteroperableJsonValueEncoding || json.Has("yson")) {
        record->JsonParsed = false;
        record->JsonError = "invalid CDC JSON value encoding";
        return record;
    }
    if (record->Schema && record->GetKind() == TChangeRecord::EKind::CdcDataChange) {
        if (json.Has("update") + json.Has("reset") + json.Has("erase") != 1
                || (json.Has("erase") && (!json["erase"].IsMap() || !json["erase"].GetMap().empty()))) {
            record->JsonParsed = false;
            record->JsonError = "expected exactly one row operation";
            return record;
        }
        TMemoryPool pool(256);
        auto row = std::make_shared<NKikimrTxDataShard::TEvApplyReplicationChanges_TChange>();
        record->JsonParsed = DecodeKey(record->Key, json["key"], *record->Schema, NFormats::MakeInteroperableJsonCell, pool, record->JsonError)
            && DecodeOperation(*row, json, *record->Schema, NFormats::MakeInteroperableJsonCell, pool, record->JsonError);
        if (record->JsonParsed) {
            row->SetKey(TSerializedCellVec::Serialize(*record->Key));
            record->InteroperableRow = std::move(row);
        }
    }
    return record;
}

void TChangeRecord::Serialize(NKikimrTxDataShard::TEvApplyReplicationChanges_TChange& record, TMemoryPool& pool) const {
    pool.Clear();
    if (InteroperableRow) {
        record.CopyFrom(*InteroperableRow);
    } else {
        record.SetKey(TSerializedCellVec::Serialize(GetKey(pool)));
        TString error;
        const bool ok = DecodeOperation(record, JsonBody, *Schema, NFormats::MakeCell, pool, error);
        Y_ABORT_UNLESS(ok, "Cannot transform row: %s", error.c_str());
    }
    record.SetSourceOffset(GetOrder());
    if (WriteTxId) {
        record.SetWriteTxId(WriteTxId);
    }
}

TConstArrayRef<TCell> TChangeRecord::GetKey(TMemoryPool& pool) const {
    if (!Key) {
        TString error;
        const bool ok = DecodeKey(Key, JsonBody["key"], *Schema, NFormats::MakeCell, pool, error);
        Y_ABORT_UNLESS(ok, "Cannot transform key: %s", error.c_str());
    }
    return *Key;
}

TConstArrayRef<TCell> TChangeRecord::GetKey() const {
    TMemoryPool pool(256);
    return GetKey(pool);
}

void TChangeRecord::Accept(NChangeExchange::IVisitor& visitor) const {
    return visitor.Visit(*this);
}

void TChangeRecord::RewriteTxId(ui64 value) {
    WriteTxId = value;
}

bool TChangeRecord::TryGetSchemaChange(NKikimrReplication::TSchemaChange& schema, TString& error) const {
    if (!IsValidJson(error)) {
        return false;
    }

    if (GetKind() != EKind::CdcSchemaChange) {
        error = "record is not a schema change";
        return false;
    }

    const auto& timestamp = JsonBody["ts"];
    if (!timestamp.IsArray() || timestamp.GetArray().size() != 2
        || !timestamp.GetArray()[0].IsUInteger() || !timestamp.GetArray()[1].IsUInteger()
        || (timestamp.GetArray()[0].GetUInteger() == 0 && timestamp.GetArray()[1].GetUInteger() == 0))
    {
        error = "schema record has an invalid timestamp";
        return false;
    }

    const auto& changes = JsonBody["tableChanges"];
    if (!changes.IsArray() || changes.GetArray().size() != 1) {
        error = "schema record must contain exactly one table change";
        return false;
    }

    const auto& change = changes.GetArray().front();
    if (!change.IsMap() || !change.Has("table") || !change["table"].IsMap()) {
        error = "schema record has no table snapshot";
        return false;
    }

    const auto& table = change["table"];
    if (!table.Has("schemaVersion") || !table["schemaVersion"].IsUInteger()
        || table["schemaVersion"].GetUInteger() == 0
        || !table.Has("columns") || !table["columns"].IsMap()
        || !table.Has("primaryKeyColumnNames") || !table["primaryKeyColumnNames"].IsArray())
    {
        error = "schema record has an invalid table snapshot";
        return false;
    }

    schema.Clear();
    schema.SetSourceSchemaVersion(table["schemaVersion"].GetUInteger());
    schema.MutableVersion()->SetStep(timestamp.GetArray()[0].GetUInteger());
    schema.MutableVersion()->SetTxId(timestamp.GetArray()[1].GetUInteger());

    const bool hasFamilies = table.Has("columnFamilies");
    THashSet<TString> families;
    if (hasFamilies) {
        if (!table["columnFamilies"].IsMap() || !table["columnFamilies"].GetMap().contains("default")) {
            error = "schema record has invalid column families: default family is required";
            return false;
        }

        TVector<TString> names;
        for (const auto& [name, definition] : table["columnFamilies"].GetMap()) {
            if (name.empty() || !definition.IsMap()
                || !definition.Has("compression") || !definition["compression"].IsString()
                || !definition.Has("cacheMode") || !definition["cacheMode"].IsString())
            {
                error = TStringBuilder() << "schema record has invalid column family: " << name;
                return false;
            }

            const auto compression = CompressionFromString(definition["compression"].GetString());
            const auto cacheMode = CacheModeFromString(definition["cacheMode"].GetString());
            if (!IsValidCompression(compression) || !IsValidCacheMode(cacheMode)) {
                error = TStringBuilder() << "schema record has invalid column family: " << name;
                return false;
            }

            if (definition.Has("compressionLevel")) {
                if (compression != NKikimrReplication::TSchemaChange::TFamily::COMPRESSION_ZSTD) {
                    error = TStringBuilder() << "compression level in column family " << name
                        << " is only supported for ZSTD";
                    return false;
                }
                const auto& level = definition["compressionLevel"];
                if (!level.IsInteger() && !level.IsUInteger()) {
                    error = TStringBuilder() << "compression level in column family " << name << " must be an integer";
                    return false;
                }
                const auto maxLevel = static_cast<ui64>(ZSTD_maxCLevel());
                if (!level.IsUInteger() || level.GetUInteger() > maxLevel) {
                    error = TStringBuilder() << "compression level in column family " << name
                        << " must be between 0 and " << maxLevel << ": " << level.GetStringRobust();
                    return false;
                }
            }

            for (const auto& [setting, value] : definition.GetMap()) {
                if (!IsSupportedSetting(setting)) {
                    error = TStringBuilder() << "unsupported setting '" << setting << "' in column family " << name;
                    return false;
                }
            }

            if (definition.Has("data")) {
                const auto& data = definition["data"];
                if (!data.IsMap() || data.GetMap().size() != 1 || !data.Has("media")
                    || !data["media"].IsString() || data["media"].GetString().empty())
                {
                    error = TStringBuilder() << "invalid data setting in column family " << name;
                    return false;
                }
            }

            names.push_back(name);
            families.insert(name);
        }

        Sort(names);
        for (const auto& name : names) {
            const auto& definition = table["columnFamilies"][name];
            auto* family = schema.AddFamilies();
            family->SetName(name);
            family->SetCompression(CompressionFromString(definition["compression"].GetString()));
            family->SetCacheMode(CacheModeFromString(definition["cacheMode"].GetString()));
            if (definition.Has("compressionLevel")) {
                family->SetCompressionLevel(definition["compressionLevel"].GetUInteger());
            }
            if (definition.Has("data")) {
                family->SetMedia(definition["data"]["media"].GetString());
            }
        }
    }

    THashSet<TString> columns;
    TVector<TString> orderedColumns;
    orderedColumns.reserve(table["columns"].GetMap().size());
    for (const auto& [name, description] : table["columns"].GetMap()) {
        if (name.empty() || !description.IsMap() || !description.Has("type")
            || !description["type"].IsString() || description["type"].GetString().empty())
        {
            error = "schema record has an invalid column";
            return false;
        }

        if (hasFamilies) {
            if (!description.Has("family") || !description["family"].IsString()
                || !families.contains(description["family"].GetString()))
            {
                error = TStringBuilder() << "schema record column '" << name << "' has an unknown or missing family";
                return false;
            }
        } else if (description.Has("family")) {
            error = TStringBuilder() << "schema record column '" << name << "' has a family without columnFamilies";
            return false;
        }

        columns.insert(name);
        orderedColumns.push_back(name);
    }

    Sort(orderedColumns);
    for (const auto& name : orderedColumns) {
        const auto& description = table["columns"][name];
        auto* column = schema.AddColumns();
        column->SetName(name);
        column->SetType(description["type"].GetString());
        if (hasFamilies) {
            column->SetFamily(description["family"].GetString());
        }
    }

    THashSet<TString> keys;
    for (const auto& key : table["primaryKeyColumnNames"].GetArray()) {
        if (!key.IsString() || !columns.contains(key.GetString()) || !keys.insert(key.GetString()).second) {
            error = "schema record has an invalid primary key";
            return false;
        }

        schema.AddPrimaryKeyColumnNames(key.GetString());
    }

    if (schema.PrimaryKeyColumnNamesSize() == 0) {
        error = "schema record has no primary key";
        return false;
    }

    if (table.Has("indexes")) {
        if (!table["indexes"].IsMap()) {
            error = "schema record has invalid indexes";
            return false;
        }

        auto* indexes = schema.MutableIndexes();
        TVector<TString> names;
        for (const auto& [name, definition] : table["indexes"].GetMap()) {
            if (name.empty() || !definition.IsMap() || !definition["type"].IsString()
                || definition["type"].GetString().empty()
                || !definition["indexColumns"].IsArray() || definition["indexColumns"].GetArray().empty()
                || !definition["dataColumns"].IsArray())
            {
                error = TStringBuilder() << "schema record has invalid index: " << name;
                return false;
            }

            THashSet<TString> indexColumns;
            for (const auto field : {"indexColumns", "dataColumns"}) {
                for (const auto& column : definition[field].GetArray()) {
                    if (!column.IsString() || !columns.contains(column.GetString())
                        || !indexColumns.insert(column.GetString()).second)
                    {
                        error = TStringBuilder() << "schema record index '" << name << "' has invalid columns";
                        return false;
                    }
                }
            }
            names.push_back(name);
        }

        Sort(names);
        for (const auto& name : names) {
            const auto& definition = table["indexes"][name];
            auto* index = indexes->AddItems();
            index->SetName(name);
            index->SetType(definition["type"].GetString());
            for (const auto& column : definition["indexColumns"].GetArray()) {
                index->AddIndexColumns(column.GetString());
            }
            for (const auto& column : definition["dataColumns"].GetArray()) {
                index->AddDataColumns(column.GetString());
            }
        }
    }

    return true;
}

}
