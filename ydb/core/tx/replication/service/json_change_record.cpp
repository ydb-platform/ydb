#include "json_change_record.h"

#include <ydb/core/io_formats/cell_maker/cell_maker.h>
<<<<<<< HEAD
=======
#include <ydb/core/io_formats/json/json.h>
#include <ydb/core/protos/base.pb.h>
#include <ydb/core/protos/replication.pb.h>
>>>>>>> d206ae11ec5 (Use full precision for Json and JsonDocument numbers in CDC (#62314))
#include <ydb/core/protos/tx_datashard.pb.h>

<<<<<<< HEAD
#include <contrib/libs/rapidjson/include/rapidjson/reader.h>
=======
#include <contrib/libs/zstd/include/zstd.h>
>>>>>>> d206ae11ec5 (Use full precision for Json and JsonDocument numbers in CDC (#62314))

#include <library/cpp/json/json_writer.h>
#include <library/cpp/string_utils/base64/base64.h>

namespace NKikimr::NReplication::NService {

namespace {

<<<<<<< HEAD
// NJson::ReadJson does not expose kParseFullPrecisionFlag, and its RapidJSON
// callback adapter is private to the JSON library. This local bridge lets
// replication parse CDC doubles exactly while retaining the existing JSON
// tree callbacks.
class TRapidJsonCallbacks {
public:
    explicit TRapidJsonCallbacks(NJson::TJsonCallbacks& callbacks)
        : Callbacks(callbacks)
    {
    }

    bool Null() {
        return Callbacks.OnNull();
    }

    bool Bool(bool value) {
        return Callbacks.OnBoolean(value);
    }

    bool Int(int value) {
        return Callbacks.OnInteger(value);
    }

    bool Uint(unsigned value) {
        return Uint64(value);
    }

    bool Int64(i64 value) {
        return Callbacks.OnInteger(value);
    }

    bool Uint64(ui64 value) {
        if (value <= ui64(Max<i64>())) {
            return Callbacks.OnInteger(i64(value));
        }
        return Callbacks.OnUInteger(value);
    }

    bool Double(double value) {
        return Callbacks.OnDouble(value);
    }

    bool RawNumber(const char*, rapidjson::SizeType, bool) {
        return false;
    }

    bool String(const char* value, rapidjson::SizeType length, bool) {
        return Callbacks.OnString(TStringBuf(value, length));
    }

    bool StartObject() {
        return Callbacks.OnOpenMap();
    }

    bool Key(const char* value, rapidjson::SizeType length, bool) {
        return Callbacks.OnMapKey(TStringBuf(value, length));
    }

    bool EndObject(rapidjson::SizeType) {
        return Callbacks.OnCloseMap();
    }

    bool StartArray() {
        return Callbacks.OnOpenArray();
    }

    bool EndArray(rapidjson::SizeType) {
        return Callbacks.OnCloseArray();
    }

private:
    NJson::TJsonCallbacks& Callbacks;
=======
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
>>>>>>> d206ae11ec5 (Use full precision for Json and JsonDocument numbers in CDC (#62314))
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
<<<<<<< HEAD
    NJson::TStringBufStreamWrapper input(body);
    NJson::TParserCallbacks parser(json);
    TRapidJsonCallbacks callbacks(parser);
    rapidjson::Reader reader;
    // CDC emits enough digits to recover the original double exactly.
    constexpr auto flags = rapidjson::kParseValidateEncodingFlag | rapidjson::kParseFullPrecisionFlag;
    if (reader.Parse<flags>(input, callbacks) && parser.OnEnd()) {
=======
    TSchemaKeyParser parser(json);
    if (NFormats::ReadJsonWithFullPrecision(body, parser)) {
>>>>>>> d206ae11ec5 (Use full precision for Json and JsonDocument numbers in CDC (#62314))
        return ValidateYsonMetadata(json, error);
    }

    error = "cannot parse JSON";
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
        default: Y_ABORT("unreachable");
    }
}

ui64 TChangeRecord::GetTxId() const {
    switch (GetKind()) {
        case EKind::CdcDataChange: return NService::GetTxId(JsonBody, "ts");
        case EKind::CdcHeartbeat: return NService::GetTxId(JsonBody, "resolved");
        default: Y_ABORT("unreachable");
    }
}

NChangeExchange::IChangeRecord::EKind TChangeRecord::GetKind() const {
    return JsonBody.Has("resolved")
        ? EKind::CdcHeartbeat
        : EKind::CdcDataChange;
}

static bool ParseKey(TVector<TCell>& cells,
        const NJson::TJsonValue::TArray& key, TLightweightSchema::TCPtr schema, TMemoryPool& pool, TString& error)
{
    cells.resize(key.size());

    Y_ABORT_UNLESS(key.size() == schema->KeyColumns.size());
    for (ui32 i = 0; i < key.size(); ++i) {
        if (!NFormats::MakeCell(cells[i], key[i], schema->KeyColumns[i], pool, error)) {
            return false;
        }
    }

    return true;
}

template <typename T>
static bool TransformKey(T& to,
        const NJson::TJsonValue::TArray& from, TLightweightSchema::TCPtr schema, TMemoryPool& pool, TString& error)
{
    TVector<TCell> cells;
    if (!ParseKey(cells, from, schema, pool, error)) {
        return false;
    }

    if constexpr (std::is_same_v<T, NKikimrTxDataShard::TEvApplyReplicationChanges::TChange>) {
        to.SetKey(TSerializedCellVec::Serialize(cells));
    } else if constexpr (std::is_same_v<T, TMaybe<TOwnedCellVec>>) {
        to.ConstructInPlace(cells);
    } else {
        static_assert(false, "Unsupported type");
    }

    return true;
}

static bool ParseValue(TVector<NTable::TTag>& tags, TVector<TCell>& cells,
        const NJson::TJsonValue::TMapType& value, const NJson::TJsonValue& ysonValues,
        TLightweightSchema::TCPtr schema, TMemoryPool& pool, TString& error)
{
    tags.reserve(value.size());
    cells.reserve(value.size());

    for (const auto& [column, value] : value) {
        auto it = schema->ValueColumns.find(column);
        Y_ABORT_UNLESS(it != schema->ValueColumns.end());

        tags.push_back(it->second.Tag);
        if (it->second.Type.GetTypeId() == NScheme::NTypeIds::Yson && ysonValues.Has(column)) {
            // ParseJsonBody validated the base64 and YSON before the writer
            // accepted this record. An absent entry uses the legacy format.
            const auto bytes = Base64StrictDecode(ysonValues[column].GetString());
            cells.emplace_back(pool.Append(bytes.data(), bytes.size()), bytes.size());
            continue;
        }

        if (!NFormats::MakeCell(cells.emplace_back(), value, it->second.Type, pool, error)) {
            return false;
        }
    }

    return true;
}

static bool TransformValue(NKikimrTxDataShard::TEvApplyReplicationChanges::TUpdates& to,
        const NJson::TJsonValue::TMapType& from, const NJson::TJsonValue& ysonValues,
        TLightweightSchema::TCPtr schema, TMemoryPool& pool, TString& error)
{
    TVector<NTable::TTag> tags;
    TVector<TCell> cells;
    if (!ParseValue(tags, cells, from, ysonValues, schema, pool, error)) {
        return false;
    }

    *to.MutableTags() = {tags.begin(), tags.end()};
    to.SetData(TSerializedCellVec::Serialize(cells));

    return true;
}

void TChangeRecord::Serialize(NKikimrTxDataShard::TEvApplyReplicationChanges_TChange& record, TMemoryPool& pool) const {
    pool.Clear();
    record.SetSourceOffset(GetOrder());
    if (WriteTxId) {
        record.SetWriteTxId(WriteTxId);
    }

    TString error;

    if (JsonBody.Has("key") && JsonBody["key"].IsArray()) {
        auto res = TransformKey(record, JsonBody["key"].GetArray(), Schema, pool, error);
        Y_ABORT_UNLESS(res, "Cannot transform key: %s", error.c_str());
    } else {
        Y_ABORT("Malformed json record: %s", NJson::WriteJson(JsonBody, false).c_str());
    }

    if (JsonBody.Has("update") && JsonBody["update"].IsMap()) {
        auto res = TransformValue(*record.MutableUpsert(), JsonBody["update"].GetMap(), JsonBody["yson"]["update"], Schema, pool, error);
        Y_ABORT_UNLESS(res, "Cannot transform value: %s", error.c_str());
    } else if (JsonBody.Has("reset") && JsonBody["reset"].IsMap()) {
        auto res = TransformValue(*record.MutableReset(), JsonBody["reset"].GetMap(), JsonBody["yson"]["reset"], Schema, pool, error);
        Y_ABORT_UNLESS(res, "Cannot transform value: %s", error.c_str());
    } else if (JsonBody.Has("erase")) {
        record.MutableErase();
    } else {
        Y_ABORT("Malformed json record: %s", NJson::WriteJson(JsonBody, false).c_str());
    }
}

TConstArrayRef<TCell> TChangeRecord::GetKey(TMemoryPool& pool) const {
    if (!Key) {
        TString error;

        if (JsonBody.Has("key") && JsonBody["key"].IsArray()) {
            auto res = TransformKey(Key, JsonBody["key"].GetArray(), Schema, pool, error);
            Y_ABORT_UNLESS(res, "Cannot transform key: %s", error.c_str());
        } else {
            Y_ABORT("Malformed json record: %s", NJson::WriteJson(JsonBody, false).c_str());
        }
    }

    Y_ABORT_UNLESS(Key);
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

}
