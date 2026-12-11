#include "json_change_record.h"

#include <ydb/core/io_formats/cell_maker/cell_maker.h>
#include <ydb/core/io_formats/json/json.h>
#include <ydb/core/protos/tx_datashard.pb.h>

#include <library/cpp/json/json_writer.h>
#include <library/cpp/json/rapidjson_helpers.h>
#include <library/cpp/string_utils/base64/base64.h>

namespace NKikimr::NReplication::NService {

<<<<<<< HEAD
=======
namespace {

bool IsSupportedSetting(TStringBuf setting) {
    return setting == "data"
        || setting == "compression"
        || setting == "compressionLevel"
        || setting == "cacheMode";
}

class TChangeRecordParser: public NJson::TParserCallbacks {
public:
    TChangeRecordParser(NJson::TJsonValue& value, const TLightweightSchema* schema,
            const NJson::TStringBufStreamWrapper& input, NFormats::TJsonNumberTokens& numbers)
        : TParserCallbacks(value)
        , Schema(schema)
        , Input(input)
        , Numbers(numbers)
    {}

    bool OnInteger(long long value) override {
        return InJsonColumn ? SaveNumber() : TParserCallbacks::OnInteger(value);
    }

    bool OnUInteger(unsigned long long value) override {
        return InJsonColumn ? SaveNumber() : TParserCallbacks::OnUInteger(value);
    }

    bool OnDouble(double value) override {
        return InJsonColumn ? SaveNumber() : TParserCallbacks::OnDouble(value);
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

        constexpr size_t RecordKeyDepth = 1;
        constexpr size_t RowColumnDepth = RecordKeyDepth + 1;
        if (ValuesStack.size() == RecordKeyDepth) {
            InRow = Schema && (key == "update" || key == "reset");
            InJsonColumn = false;
        } else if (InRow && ValuesStack.size() == RowColumnDepth) {
            const auto* column = Schema->ValueColumns.FindPtr(key);
            InJsonColumn = column && column->Type.GetTypeId() == NScheme::NTypeIds::Json;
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
    bool SaveNumber() {
        return TParserCallbacks::OnInteger(Numbers.AddEndingAt(Input.Data, Input.Tell()));
    }

    const TLightweightSchema* Schema;
    const NJson::TStringBufStreamWrapper& Input;
    NFormats::TJsonNumberTokens& Numbers;
    bool InRow = false;
    bool InJsonColumn = false;
    TVector<const NJson::TJsonValue*> SchemaMaps;
};

} // namespace

>>>>>>> d9424b00c57 (Preserve numeric literals in Json columns during CDC and replication (#62523))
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

<<<<<<< HEAD
bool TChangeRecordBuilder::ParseJsonBody(TStringBuf body, NJson::TJsonValue& json, TString& error) {
    NJson::TParserCallbacks parser(json);
    if (NFormats::ReadJsonWithFullPrecision(body, parser)) {
        return ValidateYsonMetadata(json, error);
    }

    error = "cannot parse JSON";
    return false;
=======
void TChangeRecord::ParseJsonBody() {
    JsonBody.SetType(NJson::JSON_UNDEFINED);
    JsonNumbers = {};
    Key.Clear();
    JsonError.clear();
    NJson::TStringBufStreamWrapper input(GetBody());
    TChangeRecordParser parser(JsonBody, Schema.Get(), input, JsonNumbers);
    JsonParsed = NFormats::ReadJsonWithFullPrecision(input, parser);
    if (JsonParsed) {
        JsonParsed = ValidateYsonMetadata(JsonBody, JsonError);
        return;
    }

    if (parser.DuplicateName) {
        JsonError = TStringBuilder() << (parser.MapKind == "indexes" ? "duplicate index: " : "duplicate column family: ")
            << parser.DuplicateName;
    } else if (parser.DuplicateSetting) {
        JsonError = TStringBuilder() << (parser.MapKind == "indexes" ? "duplicate index setting: " : "duplicate column family setting: ")
            << parser.DuplicateSetting;
    } else {
        JsonError = "cannot parse JSON";
    }
>>>>>>> d9424b00c57 (Preserve numeric literals in Json columns during CDC and replication (#62523))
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

bool TChangeRecord::TransformValue(NKikimrTxDataShard::TEvApplyReplicationChanges_TUpdates& to,
        TStringBuf section, TMemoryPool& pool, TString& error) const
{
    const auto& values = JsonBody[section].GetMap();
    const auto& ysonValues = JsonBody["yson"][section];
    TVector<NTable::TTag> tags(Reserve(values.size()));
    TVector<TCell> cells(Reserve(values.size()));
    for (const auto& [column, value] : values) {
        const auto it = Schema->ValueColumns.find(column);
        Y_ABORT_UNLESS(it != Schema->ValueColumns.end());

        tags.push_back(it->second.Tag);
        if (it->second.Type.GetTypeId() == NScheme::NTypeIds::Yson && ysonValues.Has(column)) {
            // ParseJsonBody validated the base64 and YSON before the writer
            // accepted this record. An absent entry uses the legacy format.
            const auto bytes = Base64StrictDecode(ysonValues[column].GetString());
            cells.emplace_back(pool.Append(bytes.data(), bytes.size()), bytes.size());
            continue;
        }

        if (it->second.Type.GetTypeId() == NScheme::NTypeIds::Json && !value.IsNull()) {
            const TString text = JsonNumbers.Serialize(value, GetBody());
            const auto bytes = pool.AppendString(TStringBuf(text));
            cells.emplace_back(bytes.data(), bytes.size());
            continue;
        }

        if (!NFormats::MakeCell(cells.emplace_back(), value, it->second.Type, pool, error)) {
            return false;
        }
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
        auto res = TransformValue(*record.MutableUpsert(), "update", pool, error);
        Y_ABORT_UNLESS(res, "Cannot transform value: %s", error.c_str());
    } else if (JsonBody.Has("reset") && JsonBody["reset"].IsMap()) {
        auto res = TransformValue(*record.MutableReset(), "reset", pool, error);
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
