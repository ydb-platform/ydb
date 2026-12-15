#include "json_change_record.h"

#include <ydb/core/base/row_version.h>
#include <ydb/core/io_formats/cell_maker/cell_maker.h>
#include <ydb/core/io_formats/json/json.h>
#include <ydb/core/protos/base.pb.h>
#include <ydb/core/protos/change_exchange.pb.h>
#include <ydb/core/protos/replication.pb.h>
#include <ydb/core/protos/tx_datashard.pb.h>
#include <ydb/core/scheme/scheme_type_info.h>
#include <ydb/core/tx/replication/common/family_settings.h>
#include <ydb/core/tx/replication/common/schema_change.h>
#include <ydb/library/aclib/user_context.h>
#include <ydb/library/table_digest/aggregate.h>
#include <ydb/public/api/protos/ydb_issue_message.pb.h>
#include <ydb/public/api/protos/ydb_status_codes.pb.h>
#include <ydb/public/api/protos/ydb_table.pb.h>

#include <contrib/libs/zstd/include/zstd.h>

#include <library/cpp/json/json_writer.h>
#include <library/cpp/json/rapidjson_helpers.h>
#include <library/cpp/string_utils/base64/base64.h>

#include <util/generic/algorithm.h>
#include <util/generic/hash_set.h>
#include <util/generic/vector.h>
#include <util/string/cast.h>

namespace NKikimr::NReplication::NService {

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

bool ReadMetadataUint64(const NJson::TJsonValue& value, bool interoperable, ui64& result) {
    if (interoperable) {
        const auto& text = value.GetString();
        return value.IsString() && !text.empty() && text.front() >= '0' && text.front() <= '9'
            && TryFromString(text, result);
    }
    if (!value.IsUInteger()) {
        return false;
    }
    result = value.GetUInteger();
    return true;
}

bool ReadVirtualTimestamp(const NJson::TJsonValue& value, bool interoperable, TRowVersion& version) {
    return value.IsArray() && value.GetArray().size() == 2
        && ReadMetadataUint64(value[0], interoperable, version.Step)
        && ReadMetadataUint64(value[1], interoperable, version.TxId);
}

TMaybe<NYql::NDigest::EAlgorithm> ParseChecksumMetadata(const NJson::TJsonValue& value, bool interoperable, NKikimrChangeExchange::TCdcChecksumMetadata& metadata) {
    TRowVersion snapshot;
    if (!value.IsMap() || !value["algorithm"].IsString() || !value["algorithm_version"].IsUInteger() ||
        value["algorithm_version"].GetUInteger() != 1 || !ReadVirtualTimestamp(value["ts"], interoperable, snapshot) ||
        !snapshot.Step || !snapshot.TxId) {
        return Nothing();
    }

    const auto& name = value["algorithm"].GetString();
    const auto algorithm = NYql::NDigest::TryParseAlgorithm(name);
    if (algorithm) {
        metadata.SetSnapshotStep(snapshot.Step);
        metadata.SetSnapshotTxId(snapshot.TxId);
        metadata.SetAlgorithm(name);
        metadata.SetAlgorithmVersion(1);
    }

    return algorithm;
}

bool ParseChecksumCheckpoint(const NJson::TJsonValue& json, bool interoperable, NKikimrChangeExchange::TCdcChecksumCheckpoint& checkpoint) {
    return !json.Has("checksum_result") && ParseChecksumMetadata(json["checksum_checkpoint"], interoperable, *checkpoint.MutableMeta());
}

bool ParseChecksumResult(const NJson::TJsonValue& json, bool interoperable, NKikimrChangeExchange::TCdcChecksumResult& result) {
    const auto& value = json["checksum_result"];
    const auto algorithm = ParseChecksumMetadata(value, interoperable, *result.MutableMeta());
    Ydb::StatusIds::StatusCode status;
    if (json.Has("checksum_checkpoint")
        || !algorithm
        || !value["status"].IsString()
        || !Ydb::StatusIds::StatusCode_Parse(value["status"].GetString(), &status)
        || status == Ydb::StatusIds::STATUS_CODE_UNSPECIFIED)
    {
        return false;
    }

    result.SetStatus(status);
    if (value.Has("issues")) {
        if (!value["issues"].IsArray()) {
            return false;
        }

        for (const auto& issue : value["issues"].GetArray()) {
            if (!issue.IsString()) {
                return false;
            }
            result.AddIssues()->set_message(issue.GetString());
        }
    }

    if (status == Ydb::StatusIds::SUCCESS) {
        ui64 rowCount;
        if (!ReadMetadataUint64(value["row_count"], interoperable, rowCount) || !value["hash"].IsString() ||
            !NYql::NDigest::IsValidHexDigest(*algorithm, value["hash"].GetString())) {
            return false;
        }
        result.MutableChecksum()->SetRowCount(rowCount);
        result.MutableChecksum()->SetHash(value["hash"].GetString());
    }

    return true;
}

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
                if (!NFormats::CheckCellValue(cell, NScheme::TTypeInfo(NScheme::NTypeIds::Yson))) {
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

TChangeRecord::TChangeRecord()
    : StreamFormat(Ydb::Table::ChangefeedFormat::FORMAT_JSON)
{}

TChangeRecord::~TChangeRecord() = default;

TIntrusivePtr<TChangeRecord> TChangeRecordBuilder::Build() {
    auto record = TBase::Build();
    record->JsonParsed = record->ParseJsonBody();
    return record;
}

bool TChangeRecord::ParseJsonBody() {
    JsonBody.SetType(NJson::JSON_UNDEFINED);
    JsonNumbers = {};
    Key.Clear();
    InteroperableRow.reset();
    JsonError.clear();
    NJson::TStringBufStreamWrapper input(GetBody());
    // Only legacy JSON embeds Json columns as subtrees with number tokens to preserve.
    const auto* tokenSchema = StreamFormat == Ydb::Table::ChangefeedFormat::FORMAT_JSON ? Schema.Get() : nullptr;
    TChangeRecordParser parser(JsonBody, tokenSchema, input, JsonNumbers);
    if (NFormats::ReadJsonWithFullPrecision(input, parser)) {
        switch (StreamFormat) {
        case Ydb::Table::ChangefeedFormat::FORMAT_JSON:
            return ValidateYsonMetadata(JsonBody, JsonError);
        case Ydb::Table::ChangefeedFormat::FORMAT_INTEROPERABLE_JSON:
            return DecodeInteroperableRecord();
        default:
            JsonError = "unsupported CDC JSON format";
            return false;
        }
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
        case EKind::CdcChecksumCheckpoint:
            return NService::GetStep(JsonBody["checksum_checkpoint"], "ts");
        case EKind::CdcChecksumResult:
            return NService::GetStep(JsonBody["checksum_result"], "ts");
        default: Y_ABORT("unreachable");
    }
}

ui64 TChangeRecord::GetTxId() const {
    switch (GetKind()) {
        case EKind::CdcDataChange: return NService::GetTxId(JsonBody, "ts");
        case EKind::CdcHeartbeat: return NService::GetTxId(JsonBody, "resolved");
        case EKind::CdcSchemaChange: return NService::GetTxId(JsonBody, "ts");
        case EKind::CdcChecksumCheckpoint:
            return NService::GetTxId(JsonBody["checksum_checkpoint"], "ts");
        case EKind::CdcChecksumResult:
            return NService::GetTxId(JsonBody["checksum_result"], "ts");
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
    if (JsonBody.Has("checksum_checkpoint")) {
        return EKind::CdcChecksumCheckpoint;
    }
    if (JsonBody.Has("checksum_result")) {
        return EKind::CdcChecksumResult;
    }
    if (JsonBody.Has("resolved")) {
        return EKind::CdcHeartbeat;
    }
    if (JsonBody.Has("tableChanges")) {
        return EKind::CdcSchemaChange;
    }
    return EKind::CdcDataChange;
}

bool TChangeRecord::DecodeInteroperableRecord() {
    if (JsonBody.Has("yson")) {
        JsonError = "unexpected YSON metadata in INTEROPERABLE_JSON";
        return false;
    }

    const auto kind = GetKind();
    const bool heartbeat = kind == EKind::CdcHeartbeat;
    if (heartbeat || (kind == EKind::CdcDataChange && JsonBody.Has("ts"))) {
        TRowVersion version;
        const auto& timestamp = JsonBody[heartbeat ? "resolved" : "ts"];
        if (!ReadVirtualTimestamp(timestamp, true, version)) {
            JsonError = "invalid virtual timestamp";
            return false;
        }
    }

    if (kind != EKind::CdcDataChange || !Schema) {
        return true;
    }

    // Reject malformed rows before the writer routes them. Keep the decoded operation for retries.
    TMemoryPool pool(256);
    if (!DecodeKey(pool, JsonError)) {
        return false;
    }
    auto row = std::make_unique<NKikimrTxDataShard::TEvApplyReplicationChanges_TChange>();
    if (!DecodeOperation(*row, pool, JsonError)) {
        return false;
    }
    row->SetKey(TSerializedCellVec::Serialize(*Key));
    InteroperableRow = std::move(row);
    return true;
}

bool TChangeRecord::DecodeCell(TCell& cell, const NJson::TJsonValue& value, const NScheme::TTypeInfo& type,
        TMemoryPool& pool, TString& error) const
{
    if (StreamFormat == Ydb::Table::ChangefeedFormat::FORMAT_INTEROPERABLE_JSON) {
        if (NFormats::MakeInteroperableJsonCell(cell, value, type, pool, error)) {
            return true;
        }
        if (error.empty()) {
            error = TStringBuilder() << "expected " << NScheme::TypeName(type);
        }
        return false;
    }
    if (type.GetTypeId() == NScheme::NTypeIds::Json && !value.IsNull()) {
        const auto text = JsonNumbers.Serialize(value, GetBody());
        const auto bytes = pool.AppendString(TStringBuf(text));
        cell = TCell(bytes.data(), bytes.size());
        return true;
    }
    return NFormats::MakeCell(cell, value, type, pool, error);
}

bool TChangeRecord::DecodeKey(TMemoryPool& pool, TString& error) const {
    const auto& key = JsonBody["key"];
    if (!key.IsArray() || key.GetArray().size() != Schema->KeyColumns.size()) {
        error = "key does not match the primary key schema";
        return false;
    }

    TVector<TCell> cells(Schema->KeyColumns.size());
    for (size_t i = 0; i < cells.size(); ++i) {
        if (!DecodeCell(cells[i], key.GetArray()[i], Schema->KeyColumns[i], pool, error)) {
            error = TStringBuilder() << "invalid key component " << i << ": " << error;
            return false;
        }
    }
    Key.ConstructInPlace(cells);
    return true;
}

bool TChangeRecord::DecodeValues(NKikimrTxDataShard::TEvApplyReplicationChanges_TUpdates& updates, TStringBuf section,
        TMemoryPool& pool, TString& error) const
{
    const auto& values = JsonBody[section].GetMap();
    const auto& yson = JsonBody["yson"][section];
    TVector<TCell> cells(Reserve(values.size()));
    for (const auto& [name, value] : values) {
        const auto* column = Schema->ValueColumns.FindPtr(name);
        if (!column) {
            error = TStringBuilder() << "unknown column " << name;
            return false;
        }
        updates.AddTags(column->Tag);
        if (column->Type.GetTypeId() == NScheme::NTypeIds::Yson && yson.Has(name)) {
            // Legacy JSON carries the original bytes separately from the lossy projection.
            const auto bytes = Base64StrictDecode(yson[name].GetString());
            cells.emplace_back(pool.Append(bytes.data(), bytes.size()), bytes.size());
            continue;
        }
        if (!DecodeCell(cells.emplace_back(), value, column->Type, pool, error)) {
            error = TStringBuilder() << "invalid value for column " << name << ": " << error;
            return false;
        }
    }
    updates.SetData(TSerializedCellVec::Serialize(cells));
    return true;
}

bool TChangeRecord::DecodeOperation(NKikimrTxDataShard::TEvApplyReplicationChanges_TChange& record,
        TMemoryPool& pool, TString& error) const
{
    if (StreamFormat == Ydb::Table::ChangefeedFormat::FORMAT_INTEROPERABLE_JSON) {
        if (JsonBody.Has("update") + JsonBody.Has("reset") + JsonBody.Has("erase") != 1) {
            error = "expected exactly one row operation";
            return false;
        }
        if (JsonBody.Has("erase") && (!JsonBody["erase"].IsMap() || !JsonBody["erase"].GetMap().empty())) {
            error = "expected an empty object for erase";
            return false;
        }
    }
    if (JsonBody["update"].IsMap()) {
        return DecodeValues(*record.MutableUpsert(), "update", pool, error);
    }
    if (JsonBody["reset"].IsMap()) {
        return DecodeValues(*record.MutableReset(), "reset", pool, error);
    }
    if (JsonBody.Has("erase")) {
        record.MutableErase();
        return true;
    }
    error = "missing or invalid row operation";
    return false;
}

void TChangeRecord::Serialize(NKikimrTxDataShard::TEvApplyReplicationChanges_TChange& record, TMemoryPool& pool) const {
    pool.Clear();
    if (InteroperableRow) {
        record.CopyFrom(*InteroperableRow);
    } else {
        record.SetKey(TSerializedCellVec::Serialize(GetKey(pool)));
        TString error;
        const bool ok = DecodeOperation(record, pool, error);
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
        const bool ok = DecodeKey(pool, error);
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

    const bool interoperable = StreamFormat == Ydb::Table::ChangefeedFormat::FORMAT_INTEROPERABLE_JSON;
    const auto kind = GetKind();
    if (kind == EKind::CdcChecksumCheckpoint || kind == EKind::CdcChecksumResult) {
        schema.Clear();
        const bool parsed = kind == EKind::CdcChecksumCheckpoint
            ? ParseChecksumCheckpoint(JsonBody, interoperable, *schema.MutableChecksumCheckpoint())
            : ParseChecksumResult(JsonBody, interoperable, *schema.MutableChecksumResult());
        if (!parsed) {
            error = "Invalid or unsupported CDC checksum control record";
            return false;
        }
        TRowVersion(GetStep(), GetTxId()).ToProto(schema.MutableVersion());
        schema.SetSourceSchemaVersion(1);
        return true;
    }

    if (kind != EKind::CdcSchemaChange) {
        error = "record is not a schema change";
        return false;
    }

    TRowVersion timestamp;
    if (!ReadVirtualTimestamp(JsonBody["ts"], interoperable, timestamp) || !timestamp) {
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
    ui64 schemaVersion;
    if (!ReadMetadataUint64(table["schemaVersion"], interoperable, schemaVersion) || schemaVersion == 0
        || !table.Has("columns") || !table["columns"].IsMap()
        || !table.Has("primaryKeyColumnNames") || !table["primaryKeyColumnNames"].IsArray())
    {
        error = "schema record has an invalid table snapshot";
        return false;
    }

    schema.Clear();
    schema.SetSourceSchemaVersion(schemaVersion);
    timestamp.ToProto(schema.MutableVersion());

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

            for (const auto field : {"indexColumns", "dataColumns"}) {
                for (const auto& column : definition[field].GetArray()) {
                    if (!column.IsString()) {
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
            if (!IsValidIndexColumns(*index, columns, keys)) {
                error = TStringBuilder() << "schema record index '" << name << "' has invalid columns";
                return false;
            }
        }
    }

    return true;
}

}
