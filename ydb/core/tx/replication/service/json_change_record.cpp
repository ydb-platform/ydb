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
#include <util/generic/singleton.h>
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

} // namespace

class TYdbJsonDecoderBase {
public:
    using TChange = NKikimrTxDataShard::TEvApplyReplicationChanges_TChange;
    using EKind = TChangeRecord::EKind;

    virtual ~TYdbJsonDecoderBase() = default;
    virtual bool PrepareRecord(TChangeRecord& record, TString& error) const = 0;
    virtual bool DecodeKey(const TChangeRecord& record, TMemoryPool& pool, TString& error) const = 0;
    virtual bool DecodeOperation(const TChangeRecord& record, TChange& out, TMemoryPool& pool, TString& error) const = 0;

    bool TryGetSchemaChange(const TChangeRecord& record, NKikimrReplication::TSchemaChange& schema, TString& error) const;

protected:
    virtual bool ReadMetadataUint64(const NJson::TJsonValue& value, ui64& result) const = 0;
    bool ReadVirtualTimestamp(const NJson::TJsonValue& value, TRowVersion& version) const;

    static bool ParseJson(TChangeRecord& record, const TLightweightSchema* tokenSchema, TString& error);

    template <typename TDecodeCell>
    static bool DecodeKeyImpl(const TChangeRecord& record, TString& error, TDecodeCell decodeCell);

    template <typename TDecodeValue>
    static bool DecodeOperationImpl(const TChangeRecord& record, TChange& out, TString& error, TDecodeValue decodeValue);

private:
    TMaybe<NYql::NDigest::EAlgorithm> ParseChecksumMetadata(const NJson::TJsonValue& value,
        NKikimrChangeExchange::TCdcChecksumMetadata& metadata) const;
    bool ParseChecksumCheckpoint(const NJson::TJsonValue& json, NKikimrChangeExchange::TCdcChecksumCheckpoint& checkpoint) const;
    bool ParseChecksumResult(const NJson::TJsonValue& json, NKikimrChangeExchange::TCdcChecksumResult& result) const;
};

bool TYdbJsonDecoderBase::ParseJson(TChangeRecord& record, const TLightweightSchema* tokenSchema, TString& error) {
    NJson::TStringBufStreamWrapper input(record.GetBody());
    TChangeRecordParser parser(record.JsonBody, tokenSchema, input, record.JsonNumbers);
    if (NFormats::ReadJsonWithFullPrecision(input, parser)) {
        return true;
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

bool TYdbJsonDecoderBase::ReadVirtualTimestamp(const NJson::TJsonValue& value, TRowVersion& version) const {
    return value.IsArray() && value.GetArray().size() == 2
        && ReadMetadataUint64(value[0], version.Step)
        && ReadMetadataUint64(value[1], version.TxId);
}

TMaybe<NYql::NDigest::EAlgorithm> TYdbJsonDecoderBase::ParseChecksumMetadata(const NJson::TJsonValue& value,
        NKikimrChangeExchange::TCdcChecksumMetadata& metadata) const
{
    TRowVersion snapshot;
    if (!value.IsMap() || !value["algorithm"].IsString() || !value["algorithm_version"].IsUInteger() ||
        value["algorithm_version"].GetUInteger() != 1 || !ReadVirtualTimestamp(value["ts"], snapshot) ||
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

bool TYdbJsonDecoderBase::ParseChecksumCheckpoint(const NJson::TJsonValue& json,
        NKikimrChangeExchange::TCdcChecksumCheckpoint& checkpoint) const
{
    return !json.Has("checksum_result") && ParseChecksumMetadata(json["checksum_checkpoint"], *checkpoint.MutableMeta());
}

bool TYdbJsonDecoderBase::ParseChecksumResult(const NJson::TJsonValue& json,
        NKikimrChangeExchange::TCdcChecksumResult& result) const
{
    const auto& value = json["checksum_result"];
    const auto algorithm = ParseChecksumMetadata(value, *result.MutableMeta());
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
        if (!ReadMetadataUint64(value["row_count"], rowCount) || !value["hash"].IsString() ||
            !NYql::NDigest::IsValidHexDigest(*algorithm, value["hash"].GetString())) {
            return false;
        }
        result.MutableChecksum()->SetRowCount(rowCount);
        result.MutableChecksum()->SetHash(value["hash"].GetString());
    }

    return true;
}

template <typename TDecodeCell>
bool TYdbJsonDecoderBase::DecodeKeyImpl(const TChangeRecord& record, TString& error, TDecodeCell decodeCell) {
    const auto& key = record.JsonBody["key"];
    const auto& columns = record.Schema->KeyColumns;
    if (!key.IsArray() || key.GetArray().size() != columns.size()) {
        error = "key does not match the primary key schema";
        return false;
    }

    TVector<TCell> cells(columns.size());
    for (size_t i = 0; i < cells.size(); ++i) {
        if (!decodeCell(cells[i], key.GetArray()[i], columns[i])) {
            error = TStringBuilder() << "invalid key component " << i << ": " << error;
            return false;
        }
    }
    record.Key.ConstructInPlace(cells);
    return true;
}

template <typename TDecodeValue>
bool TYdbJsonDecoderBase::DecodeOperationImpl(const TChangeRecord& record, TChange& out, TString& error, TDecodeValue decodeValue) {
    const auto& json = record.JsonBody;
    const auto decodeValues = [&](auto& updates, TStringBuf section) {
        const auto& values = json[section].GetMap();
        TVector<TCell> cells(Reserve(values.size()));
        for (const auto& [name, value] : values) {
            const auto* column = record.Schema->ValueColumns.FindPtr(name);
            if (!column) {
                error = TStringBuilder() << "unknown column " << name;
                return false;
            }
            updates.AddTags(column->Tag);
            if (!decodeValue(cells.emplace_back(), value, column->Type, section, name)) {
                error = TStringBuilder() << "invalid value for column " << name << ": " << error;
                return false;
            }
        }
        updates.SetData(TSerializedCellVec::Serialize(cells));
        return true;
    };

    if (json["update"].IsMap()) {
        return decodeValues(*out.MutableUpsert(), "update");
    }
    if (json["reset"].IsMap()) {
        return decodeValues(*out.MutableReset(), "reset");
    }
    if (json.Has("erase")) {
        out.MutableErase();
        return true;
    }
    error = "missing or invalid row operation";
    return false;
}

class TYdbJsonDecoder final: public TYdbJsonDecoderBase {
    bool ReadMetadataUint64(const NJson::TJsonValue& value, ui64& result) const override {
        if (!value.IsUInteger()) {
            return false;
        }
        result = value.GetUInteger();
        return true;
    }

    bool PrepareRecord(TChangeRecord& record, TString& error) const override {
        // Embedded Json columns need their original number tokens.
        return ParseJson(record, record.Schema.Get(), error) && ValidateYsonMetadata(record.JsonBody, error);
    }

    static bool ValidateYsonMetadata(const NJson::TJsonValue& json, TString& error);

    static bool DecodeCell(const TChangeRecord& record, TCell& cell, const NJson::TJsonValue& value,
            const NScheme::TTypeInfo& type, TMemoryPool& pool, TString& error)
    {
        if (type.GetTypeId() == NScheme::NTypeIds::Json && !value.IsNull()) {
            const auto text = record.JsonNumbers.Serialize(value, record.GetBody());
            const auto bytes = pool.AppendString(TStringBuf(text));
            cell = TCell(bytes.data(), bytes.size());
            return true;
        }
        return NFormats::MakeCell(cell, value, type, pool, error);
    }

    bool DecodeKey(const TChangeRecord& record, TMemoryPool& pool, TString& error) const override {
        return DecodeKeyImpl(record, error, [&](TCell& cell, const NJson::TJsonValue& value, const NScheme::TTypeInfo& type) {
            return DecodeCell(record, cell, value, type, pool, error);
        });
    }

    bool DecodeOperation(const TChangeRecord& record, TChange& out, TMemoryPool& pool, TString& error) const override {
        return DecodeOperationImpl(record, out, error, [&](TCell& cell, const NJson::TJsonValue& value,
                const NScheme::TTypeInfo& type, TStringBuf section, const TString& name) {
            if (type.GetTypeId() == NScheme::NTypeIds::Yson) {
                // Legacy JSON carries the original bytes separately from the lossy projection.
                const auto& yson = record.JsonBody["yson"][section];
                if (yson.Has(name)) {
                    const auto bytes = Base64StrictDecode(yson[name].GetString());
                    cell = TCell(pool.Append(bytes.data(), bytes.size()), bytes.size());
                    return true;
                }
            }
            return DecodeCell(record, cell, value, type, pool, error);
        });
    }
};

bool TYdbJsonDecoder::ValidateYsonMetadata(const NJson::TJsonValue& json, TString& error) {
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

class TInteroperableJsonDecoder final: public TYdbJsonDecoderBase {
    bool ReadMetadataUint64(const NJson::TJsonValue& value, ui64& result) const override {
        if (!value.IsString()) {
            return false;
        }
        const auto& text = value.GetString();
        return !text.empty() && text.front() >= '0' && text.front() <= '9' && TryFromString(text, result);
    }

    bool PrepareRecord(TChangeRecord& record, TString& error) const override {
        if (!ParseJson(record, nullptr, error)) {
            return false;
        }

        const auto& json = record.JsonBody;
        if (json.Has("yson")) {
            error = "unexpected YSON metadata in INTEROPERABLE_JSON";
            return false;
        }

        const auto kind = record.GetKind();
        const bool heartbeat = kind == EKind::CdcHeartbeat;
        if (heartbeat || (kind == EKind::CdcDataChange && json.Has("ts"))) {
            TRowVersion version;
            if (!ReadVirtualTimestamp(json[heartbeat ? "resolved" : "ts"], version)) {
                error = "invalid virtual timestamp";
                return false;
            }
        }

        if (kind != EKind::CdcDataChange || !record.Schema) {
            return true;
        }

        // Reject malformed rows before routing and keep the decoded operation for retries.
        TMemoryPool pool(256);
        if (!DecodeKey(record, pool, error)) {
            return false;
        }
        auto row = std::make_unique<TChange>();
        if (!DecodeOperation(record, *row, pool, error)) {
            return false;
        }
        row->SetKey(TSerializedCellVec::Serialize(*record.Key));
        record.DecodedRow = std::move(row);
        return true;
    }

    static bool DecodeCell(TCell& cell, const NJson::TJsonValue& value, const NScheme::TTypeInfo& type,
            TMemoryPool& pool, TString& error)
    {
        if (NFormats::MakeInteroperableJsonCell(cell, value, type, pool, error)) {
            return true;
        }
        if (error.empty()) {
            error = TStringBuilder() << "expected " << NScheme::TypeName(type);
        }
        return false;
    }

    bool DecodeKey(const TChangeRecord& record, TMemoryPool& pool, TString& error) const override {
        return DecodeKeyImpl(record, error, [&](TCell& cell, const NJson::TJsonValue& value, const NScheme::TTypeInfo& type) {
            return DecodeCell(cell, value, type, pool, error);
        });
    }

    bool DecodeOperation(const TChangeRecord& record, TChange& out, TMemoryPool& pool, TString& error) const override {
        const auto& json = record.JsonBody;
        if (json.Has("update") + json.Has("reset") + json.Has("erase") != 1) {
            error = "expected exactly one row operation";
            return false;
        }
        if (json.Has("erase") && (!json["erase"].IsMap() || !json["erase"].GetMap().empty())) {
            error = "expected an empty object for erase";
            return false;
        }
        return DecodeOperationImpl(record, out, error, [&](TCell& cell, const NJson::TJsonValue& value,
                const NScheme::TTypeInfo& type, TStringBuf, const TString&) {
            return DecodeCell(cell, value, type, pool, error);
        });
    }
};

const TYdbJsonDecoderBase* GetJsonDecoder(Ydb::Table::ChangefeedFormat_Format format) {
    switch (format) {
        case Ydb::Table::ChangefeedFormat::FORMAT_JSON:
            return Singleton<TYdbJsonDecoder>();
        case Ydb::Table::ChangefeedFormat::FORMAT_INTEROPERABLE_JSON:
            return Singleton<TInteroperableJsonDecoder>();
        default:
            return nullptr;
    }
}

TChangeRecord::TChangeRecord()
    : Decoder(Singleton<TYdbJsonDecoder>())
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
    DecodedRow.reset();
    JsonError.clear();
    if (!Decoder) {
        JsonError = "unsupported CDC JSON format";
        return false;
    }
    return Decoder->PrepareRecord(*this, JsonError);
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

void TChangeRecord::Serialize(NKikimrTxDataShard::TEvApplyReplicationChanges_TChange& record, TMemoryPool& pool) const {
    pool.Clear();
    if (DecodedRow) {
        record.CopyFrom(*DecodedRow);
    } else {
        record.SetKey(TSerializedCellVec::Serialize(GetKey(pool)));
        TString error;
        const bool ok = Decoder->DecodeOperation(*this, record, pool, error);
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
        const bool ok = Decoder->DecodeKey(*this, pool, error);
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
    return IsValidJson(error) && Decoder->TryGetSchemaChange(*this, schema, error);
}

bool TYdbJsonDecoderBase::TryGetSchemaChange(const TChangeRecord& record, NKikimrReplication::TSchemaChange& schema,
        TString& error) const
{
    const auto& json = record.JsonBody;
    const auto kind = record.GetKind();
    if (kind == EKind::CdcChecksumCheckpoint || kind == EKind::CdcChecksumResult) {
        schema.Clear();
        const bool parsed = kind == EKind::CdcChecksumCheckpoint
            ? ParseChecksumCheckpoint(json, *schema.MutableChecksumCheckpoint())
            : ParseChecksumResult(json, *schema.MutableChecksumResult());
        if (!parsed) {
            error = "Invalid or unsupported CDC checksum control record";
            return false;
        }
        TRowVersion(record.GetStep(), record.GetTxId()).ToProto(schema.MutableVersion());
        schema.SetSourceSchemaVersion(1);
        return true;
    }

    if (kind != EKind::CdcSchemaChange) {
        error = "record is not a schema change";
        return false;
    }

    TRowVersion timestamp;
    if (!ReadVirtualTimestamp(json["ts"], timestamp) || !timestamp) {
        error = "schema record has an invalid timestamp";
        return false;
    }

    const auto& changes = json["tableChanges"];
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
    if (!ReadMetadataUint64(table["schemaVersion"], schemaVersion) || schemaVersion == 0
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
