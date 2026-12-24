#include "change_record_cdc_serializer.h"
#include "change_record.h"
#include "type_serialization.h"

#include <ydb/core/scheme/scheme_types_proto.h>
#include <ydb/public/api/protos/ydb_cdc.pb.h>
#include <ydb/core/change_exchange/visitor.h>
#include <ydb/core/io_formats/json/json.h>
#include <ydb/core/io_formats/json/json_number_tokens.h>
#include <ydb/core/protos/change_exchange.pb.h>
#include <ydb/core/protos/grpc_pq_old.pb.h>
#include <ydb/core/protos/msgbus_pq.pb.h>
#include <ydb/core/protos/pqconfig.pb.h>
#include <ydb/core/scheme/scheme_type_info.h>
#include <ydb/library/aclib/user_context.h>
#include <ydb/library/yverify_stream/yverify_stream.h>
#include <ydb/public/api/protos/draft/persqueue_common.pb.h>
#include <ydb/public/api/protos/ydb_topic.pb.h>
#include <yql/essentials/types/binary_json/read.h>
#include <yql/essentials/types/uuid/uuid.h>

#include <library/cpp/digest/md5/md5.h>
#include <library/cpp/json/json_reader.h>
#include <library/cpp/json/json_writer.h>
#include <library/cpp/json/yson/json2yson.h>
#include <library/cpp/string_utils/base64/base64.h>
#include <library/cpp/streams/zstd/zstd.h>

#include <util/charset/utf8.h>
#include <util/generic/hash.h>
#include <util/stream/str.h>
#include <util/string/printf.h>

#include <cmath>

namespace NKikimr::NDataShard {

constexpr int DEFAULT_ZSTD_COMPRESSION_LEVEL = 3;

class TBaseSerializer: public IChangeRecordSerializer {
    static NKikimrPQClient::TDataChunk MakeDataChunk() {
        NKikimrPQClient::TDataChunk data;
        data.SetCodec(0 /* CODEC_RAW */);
        return data;
    }

    void SerializeDataChange(TCmdWrite& cmd, const TChangeRecord& record) {
        auto data = MakeDataChunk();
        FillDataChunk(data, record);
        cmd.SetData(data.SerializeAsString());
    }

    void SerializeSchemaChange(TCmdWrite& cmd, const TChangeRecord& record) {
        auto data = MakeDataChunk();
        FillDataChunk(data, record);

        auto& schemaChange = *cmd.MutableSchemaChange();
        schemaChange.SetStep(record.GetStep());
        schemaChange.SetTxId(record.GetTxId());
        schemaChange.SetData(data.SerializeAsString());
    }

    void SerializeHeartbeat(TCmdWrite& cmd, const TChangeRecord& record) {
        auto data = MakeDataChunk();
        FillDataChunk(data, record);

        auto& heartbeat = *cmd.MutableHeartbeat();
        heartbeat.SetStep(record.GetStep());
        heartbeat.SetTxId(record.GetTxId());
        heartbeat.SetData(data.SerializeAsString());
    }

protected:
    void SetPayload(NKikimrPQClient::TDataChunk& data, TString payload) const {
        switch (Opts.Compression) {
        case NKikimrSchemeOp::ECdcStreamCompressionNone:
            data.SetData(std::move(payload));
            break;
        case NKikimrSchemeOp::ECdcStreamCompressionZstd: {
            TString compressed;
            TStringOutput output(compressed);
            TZstdCompress compressor(&output, Opts.CompressionLevel ? Opts.CompressionLevel : DEFAULT_ZSTD_COMPRESSION_LEVEL);
            compressor.Write(payload.data(), payload.size());
            compressor.Finish();
            data.SetCodec(NPersQueueCommon::ZSTD);
            data.SetData(std::move(compressed));
            break;
        }
        default:
            Y_ENSURE(false, "Unsupported changefeed compression");
        }
    }

    virtual void FillDataChunk(NKikimrPQClient::TDataChunk& chunk, const TChangeRecord& record) = 0;

public:
    explicit TBaseSerializer(const TChangeRecordSerializerOpts& opts)
        : Opts(opts)
    {}

    void Serialize(TCmdWrite& cmd, const TChangeRecord& record) override {
        cmd.SetSeqNo(record.GetSeqNo());
        cmd.SetCreateTimeMS(record.GetApproximateCreationDateTime().MilliSeconds());
        switch (record.GetKind()) {
        case TChangeRecord::EKind::CdcDataChange:
            if (Opts.WriteRowKeys) {
                cmd.SetChoosePartitionKey(TSerializedCellVec::Serialize(record.GetKey()));
            }
            return SerializeDataChange(cmd, record);
        case TChangeRecord::EKind::CdcChecksumResult:
            return SerializeDataChange(cmd, record);
        case TChangeRecord::EKind::CdcSchemaChange:
        case TChangeRecord::EKind::CdcChecksumCheckpoint:
            return SerializeSchemaChange(cmd, record);
        case TChangeRecord::EKind::CdcHeartbeat:
            return SerializeHeartbeat(cmd, record);
        case TChangeRecord::EKind::AsyncIndex:
        case TChangeRecord::EKind::IncrementalRestore:
            Y_ENSURE(false, "Unexpected");
        }
    }

protected:
    const TChangeRecordSerializerOpts Opts;

}; // TBaseSerializer

class TProtoSerializer: public TBaseSerializer {
protected:
    void FillDataChunk(NKikimrPQClient::TDataChunk& data, const TChangeRecord& record) override {
        NKikimrChangeExchange::TChangeRecord proto;
        record.Serialize(proto);
        data.SetData(proto.SerializeAsString());
    }

public:
    using TBaseSerializer::TBaseSerializer;

    TString DebugString(const TChangeRecord&) override {
        return "TProtoSerializer::DebugString() is not implemented";
    }

}; // TProtoSerializer

static void FillSchema(Ydb::Cdc::SchemaChange& out, const TChangeRecord& record) {
    const auto schema = record.GetSchema();
    out.set_version(record.GetSchemaVersion());
    for (const auto tag : schema->KeyColumnIds) {
        out.add_primary_key(schema->Columns.at(tag).Name);
    }
    for (const auto& [tag, column] : schema->Columns) {
        if (column.IsBuildInProgress) {
            continue;
        }
        auto* value = out.add_columns();
        value->set_column_id(tag);
        value->set_name(column.Name);
        NScheme::ProtoFromTypeInfo(column.Type, *value->mutable_type(), column.NotNull);
        if (value->type().has_pg_type()) {
            value->mutable_type()->mutable_pg_type()->set_type_modifier(column.TypeMod);
        }
        value->set_not_null(column.NotNull);
        if (const auto family = schema->Families.find(column.Family); family != schema->Families.end()) {
            value->set_family(family->second.GetName());
        } else {
            Y_ENSURE(column.Family == 0, "Unknown column family: " << column.Family);
            value->set_family("default");
        }
    }

    using TFamily = Ydb::Table::ColumnFamily;
    if (!schema->Families.contains(0)) {
        auto* family = out.add_families();
        family->set_name("default");
        family->set_compression(TFamily::COMPRESSION_NONE);
        family->set_cache_mode(TFamily::CACHE_MODE_REGULAR);
    }
    for (const auto& [id, family] : schema->Families) {
        auto* definition = out.add_families();
        definition->set_name(family.GetName());
        Y_ENSURE(id == 0 || definition->name() != "default",
            "Cannot serialize unnamed non-default column family: " << id);
        const auto& data = family.StorageConfig.GetData();
        if (!data.GetAllowOtherKinds() && data.GetPreferredPoolKind()) {
            definition->mutable_data()->set_media(data.GetPreferredPoolKind());
        }
        switch (family.Codec) {
            case NTable::NPage::ECodec::Plain:
                definition->set_compression(TFamily::COMPRESSION_NONE);
                break;
            case NTable::NPage::ECodec::LZ4:
                definition->set_compression(TFamily::COMPRESSION_LZ4);
                break;
            case NTable::NPage::ECodec::ZSTD:
                definition->set_compression(TFamily::COMPRESSION_ZSTD);
                definition->set_compression_level(family.GetCodecLevel());
                break;
        }
        definition->set_cache_mode(family.CacheMode == NTable::NPage::ECacheMode::Regular
            ? TFamily::CACHE_MODE_REGULAR : TFamily::CACHE_MODE_IN_MEMORY);
    }

    NKikimrSchemeOp::TTableDescription fullSchema;
    schema->GetSchema(fullSchema);
    for (const auto& index : fullSchema.GetTableIndexes()) {
        if (index.GetState() != NKikimrSchemeOp::EIndexStateReady) {
            continue;
        }
        auto* value = out.add_indexes();
        value->set_name(index.GetName());
        const auto type = index.GetType();
        const TString typeName = NKikimrSchemeOp::EIndexType_Name(type);
        TStringBuf typeSuffix(typeName);
        Y_ENSURE(type != NKikimrSchemeOp::EIndexTypeInvalid && typeSuffix.SkipPrefix("EIndexType"),
            "Unknown index type: " << type);
        value->set_type(type == NKikimrSchemeOp::EIndexTypeGlobal ? "GlobalSync" : TString(typeSuffix));
        value->mutable_index_columns()->CopyFrom(index.GetKeyColumnNames());
        value->mutable_data_columns()->CopyFrom(index.GetDataColumnNames());
    }
    // Different shards may store the same index definitions in different orders.
    SortBy(*out.mutable_indexes(), [](const auto& index) { return index.name(); });
}

class TBinarySerializer final: public TBaseSerializer {
    static void FillChecksum(Ydb::Cdc::ChangeRecord& out, const TChangeRecord& record) {
        NKikimrChangeExchange::TChangeRecord proto;
        record.Serialize(proto);
        const auto& result = proto.GetCdcChecksumResult();
        const auto& meta = proto.HasCdcChecksumCheckpoint() ? proto.GetCdcChecksumCheckpoint().GetMeta() : result.GetMeta();
        // The result is enqueued later, but must be matched to the original snapshot.
        out.set_step(meta.GetSnapshotStep());
        out.set_tx_id(meta.GetSnapshotTxId());
        auto* checkpoint = proto.HasCdcChecksumCheckpoint()
            ? out.mutable_checksum_checkpoint() : out.mutable_checksum_result()->mutable_checkpoint();
        checkpoint->set_algorithm(meta.GetAlgorithm());
        checkpoint->set_algorithm_version(meta.GetAlgorithmVersion());
        if (proto.HasCdcChecksumResult()) {
            auto* value = out.mutable_checksum_result();
            value->set_status(result.GetStatus());
            value->mutable_issues()->CopyFrom(result.GetIssues());
            if (result.GetStatus() == Ydb::StatusIds::SUCCESS) {
                value->mutable_checksum()->set_row_count(result.GetChecksum().GetRowCount());
                value->mutable_checksum()->set_hash(result.GetChecksum().GetHash());
            }
        }
    }

    static void CopyCells(Ydb::Cdc::SerializedCells* out, const NKikimrChangeExchange::TDataChange::TSerializedCells& cells) {
        out->mutable_tags()->CopyFrom(cells.GetTags());
        out->set_data(cells.GetData());
    }

    static void FillRow(Ydb::Cdc::DataChange& out, const NKikimrChangeExchange::TDataChange& row) {
        CopyCells(out.mutable_key(), row.GetKey());
        if (row.HasOldImage()) {
            CopyCells(out.mutable_old_image(), row.GetOldImage());
        }
        if (row.HasNewImage()) {
            CopyCells(out.mutable_new_image(), row.GetNewImage());
        }
        switch (row.GetRowOperationCase()) {
            case NKikimrChangeExchange::TDataChange::kUpsert:
                return CopyCells(out.mutable_upsert(), row.GetUpsert());
            case NKikimrChangeExchange::TDataChange::kReset:
                return CopyCells(out.mutable_reset(), row.GetReset());
            case NKikimrChangeExchange::TDataChange::kErase:
                out.mutable_erase();
                break;
            default:
                break; // Missing operations are rejected by the receiver.
        }
    }

    void FillDataChunk(NKikimrPQClient::TDataChunk& data, const TChangeRecord& record) override {
        Ydb::Cdc::ChangeRecord out;
        if (Opts.VirtualTimestamps || record.GetKind() != TChangeRecord::EKind::CdcDataChange) {
            out.set_step(record.GetStep());
            out.set_tx_id(record.GetTxId());
        }
        switch (record.GetKind()) {
            case TChangeRecord::EKind::CdcDataChange: {
                auto& row = *out.mutable_data_change();
                FillRow(row, record.GetDataChange());
                if (auto ctx = record.GetUserCtx()) {
                    if (Opts.UserSIDs) {
                        row.set_user_sid(ctx->GetUserSID());
                    }
                    if (Opts.TraceIds && ctx->GetUserTraceId()) {
                        row.set_trace_id(ctx->GetUserTraceId().GetHexTraceId());
                    }
                }
                break;
            }
            case TChangeRecord::EKind::CdcSchemaChange:
                FillSchema(*out.mutable_schema_change(), record);
                break;
            case TChangeRecord::EKind::CdcChecksumCheckpoint:
            case TChangeRecord::EKind::CdcChecksumResult:
                FillChecksum(out, record);
                break;
            case TChangeRecord::EKind::CdcHeartbeat:
                out.mutable_heartbeat();
                data.SetData(out.SerializeAsString());
                return;
            default:
                break;
        }
        SetPayload(data, out.SerializeAsString());
    }

public:
    using TBaseSerializer::TBaseSerializer;

    void Serialize(TCmdWrite& cmd, const TChangeRecord& record) override {
        TBaseSerializer::Serialize(cmd, record);
        if (record.GetKind() == TChangeRecord::EKind::CdcDataChange) {
            cmd.SetPartitionKey(record.GetPartitionKey(true));
        }
    }

    TString DebugString(const TChangeRecord& record) override {
        return record.ToString();
    }
};

class TJsonSerializer: public TBaseSerializer {
    friend class TChangeRecord; // used in GetPartitionKey()

protected:
    struct TRawJsonNodes {
        struct TJsonCell {
            TCell Source;
            const TString* SharedText = nullptr;

            void Write(NJson::TJsonWriter& writer) const {
                if (SharedText) {
                    writer.UnsafeWrite(*SharedText);
                } else {
                    NFormats::TJsonNumberTokens::WriteDocument(writer, Source.AsBuf());
                }
            }
        };

        void Add(ui32 tag, const TCell& cell, NJson::TJsonValue& node) {
            auto& current = ByNode[&node];
            current.Source = cell;
            auto& previous = ByColumn[tag];
            if (previous && previous->Source.AsBuf() == cell.AsBuf()) {
                if (!previous->SharedText) {
                    node = NFormats::CompactJsonPreservingNumbers(cell.AsBuf());
                    previous->SharedText = &node.GetString();
                }
                current.SharedText = previous->SharedText;
            }
            previous = &current;
        }

        // The record owns non-inline cell bytes. Map nodes stay in place until
        // the record is written, including the node owning a shared compact string.
        THashMap<const NJson::TJsonValue*, TJsonCell> ByNode;
        THashMap<ui32, TJsonCell*> ByColumn;
    };

    static NJson::TJsonValue StringToJson(TStringBuf in) {
        NJson::TJsonValue result;
        NJson::TParserCallbacks parser(result);
        Y_ENSURE(NFormats::ReadJsonWithFullPrecision(in, parser));
        return result;
    }

    static NJson::TJsonValue BinaryJsonToJson(TStringBuf in) {
        return StringToJson(NBinaryJson::SerializeToJson(in, NFormats::DefaultJsonWriterConfig()));
    }

    static NJson::TJsonValue YsonToJson(TStringBuf in) {
        NJson::TJsonValue result;
        Y_ENSURE(NJson2Yson::DeserializeYsonAsJsonValue(in, &result));
        return result;
    }

    static NJson::TJsonValue UuidToJson(const TCell& cell) {
        TStringStream ss;
        ui16 dw[8];
        Y_ENSURE(cell.Size() == 16);
        cell.CopyDataInto((char*)dw);
        NUuid::UuidToString(dw, ss);
        return NJson::TJsonValue(ss.Str());
    }

    static NJson::TJsonValue ToJson(const TCell& cell, NScheme::TTypeInfo type) {
        if (cell.IsNull()) {
            return NJson::TJsonValue(NJson::JSON_NULL);
        }

        switch (type.GetTypeId()) {
        case NScheme::NTypeIds::Bool:
            return NJson::TJsonValue(cell.AsValue<bool>());
        case NScheme::NTypeIds::Int8:
            return NJson::TJsonValue(cell.AsValue<i8>());
        case NScheme::NTypeIds::Uint8:
            return NJson::TJsonValue(cell.AsValue<ui8>());
        case NScheme::NTypeIds::Int16:
            return NJson::TJsonValue(cell.AsValue<i16>());
        case NScheme::NTypeIds::Uint16:
            return NJson::TJsonValue(cell.AsValue<ui16>());
        case NScheme::NTypeIds::Int32:
            return NJson::TJsonValue(cell.AsValue<i32>());
        case NScheme::NTypeIds::Uint32:
            return NJson::TJsonValue(cell.AsValue<ui32>());
        case NScheme::NTypeIds::Int64:
            return NJson::TJsonValue(cell.AsValue<i64>());
        case NScheme::NTypeIds::Uint64:
            return NJson::TJsonValue(cell.AsValue<ui64>());
        case NScheme::NTypeIds::Float:
            return NJson::TJsonValue(cell.AsValue<float>());
        case NScheme::NTypeIds::Double:
            return NJson::TJsonValue(cell.AsValue<double>());
        case NScheme::NTypeIds::Date:
            return NJson::TJsonValue(TInstant::Days(cell.AsValue<ui16>()).ToString());
        case NScheme::NTypeIds::Datetime:
            return NJson::TJsonValue(TInstant::Seconds(cell.AsValue<ui32>()).ToString());
        case NScheme::NTypeIds::Timestamp:
            return NJson::TJsonValue(TInstant::MicroSeconds(cell.AsValue<ui64>()).ToString());
        case NScheme::NTypeIds::Interval:
            return NJson::TJsonValue(cell.AsValue<i64>());
        case NScheme::NTypeIds::Date32:
            return NJson::TJsonValue(cell.AsValue<i32>());
        case NScheme::NTypeIds::Datetime64:
        case NScheme::NTypeIds::Interval64:
        case NScheme::NTypeIds::Timestamp64:
            return NJson::TJsonValue(cell.AsValue<i64>());            
        case NScheme::NTypeIds::Decimal:
            return NJson::TJsonValue(DecimalToString(cell.AsValue<std::pair<ui64, i64>>(), type));
        case NScheme::NTypeIds::DyNumber:
            return NJson::TJsonValue(DyNumberToString(cell.AsBuf()));
        case NScheme::NTypeIds::String:
        case NScheme::NTypeIds::String4k:
        case NScheme::NTypeIds::String2m:
            return NJson::TJsonValue(Base64Encode(cell.AsBuf()));
        case NScheme::NTypeIds::Utf8:
            return NJson::TJsonValue(cell.AsBuf());
        case NScheme::NTypeIds::Json:
            return StringToJson(cell.AsBuf());
        case NScheme::NTypeIds::JsonDocument:
            return BinaryJsonToJson(cell.AsBuf());
        case NScheme::NTypeIds::Yson:
            return YsonToJson(cell.AsBuf());
        case NScheme::NTypeIds::Pg:
            return NJson::TJsonValue(PgToString(cell.AsBuf(), type));
        case NScheme::NTypeIds::Uuid:
            return UuidToJson(cell);
        default:
            Y_ENSURE(false, "Unexpected type");
        }
    }

    static void SerializeJsonKey(TUserTable::TCPtr schema, NJson::TJsonValue& key,
        const NKikimrChangeExchange::TDataChange::TSerializedCells& in)
    {
        Y_ENSURE(in.TagsSize() == schema->KeyColumnIds.size());
        for (size_t i = 0; i < schema->KeyColumnIds.size(); ++i) {
            Y_ENSURE(in.GetTags(i) == schema->KeyColumnIds.at(i));
        }

        TSerializedCellVec cells;
        Y_ENSURE(TSerializedCellVec::TryParse(in.GetData(), cells));

        Y_ENSURE(cells.GetCells().size() == schema->KeyColumnTypes.size());
        for (size_t i = 0; i < schema->KeyColumnTypes.size(); ++i) {
            const auto type = schema->KeyColumnTypes.at(i);
            const auto& cell = cells.GetCells().at(i);
            key.AppendValue(ToJson(cell, type));
        }
    }

    static bool IsStrictUtf8(TStringBuf value) {
        const auto* current = reinterpret_cast<const unsigned char*>(value.data());
        const auto* end = current + value.size();
        while (current != end) {
            wchar32 rune;
            if (ReadUTF8CharAndAdvance<StrictUTF8::Yes>(rune, current, end) != RECODE_OK) {
                return false;
            }
        }

        return true;
    }

    static bool HasValidJsonStrings(const NJson::TJsonValue& value) {
        if (value.IsString()) {
            return IsStrictUtf8(value.GetString());
        }

        if (value.IsArray()) {
            for (const auto& item : value.GetArray()) {
                if (!HasValidJsonStrings(item)) {
                    return false;
                }
            }
        } else if (value.IsMap()) {
            for (const auto& [key, item] : value.GetMap()) {
                if (!IsStrictUtf8(key) || !HasValidJsonStrings(item)) {
                    return false;
                }
            }
        }

        return true;
    }

    static void SerializeJsonValue(TUserTable::TCPtr schema, NJson::TJsonValue& value,
        const NKikimrChangeExchange::TDataChange::TSerializedCells& in,
        NJson::TJsonValue* ysonValues = nullptr, TRawJsonNodes* rawJson = nullptr)
    {
        TVector<TCell> cells;
        Y_ENSURE(TSerializedCellVec::TryParseCells(in.GetData(), cells));
        Y_ENSURE(in.TagsSize() == cells.size());

        for (ui32 i = 0; i < in.TagsSize(); ++i) {
            const auto tag = in.GetTags(i);
            const auto& cell = cells[i];

            auto it = schema->Columns.find(tag);
            Y_ENSURE(it != schema->Columns.end());

            const auto& column = it->second;
            if (rawJson && column.Type.GetTypeId() == NScheme::NTypeIds::Json && !cell.IsNull()) {
                rawJson->Add(tag, cell, value[column.Name]);
                continue;
            }

            auto projection = ToJson(cell, column.Type);
            if (ysonValues && column.Type.GetTypeId() == NScheme::NTypeIds::Yson && !cell.IsNull()) {
                (*ysonValues)[column.Name] = Base64Encode(cell.AsBuf());
                // YSON strings and map keys may contain arbitrary bytes. Keep
                // those bytes in metadata without producing invalid JSON.
                if (!HasValidJsonStrings(projection)) {
                    projection.SetType(NJson::JSON_NULL);
                }
            }
            value.InsertValue(column.Name, std::move(projection));
        }
    }

    static void ExtendJson(NJson::TJsonValue& value, const NJson::TJsonValue& ext) {
        Y_ENSURE(ext.GetType() == NJson::JSON_MAP);
        for (const auto& [k, v] : ext.GetMapSafe()) {
            value.InsertValue(k, v);
        }
    }

    static void SerializeVirtualTimestamp(NJson::TJsonValue& value, std::initializer_list<ui64> vt) {
        for (auto v : vt) {
            value.AppendValue(v);
        }
    }

    static void WriteJson(NJson::TJsonWriter& writer, const NJson::TJsonValue& value, const TRawJsonNodes& rawJson) {
        if (const auto* cell = rawJson.ByNode.FindPtr(&value)) {
            cell->Write(writer);
        } else if (value.IsMap()) {
            writer.OpenMap();
            for (const auto& [key, item] : value.GetMap()) {
                writer.WriteKey(key);
                WriteJson(writer, item, rawJson);
            }
            writer.CloseMap();
        } else if (value.IsArray()) {
            writer.OpenArray();
            for (const auto& item : value.GetArray()) {
                WriteJson(writer, item, rawJson);
            }
            writer.CloseArray();
        } else if (value.GetType() == NJson::JSON_DOUBLE && value.GetDouble() == 0.0 && std::signbit(value.GetDouble())) {
            // Integer parsing of "-0" loses its sign during replication.
            writer.UnsafeWrite("-0.0");
        } else {
            writer.Write(value);
        }
    }

    TString JsonToString(const NJson::TJsonValue& json, const TRawJsonNodes& rawJson = {}) const {
        TStringStream str;
        NJson::TJsonWriter writer(&str, JsonConfig, true);
        WriteJson(writer, json, rawJson);
        writer.Flush();
        return str.Str();
    }

    void FillDataChunk(NKikimrPQClient::TDataChunk& data, const TChangeRecord& record) override {
        NJson::TJsonValue json;
        TRawJsonNodes rawJson;
        SerializeToJson(json, record, rawJson);
        if (record.GetKind() == TChangeRecord::EKind::CdcHeartbeat) {
            data.SetData(JsonToString(json, rawJson));
        } else {
            SetPayload(data, JsonToString(json, rawJson));
        }
    }

    virtual void SerializeToJson(NJson::TJsonValue& json, const TChangeRecord& record, TRawJsonNodes& rawJson) = 0;

public:
    explicit TJsonSerializer(const TChangeRecordSerializerOpts& opts)
        : TBaseSerializer(opts)
        , JsonConfig(NFormats::DefaultJsonWriterConfig())
    {}

    void Serialize(TCmdWrite& cmd, const TChangeRecord& record) override {
        TBaseSerializer::Serialize(cmd, record);
        if (record.GetKind() == TChangeRecord::EKind::CdcDataChange) {
            cmd.SetPartitionKey(record.GetPartitionKey());
        }
    }

    TString DebugString(const TChangeRecord& record) override {
        NJson::TJsonValue json;
        // Debug output may be generated before persistence. Parsing a copy keeps
        // the original serialized body available for the database write.
        TChangeRecord copy = record;
        TRawJsonNodes rawJson;
        SerializeToJson(json, copy, rawJson);

        if (record.GetLockId()) {
            json["lock"]["id"] = record.GetLockId();
            json["lock"]["offset"] = record.GetLockOffset();
        } else {
            json["order"] = record.GetOrder();
        }

        return JsonToString(json, rawJson);
    }

protected:
    const NJson::TJsonWriterConfig JsonConfig;

}; // TJsonSerializer

class TYdbJsonSerializer: public TJsonSerializer {
    static void SerializeYdbJsonValue(TUserTable::TCPtr schema, NJson::TJsonValue& json, TStringBuf section,
        const NKikimrChangeExchange::TDataChange::TSerializedCells& in, TRawJsonNodes* rawJson)
    {
        NJson::TJsonValue ysonValues;
        SerializeJsonValue(schema, json[section], in, &ysonValues, rawJson);
        if (ysonValues.IsDefined()) {
            // Keep the legacy JSON representation for existing CDC consumers.
            // Its projection loses YSON attributes and types; replication uses
            // these exact bytes instead. SQL NULL has no entry, unlike YSON #.
            json["yson"][section] = std::move(ysonValues);
        }
    }

protected:
    void SerializeDataChange(NJson::TJsonValue& json, const TChangeRecord& record, TRawJsonNodes* rawJson) {
        Y_ENSURE(record.GetSchema());
        const auto& body = record.GetDataChange();

        if (record.GetKind() == TChangeRecord::EKind::CdcDataChange) {
            SerializeJsonKey(record.GetSchema(), json["key"], body.GetKey());
        } else if (record.GetKind() == TChangeRecord::EKind::AsyncIndex) {
            Y_ENSURE(Opts.Debug);
            SerializeJsonValue(record.GetSchema(), json["key"], body.GetKey());
        }

        if (body.HasOldImage()) {
            SerializeYdbJsonValue(record.GetSchema(), json, "oldImage", body.GetOldImage(), rawJson);
        }

        if (body.HasNewImage()) {
            SerializeYdbJsonValue(record.GetSchema(), json, "newImage", body.GetNewImage(), rawJson);
        }

        auto userCtx = record.GetUserCtx();
        if (userCtx != nullptr) {
            if (Opts.UserSIDs && !userCtx->GetUserSID().empty() ) {
                json["user"] = userCtx->GetUserSID();
            }
            if (Opts.TraceIds && userCtx->GetUserTraceId()) {
                json["traceId"] = userCtx->GetUserTraceId().GetHexTraceId();
            }
        }

        const auto hasAnyImage = body.HasOldImage() || body.HasNewImage();
        switch (body.GetRowOperationCase()) {
        case NKikimrChangeExchange::TDataChange::kUpsert:
            json["update"].SetType(NJson::JSON_MAP);
            if (!hasAnyImage) {
                SerializeYdbJsonValue(record.GetSchema(), json, "update", body.GetUpsert(), rawJson);
            }
            break;
        case NKikimrChangeExchange::TDataChange::kReset:
            json["reset"].SetType(NJson::JSON_MAP);
            if (!hasAnyImage) {
                SerializeYdbJsonValue(record.GetSchema(), json, "reset", body.GetReset(), rawJson);
            }
            break;
        case NKikimrChangeExchange::TDataChange::kErase:
            json["erase"].SetType(NJson::JSON_MAP);
            break;
        default:
            Y_ENSURE(false, "Unexpected row operation: " << static_cast<int>(body.GetRowOperationCase()));
        }

        if (Opts.VirtualTimestamps) {
            SerializeVirtualTimestamp(json["ts"], {record.GetStep(), record.GetTxId()});
        }
    }

    void SerializeSchemaChange(NJson::TJsonValue& json, const TChangeRecord& record) {
        auto& tableChange = json["tableChanges"].AppendValue({});
        auto& table = tableChange["table"];
        Y_ENSURE(record.GetSchema());
        Ydb::Cdc::SchemaChange snapshot;
        FillSchema(snapshot, record);
        table["schemaVersion"] = snapshot.version();
        for (const auto& key : snapshot.primary_key()) {
            table["primaryKeyColumnNames"].AppendValue(key);
        }
        for (const auto& column : snapshot.columns()) {
            const auto& source = record.GetSchema()->Columns.at(column.column_id());
            table["columns"][column.name()]["type"] = NScheme::TypeName(source.Type, source.TypeMod);
            table["columns"][column.name()]["family"] = column.family();
        }

        auto& families = table["columnFamilies"];
        families.SetType(NJson::JSON_MAP);
        for (const auto& family : snapshot.families()) {
            auto& definition = families[family.name()];
            if (family.has_data()) {
                definition["data"]["media"] = family.data().media();
            }
            using TFamily = Ydb::Table::ColumnFamily;
            definition["compression"] = family.compression() == TFamily::COMPRESSION_ZSTD ? "zstd"
                : family.compression() == TFamily::COMPRESSION_LZ4 ? "lz4" : "off";
            if (family.has_compression_level()) {
                definition["compressionLevel"] = family.compression_level();
            }
            definition["cacheMode"] = family.cache_mode() == TFamily::CACHE_MODE_REGULAR ? "regular" : "in_memory";
        }

        auto& indexes = table["indexes"];
        indexes.SetType(NJson::JSON_MAP);
        for (const auto& index : snapshot.indexes()) {
            auto& value = indexes[index.name()];
            value["type"] = index.type();
            auto& indexColumns = value["indexColumns"];
            indexColumns.SetType(NJson::JSON_ARRAY);
            for (const auto& column : index.index_columns()) {
                indexColumns.AppendValue(column);
            }
            auto& dataColumns = value["dataColumns"];
            dataColumns.SetType(NJson::JSON_ARRAY);
            for (const auto& column : index.data_columns()) {
                dataColumns.AppendValue(column);
            }
        }

        SerializeVirtualTimestamp(json["ts"], {record.GetStep(), record.GetTxId()});
    }

    static void SerializeChecksumMetadata(NJson::TJsonValue& value, const NKikimrChangeExchange::TCdcChecksumMetadata& metadata) {
        SerializeVirtualTimestamp(value["ts"], {metadata.GetSnapshotStep(), metadata.GetSnapshotTxId()});
        value["algorithm"] = metadata.GetAlgorithm();
        value["algorithm_version"] = metadata.GetAlgorithmVersion();
    }

    static void SerializeChecksum(NJson::TJsonValue& json, const TChangeRecord& record) {
        NKikimrChangeExchange::TChangeRecord proto;
        record.Serialize(proto);
        if (proto.HasCdcChecksumCheckpoint()) {
            SerializeChecksumMetadata(json["checksum_checkpoint"], proto.GetCdcChecksumCheckpoint().GetMeta());
            return;
        }

        const auto& result = proto.GetCdcChecksumResult();
        auto& value = json["checksum_result"];
        SerializeChecksumMetadata(value, result.GetMeta());
        value["status"] = Ydb::StatusIds::StatusCode_Name(result.GetStatus());
        for (const auto& issue : result.GetIssues()) {
            value["issues"].AppendValue(issue.message());
        }
        if (result.GetStatus() == Ydb::StatusIds::SUCCESS) {
            value["row_count"] = result.GetChecksum().GetRowCount();
            value["hash"] = result.GetChecksum().GetHash();
        }
    }

    void SerializeHeartbeat(NJson::TJsonValue& json, const TChangeRecord& record) {
        SerializeVirtualTimestamp(json["resolved"], {record.GetStep(), record.GetTxId()});
    }

    void SerializeToJson(NJson::TJsonValue& json, const TChangeRecord& record, TRawJsonNodes& rawJson) override {
        switch (record.GetKind()) {
        case TChangeRecord::EKind::CdcChecksumCheckpoint:
        case TChangeRecord::EKind::CdcChecksumResult:
            return SerializeChecksum(json, record);
        case TChangeRecord::EKind::AsyncIndex:
        case TChangeRecord::EKind::CdcDataChange:
            return SerializeDataChange(json, record, &rawJson);
        case TChangeRecord::EKind::CdcSchemaChange:
            return SerializeSchemaChange(json, record);
        case TChangeRecord::EKind::CdcHeartbeat:
            return SerializeHeartbeat(json, record);
        case TChangeRecord::EKind::IncrementalRestore:
            Y_ENSURE(false, "Unexpected");
        }
    }

public:
    using TJsonSerializer::TJsonSerializer;

}; // TYdbJsonSerializer

class TDynamoDBStreamsJsonSerializer: public TJsonSerializer {
    static void ToAttributeValues(TUserTable::TCPtr schema, NJson::TJsonValue& value,
        const NKikimrChangeExchange::TDataChange::TSerializedCells& in)
    {
        TSerializedCellVec cells;
        Y_ENSURE(TSerializedCellVec::TryParse(in.GetData(), cells));
        Y_ENSURE(in.TagsSize() == cells.GetCells().size());

        for (ui32 i = 0; i < in.TagsSize(); ++i) {
            const auto tag = in.GetTags(i);
            const auto& cell = cells.GetCells().at(i);

            if (cell.IsNull()) {
                continue;
            }

            auto it = schema->Columns.find(tag);
            Y_ENSURE(it != schema->Columns.end());

            const auto& column = it->second;
            const auto& name = column.Name;
            const auto type = column.Type.GetTypeId();

            if (name == "__Hash" || name == "__CreatedAt") {
                continue; // hidden column
            } else if (name.StartsWith("__Hash_")) {
                bool indexed = false;
                for (const auto& [_, index] : schema->Indexes) {
                    if (index.Type != TUserTable::TTableIndex::EType::EIndexTypeGlobalAsync) {
                        continue;
                    }
                    Y_ENSURE(index.KeyColumnIds.size() >= 1);
                    if (index.KeyColumnIds.at(0) == tag) {
                        indexed = true;
                        break;
                    }
                }
                if (indexed) {
                    continue; // index hash column
                }
            } else if (name == "__RowData") {
                Y_DEBUG_ABORT_UNLESS(type == NScheme::NTypeIds::JsonDocument);
                const auto rowData = BinaryJsonToJson(cell.AsBuf());
                if (rowData.GetType() == NJson::JSON_MAP) {
                    auto map = rowData.GetMapSafe().find("M");
                    if (map != rowData.GetMapSafe().end()) {
                        if (map->second.GetType() == NJson::JSON_MAP) {
                            ExtendJson(value, map->second);
                        }
                    }
                }
            }

            if (type == NScheme::NTypeIds::Bool) {
                value.InsertValue(name, NJson::TJsonMap({{"BOOL", cell.AsValue<bool>()}}));
            } else if (type == NScheme::NTypeIds::DyNumber) {
                value.InsertValue(name, NJson::TJsonMap({{"N", DyNumberToString(cell.AsBuf())}}));
            } else if (type == NScheme::NTypeIds::String) {
                value.InsertValue(name, NJson::TJsonMap({{"B", Base64Encode(cell.AsBuf())}}));
            } else if (type == NScheme::NTypeIds::Utf8) {
                value.InsertValue(name, NJson::TJsonMap({{"S", cell.AsBuf()}}));
            }
        }
    }

protected:
    void SerializeToJson(NJson::TJsonValue& json, const TChangeRecord& record, TRawJsonNodes&) override {
        Y_ENSURE(record.GetKind() == TChangeRecord::EKind::CdcDataChange);
        Y_ENSURE(record.GetSchema());

        json = NJson::TJsonMap({
            {"awsRegion", Opts.AwsRegion},
            {"dynamodb", NJson::TJsonMap({
                {"ApproximateCreationDateTime", record.GetApproximateCreationDateTime().MilliSeconds()},
                {"SequenceNumber", Sprintf("%0*" PRIi64, 21 /* min length */, record.GetSeqNo())},
            })},
            {"eventID", Sprintf("%" PRIu64 "-%" PRIi64, Opts.ShardId, record.GetSeqNo())},
            {"eventSource", "ydb:document-table"},
            {"eventVersion", "1.0"},
        });

        auto& dynamodb = json["dynamodb"];
        const auto& body = record.GetDataChange();

        bool keysOnly = false;
        bool newAndOldImages = false;
        switch (Opts.StreamMode) {
        case TUserTable::TCdcStream::EMode::ECdcStreamModeNewImage:
            dynamodb["StreamViewType"] = "NEW_IMAGE";
            break;
        case TUserTable::TCdcStream::EMode::ECdcStreamModeOldImage:
            dynamodb["StreamViewType"] = "OLD_IMAGE";
            break;
        case TUserTable::TCdcStream::EMode::ECdcStreamModeNewAndOldImages:
            dynamodb["StreamViewType"] = "NEW_AND_OLD_IMAGES";
            newAndOldImages = true;
            break;
        default:
            dynamodb["StreamViewType"] = "KEYS_ONLY";
            keysOnly = true;
            break;
        }

        NJson::TJsonMap keys;
        ToAttributeValues(record.GetSchema(), keys, body.GetKey());
        dynamodb["Keys"] = keys;

        if (!keysOnly && body.HasOldImage()) {
            ToAttributeValues(record.GetSchema(), dynamodb["OldImage"], body.GetOldImage());
            ExtendJson(dynamodb["OldImage"], keys);
        }

        if (!keysOnly && body.HasNewImage()) {
            ToAttributeValues(record.GetSchema(), dynamodb["NewImage"], body.GetNewImage());
            ExtendJson(dynamodb["NewImage"], keys);
        }

        switch (body.GetRowOperationCase()) {
        case NKikimrChangeExchange::TDataChange::kUpsert:
        case NKikimrChangeExchange::TDataChange::kReset:
            if (newAndOldImages) {
                json["eventName"] = body.HasOldImage() ? "MODIFY" : "INSERT";
            } else {
                json["eventName"] = "MODIFY";
            }
            break;
        case NKikimrChangeExchange::TDataChange::kErase:
            json["eventName"] = "REMOVE";
            break;
        default:
            Y_ENSURE(false, "Unexpected row operation: " << static_cast<int>(body.GetRowOperationCase()));
        }

        auto userCtx = record.GetUserCtx();
        if (userCtx != nullptr) {
            if (Opts.UserSIDs && !userCtx->GetUserSID().empty()) {
                auto& userIdentityJson = json["userIdentity"];
                if (userCtx->GetUserSID() == BUILTIN_ACL_CDC_TTL) {
                    userIdentityJson["type"] = "Service";
                    userIdentityJson["principalId"] = "dynamodb.amazonaws.com";
                } else {
                    userIdentityJson["type"] = "User";
                    userIdentityJson["principalId"] = userCtx->GetUserSID();
                }
            }
        }
    }

public:
    using TJsonSerializer::TJsonSerializer;

}; // TDynamoDBStreamsJsonSerializer

class TDebeziumJsonSerializer: public TJsonSerializer {
protected:
    void SerializeToJson(NJson::TJsonValue& json, const TChangeRecord& record, TRawJsonNodes& rawJson) override {
        Y_ENSURE(record.GetKind() == TChangeRecord::EKind::CdcDataChange);
        Y_ENSURE(record.GetSchema());

        const auto& body = record.GetDataChange();
        auto& keyJson = json["key"];
        auto& valueJson = json["value"];

        keyJson["payload"].SetType(NJson::JSON_MAP);
        SerializeJsonValue(record.GetSchema(), keyJson["payload"], body.GetKey());

        valueJson["payload"].SetType(NJson::JSON_MAP);

        if (body.HasOldImage()) {
            SerializeJsonValue(record.GetSchema(), valueJson["payload"]["before"], body.GetOldImage(), nullptr, &rawJson);
            ExtendJson(valueJson["payload"]["before"], keyJson["payload"]);
        }

        if (body.HasNewImage()) {
            SerializeJsonValue(record.GetSchema(), valueJson["payload"]["after"], body.GetNewImage(), nullptr, &rawJson);
            ExtendJson(valueJson["payload"]["after"], keyJson["payload"]);
        }

        if (record.GetSource() == TChangeRecord::ESource::InitialScan) {
            valueJson["payload"]["op"] = "r"; // r = read
        } else {
            switch (body.GetRowOperationCase()) {
            case NKikimrChangeExchange::TDataChange::kUpsert:
            case NKikimrChangeExchange::TDataChange::kReset:
                if (Opts.StreamMode == TUserTable::TCdcStream::EMode::ECdcStreamModeNewAndOldImages) {
                    valueJson["payload"]["op"] = body.HasOldImage() ? "u" : "c"; // c = create
                } else {
                    valueJson["payload"]["op"] = "u"; // u = update
                }
                break;
            case NKikimrChangeExchange::TDataChange::kErase:
                valueJson["payload"]["op"] = "d"; // d = delete
                break;
            default:
                Y_ENSURE(false, "Unexpected row operation: " << static_cast<int>(body.GetRowOperationCase()));
            }
        }

        auto& sourceJson = valueJson["payload"]["source"];
        sourceJson = NJson::TJsonMap({
            {"version", "1.0.0"},
            {"connector", "ydb"},
            {"ts_ms", record.GetApproximateCreationDateTime().MilliSeconds()},
            {"snapshot", record.GetSource() == TChangeRecord::ESource::InitialScan},
            {"step", record.GetStep()},
            {"txId", record.GetTxId()},
            // TODO: db & table
        });

        auto userCtx = record.GetUserCtx();
        if (userCtx != nullptr) {
            if (Opts.UserSIDs && !userCtx->GetUserSID().empty()) {
                sourceJson["user"] = userCtx->GetUserSID();
            }
            if (Opts.TraceIds && userCtx->GetUserTraceId()) {
                sourceJson["traceId"] = userCtx->GetUserTraceId().GetHexTraceId();
            }
        }
    }

    void FillDataChunk(NKikimrPQClient::TDataChunk& data, const TChangeRecord& record) override {
        NJson::TJsonValue json;
        TRawJsonNodes rawJson;
        SerializeToJson(json, record, rawJson);
        {
            auto& messageMeta = *data.AddMessageMeta();
            messageMeta.set_key("__key");
            messageMeta.set_value(JsonToString(json["key"]));
        }
        SetPayload(data, JsonToString(json["value"], rawJson));
    }

public:
    using TJsonSerializer::TJsonSerializer;

}; // TDebeziumJsonSerializer

TChangeRecordSerializerOpts TChangeRecordSerializerOpts::DebugOpts() {
    TChangeRecordSerializerOpts opts;
    opts.Debug = true;
    return opts;
}

IChangeRecordSerializer* CreateChangeRecordSerializer(const TChangeRecordSerializerOpts& opts) {
    switch (opts.StreamFormat) {
    case TUserTable::TCdcStream::EFormat::ECdcStreamFormatBinary:
        return new TBinarySerializer(opts);
    case TUserTable::TCdcStream::EFormat::ECdcStreamFormatProto:
        return new TProtoSerializer(opts);
    case TUserTable::TCdcStream::EFormat::ECdcStreamFormatJson:
        return new TYdbJsonSerializer(opts);
    case TUserTable::TCdcStream::EFormat::ECdcStreamFormatDynamoDBStreamsJson:
        return new TDynamoDBStreamsJsonSerializer(opts);
    case TUserTable::TCdcStream::EFormat::ECdcStreamFormatDebeziumJson:
        return new TDebeziumJsonSerializer(opts);
    default:
        Y_ENSURE(false, "Unsupported format");
    }
}

IChangeRecordSerializer* CreateChangeRecordDebugSerializer() {
    return new TYdbJsonSerializer(TChangeRecordSerializerOpts::DebugOpts());
}

namespace {

class TSerializeVisitor: public NChangeExchange::TBaseVisitor {
    IChangeRecordSerializer& Serializer;
    NKikimrClient::TPersQueuePartitionRequest::TCmdWrite& Cmd;

public:
    explicit TSerializeVisitor(IChangeRecordSerializer& serializer, NKikimrClient::TPersQueuePartitionRequest::TCmdWrite& cmd)
        : Serializer(serializer)
        , Cmd(cmd)
    {
    }

    void Visit(const TChangeRecord& record) override {
        Serializer.Serialize(Cmd, record);
    }
};

} // anonymous

void IChangeRecordSerializer::Serialize(TCmdWrite& cmd, const NChangeExchange::IChangeRecord& record) {
    TSerializeVisitor visitor(*this, cmd);
    record.Accept(visitor);
}

TString TChangeRecord::GetPartitionKey(bool binary) const {
    if (PartitionKey) {
        return *PartitionKey;
    }

    Y_ENSURE(Kind == EKind::CdcDataChange);
    const auto& body = GetDataChange();
    if (binary) {
        PartitionKey.ConstructInPlace(MD5::Calc(body.GetKey().GetData()));
        return *PartitionKey;
    }

    Y_ENSURE(Schema);

    NJson::TJsonValue key;
    TJsonSerializer::SerializeJsonKey(Schema, key, body.GetKey());

    PartitionKey.ConstructInPlace(MD5::Calc(WriteJson(key, false)));
    return *PartitionKey;
}

}
