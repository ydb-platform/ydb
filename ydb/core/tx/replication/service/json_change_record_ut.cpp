#include "json_change_record.h"

#include <ydb/core/io_formats/json/json.h>
#include <ydb/core/protos/base.pb.h>
#include <ydb/core/protos/change_exchange.pb.h>
#include <ydb/core/protos/grpc_pq_old.pb.h>
#include <ydb/core/protos/msgbus_pq.pb.h>
#include <ydb/core/protos/pqconfig.pb.h>
#include <ydb/core/protos/replication.pb.h>
#include <ydb/core/protos/tx_datashard.pb.h>
#include <ydb/core/scheme_types/scheme_types_defs.h>
#include <ydb/core/tx/datashard/change_record.h>
#include <ydb/core/tx/datashard/change_record_cdc_serializer.h>
#include <ydb/library/aclib/user_context.h>
#include <ydb/library/testlib/helpers.h>
#include <ydb/public/api/protos/ydb_issue_message.pb.h>
#include <ydb/public/api/protos/ydb_status_codes.pb.h>
#include <ydb/public/api/protos/ydb_table.pb.h>

#include <yql/essentials/minikql/dom/node.h>
#include <ydb/public/api/protos/ydb_value.pb.h>
#include <yql/essentials/parser/pg_wrapper/interface/type_desc.h>
#include <yql/essentials/public/decimal/yql_decimal.h>
#include <yql/essentials/public/udf/udf_data_type.h>
#include <yql/essentials/types/binary_json/read.h>
#include <yql/essentials/types/binary_json/write.h>
#include <yql/essentials/types/dynumber/dynumber.h>

#include <contrib/libs/zstd/include/zstd.h>

#include <library/cpp/digest/md5/md5.h>
#include <library/cpp/json/json_writer.h>
#include <library/cpp/json/yson/json2yson.h>
#include <library/cpp/string_utils/base64/base64.h>
#include <library/cpp/testing/unittest/registar.h>

#include <util/stream/str.h>
#include <util/string/builder.h>

#include <cmath>
#include <limits>
#include <optional>

namespace NKikimr::NReplication::NService {

using TFamily = NKikimrReplication::TSchemaChange::TFamily;

namespace {

NJson::TJsonValue SerializeChecksumRecord(TChangeRecord::EKind kind, const google::protobuf::Message& body,
        NKikimrSchemeOp::ECdcStreamFormat format = NKikimrSchemeOp::ECdcStreamFormatJson) {
    auto record = NDataShard::TChangeRecordBuilder(kind).WithOrder(1).WithBody(body.SerializeAsString()).Build();
    THolder<NDataShard::IChangeRecordSerializer> serializer(NDataShard::CreateChangeRecordSerializer({
        .StreamFormat = format,
        .StreamMode = NKikimrSchemeOp::ECdcStreamModeUpdate,
    }));

    NKikimrClient::TPersQueuePartitionRequest::TCmdWrite command;
    serializer->Serialize(command, *record);
    UNIT_ASSERT_VALUES_EQUAL(command.HasSchemaChange(), kind == TChangeRecord::EKind::CdcChecksumCheckpoint);

    NKikimrPQClient::TDataChunk chunk;
    UNIT_ASSERT(chunk.ParseFromString(command.HasSchemaChange() ? command.GetSchemaChange().GetData() : command.GetData()));

    NJson::TJsonValue json;
    UNIT_ASSERT(NJson::ReadJsonTree(chunk.GetData(), &json));
    return json;
}

auto MakeIndexSchemaChangeRecord(TStringBuf indexes = {}) {
    TStringBuilder body;
    body << R"json({
        "ts": [10, 20],
        "tableChanges": [{
            "table": {
                "schemaVersion": 2,
                "columns": {
                    "key": {"type": "Uint64"},
                    "value": {"type": "Utf8"}
                },
                "primaryKeyColumnNames": ["key"]
    )json";
    if (indexes) {
        body << ", \"indexes\": " << indexes;
    }

    body << "}}]}";

    return TChangeRecordBuilder()
        .WithBody(body)
        .Build();
}

void CheckFloatingPointRoundTrip(bool reset) {
    constexpr ui32 keyTag = 1;
    constexpr ui32 floatTag = 2;
    constexpr ui32 doubleTag = 3;
    const NScheme::TTypeInfo keyType(NScheme::NTypeIds::Uint32);
    const NScheme::TTypeInfo floatType(NScheme::NTypeIds::Float);
    const NScheme::TTypeInfo doubleType(NScheme::NTypeIds::Double);

    auto sourceSchema = MakeIntrusive<NDataShard::TUserTable>();
    sourceSchema->KeyColumnIds = {keyTag};
    sourceSchema->KeyColumnTypes = {keyType};
    sourceSchema->Columns.emplace(keyTag, NDataShard::TUserTable::TUserColumn(keyType, "", "key", true));
    sourceSchema->Columns.emplace(floatTag, NDataShard::TUserTable::TUserColumn(floatType, "", "float_value"));
    sourceSchema->Columns.emplace(doubleTag, NDataShard::TUserTable::TUserColumn(doubleType, "", "double_value"));

    auto destinationSchema = MakeIntrusive<TLightweightSchema>();
    destinationSchema->KeyColumns = {keyType};
    destinationSchema->ValueColumns = {
        {"float_value", {floatTag, floatType}},
        {"double_value", {doubleTag, doubleType}},
    };

    THolder<NDataShard::IChangeRecordSerializer> serializer(NDataShard::CreateChangeRecordSerializer({
        .StreamFormat = NKikimrSchemeOp::ECdcStreamFormatJson,
        .StreamMode = NKikimrSchemeOp::ECdcStreamModeUpdate,
    }));

    for (const double expected : {-0.0, 0.0, -1.25, 1.25, -0x1p54, 0x1p54}) {
        NKikimrChangeExchange::TDataChange body;
        body.MutableKey()->AddTags(keyTag);
        body.MutableKey()->SetData(TSerializedCellVec::Serialize(TVector<TCell>{TCell::Make(ui32(1))}));
        auto* values = reset ? body.MutableReset() : body.MutableUpsert();
        values->AddTags(floatTag);
        values->AddTags(doubleTag);
        values->SetData(TSerializedCellVec::Serialize(TVector<TCell>{
            TCell::Make(static_cast<float>(expected)), TCell::Make(expected),
        }));

        auto source = NDataShard::TChangeRecordBuilder(NDataShard::TChangeRecord::EKind::CdcDataChange)
            .WithOrder(1)
            .WithSchema(sourceSchema)
            .WithBody(body.SerializeAsString())
            .Build();
        NKikimrClient::TPersQueuePartitionRequest::TCmdWrite command;
        serializer->Serialize(command, *source);
        NKikimrPQClient::TDataChunk chunk;
        UNIT_ASSERT(chunk.ParseFromString(command.GetData()));

        auto destination = TChangeRecordBuilder()
            .WithOrder(1)
            .WithSchema(destinationSchema)
            .WithBody(chunk.GetData())
            .Build();
        TString error;
        UNIT_ASSERT_C(destination->IsValidJson(error), error);
        NKikimrTxDataShard::TEvApplyReplicationChanges::TChange change;
        TMemoryPool pool(256);
        destination->Serialize(change, pool);

        const auto& updates = reset ? change.GetReset() : change.GetUpsert();
        TSerializedCellVec cells;
        UNIT_ASSERT(TSerializedCellVec::TryParse(updates.GetData(), cells));
        UNIT_ASSERT_VALUES_EQUAL(updates.TagsSize(), 2);
        UNIT_ASSERT_VALUES_EQUAL(cells.GetCells().size(), 2);
        for (ui32 i = 0; i < updates.TagsSize(); ++i) {
            const auto tag = updates.GetTags(i);
            UNIT_ASSERT(tag == floatTag || tag == doubleTag);
            const auto& cell = cells.GetCells()[i];
            const double actual = tag == floatTag ? cell.AsValue<float>() : cell.AsValue<double>();
            UNIT_ASSERT_VALUES_EQUAL_C(actual, expected, chunk.GetData());
            UNIT_ASSERT_VALUES_EQUAL_C(std::signbit(actual), std::signbit(expected), chunk.GetData());
        }
    }
}

struct TInteroperableMessage {
    TString PartitionKey;
    TString Body;
    NJson::TJsonValue Json;
};

NKikimrChangeExchange::TDataChange MakeRowChange(TCell cell, bool reset = false) {
    NKikimrChangeExchange::TDataChange change;
    change.MutableKey()->AddTags(1);
    change.MutableKey()->SetData(TSerializedCellVec::Serialize({TCell::Make(Max<ui64>())}));
    auto* values = reset ? change.MutableReset() : change.MutableUpsert();
    values->AddTags(2);
    values->SetData(TSerializedCellVec::Serialize({cell}));
    return change;
}

TInteroperableMessage SerializeInteroperableRow(NScheme::TTypeInfo type, const NKikimrChangeExchange::TDataChange& change) {
    const NScheme::TTypeInfo keyType(NScheme::NTypeIds::Uint64);
    const TPathId streamId(1, 2);
    auto schema = MakeIntrusive<NDataShard::TUserTable>();
    schema->CdcStreams[streamId].Format = NKikimrSchemeOp::ECdcStreamFormatInteroperableJson;
    schema->KeyColumnIds = {1};
    schema->KeyColumnTypes = {keyType};
    schema->Columns.emplace(1, NDataShard::TUserTable::TUserColumn(keyType, "", "id", true));
    schema->Columns.emplace(2, NDataShard::TUserTable::TUserColumn(type, "", "v"));

    auto record = NDataShard::TChangeRecordBuilder(NDataShard::TChangeRecord::EKind::CdcDataChange)
        .WithOrder(1)
        .WithStep(42)
        .WithTxId(Max<ui64>())
        .WithPathId(streamId)
        .WithSchema(schema)
        .WithBody(change.SerializeAsString())
        .Build();
    THolder<NDataShard::IChangeRecordSerializer> serializer(NDataShard::CreateChangeRecordSerializer({
        .StreamFormat = NKikimrSchemeOp::ECdcStreamFormatInteroperableJson,
        .StreamMode = NKikimrSchemeOp::ECdcStreamModeUpdate,
        .VirtualTimestamps = true,
    }));
    NKikimrClient::TPersQueuePartitionRequest::TCmdWrite cmd;
    serializer->Serialize(cmd, *record);
    NKikimrPQClient::TDataChunk chunk;
    UNIT_ASSERT(chunk.ParseFromString(cmd.GetData()));

    TInteroperableMessage message;
    message.PartitionKey = cmd.GetPartitionKey();
    message.Body = chunk.GetData();
    NJson::TParserCallbacks parser(message.Json);
    UNIT_ASSERT_C(NFormats::ReadJsonWithFullPrecision(message.Body, parser), message.Body);
    return message;
}

TIntrusivePtr<TChangeRecord> ReadInteroperableRow(NScheme::TTypeInfo type, const TString& body) {
    auto schema = MakeIntrusive<TLightweightSchema>();
    schema->KeyColumns = {NScheme::NTypeIds::Uint64};
    schema->ValueColumns["v"] = {2, type};
    return TChangeRecordBuilder()
        .WithStreamFormat(Ydb::Table::ChangefeedFormat::FORMAT_INTEROPERABLE_JSON)
        .WithSchema(schema)
        .WithBody(body)
        .Build();
}

void CheckColumn(const TInteroperableMessage& message, TStringBuf section, const NJson::TJsonValue& expected) {
    const auto& values = message.Json[section];
    UNIT_ASSERT_C(values.Has("v") && values["v"] == expected,
        "Expected " << section << ".v = " << NJson::WriteJson(expected) << " in " << message.Body);
}

void CheckRestoredDocument(const TString& data, const TString& expected) {
    const TSerializedCellVec cells(data);
    UNIT_ASSERT_VALUES_EQUAL(cells.GetCells().size(), 1);
    const auto bytes = cells.GetCells()[0].AsBuf();
    UNIT_ASSERT(NBinaryJson::IsValidBinaryJson(bytes));
    auto config = NFormats::DefaultJsonWriterConfig();
    config.FloatToStringMode = PREC_AUTO_KEEP_FLOAT;
    UNIT_ASSERT_VALUES_EQUAL(NBinaryJson::SerializeToJson(bytes, config), expected);
}

void CheckInteroperableJsonCell(NScheme::TTypeInfo type, TCell cell, const NJson::TJsonValue& expected,
                               std::optional<TCell> restored = {}) {
    for (bool reset : {false, true}) {
        auto change = MakeRowChange(cell, reset);
        const auto message = SerializeInteroperableRow(type, change);
        CheckColumn(message, reset ? "reset" : "update", expected);

        const auto row = ReadInteroperableRow(type, message.Body);
        TString error;
        UNIT_ASSERT_C(row->IsValidJson(error), error << " in " << message.Body);
        NKikimrTxDataShard::TEvApplyReplicationChanges::TChange applied;
        TMemoryPool pool(256);
        row->Serialize(applied, pool);
        const auto& updates = reset ? applied.GetReset() : applied.GetUpsert();
        UNIT_ASSERT_VALUES_EQUAL(updates.TagsSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(updates.GetTags(0), 2);
        if (type.GetTypeId() == NScheme::NTypeIds::JsonDocument && !cell.IsNull()) {
            CheckRestoredDocument(updates.GetData(), expected.GetStringSafe());
        } else {
            UNIT_ASSERT_VALUES_EQUAL_C(updates.GetData(), TSerializedCellVec::Serialize({restored.value_or(cell)}), message.Body);
        }

        const auto& values = reset ? change.GetReset() : change.GetUpsert();
        *change.MutableOldImage() = values;
        *change.MutableNewImage() = values;
        const auto images = SerializeInteroperableRow(type, change);
        CheckColumn(images, "oldImage", expected);
        CheckColumn(images, "newImage", expected);
    }
}

void CheckInteroperableBinaryString(NScheme::TTypeInfo type) {
    CheckInteroperableJsonCell(type, TCell("\x00\xff", 2), "AP8=");
    CheckInteroperableJsonCell(type, TCell("", 0), "");
}

void CheckInteroperableJsonDocument() {
    const NScheme::TTypeInfo type(NScheme::NTypeIds::JsonDocument);
    for (const auto* doc : {"null", "[-0.0,1.0000000000000002]"}) {
        const auto binary = std::get<NBinaryJson::TBinaryJson>(NBinaryJson::SerializeToBinaryJson(TStringBuf(doc)));
        const TCell cell(binary.Data(), binary.Size());
        CheckInteroperableJsonCell(type, cell, doc);
    }
    auto floatConfig = NFormats::DefaultJsonWriterConfig();
    floatConfig.FloatToStringMode = PREC_AUTO_KEEP_FLOAT;
    const TString mixedText = "[-0.0,0.0]";
    const auto mixed = std::get<NBinaryJson::TBinaryJson>(NBinaryJson::SerializeToBinaryJson(mixedText));
    const TCell mixedCell(mixed.Data(), mixed.Size());
    const auto storedText = NBinaryJson::SerializeToJson(mixedCell.AsBuf(), floatConfig);
    CheckInteroperableJsonCell(type, mixedCell, storedText);
    const auto duplicate = std::get<NBinaryJson::TBinaryJson>(
        NBinaryJson::SerializeToBinaryJson(TStringBuf(R"({"a":1,"a":2})")));
    const TCell duplicateCell(duplicate.Data(), duplicate.Size());
    CheckInteroperableJsonCell(type, duplicateCell, R"({"a":1.0,"a":2.0})");
    // A legacy numeric infinity and the string "inf" project to identical JSON text.
    const auto infinity = std::get<NBinaryJson::TBinaryJson>(
        NBinaryJson::SerializeToBinaryJson(TStringBuf("1e100000000"), /* allowInf */ true));
    const auto infString = std::get<NBinaryJson::TBinaryJson>(
        NBinaryJson::SerializeToBinaryJson(TStringBuf(R"("inf")")));
    const TCell infinityCell(infinity.Data(), infinity.Size());
    const TCell stringCell(infString.Data(), infString.Size());
    UNIT_ASSERT(!NBinaryJson::IsValidBinaryJson(infinityCell.AsBuf()));
    UNIT_ASSERT_VALUES_EQUAL(NBinaryJson::SerializeToJson(infinityCell.AsBuf()), NBinaryJson::SerializeToJson(stringCell.AsBuf()));
    UNIT_ASSERT(infinityCell.AsBuf() != stringCell.AsBuf());
    CheckInteroperableJsonCell(type, infinityCell, R"("inf")");
    CheckInteroperableJsonCell(type, stringCell, R"("inf")");
    const auto nanDoc = NBinaryJson::SerializeToBinaryJson(NYql::NDom::MakeDouble(std::numeric_limits<double>::quiet_NaN()));
    const TCell nanDocCell(nanDoc.Data(), nanDoc.Size());
    UNIT_ASSERT(!NBinaryJson::IsValidBinaryJson(nanDocCell.AsBuf()));
    CheckInteroperableJsonCell(type, nanDocCell, R"("nan")");
    // A valid unused number-index entry is invisible in textual JSON.
    auto extended = std::get<NBinaryJson::TBinaryJson>(NBinaryJson::SerializeToBinaryJson(TStringBuf("null")));
    extended.Append("\0\0\0\0\0\0\0\0", sizeof(double));
    const TCell extendedDoc(extended.Data(), extended.Size());
    UNIT_ASSERT(NBinaryJson::IsValidBinaryJson(extendedDoc.AsBuf()));
    UNIT_ASSERT_VALUES_EQUAL(NBinaryJson::SerializeToJson(extendedDoc.AsBuf()), "null");
    CheckInteroperableJsonCell(type, extendedDoc, "null");
}

void CheckInteroperableSchemeType(NScheme::TTypeId id) {
    using namespace NScheme::NTypeIds;
    const NJson::TJsonValue null(NJson::JSON_NULL);

    if (id == PairUi64Ui64) {
        // This deprecated internal type cannot be used for a row-table column.
        UNIT_ASSERT(!IsYqlType(id));
        return;
    }
    if (id == Decimal) {
        const NScheme::TDecimalType decimal(35, 10);
        for (const auto* text : {"-9999999999999999999999999.123456789", "inf", "-inf", "nan", "0"}) {
            const auto value = NYql::NDecimal::FromString(text, 35, 10);
            CheckInteroperableJsonCell(decimal, TCell::Make(value), text);
        }
        const NYql::NDecimal::TInt128 oversized = 10000;
        const auto oversizedCell = TCell::Make(oversized);
        CheckInteroperableJsonCell(NScheme::TDecimalType(3, 1), oversizedCell, "1000");
        CheckInteroperableJsonCell(decimal, TCell(), null);
        return;
    }
    if (id == String4k || id == String2m) {
        CheckInteroperableBinaryString(id);
    } else {
        // The primitive enum test checks non-null values for these types.
        UNIT_ASSERT_C(IsYqlType(id) && Ydb::Type::PrimitiveTypeId_IsValid(id),
            "Add an INTEROPERABLE_JSON round-trip case for scheme type " << id << " (" << NScheme::TypeName(id) << ")");
    }
    CheckInteroperableJsonCell(id, TCell(), null);
}

void CheckJsonColumnUsesConfiguredStreamFormat(bool interoperable) {
    auto schema = MakeIntrusive<TLightweightSchema>();
    schema->KeyColumns = {NScheme::NTypeIds::Uint32};
    schema->ValueColumns["v"] = {2, NScheme::TTypeInfo(NScheme::NTypeIds::Json)};
    for (const auto* body : {
        R"({"key":[1],"update":{"v":"null"}})",
        R"({"format":"unrelated","key":[1],"update":{"v":"null"}})",
    }) {
        auto record = TChangeRecordBuilder()
            .WithStreamFormat(interoperable ? Ydb::Table::ChangefeedFormat::FORMAT_INTEROPERABLE_JSON : Ydb::Table::ChangefeedFormat::FORMAT_JSON)
            .WithSchema(schema).WithBody(body).Build();
        TString error;
        UNIT_ASSERT_C(record->IsValidJson(error), error);
        TMemoryPool pool(256);
        NKikimrTxDataShard::TEvApplyReplicationChanges::TChange applied;
        record->Serialize(applied, pool);
        TSerializedCellVec cells(applied.GetUpsert().GetData());
        UNIT_ASSERT_VALUES_EQUAL(cells.GetCells()[0].AsBuf(), interoperable ? "null" : R"("null")");
    }
}

void CheckChecksumControlRoundTrip(bool interoperable) {
    const auto format = interoperable ? NKikimrSchemeOp::ECdcStreamFormatInteroperableJson : NKikimrSchemeOp::ECdcStreamFormatJson;
    NKikimrChangeExchange::TCdcChecksumCheckpoint checkpoint;
    auto* metadata = checkpoint.MutableMeta();
    metadata->MutableTableId()->SetOwnerId(42);
    metadata->MutableTableId()->SetLocalId(17);
    metadata->SetSnapshotStep(100);
    metadata->SetSnapshotTxId(Max<ui64>());
    metadata->SetAlgorithm("CityHash64");
    metadata->SetAlgorithmVersion(1);
    NKikimrChangeExchange::TCdcChecksumResult terminal;
    *terminal.MutableMeta() = *metadata;
    terminal.SetStatus(Ydb::StatusIds::SUCCESS);
    terminal.MutableChecksum()->SetRowCount(Max<ui64>());
    terminal.MutableChecksum()->SetHash("0123456789ABCDEF");
    for (const bool result : {false, true}) {
        const auto json = result
            ? SerializeChecksumRecord(TChangeRecord::EKind::CdcChecksumResult, terminal, format)
            : SerializeChecksumRecord(TChangeRecord::EKind::CdcChecksumCheckpoint, checkpoint, format);
        const auto& value = json[result ? "checksum_result" : "checksum_checkpoint"];
        for (const auto* removed : { "id", "table", "schema", "snapshot", "partitions", "partition_count", "version" }) {
            UNIT_ASSERT(!value.Has(removed));
        }
        UNIT_ASSERT(!json.Has("format"));
        UNIT_ASSERT_VALUES_EQUAL(value["algorithm_version"].GetUIntegerSafe(), 1);
        if (interoperable) {
            UNIT_ASSERT_VALUES_EQUAL(value["ts"][0].GetStringSafe(), "100");
            UNIT_ASSERT_VALUES_EQUAL(value["ts"][1].GetStringSafe(), "18446744073709551615");
            if (result) {
                UNIT_ASSERT_VALUES_EQUAL(value["row_count"].GetStringSafe(), "18446744073709551615");
            }
        } else {
            UNIT_ASSERT_VALUES_EQUAL(value["ts"][0].GetUIntegerSafe(), 100);
            UNIT_ASSERT_VALUES_EQUAL(value["ts"][1].GetUIntegerSafe(), Max<ui64>());
        }
        auto record = TChangeRecordBuilder()
            .WithStreamFormat(interoperable ? Ydb::Table::ChangefeedFormat::FORMAT_INTEROPERABLE_JSON : Ydb::Table::ChangefeedFormat::FORMAT_JSON)
            .WithBody(NJson::WriteJson(json)).Build();
        UNIT_ASSERT_VALUES_EQUAL(record->GetKind(), result
            ? TChangeRecord::EKind::CdcChecksumResult
            : TChangeRecord::EKind::CdcChecksumCheckpoint);
        UNIT_ASSERT_VALUES_EQUAL(record->GetStep(), 100);
        UNIT_ASSERT_VALUES_EQUAL(record->GetTxId(), Max<ui64>());
        NKikimrReplication::TSchemaChange parsed;
        TString error;
        UNIT_ASSERT_C(record->TryGetSchemaChange(parsed, error), error);
        UNIT_ASSERT_VALUES_EQUAL(parsed.HasChecksumCheckpoint(), !result);
        UNIT_ASSERT(!(result ? parsed.GetChecksumResult().GetMeta() : parsed.GetChecksumCheckpoint().GetMeta()).HasTableId());
        UNIT_ASSERT_VALUES_EQUAL(parsed.HasChecksumResult(), result);
        if (result) {
            UNIT_ASSERT_VALUES_EQUAL(value["status"].GetString(), "SUCCESS");
            UNIT_ASSERT_VALUES_EQUAL(
                parsed.GetChecksumResult().GetChecksum().SerializeAsString(), terminal.GetChecksum().SerializeAsString());
        }
    }
}

} // namespace

Y_UNIT_TEST_SUITE(InteroperableJsonChangeRecord) {
    Y_UNIT_TEST(RetryUsesOriginalRowAndCurrentWriteTxId) {
        const auto first = ReadInteroperableRow(NScheme::NTypeIds::Utf8,
            R"({"key":["42"],"update":{"v":"value longer than an inline cell"}})");
        TString error;
        UNIT_ASSERT_C(first->IsValidJson(error), error);
        TMemoryPool pool(256);
        NKikimrTxDataShard::TEvApplyReplicationChanges::TChange applied;
        first->RewriteTxId(10);
        first->Serialize(applied, pool);
        UNIT_ASSERT_VALUES_EQUAL(applied.GetWriteTxId(), 10);

        const auto second = ReadInteroperableRow(NScheme::NTypeIds::Uint32, R"({"key":["43"],"erase":{}})");
        UNIT_ASSERT_C(second->IsValidJson(error), error);
        UNIT_ASSERT_VALUES_EQUAL(second->GetKey()[0].AsValue<ui64>(), 43);
        NKikimrTxDataShard::TEvApplyReplicationChanges::TChange retry;
        second->Serialize(retry, pool);
        UNIT_ASSERT(retry.HasErase());

        first->RewriteTxId(11);
        first->Serialize(retry, pool);
        UNIT_ASSERT_VALUES_EQUAL(first->GetKey()[0].AsValue<ui64>(), 42);
        applied.SetWriteTxId(11);
        UNIT_ASSERT_VALUES_EQUAL(retry.SerializeAsString(), applied.SerializeAsString());
    }

    Y_UNIT_TEST(KeyAndTimestamps) {
        const NScheme::TTypeInfo type(NScheme::NTypeIds::Uint32);
        const auto change = MakeRowChange(TCell::Make(ui32(1)));
        const auto message = SerializeInteroperableRow(type, change);
        UNIT_ASSERT(!message.Json.Has("format"));
        UNIT_ASSERT_VALUES_EQUAL(message.Json["key"][0].GetStringSafe(), "18446744073709551615");
        UNIT_ASSERT_VALUES_EQUAL(message.Json["ts"][0].GetStringSafe(), "42");
        UNIT_ASSERT_VALUES_EQUAL(message.Json["ts"][1].GetStringSafe(), "18446744073709551615");
        // Routing still uses the original JSON representation of the key.
        UNIT_ASSERT_VALUES_EQUAL(message.PartitionKey, MD5::Calc("[18446744073709551615]"));

        const auto row = ReadInteroperableRow(type, message.Body);
        TString error;
        UNIT_ASSERT_C(row->IsValidJson(error), error);
        UNIT_ASSERT_VALUES_EQUAL(row->GetStep(), 42);
        UNIT_ASSERT_VALUES_EQUAL(row->GetTxId(), Max<ui64>());
        UNIT_ASSERT_VALUES_EQUAL(row->GetKey()[0].AsValue<ui64>(), Max<ui64>());
        NKikimrTxDataShard::TEvApplyReplicationChanges::TChange applied;
        TMemoryPool pool(256);
        row->Serialize(applied, pool);
        UNIT_ASSERT_VALUES_EQUAL(applied.GetKey(), change.GetKey().GetData());
    }

    Y_UNIT_TEST(DoublePrecision) {
        const auto message = SerializeInteroperableRow(NScheme::NTypeIds::Double, MakeRowChange(TCell::Make(0.1)));
        UNIT_ASSERT_STRING_CONTAINS(message.Body, R"("v":0.10000000000000001)");
    }

    Y_UNIT_TEST(DateTimeBounds) {
        using namespace NScheme::NTypeIds;
        CheckInteroperableJsonCell(Date, TCell::Make(ui16(NUdf::MAX_DATE - 1)), "2105-12-31");
        CheckInteroperableJsonCell(Datetime, TCell::Make(ui32(NUdf::MAX_DATETIME - 1)), "2105-12-31T23:59:59.000000Z");
        CheckInteroperableJsonCell(Timestamp, TCell::Make(ui64(NUdf::MAX_TIMESTAMP - 1)), "2105-12-31T23:59:59.999999Z");

        const std::pair<NScheme::TTypeId, TStringBuf> invalid[] = {
            {Date, "2106-01-01"},
            {Date, "2149-06-07"}, // 2^16 days since the epoch
            {Datetime, "2106-01-01T00:00:00Z"},
            {Datetime, "2106-02-07T06:28:16Z"}, // 2^32 seconds since the epoch
            {Timestamp, "2106-01-01T00:00:00.000000Z"},
            {Date, "2023-02-29"},
            {Date, "2024-03-00"},
            {Date, "1970-01-01T12:00:00Z"},
            {Date, "2024-01-01T00:00:00.0000001Z"},
            {Datetime, "1970-01-01T00:00:00.000001Z"},
            {Datetime, "2024-01-01T00:00:00.0000001Z"},
            {Timestamp, "2024-01-01T00:00:00.12345607+03:00"},
            {Timestamp, "invalid"},
        };
        for (const auto& [type, text] : invalid) {
            const auto row = ReadInteroperableRow(type, TStringBuilder()
                << R"({"key":["42"],"update":{"v":")" << text << R"("}})");
            TString error;
            UNIT_ASSERT_C(!row->IsValidJson(error), text);
            UNIT_ASSERT_STRING_CONTAINS(error, "invalid value for column v");
        }
    }

    Y_UNIT_TEST(ExactFractionalSeconds) {
        const auto check = [](NScheme::TTypeId type, TStringBuf text, TCell expected) {
            const auto row = ReadInteroperableRow(type, TStringBuilder()
                << R"({"key":["42"],"update":{"v":")" << text << R"("}})");
            TString error;
            UNIT_ASSERT_C(row->IsValidJson(error), error << " in " << text);
            NKikimrTxDataShard::TEvApplyReplicationChanges::TChange applied;
            TMemoryPool pool(256);
            row->Serialize(applied, pool);
            UNIT_ASSERT_VALUES_EQUAL_C(applied.GetUpsert().GetData(), TSerializedCellVec::Serialize({expected}), text);
        };
        check(NScheme::NTypeIds::Datetime, "1970-01-01T00:00:01.0000000Z", TCell::Make(ui32(1)));
        check(NScheme::NTypeIds::Timestamp, "1970-01-01T03:00:00.12345600+03:00", TCell::Make(ui64(123456)));
        check(NScheme::NTypeIds::Timestamp, "1970-01-01T01:00:00.1+01:00", TCell::Make(ui64(100000)));
    }

    Y_UNIT_TEST(RejectsEmptyYson) {
        const auto row = ReadInteroperableRow(NScheme::NTypeIds::Yson, R"({"key":["42"],"update":{"v":""}})");
        TString error;
        UNIT_ASSERT(!row->IsValidJson(error));
        UNIT_ASSERT_STRING_CONTAINS(error, "invalid value for column v");
    }

    Y_UNIT_TEST(CellRoundTrip, Ydb::Type::PrimitiveTypeId) {
        const auto type = Arg<0>();
        const auto check = [type](TCell cell, const NJson::TJsonValue& expected, std::optional<TCell> restored = {}) {
            CheckInteroperableJsonCell(static_cast<NScheme::TTypeId>(type), cell, expected, restored);
        };

        switch (type) {
        case Ydb::Type::BOOL:
            return check(TCell::Make(true), true);
        case Ydb::Type::INT8:
            return check(TCell::Make(Min<i8>()), -128);
        case Ydb::Type::UINT8:
            return check(TCell::Make(Max<ui8>()), 255);
        case Ydb::Type::INT16:
            return check(TCell::Make(Min<i16>()), -32768);
        case Ydb::Type::UINT16:
            return check(TCell::Make(Max<ui16>()), 65535);
        case Ydb::Type::INT32:
            return check(TCell::Make(Min<i32>()), Min<i32>());
        case Ydb::Type::UINT32:
            return check(TCell::Make(Max<ui32>()), Max<ui32>());
        case Ydb::Type::INT64:
            return check(TCell::Make(Min<i64>()), "-9223372036854775808");
        case Ydb::Type::UINT64:
            return check(TCell::Make(Max<ui64>()), "18446744073709551615");
        case Ydb::Type::FLOAT: {
            check(TCell::Make(-0.0f), -0.0);
            check(TCell::Make(0.1f), static_cast<double>(0.1f));
            check(TCell::Make(std::numeric_limits<float>::denorm_min()), static_cast<double>(std::numeric_limits<float>::denorm_min()));
            check(TCell::Make(std::numeric_limits<float>::infinity()), "inf");
            const auto nan32 = TCell::Make(ui32(0xffc00042));
            check(nan32, "nan", TCell::Make(std::numeric_limits<float>::quiet_NaN()));
            return;
        }
        case Ydb::Type::DOUBLE: {
            check(TCell::Make(-0.0), -0.0);
            check(TCell::Make(0.1), 0.1);
            check(TCell::Make(std::numeric_limits<double>::max()), std::numeric_limits<double>::max());
            check(TCell::Make(std::numeric_limits<double>::quiet_NaN()), "nan");
            check(TCell::Make(-std::numeric_limits<double>::infinity()), "-inf");
            const auto nan64 = TCell::Make(ui64(0x7ff0000000000001));
            check(nan64, "nan", TCell::Make(std::numeric_limits<double>::quiet_NaN()));
            return;
        }
        case Ydb::Type::DATE:
            return check(TCell::Make(ui16(1)), "1970-01-02");
        case Ydb::Type::DATETIME:
            return check(TCell::Make(ui32(1)), "1970-01-01T00:00:01.000000Z");
        case Ydb::Type::TIMESTAMP:
            return check(TCell::Make(ui64(1)), "1970-01-01T00:00:00.000001Z");
        case Ydb::Type::INTERVAL: {
            check(TCell::Make(i64(-1)), -1);
            const i64 maxInterval = NUdf::MAX_TIMESTAMP - 1;
            check(TCell::Make(maxInterval), maxInterval);
            check(TCell::Make(-maxInterval), -maxInterval);
            return;
        }
        case Ydb::Type::DATE32:
            return check(TCell::Make(i32(-1)), -1);
        case Ydb::Type::DATETIME64:
            return check(TCell::Make(i64(-1)), "-1");
        case Ydb::Type::TIMESTAMP64:
            return check(TCell::Make(i64(-9007199254740993)), "-9007199254740993");
        case Ydb::Type::INTERVAL64:
            return check(TCell::Make(i64(9007199254740993)), "9007199254740993");
        case Ydb::Type::STRING:
            return CheckInteroperableBinaryString(NScheme::NTypeIds::String);
        case Ydb::Type::UTF8: {
            check(TCell("ё\0x", 4), TString("ё\0x", 4));
            const TString noncharacter = "\uFDD0";
            const TCell utf8(noncharacter.data(), noncharacter.size());
            check(utf8, noncharacter);
            return;
        }
        case Ydb::Type::YSON: {
            const TString yson = "<a=1u;>#";
            check(TCell(yson.data(), yson.size()), Base64Encode(yson));
            check(TCell("#", 1), "Iw==");
            return;
        }
        case Ydb::Type::JSON: {
            const TString raw = R"({ "n":1.00,"n":18446744073709551617 })";
            check(TCell(raw.data(), raw.size()), raw);
            check(TCell("null", 4), "null");
            check(TCell(), NJson::TJsonValue(NJson::JSON_NULL));
            return;
        }
        case Ydb::Type::UUID: {
            const char uuid[16] = {};
            check(TCell(uuid, sizeof(uuid)), "00000000-0000-0000-0000-000000000000");
            return;
        }
        case Ydb::Type::JSON_DOCUMENT:
            return CheckInteroperableJsonDocument();
        case Ydb::Type::DYNUMBER: {
            const auto dy = *NDyNumber::ParseDyNumberString("1E-130");
            check(TCell(dy.data(), dy.size()), ".1e-129");
            const TCell tenth("\x02\x81\x10", 3);
            check(tenth, ".1");
            const TCell noncanonical("\x02\x81\x10\x00", 4);
            UNIT_ASSERT(NDyNumber::IsValidDyNumber(noncanonical.AsBuf()));
            check(noncanonical, ".100", tenth);
            const TCell missingDigits("\x02\x81", 2);
            UNIT_ASSERT(NDyNumber::IsValidDyNumber(missingDigits.AsBuf()));
            const TCell zero("\x01", 1);
            check(missingDigits, ".", zero);
            check(zero, "0");
            const auto negative = *NDyNumber::ParseDyNumberString("-123.45");
            check(TCell(negative.data(), negative.size()), "-.12345e3");
            return;
        }
        case Ydb::Type::PRIMITIVE_TYPE_ID_UNSPECIFIED:
        case Ydb::Type::TZ_DATE:
        case Ydb::Type::TZ_DATETIME:
        case Ydb::Type::TZ_TIMESTAMP:
            // These are not row-table column types.
            UNIT_ASSERT(!NScheme::NTypeIds::IsYqlType(type));
            return;
        case Ydb::Type_PrimitiveTypeId_Type_PrimitiveTypeId_INT_MIN_SENTINEL_DO_NOT_USE_:
        case Ydb::Type_PrimitiveTypeId_Type_PrimitiveTypeId_INT_MAX_SENTINEL_DO_NOT_USE_:
            return;
        }
        UNIT_FAIL("Add an INTEROPERABLE_JSON round-trip case for " << Ydb::Type::PrimitiveTypeId_Name(type));
    }

#define CHECK_INTEROPERABLE_SCHEME_TYPE(name, type, ...)                      \
    Y_UNIT_TEST(SchemeTypeRoundTrip_##name) {                                 \
        CheckInteroperableSchemeType(NScheme::NTypeIds::name);                \
    }
    KIKIMR_FOREACH_MINIKQL_TYPE(CHECK_INTEROPERABLE_SCHEME_TYPE)
#undef CHECK_INTEROPERABLE_SCHEME_TYPE

    Y_UNIT_TEST(PgRoundTrip) {
        for (const auto& [name, text] : {std::pair{"pgint8", "9223372036854775807"}, {"pgbool", "t"},
                {"pgbytea", "\\x00ff"}, {"pgtext", "null"}, {"pgtext", ""}}) {
            const auto* type = NPg::TypeDescFromPgTypeName(name);
            UNIT_ASSERT(type);
            const auto binary = NPg::PgNativeBinaryFromNativeText(text, type);
            UNIT_ASSERT_C(!binary.Error, binary.Error.GetOrElse(""));
            CheckInteroperableJsonCell(type, TCell(binary.Str.data(), binary.Str.size()), text);
        }
        CheckInteroperableJsonCell(NPg::TypeDescFromPgTypeName("pgtext"), TCell(), NJson::TJsonValue(NJson::JSON_NULL));
        const auto* pgFloat = NPg::TypeDescFromPgTypeName("pgfloat8");
        const auto pgNan = NPg::PgNativeBinaryFromNativeText("NaN", pgFloat);
        UNIT_ASSERT(!pgNan.Error);
        CheckInteroperableJsonCell(pgFloat, TCell("\x7f\xf8\0\0\0\0\0\x42", 8), "NaN", TCell(pgNan.Str.data(), pgNan.Str.size()));
    }

    Y_UNIT_TEST(InvalidRecord) {
        auto schema = MakeIntrusive<TLightweightSchema>();
        schema->KeyColumns = {NScheme::NTypeIds::Uint64};
        schema->ValueColumns["doc"] = {2, NScheme::TTypeInfo(NScheme::NTypeIds::JsonDocument)};
        schema->ValueColumns["byte"] = {3, NScheme::TTypeInfo(NScheme::NTypeIds::Uint8)};
        schema->ValueColumns["pg"] = {4, NScheme::TTypeInfo(NPg::TypeDescFromPgTypeName("pgint4"))};

        const std::pair<TStringBuf, TStringBuf> cases[] = {
            {R"({"key":["42"],"update":{"pg":42}})", "invalid value for column pg"},
            {R"({"key":["42"],"update":{"pg":"invalid"}})", "invalid value for column pg"},
            {R"({"key":["42"],"update":{"byte":256}})", "invalid value for column byte"},
            {R"({"key":["42"],"reset":{},"erase":{}})", "expected exactly one row operation"},
            {R"({"key":["42"],"erase":{"doc":1}})", "expected an empty object for erase"},
            {R"({"key":[1],"erase":{}})", "invalid key component 0"},
            {R"({"key":["18446744073709551616"],"erase":{}})", "invalid key component 0"},
            {R"({"key":[],"erase":{}})", "key does not match the primary key schema"},
            {R"({"key":["42"],"erase":{},"yson":{}})", "unexpected YSON metadata"},
            {R"({"key":["42"],"update":{"doc":{"base64":"!"}}})", "invalid value for column doc"},
            {R"({"key":["42"],"update":{"doc":{"base64":"YQ=="}}})", "invalid value for column doc"},
            {R"({"key":["42"],"update":{"doc":"!"}})", "invalid value for column doc"},
            {R"({"key":["42"],"update":{"doc":"YQ=="}})", "invalid value for column doc"},
            {R"({"key":["42"],"update":{"unknown":"1"}})", "unknown column unknown"},
        };
        for (const auto& [json, expectedError] : cases) {
            const auto record = TChangeRecordBuilder()
                .WithStreamFormat(Ydb::Table::ChangefeedFormat::FORMAT_INTEROPERABLE_JSON)
                .WithBody(TString(json))
                .WithSchema(schema)
                .Build();
            TString error;
            UNIT_ASSERT_C(!record->IsValidJson(error), json);
            UNIT_ASSERT_STRING_CONTAINS_C(error, expectedError, json);
        }
    }

    Y_UNIT_TEST_TWIN(ControlTimestamps, Heartbeat) {
        using EKind = TChangeRecord::EKind;
        const NScheme::TTypeInfo keyType(NScheme::NTypeIds::Uint32);
        auto schema = MakeIntrusive<NDataShard::TUserTable>();
        schema->KeyColumnIds = {1};
        schema->Columns.emplace(1, NDataShard::TUserTable::TUserColumn(keyType, "", "key", true));
        NKikimrSchemeOp::TFamilyDescription family;
        family.SetColumnCodec(NKikimrSchemeOp::ColumnCodecZSTD);
        family.SetColumnCodecLevel(3);
        schema->Families.emplace(0, NDataShard::TUserTable::TUserFamily(family));
        const auto src = NDataShard::TChangeRecordBuilder(Heartbeat ? EKind::CdcHeartbeat : EKind::CdcSchemaChange)
            .WithSchema(schema).WithSchemaVersion(Max<ui64>()).WithStep(Max<ui64>()).WithTxId(0).WithOrder(1).Build();
        THolder<NDataShard::IChangeRecordSerializer> serializer(NDataShard::CreateChangeRecordSerializer({
            .StreamFormat = NKikimrSchemeOp::ECdcStreamFormatInteroperableJson,
        }));
        NKikimrClient::TPersQueuePartitionRequest::TCmdWrite cmd;
        serializer->Serialize(cmd, *src);
        NKikimrPQClient::TDataChunk chunk;
        UNIT_ASSERT(chunk.ParseFromString(Heartbeat ? cmd.GetHeartbeat().GetData() : cmd.GetSchemaChange().GetData()));
        NJson::TJsonValue json;
        UNIT_ASSERT(NJson::ReadJsonTree(chunk.GetData(), &json));
        UNIT_ASSERT(!json.Has("format"));
        const auto& timestamp = json[Heartbeat ? "resolved" : "ts"];
        UNIT_ASSERT_VALUES_EQUAL(timestamp[0].GetStringSafe(), "18446744073709551615");
        UNIT_ASSERT_VALUES_EQUAL(timestamp[1].GetStringSafe(), "0");
        const auto dst = TChangeRecordBuilder().WithStreamFormat(Ydb::Table::ChangefeedFormat::FORMAT_INTEROPERABLE_JSON)
            .WithBody(chunk.GetData()).Build();
        TString error;
        UNIT_ASSERT_C(dst->IsValidJson(error), error);
        UNIT_ASSERT_VALUES_EQUAL(dst->GetStep(), Max<ui64>());
        UNIT_ASSERT_VALUES_EQUAL(dst->GetTxId(), 0);
        if (!Heartbeat) {
            const auto& table = json["tableChanges"][0]["table"];
            UNIT_ASSERT_VALUES_EQUAL(table["schemaVersion"].GetStringSafe(), "18446744073709551615");
            UNIT_ASSERT_VALUES_EQUAL(table["columnFamilies"]["default"]["compressionLevel"].GetUIntegerSafe(), 3);
            NKikimrReplication::TSchemaChange change;
            UNIT_ASSERT_C(dst->TryGetSchemaChange(change, error), error);
            UNIT_ASSERT_VALUES_EQUAL(change.GetSourceSchemaVersion(), Max<ui64>());
        }
    }

    Y_UNIT_TEST(RejectInvalidTimestamps) {
        for (const auto* body : {
            R"({"resolved":["1","18446744073709551616"]})",
            R"({"resolved":["1","-1"]})",
            R"({"key":[1],"update":{},"ts":["1",42]})",
        }) {
            TString error;
            UNIT_ASSERT(!TChangeRecordBuilder().WithStreamFormat(Ydb::Table::ChangefeedFormat::FORMAT_INTEROPERABLE_JSON)
                .WithBody(body).Build()->IsValidJson(error));
        }
    }

    Y_UNIT_TEST(JsonColumnUsesConfiguredStreamFormat) {
        CheckJsonColumnUsesConfiguredStreamFormat(true);
    }

    Y_UNIT_TEST(ChecksumControlRoundTrip) {
        CheckChecksumControlRoundTrip(true);
    }
}

Y_UNIT_TEST_SUITE(JsonChangeRecord) {
    Y_UNIT_TEST(UnsupportedFormatDoesNotFallBackToJson) {
        const auto record = TChangeRecordBuilder()
            .WithStreamFormat(Ydb::Table::ChangefeedFormat::FORMAT_DEBEZIUM_JSON)
            .WithBody(R"({"key":[1],"update":{}})").Build();
        TString error;
        UNIT_ASSERT(!record->IsValidJson(error));
        UNIT_ASSERT_STRING_CONTAINS(error, "unsupported CDC JSON format");
        NKikimrReplication::TSchemaChange change;
        UNIT_ASSERT(!record->TryGetSchemaChange(change, error));
    }

    Y_UNIT_TEST(KeyLookupDoesNotDecodeValues) {
        auto schema = MakeIntrusive<TLightweightSchema>();
        schema->KeyColumns = {NScheme::NTypeIds::Uint32};
        schema->ValueColumns["v"] = {2, NScheme::TTypeInfo(NScheme::NTypeIds::Date)};
        const auto record = TChangeRecordBuilder().WithSchema(schema)
            .WithBody(R"({"key":[42],"update":{"v":"invalid date"}})").Build();
        TString error;
        UNIT_ASSERT_C(record->IsValidJson(error), error);
        UNIT_ASSERT_VALUES_EQUAL(record->GetKey()[0].AsValue<ui32>(), 42);
    }

    Y_UNIT_TEST(JsonColumnUsesConfiguredStreamFormat) {
        CheckJsonColumnUsesConfiguredStreamFormat(false);
    }

    Y_UNIT_TEST(FloatingPointRoundTripUpdate) {
        CheckFloatingPointRoundTrip(false);
    }

    Y_UNIT_TEST(FloatingPointRoundTripReset) {
        CheckFloatingPointRoundTrip(true);
    }

    Y_UNIT_TEST_QUAD(CdcJsonSerialization, Reset, Debezium) {
        const NScheme::TTypeInfo keyType(NScheme::NTypeIds::Uint32);
        auto schema = MakeIntrusive<NDataShard::TUserTable>();
        schema->KeyColumnIds = {1};
        schema->KeyColumnTypes = {keyType};
        schema->Columns.emplace(1, NDataShard::TUserTable::TUserColumn(keyType, "", "key", true));
        schema->Columns.emplace(2, NDataShard::TUserTable::TUserColumn(NScheme::TTypeInfo(NScheme::NTypeIds::Float), "", "float_value"));
        schema->Columns.emplace(3, NDataShard::TUserTable::TUserColumn(NScheme::TTypeInfo(NScheme::NTypeIds::Double), "", "double_value"));
        schema->Columns.emplace(4, NDataShard::TUserTable::TUserColumn(NScheme::TTypeInfo(NScheme::NTypeIds::Json), "", "json"));
        schema->Columns.emplace(5, NDataShard::TUserTable::TUserColumn(NScheme::TTypeInfo(NScheme::NTypeIds::Utf8), "", "text"));
        THolder<NDataShard::IChangeRecordSerializer> serializer(NDataShard::CreateChangeRecordSerializer({
            .StreamFormat = Debezium ? NKikimrSchemeOp::ECdcStreamFormatDebeziumJson : NKikimrSchemeOp::ECdcStreamFormatJson,
            .StreamMode = Debezium ? NKikimrSchemeOp::ECdcStreamModeNewAndOldImages : NKikimrSchemeOp::ECdcStreamModeUpdate,
        }));
        const TString nested = R"({"array":[-0.0,{"negative":-0.0},0,0.0,-1,1.2345678901234567, 1.00000000000000025 ,1e+002,"1e+002",true,null,18446744073709551615,-9223372036854775808],"escaped\"key":"-0\n\"\\"})";
        const TString text = "-0\n\"\\строка";
        const auto writeScalar = [](const NJson::TJsonValue& value) {
            TStringStream out;
            NJson::WriteJson(&out, &value, NFormats::DefaultJsonWriterConfig());
            return out.Str();
        };

        for (const double value : {
            -0.0, 0.0, -1.25, 1.25, 1.2345678901234567, std::nextafter(1.0, 2.0),
            std::numeric_limits<double>::min(), std::numeric_limits<double>::max(),
            std::numeric_limits<double>::denorm_min(),
            static_cast<double>(std::numeric_limits<float>::min()),
            static_cast<double>(std::numeric_limits<float>::max()),
            static_cast<double>(std::numeric_limits<float>::denorm_min()),
            std::numeric_limits<double>::infinity(), -std::numeric_limits<double>::infinity(),
            std::numeric_limits<double>::quiet_NaN(),
        }) {
            float floatValue;
            if (value > std::numeric_limits<float>::max()) {
                floatValue = std::numeric_limits<float>::infinity();
            } else if (value < -std::numeric_limits<float>::max()) {
                floatValue = -std::numeric_limits<float>::infinity();
            } else {
                floatValue = static_cast<float>(value);
            }

            NKikimrChangeExchange::TDataChange body;
            body.MutableKey()->AddTags(1);
            body.MutableKey()->SetData(TSerializedCellVec::Serialize(TVector<TCell>{TCell::Make(ui32(1))}));
            auto* values = Reset ? body.MutableReset() : body.MutableUpsert();
            for (const ui32 tag : {2, 3, 4, 5}) {
                values->AddTags(tag);
            }
            values->SetData(TSerializedCellVec::Serialize(TVector<TCell>{
                TCell::Make(floatValue), TCell::Make(value),
                TCell(nested.data(), nested.size()), TCell(text.data(), text.size()),
            }));
            if (Debezium) {
                *body.MutableOldImage() = *values;
                *body.MutableNewImage() = *values;
            }
            auto source = NDataShard::TChangeRecordBuilder(NDataShard::TChangeRecord::EKind::CdcDataChange)
                .WithOrder(1).WithSchema(schema).WithBody(body.SerializeAsString()).Build();
            NKikimrClient::TPersQueuePartitionRequest::TCmdWrite command;
            serializer->Serialize(command, *source);
            NKikimrPQClient::TDataChunk chunk;
            UNIT_ASSERT(chunk.ParseFromString(command.GetData()));

            // Other scalars retain the default precision, escaping and NaN/Inf policy.
            for (const auto& [name, number] : {
                std::pair{"float_value", static_cast<double>(floatValue)}, std::pair{"double_value", value},
            }) {
                const TString expected = number == 0.0 && std::signbit(number)
                    ? "-0.0" : writeScalar(NJson::TJsonValue(number));
                const TString field = TStringBuilder() << '"' << name << "\":" << expected;
                UNIT_ASSERT_C(chunk.GetData().Contains(field), chunk.GetData());
            }
            const TString textField = TStringBuilder() << "\"text\":" << writeScalar(NJson::TJsonValue(text));
            UNIT_ASSERT_C(chunk.GetData().Contains(textField), chunk.GetData());
            NJson::TJsonValue json;
            UNIT_ASSERT(NJson::ReadJsonTree(chunk.GetData(), &json));
            const auto& update = Debezium ? json["payload"]["after"] : json[Reset ? "reset" : "update"];
            if (Debezium) {
                UNIT_ASSERT_VALUES_EQUAL(chunk.MessageMetaSize(), 1);
                UNIT_ASSERT_VALUES_EQUAL(chunk.GetMessageMeta(0).key(), "__key");
                NJson::TJsonValue key;
                UNIT_ASSERT(NJson::ReadJsonTree(chunk.GetMessageMeta(0).value(), &key));
                UNIT_ASSERT_VALUES_EQUAL(key["payload"]["key"].GetUInteger(), 1);
                UNIT_ASSERT_VALUES_EQUAL(NJson::WriteJson(json["payload"]["before"]), NJson::WriteJson(update));
            }
            UNIT_ASSERT_VALUES_EQUAL(update["text"].GetString(), text);
            UNIT_ASSERT_STRING_CONTAINS(chunk.GetData(), R"(,1.00000000000000025,1e+002,"1e+002",)");
            const auto& array = update["json"]["array"];
            for (const auto* zero : {&array[0], &array[1]["negative"]}) {
                UNIT_ASSERT_VALUES_EQUAL(zero->GetType(), NJson::JSON_DOUBLE);
                UNIT_ASSERT_VALUES_EQUAL(zero->GetDouble(), 0.0);
                UNIT_ASSERT(std::signbit(zero->GetDouble()));
            }
            NJson::TJsonValue expectedNested;
            UNIT_ASSERT(NJson::ReadJsonTree(nested, &expectedNested));
            UNIT_ASSERT_VALUES_EQUAL(NJson::WriteJson(update["json"]), NJson::WriteJson(expectedNested));
        }
    }

    Y_UNIT_TEST_TWIN(JsonRowImages, Debezium) {
        const NScheme::TTypeInfo keyType(NScheme::NTypeIds::Uint32);
        auto schema = MakeIntrusive<NDataShard::TUserTable>();
        schema->KeyColumnIds = {1};
        schema->KeyColumnTypes = {keyType};
        schema->Columns.emplace(1, NDataShard::TUserTable::TUserColumn(keyType, "", "key", true));
        for (const auto& [tag, name] : {std::pair{2, "large"}, {3, "small"}}) {
            schema->Columns.emplace(tag, NDataShard::TUserTable::TUserColumn(
                NScheme::TTypeInfo(NScheme::NTypeIds::Json), "", name));
        }

        THolder<NDataShard::IChangeRecordSerializer> serializer(NDataShard::CreateChangeRecordSerializer({
            .StreamFormat = Debezium ? NKikimrSchemeOp::ECdcStreamFormatDebeziumJson : NKikimrSchemeOp::ECdcStreamFormatJson,
            .StreamMode = NKikimrSchemeOp::ECdcStreamModeNewAndOldImages,
        }));
        NKikimrChangeExchange::TDataChange body;
        body.MutableKey()->AddTags(1);
        body.MutableKey()->SetData(TSerializedCellVec::Serialize(TVector<TCell>{TCell::Make(ui32(1))}));
        body.MutableUpsert();
        const TString large = R"({ "n": 0, "n": 1.00000000000000025 })";
        const auto image = [&](auto* image, TStringBuf small, bool reverse) {
            const TCell largeCell(large.data(), large.size());
            const TCell smallCell(small.data(), small.size());
            image->AddTags(reverse ? 3 : 2);
            image->AddTags(reverse ? 2 : 3);
            image->SetData(TSerializedCellVec::Serialize(reverse
                ? TVector<TCell>{smallCell, largeCell} : TVector<TCell>{largeCell, smallCell}));
        };
        image(body.MutableOldImage(), "2.0", false);
        image(body.MutableNewImage(), "2.00", true);

        auto source = NDataShard::TChangeRecordBuilder(NDataShard::TChangeRecord::EKind::CdcDataChange)
            .WithOrder(1).WithSchema(schema).WithBody(body.SerializeAsString()).Build();
        NKikimrClient::TPersQueuePartitionRequest::TCmdWrite command;
        serializer->Serialize(command, *source);
        NKikimrPQClient::TDataChunk chunk;
        UNIT_ASSERT(chunk.ParseFromString(command.GetData()));
        const TStringBuf data = chunk.GetData();
        const size_t before = data.find(Debezium ? R"("before":{)" : R"("oldImage":{)");
        const size_t after = data.find(Debezium ? R"("after":{)" : R"("newImage":{)");
        UNIT_ASSERT(before != TStringBuf::npos && after != TStringBuf::npos);
        const auto check = [](TStringBuf image, TStringBuf small) {
            UNIT_ASSERT_STRING_CONTAINS(image, R"("large":{"n":1.00000000000000025})");
            const auto offset = image.find(small);
            UNIT_ASSERT(offset != TStringBuf::npos);
            const auto delimiter = image.at(offset + small.size());
            UNIT_ASSERT(delimiter == ',' || delimiter == '}');
        };
        check(data.SubStr(before, after > before ? after - before : TStringBuf::npos), R"("small":2.0)");
        check(data.SubStr(after, before > after ? before - after : TStringBuf::npos), R"("small":2.00)");
    }

    Y_UNIT_TEST_QUAD(YsonRoundTrip, Reset, VirtualTimestamps) {
        constexpr ui32 KeyTag = 1;
        constexpr ui32 YsonTag = 2;
        constexpr ui32 JsonTag = 3;
        const NScheme::TTypeInfo keyType(NScheme::NTypeIds::Uint32);
        const NScheme::TTypeInfo ysonType(NScheme::NTypeIds::Yson);
        const NScheme::TTypeInfo jsonType(NScheme::NTypeIds::Json);
        auto sourceSchema = MakeIntrusive<NDataShard::TUserTable>();
        sourceSchema->KeyColumnIds = {KeyTag};
        sourceSchema->KeyColumnTypes = {keyType};
        sourceSchema->Columns.emplace(KeyTag, NDataShard::TUserTable::TUserColumn(keyType, "", "key", true));
        sourceSchema->Columns.emplace(YsonTag, NDataShard::TUserTable::TUserColumn(ysonType, "", "value"));
        sourceSchema->Columns.emplace(JsonTag, NDataShard::TUserTable::TUserColumn(jsonType, "", "json"));
        auto destinationSchema = MakeIntrusive<TLightweightSchema>();
        destinationSchema->KeyColumns = {keyType};
        destinationSchema->ValueColumns = {{"value", {YsonTag, ysonType}}, {"json", {JsonTag, jsonType}}};
        THolder<NDataShard::IChangeRecordSerializer> serializer(NDataShard::CreateChangeRecordSerializer({
            .StreamFormat = NKikimrSchemeOp::ECdcStreamFormatJson,
            .StreamMode = NKikimrSchemeOp::ECdcStreamModeUpdate,
            .VirtualTimestamps = VirtualTimestamps,
        }));

        // Include binary YSON: uint64 marker followed by varint 1.
        TVector<TString> values = {
            R"(<a="first";>42)", "1u", "1.0", R"({plain=1u;meta=<x="nested";>2.0;})",
            "%nan", "%inf", "%-inf", "#", R"("1u")", R"("nan")", "%true", "[1u;1.0;#;]",
            R"({yson={update={value="MQ==";};};})", TString("\x06\x01", 2), "",
        };
        values.push_back(R"({"ключ"=["строка";"😀";"\x00";];})");
        const size_t validProjectionCount = values.size();
        for (const auto* bytes : {
            R"("\xff")", R"("\xc0\xaf")", R"("\xe2\x82")", R"("\xed\xa0\x80")",
            R"({nested=[{value="\xff";};];})", R"({nested=[{"\xff"=1;};];})",
            R"({"\xed\xa0\x80"=1;})", R"("\xf4\x90\x80\x80")",
        }) {
            values.push_back(bytes);
        }
        values.push_back(TString("\"\xff\"", 3));
        TString allBytes("\x01\x80\x04", 3); // Binary string marker and length 256.
        for (ui32 byte = 0; byte < 256; ++byte) {
            allBytes.push_back(static_cast<char>(byte));
        }
        values.push_back(allBytes);
        const TString jsonValue = R"("1u")";
        for (size_t index = 0; index < values.size(); ++index) {
            const auto& expected = values[index];
            NKikimrChangeExchange::TDataChange body;
            body.MutableKey()->AddTags(KeyTag);
            body.MutableKey()->SetData(TSerializedCellVec::Serialize(TVector<TCell>{TCell::Make(ui32(1))}));
            auto* value = Reset ? body.MutableReset() : body.MutableUpsert();
            value->AddTags(YsonTag);
            value->AddTags(JsonTag);
            value->SetData(TSerializedCellVec::Serialize(TVector<TCell>{
                expected.empty() ? TCell() : TCell(expected.data(), expected.size()),
                TCell(jsonValue.data(), jsonValue.size()),
            }));
            auto source = NDataShard::TChangeRecordBuilder(NDataShard::TChangeRecord::EKind::CdcDataChange)
                .WithOrder(1).WithStep(10).WithTxId(20).WithSchema(sourceSchema)
                .WithBody(body.SerializeAsString()).Build();
            NKikimrClient::TPersQueuePartitionRequest::TCmdWrite command;
            serializer->Serialize(command, *source);
            NKikimrPQClient::TDataChunk chunk;
            UNIT_ASSERT(chunk.ParseFromString(command.GetData()));
            NJson::TJsonValue json;
            UNIT_ASSERT(NJson::ReadJsonTree(chunk.GetData(), &json));
            const TString section = Reset ? "reset" : "update";

            // Valid UTF-8 projections remain compatible; arbitrary bytes use metadata.
            NJson::TJsonValue legacy;
            if (!expected.empty()) {
                UNIT_ASSERT(NJson2Yson::DeserializeYsonAsJsonValue(expected, &legacy));
                UNIT_ASSERT_VALUES_EQUAL(Base64StrictDecode(json["yson"][section]["value"].GetString()), expected);
                UNIT_ASSERT(!json["yson"][section].Has("json"));
            } else {
                legacy.SetType(NJson::JSON_NULL);
                UNIT_ASSERT(!json.Has("yson"));
            }
            TStringStream legacyJson;
            NJson::WriteJson(&legacyJson, &legacy, NFormats::DefaultJsonWriterConfig());
            NJson::TJsonValue legacyProjection;
            const bool validProjection = index < validProjectionCount;
            UNIT_ASSERT_VALUES_EQUAL(NJson::ReadJsonTree(legacyJson.Str(), &legacyProjection), validProjection);
            if (validProjection) {
                UNIT_ASSERT_VALUES_EQUAL(NJson::WriteJson(json[section]["value"]), NJson::WriteJson(legacyProjection));
            } else {
                UNIT_ASSERT(json[section]["value"].IsNull());
            }
            UNIT_ASSERT_VALUES_EQUAL(json[section]["json"].GetString(), "1u");
            auto destination = TChangeRecordBuilder().WithSchema(destinationSchema).WithBody(chunk.GetData()).Build();
            TString error;
            UNIT_ASSERT_C(destination->IsValidJson(error), error);
            UNIT_ASSERT_VALUES_EQUAL(destination->GetStep(), VirtualTimestamps ? 10 : 0);
            UNIT_ASSERT_VALUES_EQUAL(destination->GetTxId(), VirtualTimestamps ? 20 : 0);
            NKikimrTxDataShard::TEvApplyReplicationChanges::TChange change;
            TMemoryPool pool(256);
            destination->Serialize(change, pool);
            const auto& updates = Reset ? change.GetReset() : change.GetUpsert();
            TSerializedCellVec cells;
            UNIT_ASSERT(TSerializedCellVec::TryParse(updates.GetData(), cells));
            UNIT_ASSERT_VALUES_EQUAL(updates.TagsSize(), 2);
            for (ui32 i = 0; i < updates.TagsSize(); ++i) {
                const auto& cell = cells.GetCells()[i];
                if (updates.GetTags(i) == YsonTag) {
                    UNIT_ASSERT_VALUES_EQUAL(cell.IsNull(), expected.empty());
                    if (!expected.empty()) {
                        UNIT_ASSERT_VALUES_EQUAL_C(cell.AsBuf(), expected, chunk.GetData());
                    }
                } else {
                    UNIT_ASSERT_VALUES_EQUAL(cell.AsBuf(), jsonValue);
                }
            }
        }
    }

    Y_UNIT_TEST_TWIN(YsonImageMetadata, InvalidUtf8) {
        const NScheme::TTypeInfo keyType(NScheme::NTypeIds::Uint32);
        const NScheme::TTypeInfo ysonType(NScheme::NTypeIds::Yson);
        auto schema = MakeIntrusive<NDataShard::TUserTable>();
        schema->KeyColumnIds = {1};
        schema->KeyColumnTypes = {keyType};
        schema->Columns.emplace(1, NDataShard::TUserTable::TUserColumn(keyType, "", "key", true));
        schema->Columns.emplace(2, NDataShard::TUserTable::TUserColumn(ysonType, "", "value"));
        schema->Columns.emplace(3, NDataShard::TUserTable::TUserColumn(ysonType, "", "null_value"));
        NKikimrChangeExchange::TDataChange body;
        body.MutableKey()->AddTags(1);
        body.MutableKey()->SetData(TSerializedCellVec::Serialize(TVector<TCell>{TCell::Make(ui32(1))}));
        body.MutableUpsert();
        const TString before = InvalidUtf8 ? R"({nested=[{"\xff"=1;};];})" : R"(<a="old";>1u)";
        const TString after = InvalidUtf8 ? R"({nested=["\xed\xa0\x80";];})" : "#";
        for (const auto& [image, bytes] : {
            std::pair{body.MutableOldImage(), before}, std::pair{body.MutableNewImage(), after},
        }) {
            image->AddTags(2);
            image->AddTags(3);
            image->SetData(TSerializedCellVec::Serialize(TVector<TCell>{TCell(bytes.data(), bytes.size()), TCell()}));
        }
        auto source = NDataShard::TChangeRecordBuilder(NDataShard::TChangeRecord::EKind::CdcDataChange)
            .WithOrder(1).WithSchema(schema).WithBody(body.SerializeAsString()).Build();
        THolder<NDataShard::IChangeRecordSerializer> serializer(NDataShard::CreateChangeRecordSerializer({
            .StreamFormat = NKikimrSchemeOp::ECdcStreamFormatJson,
            .StreamMode = NKikimrSchemeOp::ECdcStreamModeNewAndOldImages,
        }));
        NKikimrClient::TPersQueuePartitionRequest::TCmdWrite command;
        serializer->Serialize(command, *source);
        NKikimrPQClient::TDataChunk chunk;
        UNIT_ASSERT(chunk.ParseFromString(command.GetData()));
        NJson::TJsonValue json;
        UNIT_ASSERT(NJson::ReadJsonTree(chunk.GetData(), &json));
        if (InvalidUtf8) {
            UNIT_ASSERT(json["oldImage"]["value"].IsNull());
        } else {
            UNIT_ASSERT_VALUES_EQUAL(json["oldImage"]["value"].GetUIntegerRobust(), 1);
        }
        UNIT_ASSERT(json["newImage"]["value"].IsNull());
        UNIT_ASSERT_VALUES_EQUAL(Base64StrictDecode(json["yson"]["oldImage"]["value"].GetString()), before);
        UNIT_ASSERT_VALUES_EQUAL(Base64StrictDecode(json["yson"]["newImage"]["value"].GetString()), after);
        UNIT_ASSERT(!json["yson"]["oldImage"].Has("null_value"));
        UNIT_ASSERT(!json["yson"]["newImage"].Has("null_value"));
        UNIT_ASSERT(json["oldImage"]["null_value"].IsNull());
        UNIT_ASSERT(json["newImage"]["null_value"].IsNull());
        UNIT_ASSERT(json["update"].GetMap().empty());
        auto destination = TChangeRecordBuilder().WithBody(chunk.GetData()).Build();
        TString error;
        UNIT_ASSERT_C(destination->IsValidJson(error), error);
    }

    Y_UNIT_TEST(LegacyYsonRecords) {
        auto schema = MakeIntrusive<TLightweightSchema>();
        schema->KeyColumns = {NScheme::TTypeInfo(NScheme::NTypeIds::Uint32)};
        schema->ValueColumns = {{"value", {2, NScheme::TTypeInfo(NScheme::NTypeIds::Yson)}}};
        for (const auto* value : {"1", "1.5", R"("1u")", R"({"yson":{"update":{"value":"MQ=="}}})", "null"}) {
            auto record = TChangeRecordBuilder().WithSchema(schema)
                .WithBody(TStringBuilder() << R"({"key":[1],"update":{"value":)" << value << "}}")
                .Build();
            TString error;
            UNIT_ASSERT_C(record->IsValidJson(error), error);
            NKikimrTxDataShard::TEvApplyReplicationChanges::TChange change;
            TMemoryPool pool(256);
            record->Serialize(change, pool);
            TSerializedCellVec cells;
            UNIT_ASSERT(TSerializedCellVec::TryParse(change.GetUpsert().GetData(), cells));
            NJson::TJsonValue json;
            UNIT_ASSERT(NJson::ReadJsonTree(value, &json));
            if (json.IsNull()) {
                UNIT_ASSERT(cells.GetCells()[0].IsNull());
            } else {
                UNIT_ASSERT_VALUES_EQUAL(cells.GetCells()[0].AsBuf(), NJson2Yson::SerializeJsonValueAsYson(json));
            }
        }
    }

    Y_UNIT_TEST(MalformedYsonMetadata) {
        for (const auto* metadata : {
            "null", "[]", R"({"update":[]})", R"({"erase":{"value":"MQ=="}})",
            R"({"update":{"missing":"MQ=="}})", R"({"update":{"value":1}})",
            R"({"update":{"value":"!"}})", R"({"update":{"value":""}})",
            R"({"update":{"value":"ew=="}})",
        }) {
            auto record = TChangeRecordBuilder().WithBody(TStringBuilder()
                << R"({"key":[1],"update":{"value":1},"yson":)" << metadata << "}").Build();
            TString error;
            UNIT_ASSERT_C(!record->IsValidJson(error), metadata);
            UNIT_ASSERT_STRING_CONTAINS(error, "invalid YSON metadata");
        }
    }

    Y_UNIT_TEST(DataChange) {
        auto record = TChangeRecordBuilder()
            .WithBody(R"({"key":[1], "update":{"value":100500}})")
            .Build();
        UNIT_ASSERT_VALUES_EQUAL(record->GetKind(), TChangeRecord::EKind::CdcDataChange);
        UNIT_ASSERT_VALUES_EQUAL(record->GetStep(), 0);
        UNIT_ASSERT_VALUES_EQUAL(record->GetTxId(), 0);
    }

    Y_UNIT_TEST(DataChangeVersion) {
        auto record = TChangeRecordBuilder()
            .WithBody(R"({"key":[1], "update":{"value":100500}, "ts":[10,20]})")
            .Build();
        UNIT_ASSERT_VALUES_EQUAL(record->GetStep(), 10);
        UNIT_ASSERT_VALUES_EQUAL(record->GetTxId(), 20);
    }

    Y_UNIT_TEST(DataChangeDoubleKeyPrecision) {
        auto schema = MakeIntrusive<TLightweightSchema>();
        schema->KeyColumns.emplace_back(NScheme::NTypeIds::Double);

        const std::pair<TStringBuf, double> cases[] = {
            {"93.829127966695111", 93.829127966695111},
            {"-93.829127966695111", -93.829127966695111},
            {"9.3829127966695111e1", 93.829127966695111},
            {"2.2250738585072014e-308", 2.2250738585072014e-308},
            {"4.9406564584124654e-324", 4.9406564584124654e-324},
            {"1.7976931348623157e308", 1.7976931348623157e308},
        };
        for (const auto& [text, expected] : cases) {
            auto record = TChangeRecordBuilder()
                .WithBody(TStringBuilder() << R"({"key":[)" << text << R"(], "erase":{}})")
                .WithSchema(schema)
                .Build();

            TMemoryPool pool(256);
            const auto key = record->GetKey(pool);
            UNIT_ASSERT_VALUES_EQUAL(key.size(), 1);
            UNIT_ASSERT_VALUES_EQUAL_C(key[0].AsValue<double>(), expected, text);

            NKikimrTxDataShard::TEvApplyReplicationChanges::TChange change;
            record->Serialize(change, pool);
            const TSerializedCellVec serializedKey(change.GetKey());
            UNIT_ASSERT_VALUES_EQUAL(serializedKey.GetCells().size(), 1);
            UNIT_ASSERT_VALUES_EQUAL_C(serializedKey.GetCells()[0].AsValue<double>(), expected, text);
        }
    }

    Y_UNIT_TEST(DataChangeDoubleValuePrecision) {
        auto schema = MakeIntrusive<TLightweightSchema>();
        schema->KeyColumns.emplace_back(NScheme::NTypeIds::Uint64);
        schema->ValueColumns["value"] = {2, NScheme::TTypeInfo(NScheme::NTypeIds::Double)};

        for (const auto* operation : {"update", "reset"}) {
            auto record = TChangeRecordBuilder()
                .WithBody(TStringBuilder() << R"({"key":[1], ")" << operation
                    << R"(":{"value":93.829127966695111}})")
                .WithSchema(schema)
                .Build();

            TMemoryPool pool(256);
            NKikimrTxDataShard::TEvApplyReplicationChanges::TChange change;
            record->Serialize(change, pool);
            const auto& updates = change.HasUpsert() ? change.GetUpsert() : change.GetReset();
            UNIT_ASSERT_VALUES_EQUAL(updates.TagsSize(), 1);
            UNIT_ASSERT_VALUES_EQUAL(updates.GetTags(0), 2);
            const TSerializedCellVec values(updates.GetData());
            UNIT_ASSERT_VALUES_EQUAL(values.GetCells().size(), 1);
            UNIT_ASSERT_VALUES_EQUAL_C(values.GetCells()[0].AsValue<double>(), 93.829127966695111, operation);
        }
    }

    Y_UNIT_TEST(DataChangeJsonNumberTokens) {
        auto schema = MakeIntrusive<TLightweightSchema>();
        schema->KeyColumns.emplace_back(NScheme::NTypeIds::Uint64);
        schema->ValueColumns["value"] = {2, NScheme::TTypeInfo(NScheme::NTypeIds::Json)};
        schema->ValueColumns["count"] = {3, NScheme::TTypeInfo(NScheme::NTypeIds::Uint64)};
        schema->ValueColumns["scalar"] = {4, NScheme::TTypeInfo(NScheme::NTypeIds::Json)};
        for (const auto* op : {"update", "reset"}) {
            auto record = TChangeRecordBuilder()
                .WithBody(TStringBuilder() << R"({")" << op
                    << R"(":{"value": { "x": 0, "x": [ -0, 1.00000000000000025, 1e+002, "1e+002" ] },)"
                    << R"("count":18446744073709551615,"scalar":1,"scalar":2.00},"key":[1],"ts":[10,20]})")
                .WithSchema(schema)
                .Build();

            TMemoryPool pool(256);
            NKikimrTxDataShard::TEvApplyReplicationChanges::TChange change;
            record->Serialize(change, pool);
            const auto& updates = change.HasUpsert() ? change.GetUpsert() : change.GetReset();
            const TSerializedCellVec values(updates.GetData());
            UNIT_ASSERT_VALUES_EQUAL(record->GetStep(), 10);
            UNIT_ASSERT_VALUES_EQUAL(record->GetTxId(), 20);
            UNIT_ASSERT_VALUES_EQUAL(record->GetKey()[0].AsValue<ui64>(), 1);
            UNIT_ASSERT_VALUES_EQUAL(updates.TagsSize(), 3);
            for (size_t i = 0; i < updates.TagsSize(); ++i) {
                const auto& cell = values.GetCells()[i];
                switch (updates.GetTags(i)) {
                case 2:
                    UNIT_ASSERT_VALUES_EQUAL(cell.AsBuf(), R"({"x":[-0,1.00000000000000025,1e+002,"1e+002"]})");
                    break;
                case 3:
                    UNIT_ASSERT_VALUES_EQUAL(cell.AsValue<ui64>(), Max<ui64>());
                    break;
                case 4:
                    UNIT_ASSERT_VALUES_EQUAL(cell.AsBuf(), "2.00");
                    break;
                default:
                    UNIT_FAIL("Unexpected column");
                }
            }
        }
    }

    Y_UNIT_TEST(DataChangeIntegerTypes) {
        auto schema = MakeIntrusive<TLightweightSchema>();
        schema->KeyColumns.emplace_back(NScheme::NTypeIds::Uint64);
        schema->ValueColumns["value"] = {2, NScheme::TTypeInfo(NScheme::NTypeIds::Yson)};

        auto record = TChangeRecordBuilder()
            .WithBody(R"({"key":[1], "update":{"value":[
                1, 4294967295, 4294967296, 9223372036854775807,
                9223372036854775808, 18446744073709551615,
                -2147483648, -2147483649, -9223372036854775808,
                18446744073709551616, -9223372036854775809
            ]}})")
            .WithSchema(schema)
            .Build();

        NJson::TJsonValue expected(NJson::JSON_ARRAY);
        for (const i64 value : {i64(1), i64(4294967295), i64(4294967296), Max<i64>()}) {
            expected.AppendValue(value);
        }
        expected.AppendValue(ui64(9223372036854775808ull));
        expected.AppendValue(Max<ui64>());
        for (const i64 value : {i64(-2147483648), i64(-2147483649), Min<i64>()}) {
            expected.AppendValue(value);
        }
        expected.AppendValue(18446744073709551616.0);
        expected.AppendValue(-9223372036854775809.0);

        TMemoryPool pool(256);
        NKikimrTxDataShard::TEvApplyReplicationChanges::TChange change;
        record->Serialize(change, pool);
        const TSerializedCellVec values(change.GetUpsert().GetData());
        UNIT_ASSERT_VALUES_EQUAL(values.GetCells().size(), 1);
        // YSON distinguishes signed integers, unsigned integers and doubles.
        UNIT_ASSERT_VALUES_EQUAL(values.GetCells()[0].AsBuf(), NJson2Yson::SerializeJsonValueAsYson(expected));
    }

    Y_UNIT_TEST(Heartbeat) {
        auto record = TChangeRecordBuilder()
            .WithBody(R"({"resolved":[10,20]})")
            .Build();
        UNIT_ASSERT_VALUES_EQUAL(record->GetKind(), TChangeRecord::EKind::CdcHeartbeat);
        UNIT_ASSERT_VALUES_EQUAL(record->GetStep(), 10);
        UNIT_ASSERT_VALUES_EQUAL(record->GetTxId(), 20);
    }

    Y_UNIT_TEST(ChecksumControlRoundTrip) {
        CheckChecksumControlRoundTrip(false);
    }

    Y_UNIT_TEST(RejectMalformedChecksumControls) {
        NKikimrChangeExchange::TCdcChecksumResult control;
        control.MutableMeta()->SetSnapshotStep(100);
        control.MutableMeta()->SetSnapshotTxId(20);
        control.SetStatus(Ydb::StatusIds::SUCCESS);
        control.MutableChecksum()->SetHash("0123456789ABCDEF");
        const auto valid = SerializeChecksumRecord(TChangeRecord::EKind::CdcChecksumResult, control);
        for (ui32 mutation = 0; mutation < 13; ++mutation) {
            auto json = valid;
            auto& value = json["checksum_result"];
            switch (mutation) {
                case 0:
                    value.EraseValue("algorithm_version");
                    break;
                case 1:
                    value["ts"] = "100:20";
                    break;
                case 2:
                    value["hash"] = "0123456789abcdef";
                    break;
                case 3: value["row_count"] = -1; break;
            case 4: json["checksum_checkpoint"] = value; break;
            case 5:
                value["status"] = "STATUS_CODE_UNSPECIFIED";
                break;
            case 6:
                value["status"] = 400000;
                break;
            case 7:
                value["status"] = "UNKNOWN_STATUS";
                break;
            case 8:
                value["ts"][0] = 0;
                break;
            case 9:
                value["ts"][1] = -1;
                break;
            case 10:
                value["algorithm"] = "UnknownHash";
                break;
            case 11:
                value["algorithm_version"] = 2;
                break;
            case 12:
                value["algorithm"] = "CityHash128"; // The hash is only 16 digits.
                break;
            }
            auto record = TChangeRecordBuilder().WithBody(NJson::WriteJson(json)).Build();
            NKikimrReplication::TSchemaChange parsed;
            TString error;
            UNIT_ASSERT(!record->TryGetSchemaChange(parsed, error));
            UNIT_ASSERT(!error.empty());
        }
    }

    Y_UNIT_TEST(ChecksumFailureStatuses) {
        for (const auto status : {
            Ydb::StatusIds::ABORTED,
            Ydb::StatusIds::CANCELLED,
            Ydb::StatusIds::TIMEOUT,
            Ydb::StatusIds::UNAVAILABLE,
            Ydb::StatusIds::PRECONDITION_FAILED,
        }) {
            NKikimrChangeExchange::TCdcChecksumResult control;
            control.MutableMeta()->SetSnapshotStep(Max<ui64>());
            control.MutableMeta()->SetSnapshotTxId(Max<ui64>());
            control.SetStatus(status);
            control.AddIssues()->set_message("Source checksum failed");
            const auto json = SerializeChecksumRecord(TChangeRecord::EKind::CdcChecksumResult, control);
            const auto& value = json["checksum_result"];
            UNIT_ASSERT_VALUES_EQUAL(value["status"].GetString(), Ydb::StatusIds::StatusCode_Name(status));
            UNIT_ASSERT(!value.Has("hash"));
            UNIT_ASSERT(!value.Has("row_count"));
            const auto record = TChangeRecordBuilder().WithBody(NJson::WriteJson(json)).Build();
            NKikimrReplication::TSchemaChange schema;
            TString error;
            UNIT_ASSERT_C(record->TryGetSchemaChange(schema, error), error);
            UNIT_ASSERT(schema.HasChecksumResult());
            const auto& parsed = schema.GetChecksumResult();
            UNIT_ASSERT_VALUES_EQUAL(parsed.GetStatus(), status);
            UNIT_ASSERT_VALUES_EQUAL(parsed.GetMeta().GetSnapshotStep(), Max<ui64>());
            UNIT_ASSERT_VALUES_EQUAL(parsed.GetMeta().GetSnapshotTxId(), Max<ui64>());
            UNIT_ASSERT_VALUES_EQUAL(parsed.GetIssues(0).message(), "Source checksum failed");
        }
    }

    Y_UNIT_TEST(SchemaChange) {
        auto record = TChangeRecordBuilder()
            .WithBody(R"json({
                "tableChanges": [{
                    "table": {
                        "schemaVersion": 2,
                        "columns": {"key": {"type": "Uint64"}},
                        "primaryKeyColumnNames": ["key"]
                    }
                }],
                "ts": [10, 20]
            })json")
            .Build();
        UNIT_ASSERT_VALUES_EQUAL(record->GetKind(), TChangeRecord::EKind::CdcSchemaChange);
        UNIT_ASSERT_VALUES_EQUAL(record->GetStep(), 10);
        UNIT_ASSERT_VALUES_EQUAL(record->GetTxId(), 20);

        NKikimrReplication::TSchemaChange schema;
        TString error;
        UNIT_ASSERT_C(record->TryGetSchemaChange(schema, error), error);
        UNIT_ASSERT_VALUES_EQUAL(schema.GetSourceSchemaVersion(), 2);
        UNIT_ASSERT_VALUES_EQUAL(schema.GetVersion().GetStep(), 10);
        UNIT_ASSERT_VALUES_EQUAL(schema.GetVersion().GetTxId(), 20);
        UNIT_ASSERT_VALUES_EQUAL(schema.GetPrimaryKeyColumnNames(0), "key");
        UNIT_ASSERT_VALUES_EQUAL(schema.ColumnsSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(schema.GetColumns(0).GetName(), "key");
        UNIT_ASSERT_VALUES_EQUAL(schema.GetColumns(0).GetType(), "Uint64");
    }

    Y_UNIT_TEST(SchemaChangeIndexMetadata) {
        auto parse = [](const TString& indexes) {
            auto record = MakeIndexSchemaChangeRecord(indexes);
            NKikimrReplication::TSchemaChange schema;
            TString error;
            UNIT_ASSERT_C(record->TryGetSchemaChange(schema, error), error);
            return schema;
        };

        UNIT_ASSERT(!parse("").HasIndexes());
        const auto empty = parse("{}");
        UNIT_ASSERT(empty.HasIndexes());
        UNIT_ASSERT_VALUES_EQUAL(empty.GetIndexes().ItemsSize(), 0);
        NKikimrReplication::TSchemaChange restored;
        UNIT_ASSERT(restored.ParseFromString(empty.SerializeAsString()));
        UNIT_ASSERT(restored.HasIndexes());

        const auto single = parse(R"({"z":{"type":"GlobalSync","indexColumns":["value"],"dataColumns":[]}})");
        UNIT_ASSERT_VALUES_EQUAL(single.GetIndexes().ItemsSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(single.GetIndexes().GetItems(0).GetName(), "z");

        const auto first = parse(R"json({
            "z": {"type": "GlobalSync", "indexColumns": ["value"], "dataColumns": []},
            "a": {"type": "GlobalAsync", "indexColumns": ["key"], "dataColumns": ["value"]}
        })json");
        const auto second = parse(R"json({
            "a": {"dataColumns": ["value"], "indexColumns": ["key"], "type": "GlobalAsync"},
            "z": {"dataColumns": [], "indexColumns": ["value"], "type": "GlobalSync"}
        })json");
        UNIT_ASSERT_VALUES_EQUAL(first.SerializeAsString(), second.SerializeAsString());
        UNIT_ASSERT_VALUES_EQUAL(first.GetIndexes().GetItems(0).GetName(), "a");
        UNIT_ASSERT_VALUES_EQUAL(first.GetIndexes().GetItems(1).GetType(), "GlobalSync");
    }

    Y_UNIT_TEST(SchemaChangeRejectsInvalidIndexes) {
        for (const auto* indexes : {
            "null", "[]", R"({"":{"type":"GlobalSync","indexColumns":["value"],"dataColumns":[]}})",
            R"({"idx":{"type":"GlobalSync","indexColumns":[],"dataColumns":[]}})",
            R"({"idx":{"type":"GlobalSync","indexColumns":["missing"],"dataColumns":[]}})",
            R"({"idx":{"type":"GlobalSync","indexColumns":["key","key"],"dataColumns":[]}})",
            R"({"idx":{"type":"GlobalSync","indexColumns":["key"],"dataColumns":["key"]}})",
            R"({"idx":{"type":"GlobalAsync","indexColumns":["value"],"dataColumns":["value"]}})",
            R"({"idx":{"type":"GlobalVectorKmeansTree","indexColumns":["value"],"dataColumns":["value","value"]}})",
            R"({"idx":{"type":"GlobalFulltextPlain","indexColumns":["key"],"dataColumns":["key"]}})",
            R"({"idx":{"type":"GlobalSync","indexColumns":["key"]}})",
            R"({"idx":{},"idx":{"type":"GlobalSync","indexColumns":["key"],"dataColumns":[]}})",
        }) {
            auto record = MakeIndexSchemaChangeRecord(indexes);
            NKikimrReplication::TSchemaChange schema;
            TString error;
            UNIT_ASSERT_C(!record->TryGetSchemaChange(schema, error), indexes);
            UNIT_ASSERT(!error.empty());
        }
    }

    Y_UNIT_TEST_TWIN(ShouldParseIndexKeyColumnAsDataColumnWhenIndexIsNotSecondary, Fulltext) {
        // given
        const TString type = Fulltext ? "GlobalFulltextPlain" : "GlobalVectorKmeansTree";
        auto record = MakeIndexSchemaChangeRecord(TStringBuilder()
            << R"({"idx":{"type":")" << type << R"(","indexColumns":["value"],"dataColumns":["value"]}})");
        NKikimrReplication::TSchemaChange schema;
        TString error;

        // when
        const bool parsed = record->TryGetSchemaChange(schema, error);

        // then
        UNIT_ASSERT_C(parsed, error);
        const auto& index = schema.GetIndexes().GetItems(0);
        UNIT_ASSERT_VALUES_EQUAL(index.GetType(), type);
        UNIT_ASSERT_VALUES_EQUAL(index.GetIndexColumns(0), "value");
        UNIT_ASSERT_VALUES_EQUAL(index.GetDataColumns(0), "value");
    }

    Y_UNIT_TEST(MalformedSchemaChange) {
        auto record = TChangeRecordBuilder()
            .WithBody(R"json({
                "tableChanges": [{
                    "table": {
                        "schemaVersion": 2,
                        "columns": {"key": {"type": "Uint64"}},
                        "primaryKeyColumnNames": ["missing"]
                    }
                }],
                "ts": [10, 20]
            })json")
            .Build();
        NKikimrReplication::TSchemaChange schema;
        TString error;
        UNIT_ASSERT(!record->TryGetSchemaChange(schema, error));
        UNIT_ASSERT(!error.empty());
    }

    Y_UNIT_TEST(SchemaChangeRejectsInvalidColumnDescriptions) {
        for (const auto* columns : {
            R"json({"key": "Uint64"})json",
            R"json({"key": 42})json",
            R"json({"key": null})json",
            R"json({"key": []})json",
            R"json({"key": {}})json",
            R"json({"key": {"type": ""}})json",
            R"json({"key": {"type": 42}})json",
            R"json({"": {"type": "Uint64"}, "key": {"type": "Uint64"}})json",
        }) {
            const TString body = TStringBuilder() << R"json({
                "tableChanges": [{
                    "table": {
                        "schemaVersion": 2,
                        "columns": )json" << columns << R"json(,
                        "primaryKeyColumnNames": ["key"]
                    }
                }],
                "ts": [10, 20]
            })json";
            auto record = TChangeRecordBuilder()
                .WithBody(body)
                .Build();

            NKikimrReplication::TSchemaChange schema;
            TString error;
            UNIT_ASSERT_C(!record->TryGetSchemaChange(schema, error), columns);
            UNIT_ASSERT_C(!error.empty(), columns);
        }
    }

    Y_UNIT_TEST(SchemaChangeRequiresNonZeroSchemaVersion) {
        auto record = TChangeRecordBuilder()
            .WithBody(R"json({
                "tableChanges": [{
                    "table": {
                        "schemaVersion": 0,
                        "columns": {"key": {"type": "Uint64"}},
                        "primaryKeyColumnNames": ["key"]
                    }
                }],
                "ts": [10, 20]
            })json")
            .Build();

        NKikimrReplication::TSchemaChange schema;
        TString error;
        UNIT_ASSERT(!record->TryGetSchemaChange(schema, error));
        UNIT_ASSERT(!error.empty());
    }

    Y_UNIT_TEST(SchemaChangeRequiresTimestamp) {
        auto record = TChangeRecordBuilder()
            .WithBody(R"json({
                "tableChanges": [{
                    "table": {
                        "schemaVersion": 2,
                        "columns": {"key": {"type": "Uint64"}},
                        "primaryKeyColumnNames": ["key"]
                    }
                }]
            })json")
            .Build();

        NKikimrReplication::TSchemaChange schema;
        TString error;
        UNIT_ASSERT(!record->TryGetSchemaChange(schema, error));
        UNIT_ASSERT(!error.empty());
    }

    Y_UNIT_TEST(InvalidJsonIsFallible) {
        for (const auto* body : {
            "", "{", R"({"key":[1],})", R"({'key':[1]})", R"({key:[1]})",
            R"({"key":[01]})", R"({"key":[NaN]})", R"({"key":[1e999]})",
            R"({"key":[1]} {"key":[2]})", R"({/*comment*/"key":[1]})",
            R"({"key":["\uD800"]})", "{\"key\":[\"\xC0\xAF\"]}",
        }) {
            auto record = TChangeRecordBuilder()
                .WithBody(body)
                .Build();

            TString error;
            UNIT_ASSERT_C(!record->IsValidJson(error), body);
            UNIT_ASSERT_VALUES_EQUAL(error, "cannot parse JSON");
        }
    }

    Y_UNIT_TEST(SchemaChangeCompositeKeyAndParameterizedType) {
        auto record = TChangeRecordBuilder()
            .WithBody(R"json({
                "ts": [11, 21],
                "tableChanges": [{
                    "table": {
                        "primaryKeyColumnNames": ["tenant", "id"],
                        "columns": {
                            "amount": {"type": "Decimal(35,10)"},
                            "id": {"type": "Uint64"},
                            "tenant": {"type": "Utf8"}
                        },
                        "schemaVersion": 3
                    }
                }]
            })json")
            .Build();

        NKikimrReplication::TSchemaChange schema;
        TString error;
        UNIT_ASSERT_C(record->TryGetSchemaChange(schema, error), error);
        UNIT_ASSERT_VALUES_EQUAL(schema.GetVersion().GetStep(), 11);
        UNIT_ASSERT_VALUES_EQUAL(schema.GetVersion().GetTxId(), 21);
        UNIT_ASSERT_VALUES_EQUAL(schema.GetPrimaryKeyColumnNames(0), "tenant");
        UNIT_ASSERT_VALUES_EQUAL(schema.GetPrimaryKeyColumnNames(1), "id");
        UNIT_ASSERT_VALUES_EQUAL(schema.ColumnsSize(), 3);
        UNIT_ASSERT_VALUES_EQUAL(schema.GetColumns(0).GetName(), "amount");
        UNIT_ASSERT_VALUES_EQUAL(schema.GetColumns(0).GetType(), "Decimal(35,10)");
        UNIT_ASSERT_VALUES_EQUAL(schema.GetColumns(1).GetName(), "id");
        UNIT_ASSERT_VALUES_EQUAL(schema.GetColumns(1).GetType(), "Uint64");
        UNIT_ASSERT_VALUES_EQUAL(schema.GetColumns(2).GetName(), "tenant");
        UNIT_ASSERT_VALUES_EQUAL(schema.GetColumns(2).GetType(), "Utf8");
    }

    Y_UNIT_TEST(SchemaChangeColumnsAreCanonical) {
        auto firstRecord = TChangeRecordBuilder()
            .WithBody(R"json({
                "ts": [10, 20],
                "tableChanges": [{
                    "table": {
                        "schemaVersion": 2,
                        "columns": {
                            "value": {"type": "Utf8"},
                            "key": {"type": "Uint64"},
                            "extra": {"type": "Bool"}
                        },
                        "primaryKeyColumnNames": ["key"]
                    }
                }]
            })json")
            .Build();
        auto secondRecord = TChangeRecordBuilder()
            .WithBody(R"json({
                "ts": [10, 20],
                "tableChanges": [{
                    "table": {
                        "schemaVersion": 2,
                        "columns": {
                            "extra": {"type": "Bool"},
                            "key": {"type": "Uint64"},
                            "value": {"type": "Utf8"}
                        },
                        "primaryKeyColumnNames": ["key"]
                    }
                }]
            })json")
            .Build();

        NKikimrReplication::TSchemaChange firstSchema;
        NKikimrReplication::TSchemaChange secondSchema;
        TString error;
        UNIT_ASSERT_C(firstRecord->TryGetSchemaChange(firstSchema, error), error);
        UNIT_ASSERT_C(secondRecord->TryGetSchemaChange(secondSchema, error), error);

        UNIT_ASSERT_VALUES_EQUAL(firstSchema.GetColumns(0).GetName(), "extra");
        UNIT_ASSERT_VALUES_EQUAL(firstSchema.GetColumns(1).GetName(), "key");
        UNIT_ASSERT_VALUES_EQUAL(firstSchema.GetColumns(2).GetName(), "value");
        UNIT_ASSERT_VALUES_EQUAL(firstSchema.SerializeAsString(), secondSchema.SerializeAsString());
    }

    Y_UNIT_TEST_TWIN(SchemaChangeColumnFamilies, Zstd) {
        auto record = TChangeRecordBuilder()
            .WithBody(TStringBuilder() << R"json({
                "ts": [10, 20],
                "tableChanges": [{
                    "table": {
                        "schemaVersion": 3,
                        "primaryKeyColumnNames": ["key"],
                        "columns": {
                            "value": {"type": "Utf8", "family": "archive"},
                            "key": {"type": "Uint64", "family": "default"}
                        },
                        "columnFamilies": {
                            "default": {"compression": "off", "cacheMode": "regular"},
                            "archive": {
                                "data": {"media": "ssd"},
                                "compression": ")json" << (Zstd ? "zstd" : "lz4") << R"json(",
                                "cacheMode": "in_memory"
                            }
                        }
                    }
                }]
            })json")
            .Build();
        NKikimrReplication::TSchemaChange schema;
        TString error;
        UNIT_ASSERT_C(record->TryGetSchemaChange(schema, error), error);
        UNIT_ASSERT_VALUES_EQUAL(schema.FamiliesSize(), 2);
        UNIT_ASSERT_VALUES_EQUAL(schema.GetFamilies(0).GetName(), "archive");
        UNIT_ASSERT_VALUES_EQUAL(schema.GetFamilies(0).GetMedia(), "ssd");
        UNIT_ASSERT(schema.GetFamilies(0).GetCompression()
            == (Zstd ? TFamily::COMPRESSION_ZSTD : TFamily::COMPRESSION_LZ4));
        UNIT_ASSERT(schema.GetFamilies(0).GetCacheMode() == TFamily::CACHE_MODE_IN_MEMORY);
        UNIT_ASSERT(schema.GetFamilies(1).GetCompression() == TFamily::COMPRESSION_OFF);
        UNIT_ASSERT(schema.GetFamilies(1).GetCacheMode() == TFamily::CACHE_MODE_REGULAR);
        UNIT_ASSERT_VALUES_EQUAL(schema.GetColumns(1).GetFamily(), "archive");
    }

    Y_UNIT_TEST(SchemaChangeZstdCompressionLevels) {
        const std::optional<int> levels[] = {std::nullopt, 0, 1, ZSTD_maxCLevel()};
        for (const auto level : levels) {
            TStringBuilder body;
            body << R"json({"ts":[10,20],"tableChanges":[{"table":{
                "schemaVersion":3,"primaryKeyColumnNames":["key"],
                "columns":{"key":{"type":"Uint64","family":"default"}},
                "columnFamilies":{"default":{"compression":"zstd","cacheMode":"regular"
            )json";
            if (level) {
                body << ",\"compressionLevel\":" << *level;
            }
            body << "}}}}]}";
            auto record = TChangeRecordBuilder().WithBody(body).Build();
            NKikimrReplication::TSchemaChange schema;
            TString error;
            UNIT_ASSERT_C(record->TryGetSchemaChange(schema, error), error);
            UNIT_ASSERT_VALUES_EQUAL(schema.GetFamilies(0).HasCompressionLevel(), level.has_value());
            UNIT_ASSERT_VALUES_EQUAL(schema.GetFamilies(0).GetCompressionLevel(), level.value_or(1));
        }
    }

    Y_UNIT_TEST(SchemaChangeRejectsInvalidCompressionLevels) {
        const auto maxLevel = ZSTD_maxCLevel();
        const TString rangeError = TStringBuilder() << "must be between 0 and " << maxLevel << ": ";
        const std::pair<TString, TString> cases[] = {
            {R"("compression":"zstd","compressionLevel":-1)", rangeError + "-1"},
            {TStringBuilder() << R"("compression":"zstd","compressionLevel":)" << maxLevel + 1,
                TStringBuilder() << rangeError << maxLevel + 1},
            {R"("compression":"zstd","compressionLevel":18446744073709551615)",
                rangeError + "18446744073709551615"},
            {R"("compression":"zstd","compressionLevel":"1")", "must be an integer"},
            {R"("compression":"zstd","compressionLevel":1.5)", "must be an integer"},
            {R"("compression":"lz4","compressionLevel":1)", "is only supported for ZSTD"},
            {R"("compression":"off","compressionLevel":0)", "is only supported for ZSTD"},
        };
        for (const auto& [settings, expectedError] : cases) {
            const TString body = TStringBuilder() << R"json({"ts":[10,20],"tableChanges":[{"table":{
                "schemaVersion":3,"primaryKeyColumnNames":["key"],
                "columns":{"key":{"type":"Uint64","family":"default"}},
                "columnFamilies":{"default":{"cacheMode":"regular",)json" << settings << "}}}}]}";
            auto record = TChangeRecordBuilder().WithBody(body).Build();
            NKikimrReplication::TSchemaChange schema;
            TString error;
            UNIT_ASSERT(!record->TryGetSchemaChange(schema, error));
            UNIT_ASSERT_STRING_CONTAINS(error, "compression level in column family default");
            UNIT_ASSERT_STRING_CONTAINS(error, expectedError);
        }
    }

    Y_UNIT_TEST(SchemaChangeRejectsDuplicateFamilyNames) {
        auto record = TChangeRecordBuilder()
            .WithBody(R"json({
                "ts": [10, 20],
                "tableChanges": [{
                    "table": {
                        "schemaVersion": 3,
                        "primaryKeyColumnNames": ["key"],
                        "columns": {"key": {"type": "Uint64", "family": "archive"}},
                        "columnFamilies": {
                            "default": {"compression": "off", "cacheMode": "regular"},
                            "archive": {"compression": "off", "cacheMode": "regular"},
                            "archive": {"compression": "lz4", "cacheMode": "regular"}
                        }
                    }
                }]
            })json")
            .Build();

        NKikimrReplication::TSchemaChange schema;
        TString error;
        UNIT_ASSERT(!record->TryGetSchemaChange(schema, error));
        UNIT_ASSERT_STRING_CONTAINS(error, "duplicate column family: archive");
    }

    Y_UNIT_TEST(SchemaChangeRejectsDuplicateAfterColumnFamiliesFamily) {
        auto record = TChangeRecordBuilder()
            .WithBody(R"json({
                "ts": [10, 20],
                "tableChanges": [{
                    "table": {
                        "schemaVersion": 3,
                        "primaryKeyColumnNames": ["key"],
                        "columns": {"key": {"type": "Uint64", "family": "archive"}},
                        "columnFamilies": {
                            "default": {"compression": "off", "cacheMode": "regular"},
                            "columnFamilies": {"compression": "off", "cacheMode": "regular"},
                            "archive": {"compression": "off", "cacheMode": "regular"},
                            "archive": {"compression": "lz4", "cacheMode": "regular"}
                        }
                    }
                }]
            })json")
            .Build();

        NKikimrReplication::TSchemaChange schema;
        TString error;
        UNIT_ASSERT(!record->TryGetSchemaChange(schema, error));
        UNIT_ASSERT_STRING_CONTAINS(error, "duplicate column family: archive");
    }

    Y_UNIT_TEST(SchemaChangeRejectsDuplicateMedia) {
        auto record = TChangeRecordBuilder()
            .WithBody(R"json({
                "ts": [10, 20],
                "tableChanges": [{
                    "table": {
                        "schemaVersion": 3,
                        "primaryKeyColumnNames": ["key"],
                        "columns": {"key": {"type": "Uint64", "family": "archive"}},
                        "columnFamilies": {
                            "default": {"compression": "off", "cacheMode": "regular"},
                            "archive": {
                                "data": {"media": "ssd", "media": "rot"},
                                "compression": "lz4", "cacheMode": "regular"
                            }
                        }
                    }
                }]
            })json")
            .Build();

        NKikimrReplication::TSchemaChange schema;
        TString error;
        UNIT_ASSERT(!record->TryGetSchemaChange(schema, error));
        UNIT_ASSERT_STRING_CONTAINS(error, "duplicate column family setting: media");
    }

    Y_UNIT_TEST(SchemaChangeRejectsIncompleteFamilyMetadata) {
        for (const auto* fragment : {
            R"json("columnFamilies": {
                "default": {"compression": "off", "cacheMode": "regular"}
            })json",
            R"json("columnFamilies": {
                "archive": {"compression": "off", "cacheMode": "regular"}
            })json",
            R"json("columnFamilies": {
                "default": {"compression": "unsupported", "cacheMode": "regular"}
            })json",
            R"json("columnFamilies": {
                "default": {"compression": "off", "cacheMode": "unknown"}
            })json",
            R"json("columnFamilies": {
                "default": {
                    "compression": "off", "cacheMode": "regular", "data": {"media": ""}
                }
            })json",
            R"json("columnFamilies": {
                "default": {
                    "compression": "off", "cacheMode": "regular", "unexpected": 1
                }
            })json",
        }) {
            const TString body = TStringBuilder() << R"json({
                "ts": [10, 20],
                "tableChanges": [{
                    "table": {
                        "schemaVersion": 3,
                        "primaryKeyColumnNames": ["key"],
                        "columns": {"key": {"type": "Uint64", "family": "archive"}},
                        )json" << fragment << R"json(
                    }
                }]
            })json";
            auto record = TChangeRecordBuilder()
                .WithBody(body)
                .Build();
            NKikimrReplication::TSchemaChange schema;
            TString error;
            UNIT_ASSERT_C(!record->TryGetSchemaChange(schema, error), body);
            UNIT_ASSERT_C(!error.empty(), body);
        }
    }
}

}
