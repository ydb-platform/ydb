#include "ydb_common_ut.h"

#include <ydb/core/kqp/ut/common/kqp_ut_common.h>
#include <ydb/library/testlib/helpers.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/result/result.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/table/table.h>
#include <ydb/public/lib/yson_value/ydb_yson_value.h>

#include <yql/essentials/public/issue/yql_issue.h>
#include <yql/essentials/public/issue/yql_issue_message.h>
#include <ydb/core/formats/arrow/arrow_helpers.h>
#include <ydb/core/formats/arrow/size_calcer.h>

#include <ydb/public/api/protos/ydb_formats.pb.h>

using namespace NYdb;

namespace {

template <class T>
std::string OptionalToString(const std::optional<T>& opt) {
    if (opt.has_value()) {
        return ToString(opt.value());
    }
    return "(NULL)";
}

std::vector<TString> ScanQuerySelectSimple(
    NYdb::NTable::TTableClient client, const TString& tablePath,
    const std::vector<std::pair<TString, NYdb::EPrimitiveType>>& ydbSchema = TTestOlap::PublicSchema())
{
    auto query = Sprintf("SELECT * FROM `%s`", tablePath.c_str());

    // Executes scan query
    auto result = client.StreamExecuteScanQuery(query).GetValueSync();
    if (!result.IsSuccess()) {
        Cerr << "ScanQuery execution failure: " << result.GetIssues().ToString() << Endl;
        return {};
    }

    std::vector<TString> out;
    bool eos = false;
    Cout << "ScanQuery:" << Endl;
    while (!eos) {
        auto streamPart = result.ReadNext().ExtractValueSync();
        if (!streamPart.IsSuccess()) {
            eos = true;
            if (!streamPart.EOS()) {
                Cerr << "ScanQuery execution failure: " << streamPart.GetIssues().ToString() << Endl;
                return {};
            }
            continue;
        }

        if (streamPart.HasResultSet()) {
            auto rs = streamPart.ExtractResultSet();
            auto columns = rs.GetColumnsMeta();

            TResultSetParser parser(rs);
            while (parser.TryNextRow()) {
                TStringBuilder ss;

                for (auto& [colName, colType] : ydbSchema) {
                    switch (colType) {
                        case NYdb::EPrimitiveType::Timestamp:
                            if (colName == "timestamp") {
                                ss << parser.ColumnParser(colName).GetTimestamp() << ",";
                            } else {
                                ss << OptionalToString(parser.ColumnParser(colName).GetOptionalTimestamp()) << ",";
                            }
                            break;
                        case NYdb::EPrimitiveType::Datetime:
                            ss << OptionalToString(parser.ColumnParser(colName).GetOptionalDatetime()) << ",";
                            break;
                        case NYdb::EPrimitiveType::String: {
                            auto& col = parser.ColumnParser(colName);
                            if (col.GetKind() == TTypeParser::ETypeKind::Optional) {
                                ss << col.GetOptionalString() << ",";
                            } else {
                                ss << col.GetString() << ",";
                            }
                            break;
                        }
                        case NYdb::EPrimitiveType::Utf8:
                            if (colName == "uid") {
                                ss << parser.ColumnParser(colName).GetUtf8() << ",";
                            } else {
                                ss << parser.ColumnParser(colName).GetOptionalUtf8() << ",";
                            }
                            break;
                        case NYdb::EPrimitiveType::Int32:
                            ss << OptionalToString(parser.ColumnParser(colName).GetOptionalInt32()) << ",";
                            break;
                        case NYdb::EPrimitiveType::JsonDocument:
                            ss << parser.ColumnParser(colName).GetOptionalJsonDocument() << ",";
                            break;
                        default:
                            ss << "<other>,";
                            break;
                    }
                }

                out.emplace_back(TString(ss));
                auto& str = out.back();
                if (str.size()) {
                    str.resize(str.size() - 1);
                }
                Cout << str << Endl;
            }
        }
    }
    return out;
}

std::vector<TString> ScanQuerySelect(
    NYdb::NTable::TTableClient client, const TString& tablePath,
    const std::vector<std::pair<TString, NYdb::EPrimitiveType>>& ydbSchema = TTestOlap::PublicSchema())
{
    for(ui32 iter = 0; iter < 3; iter++) {
        try {
            return ScanQuerySelectSimple(client, tablePath, ydbSchema);
        } catch(...) {
            /// o_O
        }
    }

    return ScanQuerySelectSimple(client, tablePath, ydbSchema);
}


NKikimrConfig::TAppConfig GetAppConfig() {
    NKikimrConfig::TAppConfig appConfig;
    appConfig.MutableFeatureFlags()->SetEnableColumnStore(true);
    return appConfig;
}

void CreateExtTable(const TServerSettings& settings, ui32 shards = 2,
                        const TString& storeName = TTestOlap::StoreName, const TString& tableName = TTestOlap::TableName) {
    TString tableDescr = Sprintf(R"(
        Name: "%s"
        ColumnShardCount: 4
        SchemaPresets {
            Name: "default"
            Schema {
                Columns { Name: "timestamp" Type: "Timestamp" NotNull : true }
                Columns { Name: "resource_type" Type: "Utf8" }
                Columns { Name: "resource_id" Type: "Utf8" }
                Columns { Name: "uid" Type: "Utf8" NotNull : true }
                Columns { Name: "level" Type: "Int32" }
                Columns { Name: "message" Type: "Utf8" }
                Columns { Name: "json_payload" Type: "JsonDocument" }
                Columns { Name: "ingested_at" Type: "Timestamp" }
                Columns { Name: "saved_at" Type: "Timestamp" }
                Columns { Name: "request_id" Type: "Utf8" }
                Columns { Name: "flt" Type: "Float" }
                Columns { Name: "dbl" Type: "Double" }
                KeyColumnNames: "timestamp"
                KeyColumnNames: "uid"
            }
        }
    )", storeName.c_str());

    TClient annoyingClient(settings);
    annoyingClient.SetSecurityToken("root@builtin");
    NMsgBusProxy::EResponseStatus status = annoyingClient.CreateOlapStore("/Root", tableDescr);
    UNIT_ASSERT_VALUES_EQUAL(status, NMsgBusProxy::EResponseStatus::MSTATUS_OK);
    status = annoyingClient.CreateColumnTable("/Root", Sprintf(R"(
        Name: "%s/%s"
        ColumnShardCount : %d
        Sharding {
            HashSharding {
                Function: HASH_FUNCTION_CLOUD_LOGS
                Columns: ["timestamp", "uid"]
            }
        }
    )", storeName.c_str(), tableName.c_str(), shards));
    UNIT_ASSERT_VALUES_EQUAL(status, NMsgBusProxy::EResponseStatus::MSTATUS_OK);
}

}

Y_UNIT_TEST_SUITE(YdbTableBulkUpsertOlap) {

    Y_UNIT_TEST(UpsertArrowEmptyBatch) {
        TKikimrWithGrpcAndRootSchema server(GetAppConfig());
        TTestOlap::CreateTable(*server.ServerSettings);

        ui16 grpc = server.GetPort();
        auto connection = NYdb::TDriver(TDriverConfig().SetEndpoint(TStringBuilder() << "localhost:" << grpc));
        NYdb::NTable::TTableClient client(connection);

        auto batch = TTestOlap::SampleBatch(false, 0);
        auto strSchema = NArrow::SerializeSchema(*batch->schema());
        auto strBatch = NArrow::SerializeBatchNoCompression(batch);
        auto result = client.BulkUpsert(TTestOlap::TablePath,
            NYdb::NTable::EDataFormat::ApacheArrow, strBatch, strSchema).GetValueSync();

        UNIT_ASSERT_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        auto scan = client.StreamExecuteScanQuery(Sprintf("SELECT * FROM `%s`", TTestOlap::TablePath)).GetValueSync();
        UNIT_ASSERT_C(scan.IsSuccess(), scan.GetIssues().ToString());
        NKqp::CompareYson("[]", NKqp::StreamResultToYson(scan));

        auto missingKey = batch->RemoveColumn(0).ValueOrDie();
        auto invalid = client.BulkUpsert(TTestOlap::TablePath, NYdb::NTable::EDataFormat::ApacheArrow,
            NArrow::SerializeBatchNoCompression(missingKey), NArrow::SerializeSchema(*missingKey->schema())).GetValueSync();
        UNIT_ASSERT_EQUAL_C(invalid.GetStatus(), EStatus::SCHEME_ERROR, invalid.GetIssues().ToString());
    }

    Y_UNIT_TEST_TWIN(UpsertArrowTimestampTypes, Enabled) {
        auto config = GetAppConfig();
        config.MutableColumnShardConfig()->SetEnableBulkUpsertValidation(Enabled);
        config.MutableColumnShardConfig()->SetBulkUpsertRequireAllColumns(false);
        TKikimrWithGrpcAndRootSchema server(config);
        TTestOlap::CreateTable(*server.ServerSettings);
        auto connection = NYdb::TDriver(TDriverConfig().SetEndpoint(TStringBuilder() << "localhost:" << server.GetPort()));
        NYdb::NTable::TTableClient client(connection);

        const auto full = TTestOlap::SampleBatch(false, 1);
        const auto partial = NArrow::TColumnOperator().VerifyIfAbsent().Extract(full, std::vector<TString>{"saved_at", "uid", "timestamp"});
        const std::vector<std::pair<std::shared_ptr<arrow::DataType>, bool>> types = {
            {arrow::timestamp(arrow::TimeUnit::MICRO), true},
            {arrow::timestamp(arrow::TimeUnit::MILLI), false},
            {arrow::timestamp(arrow::TimeUnit::SECOND), false},
            {arrow::timestamp(arrow::TimeUnit::NANO), false},
            {arrow::timestamp(arrow::TimeUnit::MICRO, "UTC"), false},
            {arrow::int64(), true},
            {arrow::uint64(), true},
        };
        for (const auto& [data, valueName] : {std::pair{full, "ingested_at"}, std::pair{partial, "saved_at"}}) {
            const auto schema = data->schema();
            const int key = schema->GetFieldIndex("timestamp");
            const int value = schema->GetFieldIndex(valueName);
            UNIT_ASSERT(key >= 0 && value >= 0);
            // All tested types share the same 64-bit Arrow payload.
            const auto empty = NArrow::SerializeBatchNoCompression(data->Slice(0, 0));
            const auto populated = NArrow::SerializeBatchNoCompression(data);
            for (const auto& [keyType, validKey] : types) {
                auto withKey = schema->SetField(key, schema->field(key)->WithType(keyType)).ValueOrDie();
                for (const auto& [valueType, validValue] : types) {
                    auto withValue = withKey->SetField(value, schema->field(value)->WithType(valueType)).ValueOrDie();
                    const auto serialized = NArrow::SerializeSchema(*withValue);
                    const auto expected = validKey && validValue ? EStatus::SUCCESS : EStatus::BAD_REQUEST;
                    for (bool isEmpty : {false, true}) {
                        auto result = client.BulkUpsert(TTestOlap::TablePath, NYdb::NTable::EDataFormat::ApacheArrow,
                            isEmpty ? empty : populated, serialized).GetValueSync();
                        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), expected,
                            "empty=" << isEmpty << ", schema=" << withValue->ToString() << ", issues=" << result.GetIssues().ToString());
                        if (isEmpty && expected == EStatus::BAD_REQUEST) {
                            // Temporal validation can report a bad unit before the exact type check sees a timezone mismatch.
                            const auto issues = result.GetIssues().ToString();
                            UNIT_ASSERT_STRING_CONTAINS(issues, "timestamp[us]");
                            UNIT_ASSERT_C((!validKey && issues.find(keyType->ToString()) != std::string::npos) ||
                                (!validValue && issues.find(valueType->ToString()) != std::string::npos), issues);
                        }
                    }
                }
            }
        }
    }

    Y_UNIT_TEST(UpsertArrowBatch) {
        TKikimrWithGrpcAndRootSchema server(GetAppConfig());
        server.Server_->GetRuntime()->SetLogPriority(NKikimrServices::TX_COLUMNSHARD, NActors::NLog::PRI_DEBUG);

        TTestOlap::CreateTable(*server.ServerSettings);

        ui16 grpc = server.GetPort();
        TString location = TStringBuilder() << "localhost:" << grpc;
        auto connection = NYdb::TDriver(TDriverConfig().SetEndpoint(location));

        NYdb::NTable::TTableClient client(connection);
        auto session = client.GetSession().ExtractValueSync().GetSession();
        TString tablePath = TTestOlap::TablePath;

        auto srcBatch = TTestOlap::SampleBatch();
        auto schema = srcBatch->schema();
        TString strSchema = NArrow::SerializeSchema(*schema);
        TString strBatch = NArrow::SerializeBatchNoCompression(srcBatch);

        TInstant start = TInstant::Now();
        {
            auto res = client.BulkUpsert(tablePath,
                NYdb::NTable::EDataFormat::ApacheArrow, strBatch, strSchema).GetValueSync();

            Cerr << res.GetStatus() << Endl;
            UNIT_ASSERT_EQUAL_C(res.GetStatus(), EStatus::SUCCESS, res.GetIssues().ToString());
        }
        Cerr << "Upsert done: " << TInstant::Now() - start << Endl;

        { // Read all
            auto rows = ScanQuerySelect(client, tablePath);
            UNIT_ASSERT_GT(rows.size(), 0);
        }

        // Negatives

        std::vector<TString> columns;
        for (auto& [name, type] : TTestOlap::PublicSchema()) {
            columns.push_back(name);
        }

        { // Wrong fromat
            auto res = client.BulkUpsert(tablePath,
                NYdb::NTable::EDataFormat::CSV, strBatch, strSchema).GetValueSync();

            Cerr << "Negative (wrong format): " << res.GetStatus() << Endl;
            UNIT_ASSERT(res.GetStatus() != EStatus::SUCCESS);
        }

        { // Wrong data
            auto res = client.BulkUpsert(tablePath,
                NYdb::NTable::EDataFormat::ApacheArrow, "").GetValueSync();

            Cerr << "Negative (wrong data): " << res.GetStatus() << Endl;
            UNIT_ASSERT(res.GetStatus() != EStatus::SUCCESS);
        }

        { // Less columns
            std::vector<TString> wrongColumns = columns;
            wrongColumns.resize(columns.size() - 1);
            auto wrongBatch = NArrow::TColumnOperator().VerifyIfAbsent().Extract(srcBatch, wrongColumns);
            strBatch = NArrow::SerializeBatchNoCompression(wrongBatch);

            auto res = client.BulkUpsert(tablePath,
                NYdb::NTable::EDataFormat::ApacheArrow, strBatch, strSchema).GetValueSync();

            Cerr << "Negative (less columns): " << res.GetStatus() << Endl;
            UNIT_ASSERT(res.GetStatus() != EStatus::SUCCESS);
        }

        { // Reordered columns (it leads to wrong types)
            std::vector<TString> wrongColumns = columns;
            std::sort(wrongColumns.begin(), wrongColumns.end());
            auto wrongBatch = NArrow::TColumnOperator().VerifyIfAbsent().Extract(srcBatch, wrongColumns);
            strBatch = NArrow::SerializeBatchNoCompression(wrongBatch);

            auto res = client.BulkUpsert(tablePath,
                NYdb::NTable::EDataFormat::ApacheArrow, strBatch, strSchema).GetValueSync();

            Cerr << "Negative (reordered columns): " << res.GetStatus() << Endl;
            UNIT_ASSERT(res.GetStatus() != EStatus::SUCCESS);
        }
    }

    Y_UNIT_TEST_TWIN(UpsertArrowDecimalPrecision, Enabled) {
        auto config = GetAppConfig();
        config.MutableColumnShardConfig()->SetEnableBulkUpsertValidation(Enabled);
        TKikimrWithGrpcAndRootSchema server(config);
        NYdb::TDriver driver(TDriverConfig().SetEndpoint("localhost:" + std::to_string(server.GetPort())));
        NYdb::NTable::TTableClient client(driver);
        auto session = client.GetSession().ExtractValueSync().GetSession();
        const TString tablePath = "/Root/Decimals";
        auto tableBuilder = client.GetTableBuilder();
        tableBuilder
            .AddNonNullableColumn("id", EPrimitiveType::Uint64)
            .AddNullableColumn("amount", TDecimalType(3, 1))
            .SetPrimaryKeyColumn("id");
        auto created = session.CreateTable(tablePath, tableBuilder.Build()).ExtractValueSync();
        UNIT_ASSERT_C(created.IsSuccess(), created.GetIssues().ToString());

        const auto schema = arrow::schema({
            arrow::field("id", arrow::uint64(), false),
            arrow::field("amount", arrow::fixed_size_binary(16))
        });
        auto upsert = [&](std::initializer_list<std::optional<arrow::Decimal128>> coefficients) {
            arrow::UInt64Builder ids;
            arrow::FixedSizeBinaryBuilder amounts(schema->field(1)->type());
            for (const auto& coefficient : coefficients) {
                UNIT_ASSERT(ids.Append(ids.length()).ok());
                if (coefficient) {
                    UNIT_ASSERT(amounts.Append(coefficient->ToBytes()).ok());
                } else {
                    UNIT_ASSERT(amounts.AppendNull().ok());
                }
            }
            auto batch = arrow::RecordBatch::Make(schema, coefficients.size(),
                {ids.Finish().ValueOrDie(), amounts.Finish().ValueOrDie()});
            return client.BulkUpsert(tablePath, NYdb::NTable::EDataFormat::ApacheArrow,
                NArrow::SerializeBatchNoCompression(batch), NArrow::SerializeSchema(*schema)).ExtractValueSync();
        };
        auto read = [&] {
            auto result = session.ExecuteDataQuery("SELECT amount FROM `/Root/Decimals` ORDER BY id",
                NYdb::NTable::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            return result.GetResultSet(0);
        };

        auto overflow = upsert({999, 1000});
        if (Enabled) {
            UNIT_ASSERT_EQUAL_C(overflow.GetStatus(), EStatus::BAD_REQUEST, overflow.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS(overflow.GetIssues().ToString(), "Decimal value out of range in column amount at row 1");
            UNIT_ASSERT_VALUES_EQUAL(read().RowsCount(), 0);
        } else {
            UNIT_ASSERT_C(overflow.IsSuccess(), overflow.GetIssues().ToString());
        }

        // YDB reserves ±10^35 for infinities and 10^35 + 1 for NaN.
        const auto inf = arrow::Decimal128::GetScaleMultiplier(NKikimr::NScheme::DECIMAL_MAX_PRECISION);
        auto accepted = upsert({999, -999, std::nullopt, inf, -inf, inf + 1});
        UNIT_ASSERT_C(accepted.IsSuccess(), accepted.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(NYdb::FormatResultSetYson(read()),
            R"([[["99.9"]];[["-99.9"]];[#];[["inf"]];[["-inf"]];[["nan"]]])");
    }

    Y_UNIT_TEST(UpsertArrowDupField) {
        TKikimrWithGrpcAndRootSchema server(GetAppConfig());
        server.Server_->GetRuntime()->SetLogPriority(NKikimrServices::TX_COLUMNSHARD, NActors::NLog::PRI_DEBUG);

        ui16 grpc = server.GetPort();
        TString location = TStringBuilder() << "localhost:" << grpc;
        auto connection = NYdb::TDriver(TDriverConfig().SetEndpoint(location));

        NYdb::NTable::TTableClient client(connection);
        auto session = client.GetSession().ExtractValueSync().GetSession();
        TString tablePath = TTestOlap::TablePath;

        // KIKIMR-18866
        for (ui32 i = 0; i < 2; ++i) {
            // CREATE TABLE import1(a Text NOT NULL, b Text, c Text, PRIMARY KEY(a))
            std::vector<std::pair<TString, NYdb::EPrimitiveType>> ydbSchema = {
                { "a", NYdb::EPrimitiveType::Utf8 },
                { "b", NYdb::EPrimitiveType::Utf8 },
                { "c", NYdb::EPrimitiveType::Utf8 }
            };

            auto tableBuilder = client.GetTableBuilder();
            for (auto& [name, type] : ydbSchema) {
                if (name == "a") {
                    tableBuilder.AddNonNullableColumn(name, type);
                } else {
                    tableBuilder.AddNullableColumn(name, type);
                }
            }
            tableBuilder.SetPrimaryKeyColumns({"a"});
            auto result = session.CreateTable(tablePath, tableBuilder.Build(), {}).ExtractValueSync();

            UNIT_ASSERT_EQUAL(result.IsTransportError(), false);
            UNIT_ASSERT_EQUAL(result.GetStatus(), EStatus::SUCCESS);

            std::vector<std::shared_ptr<arrow::Field>> fields;
            fields.push_back(std::make_shared<arrow::Field>("a", arrow::utf8()));
            fields.push_back(std::make_shared<arrow::Field>("b", arrow::utf8()));
            fields.push_back(std::make_shared<arrow::Field>("b", arrow::utf8())); // not unique column
            fields.push_back(std::make_shared<arrow::Field>("c", arrow::utf8()));

            auto schema = std::make_shared<arrow::Schema>(fields);
            std::unique_ptr<arrow::RecordBatchBuilder> builder;
            arrow::RecordBatchBuilder::Make(schema, arrow::default_memory_pool(), 1, &builder).ok();
            for (i64 i = 0; i < schema->num_fields(); ++i) {
                builder->GetFieldAs<arrow::StringBuilder>(i)->Append("test").ok();
            }
            std::shared_ptr<arrow::RecordBatch> batch;
            builder->Flush(false, &batch).ok();

            TString strSchema = NArrow::SerializeSchema(*schema);
            TString strBatch = NArrow::SerializeBatchNoCompression(batch);

            auto res = client.BulkUpsert(tablePath,
                NYdb::NTable::EDataFormat::ApacheArrow, strBatch, strSchema).GetValueSync();

            Cerr << res.GetStatus() << Endl;
            UNIT_ASSERT_EQUAL_C(res.GetStatus(), EStatus::BAD_REQUEST, res.GetIssues().ToString());

            result = session.DropTable(tablePath).GetValueSync();
            UNIT_ASSERT_EQUAL(result.IsTransportError(), false);
            UNIT_ASSERT_EQUAL(result.GetStatus(), EStatus::SUCCESS);
        }
    }

    void ParquetImportBug(bool columnTable) {
        TKikimrWithGrpcAndRootSchema server(GetAppConfig());
        server.Server_->GetRuntime()->SetLogPriority(NKikimrServices::TX_COLUMNSHARD, NActors::NLog::PRI_DEBUG);

        ui16 grpc = server.GetPort();
        TString location = TStringBuilder() << "localhost:" << grpc;
        auto connection = NYdb::TDriver(TDriverConfig().SetEndpoint(location));

        NYdb::NTable::TTableClient client(connection);
        auto session = client.GetSession().ExtractValueSync().GetSession();
        TString tablePath = TTestOlap::TablePath;

        std::vector<std::pair<TString, NYdb::EPrimitiveType>> schema = {
                { "id", NYdb::EPrimitiveType::Uint32 },
                { "timestamp", NYdb::EPrimitiveType::Timestamp },
                { "dateTimeS", NYdb::EPrimitiveType::Datetime },
                { "dateTimeU", NYdb::EPrimitiveType::Datetime },
                { "date", NYdb::EPrimitiveType::Date },
                { "utf8ToString", NYdb::EPrimitiveType::String },
                { "stringToString", NYdb::EPrimitiveType::String },
            };

        auto tableBuilder = client.GetTableBuilder();
        auto tableType = columnTable ? NYdb::NTable::EStoreType::Column : NYdb::NTable::EStoreType::Row;
        tableBuilder.SetStoreType(tableType);
        for (auto& [name, type] : schema) {
            if (name == "id" || name == "timestamp") {
                tableBuilder.AddNonNullableColumn(name, type);
            } else {
                tableBuilder.AddNullableColumn(name, type);
            }
        }
        tableBuilder.SetPrimaryKeyColumns({"id"});
        if (columnTable) {
            NYdb::NTable::TTablePartitioningSettingsBuilder partsBuilder(tableBuilder);
            partsBuilder.SetMinPartitionsCount(1);
            partsBuilder.EndPartitioningSettings();
        }
        auto result = session.CreateTable(tablePath, tableBuilder.Build(), {}).ExtractValueSync();

        UNIT_ASSERT_EQUAL(result.IsTransportError(), false);
        UNIT_ASSERT_EQUAL(result.GetStatus(), EStatus::SUCCESS);

        {
            auto descResult = session.DescribeTable(tablePath, {}).ExtractValueSync();
            UNIT_ASSERT_EQUAL(descResult.IsTransportError(), false);
            UNIT_ASSERT_VALUES_EQUAL(descResult.GetStatus(), EStatus::SUCCESS);

            Cerr << "Table type: " << (ui32) descResult.GetTableDescription().GetStoreType() << Endl;
            UNIT_ASSERT_EQUAL(descResult.GetTableDescription().GetStoreType(), tableType);
        }

        auto batchSchema = std::make_shared<arrow::Schema>(
            std::vector<std::shared_ptr<arrow::Field>>{
                arrow::field("id", arrow::uint32(), false),
                arrow::field("timestamp", arrow::int64(), false),
                arrow::field("dateTimeS", arrow::int32()),
                arrow::field("dateTimeU", arrow::uint32()),
                arrow::field("date", arrow::uint16()),
                arrow::field("utf8ToString", arrow::utf8()),
                arrow::field("stringToString", arrow::binary()),
            });

        size_t rowsCount = 100;
        auto builders = NArrow::MakeBuilders(batchSchema, rowsCount);

        for (size_t i = 0; i < rowsCount; ++i) {
            Y_ABORT_UNLESS(NArrow::Append<arrow::UInt32Type>(*builders[0], i));
            Y_ABORT_UNLESS(NArrow::Append<arrow::Int64Type>(*builders[1], i));
            Y_ABORT_UNLESS(NArrow::Append<arrow::Int32Type>(*builders[2], i));
            Y_ABORT_UNLESS(NArrow::Append<arrow::Int32Type>(*builders[3], i));
            Y_ABORT_UNLESS(NArrow::Append<arrow::UInt16Type>(*builders[4], i));
            Y_ABORT_UNLESS(NArrow::Append<arrow::StringType>(*builders[5], std::to_string(i)));
            Y_ABORT_UNLESS(NArrow::Append<arrow::BinaryType>(*builders[6], std::to_string(i)));
        }

        auto srcBatch = arrow::RecordBatch::Make(batchSchema, rowsCount, NArrow::Finish(std::move(builders)));
        TString strSchema = NArrow::SerializeSchema(*batchSchema);
        TString strBatch = NArrow::SerializeBatchNoCompression(srcBatch);

        TInstant start = TInstant::Now();
        {
            auto res = client.BulkUpsert(tablePath,
                NYdb::NTable::EDataFormat::ApacheArrow, strBatch, strSchema).GetValueSync();

            Cerr << res.GetStatus() << Endl;
            UNIT_ASSERT_EQUAL_C(res.GetStatus(), EStatus::SUCCESS, res.GetIssues().ToString());
        }
        Cerr << "Upsert done: " << TInstant::Now() - start << Endl;

        { // Read all
            auto rows = ScanQuerySelect(client, tablePath, schema);
            UNIT_ASSERT_EQUAL(rows.size(), 100);
        }
    }

    Y_UNIT_TEST(ParquetImportBug) {
        ParquetImportBug(true);
    }

    Y_UNIT_TEST(ParquetImportBug_Datashard) {
        ParquetImportBug(false);
    }

    Y_UNIT_TEST(UpsertCsvBug) {
        TKikimrWithGrpcAndRootSchema server(GetAppConfig());
        server.Server_->GetRuntime()->SetLogPriority(NKikimrServices::TX_COLUMNSHARD, NActors::NLog::PRI_DEBUG);

        ui16 grpc = server.GetPort();
        TString location = TStringBuilder() << "localhost:" << grpc;
        auto connection = NYdb::TDriver(TDriverConfig().SetEndpoint(location));

        NYdb::NTable::TTableClient client(connection);
        auto session = client.GetSession().ExtractValueSync().GetSession();
        TString tablePath = TTestOlap::TablePath;

        { // KIKIMR-16411
//          CREATE TABLE subscriber (
//              id String NOT NULL,
//              email Utf8,
//              status String,
//              subscribed_at Datetime,
//              confirmed_at Datetime,
//              unsubscribed_at Datetime,
//              referrer Utf8,
//              language Utf8,
//              timezone Utf8,
//              ip_address String,
//              fields JsonDocument,
//              PRIMARY KEY (id)
//          );
            std::vector<std::pair<TString, NYdb::EPrimitiveType>> schema = {
                { "id", NYdb::EPrimitiveType::String },
                { "email", NYdb::EPrimitiveType::Utf8 },
                { "status", NYdb::EPrimitiveType::String },
                { "subscribed_at", NYdb::EPrimitiveType::Datetime },
                { "confirmed_at", NYdb::EPrimitiveType::Datetime },
                { "unsubscribed_at", NYdb::EPrimitiveType::Datetime },
                { "referrer", NYdb::EPrimitiveType::Utf8 },
                { "language", NYdb::EPrimitiveType::Utf8 },
                { "timezone", NYdb::EPrimitiveType::Utf8 },
                { "ip_address", NYdb::EPrimitiveType::String },
                { "fields", NYdb::EPrimitiveType::JsonDocument }
            };

            auto tableBuilder = client.GetTableBuilder();
            for (auto& [name, type] : schema) {
                if (name == "id") {
                    tableBuilder.AddNonNullableColumn(name, type);
                } else {
                    tableBuilder.AddNullableColumn(name, type);
                }
            }
            tableBuilder.SetPrimaryKeyColumns({"id"});
            auto result = session.CreateTable(tablePath, tableBuilder.Build(), {}).ExtractValueSync();

            UNIT_ASSERT_EQUAL(result.IsTransportError(), false);
            UNIT_ASSERT_EQUAL(result.GetStatus(), EStatus::SUCCESS);

            TString csv =
            "id|email|status|subscribed_at|confirmed_at|unsubscribed_at|referrer|language|timezone|ip_address|fields\n"
            "123123bs|testd|subscr|1579301930|123213123||http|ru|AsiaNovo|hello|\"{}\"\n";

            Ydb::Formats::CsvSettings csvSettings;
            csvSettings.set_header(true);
            csvSettings.set_delimiter("|");

            TString formatSettings;
            UNIT_ASSERT(csvSettings.SerializeToString(&formatSettings));

            NYdb::NTable::TBulkUpsertSettings upsertSettings;
            upsertSettings.FormatSettings(formatSettings);

            auto res = client.BulkUpsert(tablePath,
                NYdb::NTable::EDataFormat::CSV, csv, {}, upsertSettings).GetValueSync();

            Cerr << res.GetStatus() << Endl;
            UNIT_ASSERT_EQUAL_C(res.GetStatus(), EStatus::SUCCESS, res.GetIssues().ToString());

            auto rows = ScanQuerySelect(client, tablePath, schema);
            UNIT_ASSERT_VALUES_EQUAL(rows.size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(rows[0],
                "123123bs,testd,subscr,2020-01-17T22:58:50.000000Z,1973-11-27T01:52:03.000000Z,(NULL),http,ru,AsiaNovo,hello,{}");

            result = session.DropTable(tablePath).GetValueSync();
            UNIT_ASSERT_EQUAL(result.IsTransportError(), false);
            UNIT_ASSERT_EQUAL(result.GetStatus(), EStatus::SUCCESS);
        }

        // KIKIMR-18859
        {
            // CREATE TABLE import1(a Text NOT NULL, b Text, c Text, PRIMARY KEY(a))
            std::vector<std::pair<TString, NYdb::EPrimitiveType>> schema = {
                { "a", NYdb::EPrimitiveType::Utf8 },
                { "b", NYdb::EPrimitiveType::Utf8 },
                { "c", NYdb::EPrimitiveType::Utf8 }
            };

            auto tableBuilder = client.GetTableBuilder();
            for (auto& [name, type] : schema) {
                if (name == "a") {
                    tableBuilder.AddNonNullableColumn(name, type);
                } else {
                    tableBuilder.AddNullableColumn(name, type);
                }
            }
            tableBuilder.SetPrimaryKeyColumns({"a"});
            auto result = session.CreateTable(tablePath, tableBuilder.Build(), {}).ExtractValueSync();

            UNIT_ASSERT_EQUAL(result.IsTransportError(), false);
            UNIT_ASSERT_EQUAL(result.GetStatus(), EStatus::SUCCESS);

            // for i in `seq 1 9999`; do echo 'aaa'"$i"',bbb,ccc'; done | ydb import file csv -p import1 --columns "a,b,b"
            TString csv;
            csv += "a,b,b\n"; // wrong header
            for (size_t i = 0; i < 10000; ++i) {
                csv += TString("aaa") + ToString(i) + ",bbb,ccc\n";
            }

            Ydb::Formats::CsvSettings csvSettings;
            csvSettings.set_header(true);
            csvSettings.set_delimiter(",");

            TString formatSettings;
            UNIT_ASSERT(csvSettings.SerializeToString(&formatSettings));

            NYdb::NTable::TBulkUpsertSettings upsertSettings;
            upsertSettings.FormatSettings(formatSettings);

            auto res = client.BulkUpsert(tablePath,
                NYdb::NTable::EDataFormat::CSV, csv, {}, upsertSettings).GetValueSync();

            Cerr << res.GetStatus() << Endl;
            UNIT_ASSERT_EQUAL_C(res.GetStatus(), EStatus::BAD_REQUEST, res.GetIssues().ToString());

            result = session.DropTable(tablePath).GetValueSync();
            UNIT_ASSERT_EQUAL(result.IsTransportError(), false);
            UNIT_ASSERT_EQUAL(result.GetStatus(), EStatus::SUCCESS);
        }

        // Excess columns
        {
            // CREATE TABLE import1(a Text NOT NULL, b Text, PRIMARY KEY(a))
            std::vector<std::pair<TString, NYdb::EPrimitiveType>> schema = {
                { "a", NYdb::EPrimitiveType::Utf8 },
                { "b", NYdb::EPrimitiveType::Utf8 }
            };

            auto tableBuilder = client.GetTableBuilder();
            for (auto& [name, type] : schema) {
                if (name == "a") {
                    tableBuilder.AddNonNullableColumn(name, type);
                } else {
                    tableBuilder.AddNullableColumn(name, type);
                }
            }
            tableBuilder.SetPrimaryKeyColumns({"a"});
            auto result = session.CreateTable(tablePath, tableBuilder.Build(), {}).ExtractValueSync();

            UNIT_ASSERT_EQUAL(result.IsTransportError(), false);
            UNIT_ASSERT_EQUAL(result.GetStatus(), EStatus::SUCCESS);

            TString csv;
            csv += "a,b,c\n"; // header have more columns than table
            for (size_t i = 0; i < 100; ++i) {
                csv += TString("aaa") + ToString(i) + ",bbb,ccc\n";
            }

            Ydb::Formats::CsvSettings csvSettings;
            csvSettings.set_header(true);
            csvSettings.set_delimiter(",");

            TString formatSettings;
            UNIT_ASSERT(csvSettings.SerializeToString(&formatSettings));

            NYdb::NTable::TBulkUpsertSettings upsertSettings;
            upsertSettings.FormatSettings(formatSettings);

            auto res = client.BulkUpsert(tablePath,
                NYdb::NTable::EDataFormat::CSV, csv, {}, upsertSettings).GetValueSync();

            Cerr << res.GetStatus() << Endl;
            UNIT_ASSERT_EQUAL_C(res.GetStatus(), EStatus::SUCCESS, res.GetIssues().ToString());

            result = session.DropTable(tablePath).GetValueSync();
            UNIT_ASSERT_EQUAL(result.IsTransportError(), false);
            UNIT_ASSERT_EQUAL(result.GetStatus(), EStatus::SUCCESS);
        }
    }

    Y_UNIT_TEST(UpsertCSV) {
        TKikimrWithGrpcAndRootSchema server(GetAppConfig());
        server.Server_->GetRuntime()->SetLogPriority(NKikimrServices::TX_COLUMNSHARD, NActors::NLog::PRI_DEBUG);

        TTestOlap::CreateTable(*server.ServerSettings); // 2 shards

        ui16 grpc = server.GetPort();
        TString location = TStringBuilder() << "localhost:" << grpc;
        auto connection = NYdb::TDriver(TDriverConfig().SetEndpoint(location));

        NYdb::NTable::TTableClient client(connection);
        auto session = client.GetSession().ExtractValueSync().GetSession();
        TString tablePath = TTestOlap::TablePath;

        auto schema = TTestOlap::ArrowSchema();
        auto sampleBatch = TTestOlap::SampleBatch(true);
        TString csv = TTestOlap::ToCSV(sampleBatch);

        // send it with CSV fromat and client/server parsing flag

        TInstant start = TInstant::Now();
        {
            auto res = client.BulkUpsert(tablePath,
                NYdb::NTable::EDataFormat::CSV, csv).GetValueSync();

            Cerr << res.GetStatus() << Endl;
            UNIT_ASSERT_EQUAL_C(res.GetStatus(), EStatus::SUCCESS, res.GetIssues().ToString());
        }
        Cerr << "Upsert done: " << TInstant::Now() - start << Endl;

        { // Read all
            auto rows = ScanQuerySelect(client, tablePath);
            UNIT_ASSERT_GT(rows.size(), 0);
        }

        // Negatives

        std::vector<TString> columns;
        for (auto& [name, type] : TTestOlap::PublicSchema()) {
            columns.push_back(name);
        }

        { // Wrong format
            auto res = client.BulkUpsert(tablePath,
                NYdb::NTable::EDataFormat::ApacheArrow, csv).GetValueSync();

            Cerr << "Negative (wrong format): " << res.GetStatus() << Endl;
            UNIT_ASSERT(res.GetStatus() != EStatus::SUCCESS);
        }

        { // Wrong data
            auto res = client.BulkUpsert(tablePath,
                NYdb::NTable::EDataFormat::CSV, "abc").GetValueSync();

            Cerr << "Negative (wrong data): " << res.GetStatus() << Endl;
            UNIT_ASSERT(res.GetStatus() != EStatus::SUCCESS);
        }

        { // Less columns
            std::vector<TString> wrongColumns = columns;
            wrongColumns.resize(columns.size() - 1);
            csv = TTestOlap::ToCSV(NArrow::TColumnOperator().VerifyIfAbsent().Extract(sampleBatch, wrongColumns));

            auto res = client.BulkUpsert(tablePath,
                NYdb::NTable::EDataFormat::CSV, csv).GetValueSync();

            Cerr << "Negative (less columns): " << res.GetStatus() << Endl;
            UNIT_ASSERT(res.GetStatus() != EStatus::SUCCESS);
        }

        { // Reordered columns (it leads to wrong types)
            std::vector<TString> wrongColumns = columns;
            std::sort(wrongColumns.begin(), wrongColumns.end());
            csv = TTestOlap::ToCSV(NArrow::TColumnOperator().VerifyIfAbsent().Extract(sampleBatch, wrongColumns));

            auto res = client.BulkUpsert(tablePath,
                NYdb::NTable::EDataFormat::CSV, csv).GetValueSync();

            Cerr << "Negative (reordered columns): " << res.GetStatus() << Endl;
            UNIT_ASSERT(res.GetStatus() != EStatus::SUCCESS);
        }

        { // Reordered columns with header
            std::vector<TString> wrongColumns = columns;
            std::sort(wrongColumns.begin(), wrongColumns.end());
            csv = TTestOlap::ToCSV(NArrow::TColumnOperator().VerifyIfAbsent().Extract(sampleBatch, wrongColumns), true);

            NYdb::NTable::TBulkUpsertSettings upsertSettings;
            {
                Ydb::Formats::CsvSettings csvSettings;
                csvSettings.set_header(true);

                TString formatSettings;
                UNIT_ASSERT(csvSettings.SerializeToString(&formatSettings));
                upsertSettings.FormatSettings(formatSettings);
            }

            auto res = client.BulkUpsert(tablePath,
                NYdb::NTable::EDataFormat::CSV, csv, {}, upsertSettings).GetValueSync();

            Cerr << "Reordered columns (with header): " << res.GetStatus() << Endl;
            UNIT_ASSERT(res.GetStatus() == EStatus::SUCCESS);
        }

        { // Big CSV batch
            auto bigBatch = TTestOlap::SampleBatch(true, 130000);
            ui32 batchSize = NArrow::GetBatchDataSize(bigBatch);
            Cerr << "rows: " << bigBatch->num_rows() << " batch size: " << batchSize << Endl;
            UNIT_ASSERT(batchSize > 15 * 1024 * 1024 + 130000 * 4 * (ui32)bigBatch->num_columns());
            UNIT_ASSERT(batchSize < 17 * 1024 * 1024 + 130000 * 4 * (ui32)bigBatch->num_columns());

            TString bigCsv = TTestOlap::ToCSV(bigBatch);

            auto res = client.BulkUpsert(tablePath,
                NYdb::NTable::EDataFormat::CSV, bigCsv).GetValueSync();

            Cerr << "Big batch: " << res.GetStatus() << Endl;
            UNIT_ASSERT(res.GetStatus() == EStatus::SUCCESS);
        }

        { // Too big CSV batch
            auto bigBatch = TTestOlap::SampleBatch(true, 150000); // 2 shards, greater then 8 Mb per shard
            ui32 batchSize = NArrow::GetBatchDataSize(bigBatch);
            Cerr << "rows: " << bigBatch->num_rows() << " batch size: " << batchSize << Endl;
            UNIT_ASSERT(batchSize > 16 * 1024 * 1024 + 150000 * 4 * (ui32)bigBatch->num_columns());
            UNIT_ASSERT(batchSize < 20 * 1024 * 1024 + 150000 * 4 * (ui32)bigBatch->num_columns());

            TString bigCsv = TTestOlap::ToCSV(bigBatch);

            auto res = client.BulkUpsert(tablePath,
                NYdb::NTable::EDataFormat::CSV, bigCsv).GetValueSync();

            Cerr << "big batch: " << res.GetStatus() << Endl;
            UNIT_ASSERT(res.GetStatus() == EStatus::SUCCESS);
        }
    }

    Y_UNIT_TEST(UpsertArrowBatch_DataShard) {
        TKikimrWithGrpcAndRootSchema server;
        server.Server_->GetRuntime()->SetLogPriority(NKikimrServices::TX_DATASHARD, NActors::NLog::PRI_DEBUG);

        ui16 grpc = server.GetPort();
        TString location = TStringBuilder() << "localhost:" << grpc;
        auto connection = NYdb::TDriver(TDriverConfig().SetEndpoint(location));

        NYdb::NTable::TTableClient client(connection);
        auto session = client.GetSession().ExtractValueSync().GetSession();
        TString tablePath = "/Root/LogsX";

        { // CREATE TABLE /Root/Logs (timestamp Timestamp, ... PK timestamp)
            auto tableBuilder = client.GetTableBuilder();
            for (auto& [name, type] : TTestOlap::PublicSchema()) {
                if (name == "uid" || name == "timestamp") {
                    tableBuilder.AddNonNullableColumn(name, type);
                } else {
                    tableBuilder.AddNullableColumn(name, type);
                }
            }
            tableBuilder.SetPrimaryKeyColumns({"uid", "timestamp"});
            auto result = session.CreateTable(tablePath, tableBuilder.Build(), {}).ExtractValueSync();

            UNIT_ASSERT_EQUAL(result.IsTransportError(), false);
            UNIT_ASSERT_EQUAL(result.GetStatus(), EStatus::SUCCESS);
        }

        auto srcBatch = TTestOlap::SampleBatch();
        auto schema = srcBatch->schema();
        TString strSchema = NArrow::SerializeSchema(*schema);
        TString strBatch = NArrow::SerializeBatchNoCompression(srcBatch);
        ui32 numRows = srcBatch->num_rows();

        {
            auto emptyBatch = NArrow::SerializeBatchNoCompression(srcBatch->Slice(0, 0));
            auto res = client.BulkUpsert(tablePath,
                NYdb::NTable::EDataFormat::ApacheArrow, emptyBatch, strSchema).GetValueSync();
            UNIT_ASSERT_EQUAL_C(res.GetStatus(), EStatus::SUCCESS, res.GetIssues().ToString());
        }

        TInstant start = TInstant::Now();
        {
            auto res = client.BulkUpsert(tablePath,
                NYdb::NTable::EDataFormat::ApacheArrow, strBatch, strSchema).GetValueSync();

            Cerr << res.GetStatus() << Endl;
            UNIT_ASSERT_EQUAL_C(res.GetStatus(), EStatus::SUCCESS, res.GetIssues().ToString());
        }
        Cerr << "Upsert done: " << TInstant::Now() - start << Endl;

        { // Read all
            auto rows = ScanQuerySelect(client, tablePath);
            UNIT_ASSERT_GT(rows.size(), 0);
        }

        // Read
        auto res = session.ExecuteDataQuery("SELECT count(*) AS _cnt FROM `/Root/LogsX`;",
                                            NYdb::NTable::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        Cerr << res.GetStatus() << Endl;
        UNIT_ASSERT_EQUAL(res.GetStatus(), EStatus::SUCCESS);

        auto rs = NYdb::TResultSetParser(res.GetResultSet(0));
        UNIT_ASSERT(rs.TryNextRow());
        ui64 count = rs.ColumnParser("_cnt").GetUint64();
        Cerr << "count returned " << count << " rows" << Endl;
        UNIT_ASSERT_VALUES_EQUAL(count, numRows);

        // Negatives

        std::vector<TString> columns;
        for (auto& [name, type] : TTestOlap::PublicSchema()) {
            columns.push_back(name);
        }

        { // Wrong format
            auto res = client.BulkUpsert(tablePath,
                NYdb::NTable::EDataFormat::CSV, strBatch, strSchema).GetValueSync();

            Cerr << "Negative (wrong format): " << res.GetStatus() << Endl;
            UNIT_ASSERT(res.GetStatus() != EStatus::SUCCESS);
        }

        { // Wrong data
            auto res = client.BulkUpsert(tablePath,
                NYdb::NTable::EDataFormat::ApacheArrow, "").GetValueSync();

            Cerr << "Negative (wrong data): " << res.GetStatus() << Endl;
            UNIT_ASSERT(res.GetStatus() != EStatus::SUCCESS);
        }

        { // Less columns
            std::vector<TString> wrongColumns = columns;
            wrongColumns.resize(columns.size() - 1);
            auto wrongBatch = NArrow::TColumnOperator().VerifyIfAbsent().Extract(srcBatch, wrongColumns);
            strBatch = NArrow::SerializeBatchNoCompression(wrongBatch);

            auto res = client.BulkUpsert(tablePath,
                NYdb::NTable::EDataFormat::ApacheArrow, strBatch, strSchema).GetValueSync();

            Cerr << "Negative (less columns): " << res.GetStatus() << Endl;
            UNIT_ASSERT(res.GetStatus() != EStatus::SUCCESS);
        }

        { // Reordered columns (it leads to wrong types)
            std::vector<TString> wrongColumns = columns;
            std::sort(wrongColumns.begin(), wrongColumns.end());
            auto wrongBatch = NArrow::TColumnOperator().VerifyIfAbsent().Extract(srcBatch, wrongColumns);
            strBatch = NArrow::SerializeBatchNoCompression(wrongBatch);

            auto res = client.BulkUpsert(tablePath,
                NYdb::NTable::EDataFormat::ApacheArrow, strBatch, strSchema).GetValueSync();

            Cerr << "Negative (reordered columns): " << res.GetStatus() << Endl;
            UNIT_ASSERT(res.GetStatus() != EStatus::SUCCESS);
        }
    }

    Y_UNIT_TEST(UpsertCSV_DataShard) {
        TKikimrWithGrpcAndRootSchema server;
        server.Server_->GetRuntime()->SetLogPriority(NKikimrServices::TX_DATASHARD, NActors::NLog::PRI_DEBUG);

        ui16 grpc = server.GetPort();
        TString location = TStringBuilder() << "localhost:" << grpc;
        auto connection = NYdb::TDriver(TDriverConfig().SetEndpoint(location));

        NYdb::NTable::TTableClient client(connection);
        auto session = client.GetSession().ExtractValueSync().GetSession();
        TString tablePath = "/Root/LogsX";

        { // CREATE TABLE /Root/Logs (timestamp Timestamp, ... PK timestamp)
            auto tableBuilder = client.GetTableBuilder();
            for (auto& [name, type] : TTestOlap::PublicSchema()) {
                if (name == "uid" || name == "timestamp") {
                    tableBuilder.AddNonNullableColumn(name, type);
                } else {
                    tableBuilder.AddNullableColumn(name, type);
                }
            }
            tableBuilder.SetPrimaryKeyColumns({"uid", "timestamp"});
            auto result = session.CreateTable(tablePath, tableBuilder.Build(), {}).ExtractValueSync();

            UNIT_ASSERT_EQUAL(result.IsTransportError(), false);
            UNIT_ASSERT_EQUAL(result.GetStatus(), EStatus::SUCCESS);
        }

        ui32 numRows = 100;
        auto schema = TTestOlap::ArrowSchema();
        auto sampleBatch = TTestOlap::SampleBatch(true, numRows);
        TString csv = TTestOlap::ToCSV(sampleBatch);

        TInstant start = TInstant::Now();
        {
            auto res = client.BulkUpsert(tablePath,
                NYdb::NTable::EDataFormat::CSV, csv).GetValueSync();

            Cerr << res.GetStatus() << Endl;
            UNIT_ASSERT_EQUAL_C(res.GetStatus(), EStatus::SUCCESS, res.GetIssues().ToString());
        }
        Cerr << "Upsert done: " << TInstant::Now() - start << Endl;

        // Read
        auto res = session.ExecuteDataQuery("SELECT count(*) AS _cnt FROM `/Root/LogsX`;",
                                            NYdb::NTable::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        Cerr << res.GetStatus() << Endl;
        UNIT_ASSERT_EQUAL(res.GetStatus(), EStatus::SUCCESS);

        auto rs = NYdb::TResultSetParser(res.GetResultSet(0));
        UNIT_ASSERT(rs.TryNextRow());
        ui64 count = rs.ColumnParser("_cnt").GetUint64();
        Cerr << "count returned " << count << " rows" << Endl;
        UNIT_ASSERT_VALUES_EQUAL(count, numRows);

        // Negatives

        std::vector<TString> columns;
        for (auto& [name, type] : TTestOlap::PublicSchema()) {
            columns.push_back(name);
        }

        { // Wrong format
            auto res = client.BulkUpsert(tablePath,
                NYdb::NTable::EDataFormat::ApacheArrow, csv).GetValueSync();

            Cerr << "Negative (format is not CSV): " << res.GetStatus() << Endl;
            UNIT_ASSERT(res.GetStatus() != EStatus::SUCCESS);
        }

        { // Wrong data
            auto res = client.BulkUpsert(tablePath,
                NYdb::NTable::EDataFormat::CSV, "abc").GetValueSync();

            Cerr << "Negative (format is not CSV): " << res.GetStatus() << Endl;
            UNIT_ASSERT(res.GetStatus() != EStatus::SUCCESS);
        }

        { // Less columns
            std::vector<TString> wrongColumns = columns;
            wrongColumns.resize(columns.size() - 1);
            csv = TTestOlap::ToCSV(NArrow::TColumnOperator().VerifyIfAbsent().Extract(sampleBatch, wrongColumns));

            auto res = client.BulkUpsert(tablePath,
                NYdb::NTable::EDataFormat::CSV, csv).GetValueSync();

            Cerr << "Negative (less columns): " << res.GetStatus() << Endl;
            UNIT_ASSERT(res.GetStatus() != EStatus::SUCCESS);
        }

        { // Reordered columns (it leads to wrong types)
            std::vector<TString> wrongColumns = columns;
            std::sort(wrongColumns.begin(), wrongColumns.end());
            csv = TTestOlap::ToCSV(NArrow::TColumnOperator().VerifyIfAbsent().Extract(sampleBatch, wrongColumns));

            auto res = client.BulkUpsert(tablePath,
                NYdb::NTable::EDataFormat::CSV, csv).GetValueSync();

            Cerr << "Negative (reordered columns): " << res.GetStatus() << Endl;
            UNIT_ASSERT(res.GetStatus() != EStatus::SUCCESS);
        }

        { // Reordered columns with header
            std::vector<TString> wrongColumns = columns;
            std::sort(wrongColumns.begin(), wrongColumns.end());
            csv = TTestOlap::ToCSV(NArrow::TColumnOperator().VerifyIfAbsent().Extract(sampleBatch, wrongColumns), true);

            NYdb::NTable::TBulkUpsertSettings upsertSettings;
            {
                Ydb::Formats::CsvSettings csvSettings;
                csvSettings.set_header(true);

                TString formatSettings;
                UNIT_ASSERT(csvSettings.SerializeToString(&formatSettings));
                upsertSettings.FormatSettings(formatSettings);
            }

            auto res = client.BulkUpsert(tablePath,
                NYdb::NTable::EDataFormat::CSV, csv, {}, upsertSettings).GetValueSync();

            Cerr << "Reordered columns (with header): " << res.GetStatus() << Endl;
            UNIT_ASSERT(res.GetStatus() == EStatus::SUCCESS);
        }
    }

    Y_UNIT_TEST(UpsertMixed) {
        TKikimrWithGrpcAndRootSchema server(GetAppConfig());
        server.Server_->GetRuntime()->SetLogPriority(NKikimrServices::TX_COLUMNSHARD, NActors::NLog::PRI_DEBUG);

        CreateExtTable(*server.ServerSettings);

        ui16 grpc = server.GetPort();
        TString location = TStringBuilder() << "localhost:" << grpc;
        auto connection = NYdb::TDriver(TDriverConfig().SetEndpoint(location));

        NYdb::NTable::TTableClient client(connection);
        auto session = client.GetSession().ExtractValueSync().GetSession();
        TString tablePath = TTestOlap::TablePath;

        {
            TString csv =
            "timestamp|resource_type|resource_id|uid|level|message|json_payload|ingested_at|saved_at|request_id|flt|dbl\n"
            "1970-01-01T00:00:00Z|OBJECT|123|guid|5|data|{\"key\":\"value\"}|1970-01-01T00:00:00Z|1970-01-01T00:00:00Z|1250|1e-17|1e-80";

            Ydb::Formats::CsvSettings csvSettings;
            csvSettings.set_header(true);
            csvSettings.set_delimiter("|");

            TString formatSettings;
            UNIT_ASSERT(csvSettings.SerializeToString(&formatSettings));

            NYdb::NTable::TBulkUpsertSettings upsertSettings;
            upsertSettings.FormatSettings(formatSettings);

            auto res = client.BulkUpsert(tablePath,
                NYdb::NTable::EDataFormat::CSV, csv, {}, upsertSettings).GetValueSync();

            UNIT_ASSERT_EQUAL_C(res.GetStatus(), EStatus::SUCCESS, res.GetIssues().ToString());
        }
    
        {
            auto rowsBuilder = NYdb::TValueBuilder();
            rowsBuilder.BeginList();
            rowsBuilder.AddListItem()
                .BeginStruct()
                .AddMember("timestamp").OptionalTimestamp(TInstant::Now())
                .AddMember("resource_type").OptionalUtf8("FILE")
                .AddMember("resource_id").OptionalUtf8("12")
                .AddMember("uid").OptionalUtf8("guid7")
                .AddMember("level").OptionalInt32(687)
                .AddMember("message").OptionalUtf8("data2")
                .AddMember("json_payload").OptionalJsonDocument("{\"key1\": \"value1\"}")
                .AddMember("ingested_at").OptionalTimestamp(TInstant::Now())
                .AddMember("saved_at").OptionalTimestamp(TInstant::Now())
                .AddMember("request_id").OptionalUtf8("126")
                .AddMember("flt").OptionalFloat(23.0)
                .AddMember("dbl").OptionalDouble(1e+113)
                .EndStruct();
            rowsBuilder.EndList();
    
            auto result = client.BulkUpsert(tablePath, rowsBuilder.Build()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), NYdb::EStatus::SUCCESS, result.GetIssues().ToString());
        }

        {
            auto srcBatch = TTestOlap::SampleBatch();
            auto schema = srcBatch->schema();
            TString strSchema = NArrow::SerializeSchema(*schema);
            TString strBatch = NArrow::SerializeBatchNoCompression(srcBatch);
    
            auto res = client.BulkUpsert(tablePath,
                NYdb::NTable::EDataFormat::ApacheArrow, strBatch, strSchema).GetValueSync();

            UNIT_ASSERT_EQUAL_C(res.GetStatus(), EStatus::SUCCESS, res.GetIssues().ToString());
        }

        { // Read all
            auto rows = ScanQuerySelect(client, tablePath);
            UNIT_ASSERT_EQUAL(rows.size(), 102);
        }
    }

    Y_UNIT_TEST(RequireAllColumnsFeatureFlagColumnTable) {
        TKikimrWithGrpcAndRootSchema server;
        ui16 grpc = server.GetPort();

        TString location = TStringBuilder() << "localhost:" << grpc;

        auto connection = NYdb::TDriver(TDriverConfig().SetEndpoint(location));

        NYdb::NTable::TTableClient client(connection);
        auto session = client.GetSession().ExtractValueSync().GetSession();

        {
            auto result = session.ExecuteSchemeQuery(R"(
                CREATE TABLE `/Root/TestAllColumnsColumnTable` (
                    Shard Uint64 NOT NULL,
                    App Utf8 NOT NULL,
                    Timestamp Int64 NOT NULL,
                    HttpCode Uint32,
                    Message Utf8,
                    PRIMARY KEY (Shard, App, Timestamp)
                )
                WITH (
                    STORE = COLUMN
                )
            )").ExtractValueSync();

            UNIT_ASSERT_EQUAL(result.IsTransportError(), false);
            UNIT_ASSERT_EQUAL(result.GetStatus(), EStatus::SUCCESS);
        }

        {
            TValueBuilder rows;
            rows.BeginList();
                rows.AddListItem()
                    .BeginStruct()
                        .AddMember("Shard").Uint64(42)
                        .AddMember("App").Utf8("app")
                        .AddMember("Timestamp").Int64(1)
                        // Missing HttpCode and Message columns
                    .EndStruct();
            rows.EndList();

            auto res = client.BulkUpsert("/Root/TestAllColumnsColumnTable", rows.Build()).GetValueSync();
            Cerr << res.GetIssues().ToString() << Endl;
            UNIT_ASSERT_STRING_CONTAINS(res.GetIssues().ToString(), "All columns are required during BulkUpsert");
            UNIT_ASSERT_EQUAL(res.GetStatus(), EStatus::SCHEME_ERROR);
        }

        {
            TValueBuilder rows;
            rows.BeginList();
                rows.AddListItem()
                    .BeginStruct()
                        .AddMember("Shard").Uint64(42)
                        .AddMember("App").Utf8("app")
                        .AddMember("Timestamp").Int64(1)
                        .AddMember("HttpCode").Uint32(200)
                        .AddMember("Message").Utf8("test")
                    .EndStruct();
            rows.EndList();

            auto res = client.BulkUpsert("/Root/TestAllColumnsColumnTable", rows.Build()).GetValueSync();
            Cerr << res.GetStatus() << Endl;
            UNIT_ASSERT_EQUAL(res.GetStatus(), EStatus::SUCCESS);
        }
    }
}
