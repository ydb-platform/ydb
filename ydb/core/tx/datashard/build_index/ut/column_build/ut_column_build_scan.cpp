#include <ydb/core/base/blobstorage.h>
#include <ydb/core/base/counters.h>
#include <ydb/core/protos/generated_column.pb.h>
#include <ydb/core/testlib/actors/block_events.h>
#include <ydb/core/tx/datashard/ut_common/column_build_test.h>
#include <ydb/library/generated_columns/row_program.h>

#include <yql/essentials/minikql/mkql_program_builder.h>
#include <yql/essentials/parser/pg_wrapper/interface/type_desc.h>
#include <yql/essentials/public/decimal/yql_decimal.h>

namespace NKikimr {
namespace {

using namespace Tests;
using NDataShard::NTest::TColumnBuildTest;
using TWrite = NKikimrDataEvents::TEvWrite;
using TUpload = TEvDataShard::TEvUploadRowsRequest;

class TColumnBuildScanTest : public TColumnBuildTest {
public:
    using TColumnBuildTest::TColumnBuildTest;

    THolder<TEvDataShard::TEvBuildIndexCreateRequest> MakeDefaultScan(ui64 round, const TRowVersion& snapshot) {
        auto request = MakeHolder<TEvDataShard::TEvBuildIndexCreateRequest>();
        auto& record = request->Record;
        record.SetId(BuildId);
        record.SetTabletId(GetShardId());
        record.SetOwnerId(TableId.PathId.OwnerId);
        record.SetPathId(TableId.PathId.LocalPathId);
        record.SetDatabaseName("/Root");
        record.SetTargetName("/Root/Table");
        record.SetSeqNoGeneration(1);
        record.SetSeqNoRound(round);
        record.SetSnapshotStep(snapshot.Step);
        record.SetSnapshotTxId(snapshot.TxId);
        FirstShard().GetUserTables().at(TableId.PathId.LocalPathId)->Range.Serialize(*record.MutableKeyRange());

        auto* column = record.MutableColumnBuildSettings()->add_column();
        column->SetColumnName("value");
        auto* literal = column->mutable_default_from_literal();
        literal->mutable_type()->set_type_id(Ydb::Type::UINT32);
        literal->mutable_value()->set_uint32_value(555);
        return request;
    }

    NKikimrTxDataShard::TEvBuildIndexProgressResponse SendAndWait(
        THolder<TEvDataShard::TEvBuildIndexCreateRequest> request, TActorId sender = {})
    {
        const auto buildId = request->Record.GetId();
        const auto round = request->Record.GetSeqNoRound();
        std::optional<NKikimrTxDataShard::TEvBuildIndexProgressResponse> response;
        auto observe = Runtime.AddObserver<TEvDataShard::TEvBuildIndexProgressResponse>([&](const auto& event) {
            const auto& record = event->Get()->Record;
            if (record.GetId() == buildId && record.GetRequestSeqNoRound() == round
                && record.GetStatus() != NKikimrIndexBuilder::IN_PROGRESS)
            {
                response = record;
            }
        });
        Runtime.SendToPipe(GetShardId(), sender ? sender : Runtime.AllocateEdgeActor(), request.Release(), 0, GetPipeConfigWithRetries());
        Runtime.WaitFor("column scan response", [&] { return response.has_value(); }, TDuration::Seconds(10));
        return *response;
    }

    NKikimrTxDataShard::TEvBuildIndexProgressResponse WaitTerminalResponse() {
        auto& scans = FirstShard().GetBuildIndexScanManager().GetScans();
        Runtime.WaitFor("persisted column scan result", [&] {
            const auto* info = scans.FindPtr(BuildId);
            return info && info->ResponseType == static_cast<ui32>(NDataShard::EBuildIndexEventType::SecondaryIndexResponseFinal);
        }, TDuration::Seconds(10));

        NKikimrTxDataShard::TEvBuildIndexProgressResponse response;
        UNIT_ASSERT(response.ParseFromString(scans.at(BuildId).FinalProgressRecordSerialized));
        return response;
    }

};

class TGeneratedColumnScanTest : public TColumnBuildScanTest {
public:
    explicit TGeneratedColumnScanTest(bool seedRow = true)
        : TColumnBuildScanTest(TShardedTableOptions().Columns({
            {"key", "Uint32", true, false},
            {"value", "Uint32", false, false},
            {"a", "Uint32", false, false},
            {"b", "Uint32", false, false},
        }), MakeExpression())
    {
        if (!seedRow) {
            return;
        }

        auto request = MakeWriteRequest(std::nullopt, TWrite::MODE_IMMEDIATE, TWrite::TOperation::OPERATION_UPSERT,
            GetTableId(), std::vector<ui32>{1, 3, 4},
            std::vector<TCell>{TCell::Make<ui32>(100), TCell::Make<ui32>(7), TCell::Make<ui32>(11)});
        const auto writer = Runtime.AllocateEdgeActor();
        Runtime.SendToPipe(GetShardId(), writer, request.release(), 0, GetPipeConfigWithRetries());
        WaitForWriteCompleted(Runtime, writer);
    }

    THolder<TEvDataShard::TEvBuildIndexCreateRequest> MakeScan(ui64 round = 1,
        const TVector<TString>& dependencies = {"key", "a"})
    {
        auto request = MakeHolder<TEvDataShard::TEvBuildIndexCreateRequest>();
        auto& record = request->Record;
        record.SetId(BuildId);
        record.SetTabletId(GetShardId());
        record.SetOwnerId(GetTableId().PathId.OwnerId);
        record.SetPathId(GetTableId().PathId.LocalPathId);
        record.SetDatabaseName("/Root");
        record.SetTargetName("/Root/Table");
        record.SetSeqNoGeneration(1);
        record.SetSeqNoRound(round);

        auto* settings = record.MutableColumnBuildSettings();
        settings->SetBuildIndexId(BuildId);
        auto* column = settings->add_column();
        column->SetColumnId(2);
        column->SetColumnName("value");
        column->mutable_default_from_literal()->mutable_type()->set_type_id(Ydb::Type::UINT32);
        *column->mutable_default_from_expression() = MakeExpression();
        column->mutable_default_from_expression()->ClearDependencyColumnNames();

        NMiniKQL::TScopedAlloc alloc(__LOCATION__);
        NMiniKQL::TTypeEnvironment types(alloc);
        NMiniKQL::TProgramBuilder builder(types, *Runtime.GetAppData().FunctionRegistry);
        NMiniKQL::TStructTypeBuilder rowType(types);
        for (const auto& name : dependencies) {
            column->mutable_default_from_expression()->AddDependencyColumnNames(name);
            rowType.Add(name, builder.NewOptionalType(builder.NewDataType(NUdf::EDataSlot::Uint32)));
        }
        const auto row = builder.Arg(rowType.Build());
        column->SetGeneratedProgram(NGeneratedColumns::SerializeRowProgram(row,
            builder.Sub(builder.Member(row, dependencies[0]), builder.Member(row, dependencies[1])), types));
        return request;
    }

private:
    static NKikimrSchemeOp::TDefaultExpressionColumnDescription MakeExpression() {
        NKikimrSchemeOp::TDefaultExpressionColumnDescription expression;
        expression.SetStored(true);
        expression.SetExprText("key - a");
        expression.AddDependencyColumnNames("key");
        expression.AddDependencyColumnNames("a");
        return expression;
    }
};

TString MakeIncrementProgram(TTestActorRuntime& runtime) {
    NMiniKQL::TScopedAlloc alloc(__LOCATION__);
    NMiniKQL::TTypeEnvironment types(alloc);
    NMiniKQL::TProgramBuilder builder(types, *runtime.GetAppData().FunctionRegistry);
    NMiniKQL::TStructTypeBuilder rowType(types);
    rowType.Add("a", builder.NewOptionalType(builder.NewDataType(NUdf::EDataSlot::Uint32)));
    const auto row = builder.Arg(rowType.Build());
    const auto value = builder.Add(builder.Member(row, "a"), builder.NewOptional(builder.NewDataLiteral<ui32>(1)));
    return NGeneratedColumns::SerializeRowProgram(row, value, types);
}

void CheckGeneratedKeyBackfill(const TString& keyType, const TVector<TString>& keys, bool composite) {
    NKikimrConfig::TFeatureFlags flags;
    if (keyType.StartsWith("pg")) {
        flags.SetEnableTablePgTypes(true);
        flags.SetDisablePgCompatibility(false);
    }
    NKikimrSchemeOp::TDefaultExpressionColumnDescription expression;
    expression.SetStored(true);
    expression.SetExprText("a + 1");
    expression.AddDependencyColumnNames("a");
    auto columns = TShardedTableOptions::DefaultColumns();
    columns[0].Type = keyType;
    columns.push_back({"a", "Uint32", false, false});
    if (composite) {
        columns.push_back({"part", "Uint32", true, false});
    }
    TColumnBuildScanTest test(TShardedTableOptions().Columns(columns), expression, flags);
    if (keyType.StartsWith("pg")) {
        const auto& column = test.FirstShard().GetUserTables().at(test.GetTableId().PathId.LocalPathId)->Columns.at(1);
        UNIT_ASSERT(!column.TypeMod.empty());
        UNIT_ASSERT(NPg::TypeDescNeedsCoercion(column.Type.GetPgTypeDesc()));
    }

    using TKey = std::pair<TString, ui32>;
    using TRows = TMap<TKey, std::pair<ui32, ui32>>;
    TRows expected;
    std::vector<TCell> cells;
    for (size_t i = 0; i < keys.size(); ++i) {
        const ui32 input = 10 * (i + 1);
        const ui32 part = i + 1;
        cells.emplace_back(keys[i].data(), keys[i].size());
        if (composite) {
            cells.push_back(TCell::Make(part));
        }
        cells.push_back(TCell::Make(input));
        expected[{keys[i], composite ? part : 0}] = {input, input + 1};
    }
    std::vector<ui32> writeColumns = {1};
    if (composite) {
        writeColumns.push_back(4);
    }
    writeColumns.push_back(3);
    auto write = MakeWriteRequest(std::nullopt, TWrite::MODE_IMMEDIATE, TWrite::TOperation::OPERATION_UPSERT,
        test.GetTableId(), writeColumns, cells);
    const auto writer = test.Runtime.AllocateEdgeActor();
    test.Runtime.SendToPipe(test.GetShardId(), writer, write.release(), 0, GetPipeConfigWithRetries());
    WaitForWriteCompleted(test.Runtime, writer);

    auto request = test.MakeDefaultScan(1, TRowVersion::Max());
    auto* settings = request->Record.MutableColumnBuildSettings();
    settings->SetBuildIndexId(42);
    auto* column = settings->mutable_column(0);
    column->SetColumnId(2);
    *column->mutable_default_from_expression() = expression;
    column->SetGeneratedProgram(MakeIncrementProgram(test.Runtime));
    const auto response = test.SendAndWait(std::move(request));
    UNIT_ASSERT_VALUES_EQUAL_C(response.GetStatus(), NKikimrIndexBuilder::DONE, response.DebugString());
    UNIT_ASSERT_VALUES_EQUAL(response.GetMeteringStats().GetUploadRows(), keys.size());

    test.PublishColumnForReads();
    TVector<ui32> readColumns = {1, 2, 3};
    if (composite) {
        readColumns.push_back(4);
    }
    const auto rows = test.ReadRows({}, readColumns);
    TRows actual;
    for (size_t i = 0; i < rows->GetRowsCount(); ++i) {
        const auto values = rows->GetCells(i);
        UNIT_ASSERT_VALUES_EQUAL(values.size(), readColumns.size());
        UNIT_ASSERT(!values[0].IsNull());
        const auto key = TString(values[0].Data(), values[0].Size());
        const ui32 part = composite ? values[3].AsValue<ui32>() : 0;
        actual[{key, part}] = {values[2].AsValue<ui32>(), values[1].AsValue<ui32>()};
    }
    UNIT_ASSERT_C(actual == expected, rows->Record.DebugString());
}

} // namespace

Y_UNIT_TEST_SUITE(TTxDataShardColumnBuildScan) {
    Y_UNIT_TEST_TWIN(GeneratedScanPreservesPgKeyTypeMod, CompositeKey) {
        TVector<TString> keys;
        const auto* type = NPg::TypeDescFromPgTypeName("pgvarchar");
        for (const TString& key : {TString("alpha"), TString(CompositeKey ? "alpha" : "beta"), TString("gamma")}) {
            auto binary = NPg::PgNativeBinaryFromNativeText(key, type);
            UNIT_ASSERT_C(!binary.Error, binary.Error.GetOrElse(""));
            keys.push_back(std::move(binary.Str));
        }
        CheckGeneratedKeyBackfill("pgvarchar:10", keys, CompositeKey);
    }

    Y_UNIT_TEST(EmptyGeneratedScanReportsZeroMetering) {
        TGeneratedColumnScanTest test(/*seedRow=*/false);
        test.SendAndWait(test.MakeScan());
        const auto response = test.WaitTerminalResponse();
        UNIT_ASSERT_VALUES_EQUAL_C(response.GetStatus(), NKikimrIndexBuilder::DONE, response.DebugString());
        UNIT_ASSERT_C(response.HasMeteringStats(), response.DebugString());
        UNIT_ASSERT(!response.HasLastKeyAck());

        const auto& metering = response.GetMeteringStats();
        UNIT_ASSERT_VALUES_EQUAL(metering.GetReadRows(), 0u);
        UNIT_ASSERT_VALUES_EQUAL(metering.GetReadBytes(), 0u);
        UNIT_ASSERT_VALUES_EQUAL(metering.GetUploadRows(), 0u);
        UNIT_ASSERT_VALUES_EQUAL(metering.GetUploadBytes(), 0u);
    }

    Y_UNIT_TEST(EmptyDefaultScanOmitsMetering) {
        TColumnBuildScanTest test;
        test.SendAndWait(test.MakeDefaultScan(1, test.TakeSnapshot()));
        const auto response = test.WaitTerminalResponse();
        UNIT_ASSERT_VALUES_EQUAL_C(response.GetStatus(), NKikimrIndexBuilder::DONE, response.DebugString());
        UNIT_ASSERT_C(!response.HasMeteringStats(), response.DebugString());
        UNIT_ASSERT(!response.HasLastKeyAck());
    }

    Y_UNIT_TEST(GeneratedTerminalReportsCumulativeMeteringWhenProgressIsLost) {
        NKikimrSchemeOp::TDefaultExpressionColumnDescription expression;
        expression.SetStored(true);
        expression.SetExprText("LENGTH(payload)");
        expression.AddDependencyColumnNames("payload");
        TColumnBuildScanTest test(TShardedTableOptions().Columns({
            {"key", "Uint32", true, false},
            {"value", "Uint32", false, false},
            {"payload", "String", false, false},
        }), expression);

        auto& runtime = test.Runtime;
        const auto client = runtime.AllocateEdgeActor();
        const TString payload(4096, 'x');
        const TCell dependency(payload.data(), payload.size());
        constexpr ui32 rowCount = 3;
        for (ui32 key = 1; key <= rowCount; ++key) {
            auto write = MakeWriteRequest(std::nullopt, TWrite::MODE_IMMEDIATE, TWrite::TOperation::OPERATION_UPSERT,
                test.GetTableId(), std::vector<ui32>{1, 3}, std::vector<TCell>{TCell::Make(key), dependency});
            runtime.SendToPipe(test.GetShardId(), client, write.release(), 0, GetPipeConfigWithRetries());
            WaitForWriteCompleted(runtime, client);
        }

        auto request = test.MakeDefaultScan(1, TRowVersion::Max());
        auto& settings = *request->Record.MutableColumnBuildSettings();
        settings.SetBuildIndexId(test.BuildId);
        auto& column = *settings.mutable_column(0);
        column.SetColumnId(2);
        *column.mutable_default_from_expression() = expression;
        {
            NMiniKQL::TScopedAlloc alloc(__LOCATION__);
            NMiniKQL::TTypeEnvironment types(alloc);
            NMiniKQL::TProgramBuilder builder(types, *runtime.GetAppData().FunctionRegistry);
            NMiniKQL::TStructTypeBuilder rowType(types);
            rowType.Add("payload", builder.NewOptionalType(builder.NewDataType(NUdf::EDataSlot::String)));
            const auto row = builder.Arg(rowType.Build());
            column.SetGeneratedProgram(NGeneratedColumns::SerializeRowProgram(row, builder.Size(builder.Member(row, "payload")), types));
        }
        request->Record.MutableScanSettings()->SetMaxBatchRows(1);

        const auto bufferBytes = GetServiceCounters(runtime.GetAppData().Counters, "tablets")
            ->GetSubgroup("subsystem", "generated_column_backfill")->GetCounter("UploadBufferBytes");
        TBlockEvents<TUpload> uploads(runtime);
        TBlockEvents<TEvDataShard::TEvBuildIndexProgressResponse> progress(runtime, [](const auto& event) {
            const auto& record = event->Get()->Record;
            return record.GetId() == TColumnBuildTest::BuildId && record.GetStatus() == NKikimrIndexBuilder::IN_PROGRESS;
        });
        runtime.SendToPipe(test.GetShardId(), client, request.Release(), 0, GetPipeConfigWithRetries());
        runtime.WaitFor("first upload waiting for delivery", [&] { return !uploads.empty(); }, TDuration::Seconds(10));
        const auto bufferedBytes = bufferBytes->Val();
        uploads.Stop().Unblock();

        // The receiver only gets the terminal reply, after both uploads succeed.
        const auto response = test.WaitTerminalResponse();
        UNIT_ASSERT_VALUES_EQUAL_C(response.GetStatus(), NKikimrIndexBuilder::DONE, response.DebugString());
        UNIT_ASSERT_VALUES_EQUAL(progress.size(), 2u);
        UNIT_ASSERT_C(response.HasMeteringStats(), response.DebugString());
        UNIT_ASSERT_VALUES_EQUAL(response.GetLastKeyAck(), TSerializedCellVec::Serialize({TCell::Make(rowCount)}));

        const auto keyBytes = TSerializedCellVec::SerializedSize({TCell::Make(rowCount)});
        const auto uploadBytesPerRow = keyBytes + TSerializedCellVec::SerializedSize({TCell::Make<ui32>(payload.size())});
        const auto& metering = response.GetMeteringStats();
        UNIT_ASSERT_VALUES_EQUAL(metering.GetReadRows(), rowCount);
        UNIT_ASSERT_VALUES_EQUAL(metering.GetReadBytes(), rowCount * (keyBytes + TSerializedCellVec::SerializedSize({dependency})));
        UNIT_ASSERT_VALUES_EQUAL(metering.GetUploadRows(), rowCount);
        UNIT_ASSERT_VALUES_EQUAL(metering.GetUploadBytes(), rowCount * uploadBytesPerRow);
        UNIT_ASSERT_GE(bufferedBytes, static_cast<i64>(2 * uploadBytesPerRow));
        UNIT_ASSERT_VALUES_EQUAL(bufferBytes->Val(), 0);
    }

    Y_UNIT_TEST(GeneratedScanPreservesDecimalKey) {
        TVector<TString> keys;
        for (const TString& key : {TString("-1.25"), TString("2.50"), TString("3.75")}) {
            const auto value = NYql::NDecimal::FromString(key, 22, 9);
            UNIT_ASSERT(NYql::NDecimal::IsNormal(value));
            keys.emplace_back(reinterpret_cast<const char*>(&value), sizeof(value));
        }
        CheckGeneratedKeyBackfill("Decimal", keys, false);
    }

    Y_UNIT_TEST_TWIN(GeneratedScanRejectsWrongOwner, Completed) {
        constexpr ui64 buildId = TGeneratedColumnScanTest::BuildId;
        TGeneratedColumnScanTest test;
        auto& runtime = test.Runtime;
        const auto client = runtime.AllocateEdgeActor();
        ui32 uploadCount = 0;
        auto observeUploads = runtime.AddObserver<TUpload>([&](const auto&) { ++uploadCount; });
        auto rejectWrongOwner = [&](ui64 round) {
            auto request = test.MakeScan(round);
            request->Record.SetOwnerId(test.GetTableId().PathId.OwnerId + 1);
            const auto response = test.SendAndWait(std::move(request));
            UNIT_ASSERT_VALUES_EQUAL_C(response.GetStatus(), NKikimrIndexBuilder::BAD_REQUEST, response.DebugString());
            UNIT_ASSERT_VALUES_EQUAL(response.IssuesSize(), 1);
            UNIT_ASSERT_STRING_CONTAINS(response.GetIssues(0).message(), "owner");
        };

        rejectWrongOwner(1);
        UNIT_ASSERT_VALUES_EQUAL(uploadCount, 0u);
        UNIT_ASSERT(!test.FirstShard().GetScanManager().Get(buildId));
        UNIT_ASSERT(!test.FirstShard().GetBuildIndexScanManager().GetScans().contains(buildId));
        test.ExpectRows({{100, std::nullopt}});

        TBlockEvents<TUpload> uploads(runtime);
        runtime.SendToPipe(test.GetShardId(), client, test.MakeScan().Release(), 0, GetPipeConfigWithRetries());
        runtime.WaitFor("correct-owner scan upload", [&] { return uploads.size() == 1; }, TDuration::Seconds(10));
        TString terminal;
        if (Completed) {
            uploads.Unblock();
            runtime.WaitFor("correct-owner terminal response persisted", [&] {
                return test.FirstShard().GetBuildIndexScanManager().GetScans().at(buildId).ResponseType
                    == static_cast<ui32>(NDataShard::EBuildIndexEventType::SecondaryIndexResponseFinal);
            }, TDuration::Seconds(10));
            terminal = test.WaitTerminalResponse().SerializeAsString();
        }

        const auto before = uploadCount;
        for (ui64 round : {0, 1, 2}) {
            rejectWrongOwner(round);
            UNIT_ASSERT_VALUES_EQUAL(uploadCount, before);
            UNIT_ASSERT_VALUES_EQUAL(test.FirstShard().GetScanManager().Get(buildId)->SeqNo.Round, 1u);
            const auto& durable = test.FirstShard().GetBuildIndexScanManager().GetScans().at(buildId);
            UNIT_ASSERT_VALUES_EQUAL(durable.SeqNoRound, 1u);
            if (Completed) {
                UNIT_ASSERT_VALUES_EQUAL(durable.FinalProgressRecordSerialized, terminal);
            }
        }

        uploads.Stop().Unblock();
        const auto response = test.WaitTerminalResponse();
        UNIT_ASSERT_VALUES_EQUAL_C(response.GetStatus(), NKikimrIndexBuilder::DONE, response.DebugString());
        test.ExpectRows({{100, 93}});
        test.RestartShard();
        UNIT_ASSERT_VALUES_EQUAL(test.WaitTerminalResponse().SerializeAsString(), response.SerializeAsString());
    }

    Y_UNIT_TEST_TWIN(GeneratedScanRejectsMixedColumnBuilds, ExpressionFirst) {
        TGeneratedColumnScanTest test;
        auto request = test.MakeScan();
        auto* settings = request->Record.MutableColumnBuildSettings();
        settings->mutable_column(0)->mutable_default_from_literal()->mutable_value()->set_uint32_value(777);

        auto* literal = settings->add_column();
        literal->SetColumnId(4);
        literal->SetColumnName("b");
        literal->mutable_default_from_literal()->mutable_type()->set_type_id(Ydb::Type::UINT32);
        literal->mutable_default_from_literal()->mutable_value()->set_uint32_value(999);

        if (!ExpressionFirst) {
            settings->mutable_column()->SwapElements(0, 1);
        }

        // A valid snapshot lets a misclassified request reach the ordinary scan.
        const auto snapshot = test.TakeSnapshot();
        request->Record.SetSnapshotStep(snapshot.Step);
        request->Record.SetSnapshotTxId(snapshot.TxId);

        ui32 uploads = 0;
        auto observeUploads = test.Runtime.AddObserver<TUpload>([&](const auto&) {
            ++uploads;
        });

        const auto response = test.SendAndWait(std::move(request));

        UNIT_ASSERT_VALUES_EQUAL_C(response.GetStatus(), NKikimrIndexBuilder::BAD_REQUEST, response.DebugString());
        UNIT_ASSERT_STRING_CONTAINS(response.DebugString(), "Generated-column builds require exactly one column");
        UNIT_ASSERT_VALUES_EQUAL(uploads, 0u);
        UNIT_ASSERT(!test.FirstShard().GetScanManager().Get(TGeneratedColumnScanTest::BuildId));
        test.ExpectRows({{100, std::nullopt}});
    }

    Y_UNIT_TEST_TWIN(GeneratedScanRejectsChangedDependencies, Reordered) {
        TGeneratedColumnScanTest test;
        ui32 uploads = 0;
        auto observeUploads = test.Runtime.AddObserver<TUpload>([&](const auto& event) {
            uploads += event->Get()->Record.HasFillIfUnset();
        });

        const auto response = test.SendAndWait(test.MakeScan(1,
            Reordered ? TVector<TString>{"a", "key"} : TVector<TString>{"key", "b"}));

        UNIT_ASSERT_VALUES_EQUAL_C(response.GetStatus(), NKikimrIndexBuilder::BAD_REQUEST, response.DebugString());
        UNIT_ASSERT_STRING_CONTAINS(response.DebugString(), "dependencies");
        UNIT_ASSERT_VALUES_EQUAL(uploads, 0u);
        UNIT_ASSERT(!test.FirstShard().GetScanManager().Get(TGeneratedColumnScanTest::BuildId));

        const auto correct = test.SendAndWait(test.MakeScan());
        UNIT_ASSERT_VALUES_EQUAL_C(correct.GetStatus(), NKikimrIndexBuilder::DONE, correct.DebugString());
        UNIT_ASSERT_VALUES_EQUAL(uploads, 1u);
        test.ExpectRows({{100, 93}});
    }

    Y_UNIT_TEST_TWIN(RejectedGeneratedRoundPreservesScanAndTerminal, PreparationError) {
        TGeneratedColumnScanTest test;
        auto& runtime = test.Runtime;
        const auto client = runtime.AllocateEdgeActor();
        auto& shard = test.FirstShard();

        TBlockEvents<TUpload> uploads(runtime, [](const auto& event) {
            return event->Get()->Record.HasFillIfUnset();
        });
        runtime.SendToPipe(test.GetShardId(), client, test.MakeScan().Release(), 0, GetPipeConfigWithRetries());
        runtime.WaitFor("original generated scan upload", [&] { return !uploads.empty(); }, TDuration::Seconds(10));
        UNIT_ASSERT_VALUES_EQUAL(uploads.size(), 1u);

        auto rejectReplacement = [&](ui64 round) {
            auto request = test.MakeScan(round);
            auto* column = request->Record.MutableColumnBuildSettings()->mutable_column(0);

            auto& config = *runtime.GetAppData().DataShardConfig.MutableGeneratedColumnBuild();
            const auto maxProgramBytes = config.GetMaxProgramBytes();
            if (PreparationError) {
                config.SetMaxProgramBytes(1);
            } else {
                column->SetColumnId(3);
                column->SetColumnName("a");
            }

            const auto response = test.SendAndWait(std::move(request));
            config.SetMaxProgramBytes(maxProgramBytes);

            UNIT_ASSERT_VALUES_EQUAL_C(response.GetStatus(),
                PreparationError ? NKikimrIndexBuilder::BUILD_ERROR : NKikimrIndexBuilder::BAD_REQUEST,
                response.DebugString());
        };

        rejectReplacement(2);

        const auto* active = shard.GetScanManager().Get(TGeneratedColumnScanTest::BuildId);
        UNIT_ASSERT(active);
        UNIT_ASSERT_VALUES_EQUAL(active->SeqNo.Round, 1u);
        const auto& durable = shard.GetBuildIndexScanManager().GetScans().at(TGeneratedColumnScanTest::BuildId);
        UNIT_ASSERT_VALUES_EQUAL(durable.SeqNoRound, 1u);

        UNIT_ASSERT_VALUES_EQUAL(uploads.size(), 1u);
        uploads.Stop().Unblock();
        runtime.WaitFor("original terminal response persisted", [&] {
            const auto& info = shard.GetBuildIndexScanManager().GetScans().at(TGeneratedColumnScanTest::BuildId);
            return info.ResponseType == static_cast<ui32>(NDataShard::EBuildIndexEventType::SecondaryIndexResponseFinal);
        }, TDuration::Seconds(10));

        const auto terminal = shard.GetBuildIndexScanManager().GetScans()
            .at(TGeneratedColumnScanTest::BuildId).FinalProgressRecordSerialized;
        const auto replay = test.WaitTerminalResponse();

        UNIT_ASSERT_VALUES_EQUAL(replay.GetStatus(), NKikimrIndexBuilder::DONE);
        UNIT_ASSERT_VALUES_EQUAL(replay.GetRequestSeqNoRound(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(replay.GetLastKeyAck(), TSerializedCellVec::Serialize({TCell::Make<ui32>(100)}));
        UNIT_ASSERT_VALUES_EQUAL(replay.GetMeteringStats().GetUploadRows(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(replay.SerializeAsString(), terminal);

        // Rejection must also preserve an already retained terminal response.
        rejectReplacement(2);
        UNIT_ASSERT_VALUES_EQUAL(test.WaitTerminalResponse().SerializeAsString(), terminal);
        // Complete a read transaction before rebooting past the pending terminal commit.
        test.ExpectRows({{100, 93}});
        test.RestartShard();
        UNIT_ASSERT_VALUES_EQUAL(test.WaitTerminalResponse().SerializeAsString(), terminal);
        test.ExpectRows({{100, 93}});

        const auto replacement = test.SendAndWait(test.MakeScan(3));
        UNIT_ASSERT_VALUES_EQUAL_C(replacement.GetStatus(), NKikimrIndexBuilder::DONE, replacement.DebugString());
        UNIT_ASSERT_VALUES_EQUAL(replacement.GetRequestSeqNoRound(), 3u);
        test.ExpectRows({{100, 93}});
    }

    Y_UNIT_TEST(GeneratedStorageAbortPersistsAcknowledgedProgress) {
        TGeneratedColumnScanTest test;
        test.InsertKeys({101, 102, 103});

        auto& runtime = test.Runtime;
        const auto client = runtime.AllocateEdgeActor();
        const auto schemeShard = ResolveTablet(runtime, test.GetTableId().PathId.OwnerId);
        TActorId scanDriver;
        auto scanStarts = runtime.AddObserver<TEvents::TEvBootstrap>([&](const auto& event) {
            if (runtime.FindActorName(event->GetRecipientRewrite()) == "TABLET_OPS_HOST_A") {
                scanDriver = event->GetRecipientRewrite();
            }
        });
        TBlockEvents<TUpload> uploads(runtime, [](const auto& event) {
            return event->Get()->Record.HasFillIfUnset();
        });
        TBlockEvents<TEvDataShard::TEvBuildIndexProgressResponse> progress(runtime, [](const auto& event) {
            const auto& record = event->Get()->Record;
            return record.GetId() == TGeneratedColumnScanTest::BuildId && record.GetStatus() == NKikimrIndexBuilder::IN_PROGRESS;
        });
        bool abortCommitted = false;
        auto forwardedAbort = runtime.AddObserver<TEvDataShard::TEvBuildIndexProgressResponse>([&](const auto& event) {
            const auto& record = event->Get()->Record;
            if (event->GetRecipientRewrite() == schemeShard && record.GetId() == TGeneratedColumnScanTest::BuildId
                && record.GetStatus() == NKikimrIndexBuilder::ABORTED)
            {
                abortCommitted = true;
            }
        });

        auto request = test.MakeScan();
        request->Record.MutableScanSettings()->SetMaxBatchRows(1);
        runtime.SendToPipe(test.GetShardId(), client, request.Release(), 0, GetPipeConfigWithRetries());
        runtime.WaitFor("first upload", [&] { return !uploads.empty(); }, TDuration::Seconds(10));
        UNIT_ASSERT(scanDriver);
        scanStarts.Remove();
        uploads.Unblock(1);
        runtime.WaitFor("acknowledged first batch", [&] { return !progress.empty(); }, TDuration::Seconds(10));

        const auto acknowledged = progress.front()->Get()->Record;
        UNIT_ASSERT(acknowledged.HasLastKeyAck());
        UNIT_ASSERT(acknowledged.HasMeteringStats());
        UNIT_ASSERT_VALUES_EQUAL(acknowledged.GetMeteringStats().GetUploadRows(), 2u);
        UNIT_ASSERT_VALUES_EQUAL(acknowledged.GetMeteringStats().GetReadRows(), 2u);

        // Keep the remaining upload blocked so the scan is live when storage fails.
        runtime.Send(new IEventHandle(scanDriver, client, new TEvBlobStorage::TEvGetResult(NKikimrProto::ERROR, 0, 0)), 0, true);
        runtime.WaitFor("committed abort forwarded to SchemeShard", [&] { return abortCommitted; }, TDuration::Seconds(10));
        const auto aborted = test.WaitTerminalResponse();
        UNIT_ASSERT_VALUES_EQUAL_C(aborted.GetStatus(), NKikimrIndexBuilder::ABORTED, aborted.DebugString());
        UNIT_ASSERT_VALUES_EQUAL(aborted.GetLastKeyAck(), acknowledged.GetLastKeyAck());
        UNIT_ASSERT(aborted.HasMeteringStats());
        UNIT_ASSERT_VALUES_EQUAL(aborted.GetMeteringStats().SerializeAsString(), acknowledged.GetMeteringStats().SerializeAsString());

        test.RestartShard();
        UNIT_ASSERT_VALUES_EQUAL(test.WaitTerminalResponse().SerializeAsString(), aborted.SerializeAsString());
    }

    Y_UNIT_TEST_TWIN(RawStoredValuesSurviveGeneratedBackfill, BeforeAcknowledgement) {
        TGeneratedColumnScanTest test;
        auto& runtime = test.Runtime;
        const auto client = runtime.AllocateEdgeActor();
        TBlockEvents<TUpload> uploads(runtime, [](const auto& event) {
            return event->Get()->Record.HasFillIfUnset();
        });
        runtime.SendToPipe(test.GetShardId(), client, test.MakeScan().Release(), 0, GetPipeConfigWithRetries());
        runtime.WaitFor("generated result awaiting upload", [&] { return uploads.size() == 1; }, TDuration::Seconds(10));
        if (!BeforeAcknowledgement) {
            uploads.Stop().Unblock();
            test.WaitTerminalResponse();
        }

        auto rawUpload = [&](bool provideGeneratedValue) {
            auto request = MakeHolder<TUpload>();
            auto& record = request->Record;
            record.SetTableId(test.GetTableId().PathId.LocalPathId);
            record.MutableRowScheme()->AddKeyColumnIds(1);
            record.AddRows()->SetKeyColumns(TSerializedCellVec::Serialize({TCell::Make<ui32>(100)}));
            if (provideGeneratedValue) {
                record.MutableRowScheme()->AddValueColumnIds(2);
            }
            record.MutableRowScheme()->AddValueColumnIds(3);
            record.MutableRows(0)->SetValueColumns(provideGeneratedValue
                ? TSerializedCellVec::Serialize({TCell::Make<ui32>(123), TCell::Make<ui32>(20)})
                : TSerializedCellVec::Serialize({TCell::Make<ui32>(20)}));
            runtime.SendToPipe(test.GetShardId(), client, request.Release(), 0, GetPipeConfigWithRetries());
            const auto response = runtime.GrabEdgeEventRethrow<TEvDataShard::TEvUploadRowsResponse>(client);
            return response->Get()->Record.GetStatus();
        };

        UNIT_ASSERT_VALUES_EQUAL(rawUpload(false), ui32(NKikimrTxDataShard::TError::SCHEME_ERROR));
        UNIT_ASSERT_VALUES_EQUAL(rawUpload(true), ui32(NKikimrTxDataShard::TError::OK));
        uploads.Stop().Unblock();
        const auto response = test.WaitTerminalResponse();
        UNIT_ASSERT_VALUES_EQUAL_C(response.GetStatus(), NKikimrIndexBuilder::DONE, response.DebugString());
        test.ExpectRows({{100, 123}});
        const auto rows = test.ReadRows({}, {1, 3});
        UNIT_ASSERT_VALUES_EQUAL(rows->GetRowsCount(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(rows->GetCells(0)[1].AsValue<ui32>(), 20u);
    }

}

} // namespace NKikimr
