#include "column_build_test.h"

#include <ydb/core/base/blobstorage.h>
#include <ydb/core/protos/generated_column.pb.h>
#include <ydb/core/protos/set_column_constraint.pb.h>
#include <ydb/core/tablet/resource_broker.h>
#include <ydb/core/tablet_flat/flat_executor_counters.h>
#include <ydb/core/testlib/actors/block_events.h>
#include <ydb/core/tx/scheme_board/events.h>
#include <ydb/core/tx/scheme_cache/scheme_cache.h>
#include <ydb/core/tx/schemeshard/schemeshard.h>
#include <ydb/library/actors/core/mon.h>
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
using TScanRequest = TEvDataShard::TEvBuildIndexCreateRequest;
using TScanProgress = TEvDataShard::TEvBuildIndexProgressResponse;
using TSchemeTx = NKikimrTxDataShard::TFlatSchemeTransaction;
using TSchemeResult = NKikimrTxDataShard::TEvProposeTransactionResult;

template <bool Finalize>
auto& MutableGeneratedBuild(TSchemeTx& tx) {
    if constexpr (Finalize) {
        return *tx.MutableFinalizeBuildGeneratedColumn();
    } else {
        return *tx.MutableInitiateBuildGeneratedColumn();
    }
}

NKikimrSchemeOp::TColumnDescription& AddUint32Column(TSchemeTx& tx, ui32 id, const TString& name) {
    auto& column = *tx.MutableAlterTable()->AddColumns();
    column.SetId(id);
    column.SetName(name);
    column.SetTypeId(NScheme::NTypeIds::Uint32);
    column.SetFamily(0);
    return column;
}

class TColumnBuildScanTest : public TColumnBuildTest {
public:
    using TColumnBuildTest::TColumnBuildTest;
    using TColumnBuildTest::Server;

    THolder<TScanRequest> MakeDefaultScan(ui64 round, const TRowVersion& snapshot) {
        auto request = MakeScanWithRange(round);
        request->Record.SetSnapshotStep(snapshot.Step);
        request->Record.SetSnapshotTxId(snapshot.TxId);
        auto* column = request->Record.MutableColumnBuildSettings()->add_column();
        column->SetColumnName("value");
        auto* literal = column->mutable_default_from_literal();
        literal->mutable_type()->set_type_id(Ydb::Type::UINT32);
        literal->mutable_value()->set_uint32_value(555);
        return request;
    }

    THolder<TScanRequest> MakeGeneratedScanWithRange(
        const NKikimrSchemeOp::TDefaultExpressionColumnDescription& expression, TString program)
    {
        auto request = MakeScanWithRange(1);
        AddGeneratedColumn(*request, expression)->SetGeneratedProgram(std::move(program));
        return request;
    }

    void SendScan(THolder<TScanRequest> request, const TActorId& sender) {
        Runtime.SendToPipe(GetShardId(), sender, request.Release(), 0, GetPipeConfigWithRetries());
    }

    NDataShard::TUserTable::TCPtr Table() {
        return FirstShard().GetUserTables().at(TableId.PathId.LocalPathId);
    }

    TSchemeTx MakeGeneratedBuildTx(bool finalize, ui32 columnId = ValueColumn) {
        auto tx = MakeSchemeTx();
        const auto fill = [&](auto& build) {
            SetBuildTable(build);
            build.SetBuildIndexId(BuildId);
            build.AddBuildColumnIds(columnId);
        };
        if (finalize) {
            fill(*tx.MutableFinalizeBuildGeneratedColumn());
        } else {
            fill(*tx.MutableInitiateBuildGeneratedColumn());
        }
        return tx;
    }

    TSchemeTx MakeSnapshotInitiateTx() {
        auto tx = MakeSchemeTx();
        SetBuildTable(*tx.MutableInitiateBuildIndex());
        return tx;
    }

    TSchemeTx MakeSnapshotFinalizeTx(const TRowVersion& snapshot, ui64 buildId) {
        auto tx = MakeSchemeTx();
        auto& finalize = *tx.MutableFinalizeBuildIndex();
        SetBuildTable(finalize);
        finalize.SetBuildIndexId(buildId);
        finalize.SetSnapshotStep(snapshot.Step);
        finalize.SetSnapshotTxId(snapshot.TxId);
        return tx;
    }

    TSchemeTx MakeAlterTx(std::initializer_list<ui32> drops = {}) {
        auto tx = MakeSchemeTx();
        const auto table = Table();
        auto& alter = *tx.MutableAlterTable();
        TableId.PathId.ToProto(alter.MutablePathId());
        alter.SetName(table->Name);
        alter.SetTableSchemaVersion(table->GetTableSchemaVersion() + 1);
        for (ui32 id : drops) {
            auto& target = *alter.AddDropColumns();
            target.SetId(id);
            target.SetName(table->Columns.at(id).Name);
        }
        return tx;
    }

    TSchemeTx MakeHiddenAddTx(ui32 id, const TString& name = "generated") {
        auto tx = MakeAlterTx();
        auto& column = AddUint32Column(tx, id, name);
        column.SetIsBuildInProgress(true);
        auto& expr = *column.MutableDefaultFromExpression();
        expr.SetStored(true);
        expr.SetExprText("key");
        expr.AddDependencyColumnNames("key");
        return tx;
    }

    void UpdateSchemeCacheForUpload() {
        // Direct DataShard schema transactions bypass SchemeShard and its cache updates.
        auto request = MakeHolder<NSchemeShard::TEvSchemeShard::TEvDescribeScheme>("/Root/Table");
        request->Record.MutableOptions()->SetReturnPartitioningInfo(true);
        Runtime.SendToPipe(TableId.PathId.OwnerId, Writer, request.Release());
        const auto reply = Runtime.GrabEdgeEventRethrow<NSchemeShard::TEvSchemeShard::TEvDescribeSchemeResult>(
            Writer, TDuration::Seconds(10));
        UNIT_ASSERT_C(reply, "Missing table description for /Root/Table");
        auto description = reply->Get()->GetRecord();
        UNIT_ASSERT_VALUES_EQUAL(description.GetStatus(), NKikimrScheme::StatusSuccess);

        auto& path = *description.MutablePathDescription();
        const auto table = Table();
        table->GetSchema(*path.MutableTable());
        path.MutableSelf()->MutableVersion()->SetTableSchemaVersion(table->GetTableSchemaVersion());
        Runtime.Send(MakeSchemeCacheID(), Writer,
            new TSchemeBoardEvents::TEvNotifyUpdate("/Root/Table", TableId.PathId, std::move(description)));
    }

    auto WaitSchemeResult(ui64 txId) {
        auto reply = Runtime.GrabEdgeEventRethrow<TEvDataShard::TEvProposeTransactionResult>(Writer, TDuration::Seconds(10));
        UNIT_ASSERT_C(reply, "Missing response to scheme transaction " << txId);
        UNIT_ASSERT_VALUES_EQUAL_C(reply->Get()->GetTxId(), txId, reply->Get()->Record.DebugString());
        return reply;
    }

    auto ProposeSchemeTx(ui64 txId, const TSchemeTx& tx) {
        Runtime.SendToPipe(GetShardId(), Writer, new TEvDataShard::TEvProposeTransaction(
            NKikimrTxDataShard::TX_KIND_SCHEME, TableId.PathId.OwnerId, Writer, txId, tx.SerializeAsString(),
            NKikimrSubDomains::TProcessingParams()), 0, GetPipeConfigWithRetries());
        return WaitSchemeResult(txId);
    }

    TSchemeResult PrepareSchemeTx(ui64 txId, const TSchemeTx& tx) {
        auto reply = ProposeSchemeTx(txId, tx);
        UNIT_ASSERT_C(reply->Get()->IsPrepared(), reply->Get()->Record.DebugString());
        return std::move(reply->Get()->Record);
    }

    void ExpectSchemeError(ui64 txId, const TSchemeTx& tx, NKikimrTxDataShard::TError::EKind kind,
        std::optional<NDataShard::TSchemeOpSeqNo> expectedSeqNo = std::nullopt)
    {
        const auto seqNo = expectedSeqNo ? *expectedSeqNo : FirstShard().GetLastSchemeOpSeqNo();
        const auto rejected = ProposeSchemeTx(txId, tx);
        const auto& result = rejected->Get()->Record;
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), TSchemeResult::ERROR, result.DebugString());
        UNIT_ASSERT_VALUES_EQUAL_C(result.ErrorSize(), 1, result.DebugString());
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetError(0).GetKind(), kind, result.DebugString());
        UNIT_ASSERT(FirstShard().GetLastSchemeOpSeqNo() == seqNo);
    }

    void ExpectSchemeChanged(ui64 txId, const TSchemeTx& tx,
        std::optional<NDataShard::TSchemeOpSeqNo> expectedSeqNo = std::nullopt)
    {
        ExpectSchemeError(txId, tx, NKikimrTxDataShard::TError::SCHEME_CHANGED, expectedSeqNo);
    }

    void PlanSchemeTx(ui64 txId, const TSchemeResult& prepared) {
        UNIT_ASSERT(prepared.DomainCoordinatorsSize());
        SendProposeToCoordinator(Runtime, Writer, {GetShardId()}, {
            .TxId = txId,
            .Coordinator = prepared.GetDomainCoordinators(0),
            .MinStep = prepared.GetMinStep(),
            .MaxStep = prepared.GetMaxStep(),
        });
    }

    ui64 WaitSchemeTx(ui64 txId) {
        const auto completed = WaitSchemeResult(txId);
        UNIT_ASSERT_C(completed->Get()->IsComplete(), completed->Get()->Record.DebugString());
        return completed->Get()->Record.GetStep();
    }

    ui64 ExecuteSchemeTx(ui64 txId, const TSchemeTx& tx) {
        PlanSchemeTx(txId, PrepareSchemeTx(txId, tx));
        return WaitSchemeTx(txId);
    }

    NKikimrTxDataShard::TEvBuildIndexProgressResponse SendAndWait(THolder<TScanRequest> request, TActorId recipient = {}) {
        const auto buildId = request->Record.GetId();
        const auto round = request->Record.GetSeqNoRound();
        std::optional<NKikimrTxDataShard::TEvBuildIndexProgressResponse> response;
        auto observe = Runtime.AddObserver<TScanProgress>([&](const auto& event) {
            const auto& record = event->Get()->Record;
            if ((!recipient || event->GetRecipientRewrite() == recipient)
                && record.GetId() == buildId && record.GetRequestSeqNoRound() == round
                && record.GetStatus() != NKikimrIndexBuilder::IN_PROGRESS)
            {
                response = record;
            }
        });
        SendScan(std::move(request), Runtime.AllocateEdgeActor());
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

protected:
    THolder<TScanRequest> MakeScanRequest(ui64 round) {
        auto request = MakeHolder<TScanRequest>();
        auto& record = request->Record;
        record.SetId(BuildId);
        record.SetTabletId(GetShardId());
        record.SetOwnerId(TableId.PathId.OwnerId);
        record.SetPathId(TableId.PathId.LocalPathId);
        record.SetDatabaseName("/Root");
        record.SetTargetName("/Root/Table");
        record.SetSeqNoGeneration(1);
        record.SetSeqNoRound(round);
        return request;
    }

    NKikimrIndexBuilder::TColumnBuildSetting* AddGeneratedColumn(
        TScanRequest& request, const NKikimrSchemeOp::TDefaultExpressionColumnDescription& expression)
    {
        auto* settings = request.Record.MutableColumnBuildSettings();
        settings->SetBuildIndexId(BuildId);
        auto* column = settings->add_column();
        column->SetColumnId(ValueColumn);
        column->SetColumnName("value");
        // The uploader reads the result type from this field.
        column->mutable_default_from_literal()->mutable_type()->set_type_id(Ydb::Type::UINT32);
        *column->mutable_default_from_expression() = expression;
        return column;
    }

private:
    void SetBuildTable(auto& build) {
        TableId.PathId.ToProto(build.MutablePathId());
        build.SetTableSchemaVersion(Table()->GetTableSchemaVersion() + 1);
    }

    TSchemeTx MakeSchemeTx() {
        const auto seqNo = FirstShard().GetLastSchemeOpSeqNo();
        TSchemeTx tx;
        tx.MutableSeqNo()->SetGeneration(seqNo.Generation);
        tx.MutableSeqNo()->SetRound(seqNo.Round + 1);
        return tx;
    }

    THolder<TScanRequest> MakeScanWithRange(ui64 round) {
        auto request = MakeScanRequest(round);
        Table()->Range.Serialize(*request->Record.MutableKeyRange());
        return request;
    }
};

class TGeneratedColumnScanTest : public TColumnBuildScanTest {
public:
    explicit TGeneratedColumnScanTest(bool seedRow = true, bool preassignBuildId = true)
        : TColumnBuildScanTest(TShardedTableOptions().Columns({
            {"key", "Uint32", true, false},
            {"value", "Uint32", false, false},
            {"a", "Uint32", false, false},
            {"b", "Uint32", false, false},
        }), MakeExpression({"key", "a"}), {}, preassignBuildId ? BuildId : 0)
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

    THolder<TScanRequest> MakeScan(ui64 round = 1, const TVector<TString>& dependencies = {"key", "a"}) {
        auto request = MakeScanRequest(round);
        auto* column = AddGeneratedColumn(*request, MakeExpression(dependencies));

        NMiniKQL::TScopedAlloc alloc(__LOCATION__);
        NMiniKQL::TTypeEnvironment types(alloc);
        NMiniKQL::TProgramBuilder builder(types, *Runtime.GetAppData().FunctionRegistry);
        NMiniKQL::TStructTypeBuilder rowType(types);
        for (const auto& name : dependencies) {
            rowType.Add(name, builder.NewOptionalType(builder.NewDataType(NUdf::EDataSlot::Uint32)));
        }
        const auto row = builder.Arg(rowType.Build());
        column->SetGeneratedProgram(NGeneratedColumns::SerializeRowProgram(row,
            builder.Sub(builder.Member(row, dependencies[0]), builder.Member(row, dependencies[1])), types));
        return request;
    }

    NKikimrTxDataShard::TEvBuildIndexProgressResponse RunScanAndWaitForTerminalReport() {
        const auto schemeShard = ResolveTablet(Runtime, GetTableId().PathId.OwnerId);
        auto terminal = SendAndWait(MakeScan(), schemeShard);
        UNIT_ASSERT_VALUES_EQUAL_C(terminal.GetStatus(), NKikimrIndexBuilder::DONE, terminal.DebugString());
        return terminal;
    }

private:
    static NKikimrSchemeOp::TDefaultExpressionColumnDescription MakeExpression(const TVector<TString>& dependencies) {
        NKikimrSchemeOp::TDefaultExpressionColumnDescription expression;
        expression.SetStored(true);
        expression.SetExprText("key - a");
        for (const auto& name : dependencies) {
            expression.AddDependencyColumnNames(name);
        }
        return expression;
    }
};

class TQueuedColumnValidation {
    using TEvResourceBroker = NResourceBroker::TEvResourceBroker;

public:
    static constexpr ui64 ValidationId = TColumnBuildTest::BuildId + 1;

    explicit TQueuedColumnValidation(TColumnBuildScanTest& test)
        : Test(test)
        , Sender(test.Runtime.AllocateEdgeActor())
        , Allocations(test.Runtime, [this](const auto& event) {
            return Executor && event->GetRecipientRewrite() == Executor && event->Get()->TaskId == TaskId;
        })
    {
        auto submit = Test.Runtime.AddObserver<TEvResourceBroker::TEvSubmitTask>([&](const auto& event) {
            if (event->Get()->Task.Type == "build_index" && event->Get()->Task.TabletId == Test.GetShardId()) {
                Executor = event->Sender;
                TaskId = event->Get()->Task.TaskId;
            }
        });
        const auto pathId = Test.GetTableId().PathId;
        auto validation = MakeHolder<TEvDataShard::TEvValidateRowConditionRequest>();
        validation->Record.SetId(ValidationId);
        validation->Record.SetTabletId(Test.GetShardId());
        validation->Record.SetOwnerId(pathId.OwnerId);
        validation->Record.SetPathId(pathId.LocalPathId);
        validation->Record.AddNotNullColumns("a");
        Test.Runtime.SendToPipe(Test.GetShardId(), Sender, validation.Release(), 0, GetPipeConfigWithRetries());
        Test.Runtime.WaitFor("constraint validation waiting for CPU", [&] { return !Allocations.empty(); }, TDuration::Seconds(10));
        const auto* scan = Test.FirstShard().GetScanManager().Find(ValidationId);
        UNIT_ASSERT(scan);
        ScanIds = scan->ScanIds;
    }

    void ExpectDone() {
        const auto* scan = Test.FirstShard().GetScanManager().Find(ValidationId);
        UNIT_ASSERT(scan);
        UNIT_ASSERT_VALUES_EQUAL(scan->ScanIds, ScanIds);
        Allocations.Stop().Unblock();
        const auto validated = Test.Runtime.GrabEdgeEventRethrow<TEvDataShard::TEvValidateRowConditionResponse>(Sender, TDuration::Seconds(10));
        UNIT_ASSERT(validated);
        UNIT_ASSERT_VALUES_EQUAL(validated->Get()->Record.GetStatus(), NKikimrSetColumnConstraint::EValidateStatus::DONE);
        UNIT_ASSERT(validated->Get()->Record.GetIsValid());
        UNIT_ASSERT(!Test.FirstShard().GetScanManager().Find(ValidationId));
    }

private:
    TColumnBuildScanTest& Test;
    TActorId Sender;
    TActorId Executor;
    ui64 TaskId = 0;
    TBlockEvents<TEvResourceBroker::TEvResourceAllocated> Allocations;
    NDataShard::TScanRecord::TScanIds ScanIds;
};

TString MakeIncrementProgram(TTestActorRuntime& runtime, TStringBuf input) {
    NMiniKQL::TScopedAlloc alloc(__LOCATION__);
    NMiniKQL::TTypeEnvironment types(alloc);
    NMiniKQL::TProgramBuilder builder(types, *runtime.GetAppData().FunctionRegistry);
    NMiniKQL::TStructTypeBuilder rowType(types);
    rowType.Add(input, builder.NewOptionalType(builder.NewDataType(NUdf::EDataSlot::Uint32)));
    const auto row = builder.Arg(rowType.Build());
    const auto value = builder.Add(builder.Member(row, input), builder.NewOptional(builder.NewDataLiteral<ui32>(1)));
    return NGeneratedColumns::SerializeRowProgram(row, value, types);
}

TString MakePayloadLengthProgram(TTestActorRuntime& runtime) {
    NMiniKQL::TScopedAlloc alloc(__LOCATION__);
    NMiniKQL::TTypeEnvironment types(alloc);
    NMiniKQL::TProgramBuilder builder(types, *runtime.GetAppData().FunctionRegistry);
    NMiniKQL::TStructTypeBuilder rowType(types);
    rowType.Add("payload", builder.NewOptionalType(builder.NewDataType(NUdf::EDataSlot::String)));
    const auto row = builder.Arg(rowType.Build());
    return NGeneratedColumns::SerializeRowProgram(row, builder.Size(builder.Member(row, "payload")), types);
}

bool IsColumnBuildProgress(const TScanProgress::TPtr& event) {
    const auto& record = event->Get()->Record;
    return record.GetId() == TColumnBuildTest::BuildId && record.GetStatus() == NKikimrIndexBuilder::IN_PROGRESS;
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

    auto request = test.MakeGeneratedScanWithRange(expression, MakeIncrementProgram(test.Runtime, "a"));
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
    Y_UNIT_TEST(GeneratedColumnBuildLifecycle) {
        TColumnBuildScanTest test(TShardedTableOptions().Columns({{"key", "Uint32", true, false}}));
        test.InsertKeys({1, 7, 42});

        constexpr ui32 columnId = 2;
        auto add = test.MakeHiddenAddTx(columnId, "value");
        auto& expression = *add.MutableAlterTable()->MutableColumns(0)->MutableDefaultFromExpression();
        expression.SetExprText("key + 1");
        const auto addId = test.BuildId + 1;
        test.ExecuteSchemeTx(addId, add);
        UNIT_ASSERT(test.Table()->Columns.at(columnId).IsBuildingStoredColumn());
        UNIT_ASSERT_VALUES_EQUAL(test.Table()->Columns.at(columnId).BuildIndexId, 0u);

        test.ExecuteSchemeTx(addId + 1, test.MakeGeneratedBuildTx(/*finalize=*/false, columnId));
        UNIT_ASSERT(test.Table()->Columns.at(columnId).MatchesActiveBuild(test.BuildId));

        test.UpdateSchemeCacheForUpload();
        auto request = test.MakeGeneratedScanWithRange(expression, MakeIncrementProgram(test.Runtime, "key"));
        const auto schemeShard = ResolveTablet(test.Runtime, test.GetTableId().PathId.OwnerId);
        const auto response = test.SendAndWait(std::move(request), schemeShard);
        UNIT_ASSERT_VALUES_EQUAL_C(response.GetStatus(), NKikimrIndexBuilder::DONE, response.DebugString());
        UNIT_ASSERT_VALUES_EQUAL(response.GetMeteringStats().GetUploadRows(), 3u);

        test.ExecuteSchemeTx(addId + 2, test.MakeGeneratedBuildTx(/*finalize=*/true, columnId));
        test.RestartShard();
        const auto table = test.Table();
        const auto& column = table->Columns.at(columnId);
        UNIT_ASSERT(column.IsStoredGenerated);
        UNIT_ASSERT(!column.IsBuildInProgress);
        UNIT_ASSERT_VALUES_EQUAL(column.BuildIndexId, 0u);
        UNIT_ASSERT(!test.FirstShard().GetBuildIndexScanManager().GetScans().contains(test.BuildId));
        test.ExpectRows({{1, 2}, {7, 8}, {42, 43}});
    }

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

    Y_UNIT_TEST(DefaultScanReportsLegacyProgressAndStoresValues) {
        TColumnBuildScanTest test;
        test.InsertKeys({1, 2});

        TBlockEvents<TScanProgress> progress(test.Runtime, IsColumnBuildProgress);
        const auto response = test.SendAndWait(test.MakeDefaultScan(1, test.TakeSnapshot()));
        UNIT_ASSERT_VALUES_EQUAL_C(response.GetStatus(), NKikimrIndexBuilder::DONE, response.DebugString());
        UNIT_ASSERT_C(!response.HasMeteringStats(), response.DebugString());

        UNIT_ASSERT_VALUES_EQUAL(progress.size(), 1u);
        const auto& batch = progress.front()->Get()->Record;
        const auto lastKey = TCell::Make<ui32>(2);
        const auto bytesPerRow = TSerializedCellVec::SerializedSize({lastKey})
            + TSerializedCellVec::SerializedSize({TCell::Make<ui32>(555)});
        UNIT_ASSERT_VALUES_EQUAL(batch.GetRowsDelta(), 2u);
        UNIT_ASSERT_VALUES_EQUAL(batch.GetBytesDelta(), 2 * bytesPerRow);
        UNIT_ASSERT_VALUES_EQUAL(batch.GetLastKeyAck(), TSerializedCellVec::Serialize({lastKey}));
        UNIT_ASSERT_C(!batch.HasMeteringStats(), batch.DebugString());

        test.PublishColumnForReads();
        const auto rows = test.ReadRows();
        UNIT_ASSERT_VALUES_EQUAL(rows->GetRowsCount(), 2u);
        for (ui32 key = 1; key <= 2; ++key) {
            const auto cells = rows->GetCells(key - 1);
            UNIT_ASSERT_VALUES_EQUAL(cells[0].AsValue<ui32>(), key);
            UNIT_ASSERT_VALUES_EQUAL(cells[1].AsValue<ui32>(), 555u);
        }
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

        auto request = test.MakeGeneratedScanWithRange(expression, MakePayloadLengthProgram(runtime));
        request->Record.MutableScanSettings()->SetMaxBatchRows(1);

        // Only the terminal response should reach the receiver.
        TBlockEvents<TScanProgress> progress(runtime, IsColumnBuildProgress);
        test.SendScan(std::move(request), client);

        const auto response = test.WaitTerminalResponse();
        UNIT_ASSERT_VALUES_EQUAL_C(response.GetStatus(), NKikimrIndexBuilder::DONE, response.DebugString());
        UNIT_ASSERT_VALUES_EQUAL(progress.size(), 2u);
        UNIT_ASSERT_VALUES_EQUAL(response.GetLastKeyAck(), TSerializedCellVec::Serialize({TCell::Make(rowCount)}));

        const auto keyBytes = TSerializedCellVec::SerializedSize({TCell::Make(rowCount)});
        const auto readBytesPerRow = sizeof(ui32) + payload.size();
        const auto uploadBytesPerRow = keyBytes + TSerializedCellVec::SerializedSize({TCell::Make<ui32>(payload.size())});
        const auto checkMetering = [&](const auto& record, ui64 rows) {
            UNIT_ASSERT_C(record.HasMeteringStats(), record.DebugString());
            const auto& metering = record.GetMeteringStats();
            UNIT_ASSERT_VALUES_EQUAL(metering.GetReadRows(), rows);
            UNIT_ASSERT_VALUES_EQUAL(metering.GetReadBytes(), rows * readBytesPerRow);
            UNIT_ASSERT_VALUES_EQUAL(metering.GetUploadRows(), rows);
            UNIT_ASSERT_VALUES_EQUAL(metering.GetUploadBytes(), rows * uploadBytesPerRow);
        };

        const auto& firstProgress = progress[0]->Get()->Record;
        UNIT_ASSERT_VALUES_EQUAL(firstProgress.GetRowsDelta(), 2u);
        UNIT_ASSERT_VALUES_EQUAL(firstProgress.GetBytesDelta(), 2 * uploadBytesPerRow);
        checkMetering(firstProgress, 2);

        const auto& secondProgress = progress[1]->Get()->Record;
        UNIT_ASSERT_VALUES_EQUAL(secondProgress.GetRowsDelta(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(secondProgress.GetBytesDelta(), uploadBytesPerRow);
        checkMetering(secondProgress, 3);

        checkMetering(response, rowCount);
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
        test.SendScan(test.MakeScan(), client);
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
        // Give the expression column a value so the ordinary scan would accept it.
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
        test.SendScan(test.MakeScan(), client);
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

    Y_UNIT_TEST(GeneratedUploadRetryClearsTransientIssues) {
        TGeneratedColumnScanTest test;
        auto& runtime = test.Runtime;
        const auto client = runtime.AllocateEdgeActor();
        TBlockEvents<TUpload> uploads(runtime, [](const auto& event) {
            return event->Get()->Record.HasFillIfUnset();
        });
        TBlockEvents<TScanProgress> progress(runtime, IsColumnBuildProgress);
        test.SendScan(test.MakeScan(), client);
        runtime.WaitFor("first upload", [&] { return !uploads.empty(); }, TDuration::Seconds(10));
        const auto uploader = uploads.front()->Sender;
        uploads.Stop().clear();
        runtime.Send(new IEventHandle(uploader, client, new TEvPipeCache::TEvDeliveryProblem(test.GetShardId(), false)));

        runtime.WaitFor("successful retry", [&] { return !progress.empty(); }, TDuration::Seconds(10));
        UNIT_ASSERT_VALUES_EQUAL(progress.front()->Get()->Record.IssuesSize(), 0);
        progress.Stop().Unblock();
        const auto terminal = test.WaitTerminalResponse();
        UNIT_ASSERT_VALUES_EQUAL_C(terminal.GetStatus(), NKikimrIndexBuilder::DONE, terminal.DebugString());
        UNIT_ASSERT_VALUES_EQUAL(terminal.IssuesSize(), 0);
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
        TBlockEvents<TScanProgress> progress(runtime, IsColumnBuildProgress);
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
        test.SendScan(std::move(request), client);
        runtime.WaitFor("first upload", [&] { return !uploads.empty(); }, TDuration::Seconds(10));
        UNIT_ASSERT(scanDriver);
        scanStarts.Remove();
        uploads.Unblock(1);
        runtime.WaitFor("acknowledged first batch", [&] { return !progress.empty(); }, TDuration::Seconds(10));

        const auto acknowledged = progress.front()->Get()->Record;
        UNIT_ASSERT_VALUES_EQUAL(acknowledged.GetLastKeyAck(), TSerializedCellVec::Serialize({TCell::Make<ui32>(101)}));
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

    Y_UNIT_TEST_TWIN(PreparedGeneratedBuildRetryKeepsPayload, Finalize) {
        TGeneratedColumnScanTest test(/*seedRow=*/Finalize, /*preassignBuildId=*/Finalize);
        if (Finalize) {
            test.RunScanAndWaitForTerminalReport();
        }
        auto& runtime = test.Runtime;
        const auto table = test.Table();
        const auto tags = NDataShard::GetAllTags(*table);
        const auto columnId = tags.at("value");
        const auto version = table->GetTableSchemaVersion() + 1;
        const auto seqNo = test.FirstShard().GetLastSchemeOpSeqNo();
        constexpr ui64 buildId = TGeneratedColumnScanTest::BuildId;
        constexpr ui64 txId = buildId + 1;
        UNIT_ASSERT_VALUES_EQUAL(table->Columns.at(columnId).BuildIndexId, Finalize ? buildId : 0u);

        auto tx = test.MakeGeneratedBuildTx(Finalize);
        const auto prepared = test.PrepareSchemeTx(txId, tx);
        test.RestartShard();

        auto duplicate = test.MakeGeneratedBuildTx(Finalize);
        MutableGeneratedBuild<Finalize>(duplicate).AddBuildColumnIds(columnId);
        test.ExpectSchemeChanged(txId, duplicate);
        const auto current = test.Table();
        UNIT_ASSERT_VALUES_EQUAL(current->GetTableSchemaVersion(), version - 1);
        UNIT_ASSERT(current->Columns.at(columnId).IsBuildInProgress);
        UNIT_ASSERT_VALUES_EQUAL(current->Columns.at(columnId).BuildIndexId, Finalize ? buildId : 0u);
        if (Finalize) {
            UNIT_ASSERT(test.FirstShard().GetBuildIndexScanManager().GetScans().contains(buildId));
        }

        tx.MutableSeqNo()->SetRound(seqNo.Round + 2);
        const auto result = test.PrepareSchemeTx(txId, tx);
        UNIT_ASSERT_VALUES_EQUAL(result.GetMinStep(), prepared.GetMinStep());
        UNIT_ASSERT_VALUES_EQUAL(result.GetMaxStep(), prepared.GetMaxStep());
        UNIT_ASSERT(test.FirstShard().GetLastSchemeOpSeqNo() == NDataShard::TSchemeOpSeqNo(tx.GetSeqNo()));

        auto changed = tx;
        changed.MutableSeqNo()->SetRound(seqNo.Round + 3);
        auto& changedBuild = MutableGeneratedBuild<Finalize>(changed);
        changedBuild.SetBuildColumnIds(0, tags.at("b"));
        test.ExpectSchemeChanged(txId, changed);
        changedBuild.SetBuildColumnIds(0, columnId);
        changedBuild.SetBuildIndexId(buildId + 1);
        test.ExpectSchemeChanged(txId, changed);
        test.ExpectSchemeChanged(txId, test.MakeAlterTx({columnId}));

        TBlockEvents<IEventHandle> progress(runtime, [&](const auto& event) {
            if (event->GetTypeRewrite() != EventSpaceBegin(TKikimrEvents::ES_PRIVATE)) { // EvProgressTransaction
                return false;
            }
            const auto* shard = dynamic_cast<NDataShard::TDataShard*>(runtime.FindActor(event->GetRecipientRewrite()));
            return shard && shard->TabletID() == test.GetShardId();
        });
        ui64 planStep = 0;
        bool planPersisted = false;
        auto plan = runtime.AddObserver<TEvTxProcessing::TEvPlanStep>([&](const auto& event) {
            const auto& record = event->Get()->Record;
            if (record.GetTabletID() == test.GetShardId()
                && AnyOf(record.GetTransactions(), [txId](const auto& tx) { return tx.GetTxId() == txId; }))
            {
                planStep = record.GetStep();
            }
        });
        auto accepted = runtime.AddObserver<TEvTxProcessing::TEvPlanStepAccepted>([&](const auto& event) {
            const auto& record = event->Get()->Record;
            planPersisted |= planStep && record.GetTabletId() == test.GetShardId() && record.GetStep() == planStep;
        });
        const auto& planningShard = test.FirstShard();
        UNIT_ASSERT_VALUES_EQUAL(planningShard.TxPlanWaiting(), 1u);
        test.PlanSchemeTx(txId, result);
        runtime.WaitFor("planned generated build waiting to execute", [&] {
            return planPersisted && !progress.empty() && planningShard.TxPlanWaiting() == 0 && planningShard.TxPlanned() == 1;
        }, TDuration::Seconds(10));

        progress.clear();
        test.RestartShard();
        auto& restored = test.FirstShard();
        UNIT_ASSERT_VALUES_EQUAL(restored.TxPlanned(), 1u);
        const auto* schemaOp = restored.FindSchemaTx(txId);
        UNIT_ASSERT(schemaOp && !schemaOp->Done);
        UNIT_ASSERT_VALUES_EQUAL(schemaOp->IsInitiateBuildGeneratedColumn(), !Finalize);
        UNIT_ASSERT_VALUES_EQUAL(schemaOp->IsFinalizeBuildGeneratedColumn(), Finalize);

        std::optional<TQueuedColumnValidation> validation;
        if (Finalize) {
            UNIT_ASSERT(restored.GetBuildIndexScanManager().GetScans().contains(buildId));
            validation.emplace(test);
        }

        test.ExpectSchemeChanged(txId + 1, test.MakeAlterTx({columnId}));
        test.ExpectSchemeChanged(txId + 1, test.MakeAlterTx({tags.at("b")}));
        test.ExpectSchemeChanged(txId, test.MakeGeneratedBuildTx(!Finalize));
        tx.MutableSeqNo()->SetRound(seqNo.Round + 3);
        test.PrepareSchemeTx(txId, tx);
        const NDataShard::TSchemeOpSeqNo plannedSeqNo(tx.GetSeqNo());
        UNIT_ASSERT(test.FirstShard().GetLastSchemeOpSeqNo() == plannedSeqNo);
        changed.MutableSeqNo()->SetRound(seqNo.Round + 4);
        test.ExpectSchemeChanged(txId, changed);

        progress.Stop().Unblock();
        UNIT_ASSERT_VALUES_EQUAL(test.WaitSchemeTx(txId), planStep);
        UNIT_ASSERT(test.FirstShard().GetLastSchemeOpSeqNo() == plannedSeqNo);

        const auto checkCompleted = [&] {
            const auto updated = test.Table();
            UNIT_ASSERT_VALUES_EQUAL(updated->GetTableSchemaVersion(), version);
            UNIT_ASSERT_VALUES_EQUAL(updated->Columns.at(columnId).IsBuildInProgress, !Finalize);
            UNIT_ASSERT_VALUES_EQUAL(updated->Columns.at(columnId).BuildIndexId, Finalize ? 0u : buildId);
            if (Finalize) {
                UNIT_ASSERT(!test.FirstShard().GetBuildIndexScanManager().GetScans().contains(buildId));
            }
        };
        checkCompleted();
        if (validation) {
            validation->ExpectDone();
        }
        test.RestartShard();
        checkCompleted();
        test.ExpectSchemeChanged(txId + 1, test.MakeGeneratedBuildTx(Finalize));
        if (Finalize) {
            test.ExpectRows({{100, 93}});
        } else {
            auto wrongScan = test.MakeScan();
            wrongScan->Record.SetId(buildId + 1);
            wrongScan->Record.MutableColumnBuildSettings()->SetBuildIndexId(buildId + 1);
            UNIT_ASSERT_VALUES_EQUAL(test.SendAndWait(std::move(wrongScan)).GetStatus(), NKikimrIndexBuilder::BAD_REQUEST);
            UNIT_ASSERT_VALUES_EQUAL(test.SendAndWait(test.MakeScan()).GetStatus(), NKikimrIndexBuilder::DONE);
        }
    }

    Y_UNIT_TEST(GeneratedInitiateRejectsBuildIdOwnedByDefaultColumn) {
        TColumnBuildScanTest test(1);
        test.ExecuteSchemeTx(test.BuildId + 1, test.MakeHiddenAddTx(10));
        const auto table = test.Table();
        UNIT_ASSERT(table->Columns.at(NDataShard::GetAllTags(*table).at("value")).MatchesActiveBuild(test.BuildId));
        UNIT_ASSERT(table->Columns.at(10).IsStoredGenerated && table->Columns.at(10).IsBuildInProgress);
        test.ExpectSchemeChanged(test.BuildId + 2, test.MakeGeneratedBuildTx(/*finalize=*/false, 10));
    }

    Y_UNIT_TEST(GeneratedInitiateRejectsBuildIdUsedByQueuedValidation) {
        TGeneratedColumnScanTest test(/*seedRow=*/true, /*preassignBuildId=*/false);
        TQueuedColumnValidation validation(test);
        const auto columnId = NDataShard::GetAllTags(*test.Table()).at("value");
        const auto txId = test.BuildId + 2;

        auto initiate = test.MakeGeneratedBuildTx(/*finalize=*/false);
        initiate.MutableInitiateBuildGeneratedColumn()->SetBuildIndexId(TQueuedColumnValidation::ValidationId);
        test.ExpectSchemeChanged(txId, initiate);
        UNIT_ASSERT_VALUES_EQUAL(test.Table()->Columns.at(columnId).BuildIndexId, 0u);

        test.ExecuteSchemeTx(txId, test.MakeGeneratedBuildTx(/*finalize=*/false));
        UNIT_ASSERT(test.Table()->Columns.at(columnId).MatchesActiveBuild(test.BuildId));
        validation.ExpectDone();
    }

    Y_UNIT_TEST(GeneratedInitiateRejectsRestoredIndexProgress) {
        TGeneratedColumnScanTest test(/*seedRow=*/false, /*preassignBuildId=*/false);
        auto& runtime = test.Runtime;
        const auto schemeShard = ResolveTablet(runtime, test.GetTableId().PathId.OwnerId);
        TBlockEvents<TScanProgress> terminal(runtime, [&](const auto& event) {
            return event->GetRecipientRewrite() == schemeShard && event->Get()->Record.GetStatus() == NKikimrIndexBuilder::DONE;
        });
        const auto buildId = AsyncAlterAddIndex(test.Server, "/Root", "/Root/Table", {"by_a", {"a"}});
        runtime.WaitFor("committed index scan report", [&] { return !terminal.empty(); }, TDuration::Seconds(10));
        UNIT_ASSERT_VALUES_EQUAL(terminal.front()->Get()->Record.GetId(), buildId);
        const auto report = terminal.front()->Get()->Record.SerializeAsString();
        terminal.clear();

        // Keep SchemeShard from starting a replacement scan while the restored report awaits delivery.
        TBlockEvents<TScanRequest> retries(runtime);
        test.RestartShard();
        auto& shard = test.FirstShard();
        const auto& scans = shard.GetBuildIndexScanManager().GetScans();
        UNIT_ASSERT(!shard.GetScanManager().Find(buildId));
        UNIT_ASSERT_VALUES_EQUAL(scans.at(buildId).FinalProgressRecordSerialized, report);

        auto initiate = test.MakeGeneratedBuildTx(/*finalize=*/false);
        initiate.MutableInitiateBuildGeneratedColumn()->SetBuildIndexId(buildId);
        test.ExpectSchemeChanged(test.BuildId + 1, initiate);
        UNIT_ASSERT_VALUES_EQUAL(scans.at(buildId).FinalProgressRecordSerialized, report);

        terminal.Stop().Unblock();
        retries.Stop().Unblock();
        WaitTxNotification(test.Server, buildId);
        UNIT_ASSERT(!scans.contains(buildId));
    }

    Y_UNIT_TEST(GeneratedApplyRejectsOwnedOrdinaryColumn) {
        TColumnBuildScanTest test(1);
        const auto table = test.Table();
        const auto& column = table->Columns.at(NDataShard::GetAllTags(*table).at("value"));
        UNIT_ASSERT(column.MatchesActiveBuild(test.BuildId));
        UNIT_ASSERT(!column.IsStoredGenerated);
        test.ExpectSchemeChanged(test.BuildId + 1, test.MakeGeneratedBuildTx(/*finalize=*/true));
    }

    Y_UNIT_TEST_TWIN(DefaultBuildLeavesPendingStoredColumnHidden, NamedSnapshot) {
        TColumnBuildScanTest test(1);
        test.ExecuteSchemeTx(test.BuildId + 1, test.MakeHiddenAddTx(10));
        auto initiate = test.MakeSnapshotInitiateTx();
        if (NamedSnapshot) {
            initiate.MutableInitiateBuildIndex()->SetSnapshotName("Snapshot0");
        }
        const auto txId = test.BuildId + 2;
        const auto step = test.ExecuteSchemeTx(txId, initiate);
        const NDataShard::TSnapshotKey key(test.GetTableId().PathId, step, txId);
        const auto* snapshot = test.FirstShard().GetSnapshotManager().FindAvailable(key);
        UNIT_ASSERT(snapshot);
        UNIT_ASSERT_VALUES_EQUAL(snapshot->Name, NamedSnapshot ? "Snapshot0" : "");

        const auto finalize = test.MakeSnapshotFinalizeTx(TRowVersion(step, txId), test.BuildId);
        test.ExecuteSchemeTx(txId + 1, finalize);
        UNIT_ASSERT(!test.FirstShard().GetSnapshotManager().FindAvailable(key));
        const auto table = test.Table();
        UNIT_ASSERT(!table->Columns.at(NDataShard::GetAllTags(*table).at("value")).IsBuildInProgress);
        UNIT_ASSERT(table->Columns.at(10).IsBuildInProgress);
    }

    Y_UNIT_TEST_TWIN(GeneratedBuildRejectsInvalidIdentity, Finalize) {
        TGeneratedColumnScanTest test(/*seedRow=*/false, /*preassignBuildId=*/Finalize);
        const auto txId = test.BuildId + 1;
        auto tx = test.MakeGeneratedBuildTx(Finalize);
        auto mixed = tx;
        mixed.MergeFrom(test.MakeGeneratedBuildTx(!Finalize));
        test.ExpectSchemeError(txId, mixed, NKikimrTxDataShard::TError::BAD_ARGUMENT);

        tx.SetReadOnly(true);
        test.ExpectSchemeChanged(txId, tx);
        tx.ClearReadOnly();
        tx.MutableReceiveSnapshot();
        test.ExpectSchemeChanged(txId, tx);
        tx.ClearReceiveSnapshot();

        auto& build = MutableGeneratedBuild<Finalize>(tx);
        const auto version = build.GetTableSchemaVersion();
        build.SetTableSchemaVersion(version - 1);
        test.ExpectSchemeChanged(txId, tx);
        build.ClearTableSchemaVersion();
        test.ExpectSchemeChanged(txId, tx);
        build.SetTableSchemaVersion(version);
        if (Finalize) {
            build.SetBuildIndexId(test.BuildId + 1);
            test.ExpectSchemeChanged(txId, tx);
        }
        build.SetBuildIndexId(0);
        test.ExpectSchemeChanged(txId, tx);
        build.ClearBuildIndexId();
        test.ExpectSchemeChanged(txId, tx);
        build.SetBuildIndexId(test.BuildId);
        const auto pathId = test.GetTableId().PathId;
        build.MutablePathId()->SetOwnerId(pathId.OwnerId + 1);
        test.ExpectSchemeChanged(txId, tx);
        TPathId(pathId.OwnerId, pathId.LocalPathId + 1).ToProto(build.MutablePathId());
        test.ExpectSchemeChanged(txId, tx);
        build.ClearPathId();
        test.ExpectSchemeChanged(txId, tx);
        pathId.ToProto(build.MutablePathId());
        build.SetBuildColumnIds(0, NDataShard::GetAllTags(*test.Table()).at("key"));
        test.ExpectSchemeChanged(txId, tx);
    }

    Y_UNIT_TEST_TWIN(GeneratedBuildRejectsInvalidColumnIds, Finalize) {
        TGeneratedColumnScanTest test(/*seedRow=*/Finalize, /*preassignBuildId=*/Finalize);
        constexpr ui32 otherColumnId = 10;
        TString terminal;
        if (Finalize) {
            terminal = test.RunScanAndWaitForTerminalReport().SerializeAsString();
            UNIT_ASSERT_VALUES_EQUAL(test.WaitTerminalResponse().SerializeAsString(), terminal);
        } else {
            test.ExecuteSchemeTx(test.BuildId + 1, test.MakeHiddenAddTx(otherColumnId));
        }
        const auto txId = test.BuildId + 2;
        const auto tags = NDataShard::GetAllTags(*test.Table());
        const auto columnId = tags.at("value");
        const auto tx = test.MakeGeneratedBuildTx(Finalize);
        const auto reject = [&](std::initializer_list<ui32> ids) {
            auto invalid = tx;
            auto& build = MutableGeneratedBuild<Finalize>(invalid);
            build.ClearBuildColumnIds();
            for (ui32 id : ids) {
                build.AddBuildColumnIds(id);
            }
            test.ExpectSchemeChanged(txId, invalid);
            if (Finalize) {
                UNIT_ASSERT_VALUES_EQUAL(test.WaitTerminalResponse().SerializeAsString(), terminal);
            }
        };
        reject({});
        reject({0});
        reject({tags.at("b")});
        reject({columnId, columnId});
        reject({columnId, tags.at("b")});
        if (Finalize) {
            auto wrongOwner = tx;
            wrongOwner.MutableFinalizeBuildGeneratedColumn()->SetBuildIndexId(test.BuildId + 1);
            test.ExpectSchemeChanged(txId, wrongOwner);
            test.RestartShard();
            UNIT_ASSERT_VALUES_EQUAL(test.WaitTerminalResponse().SerializeAsString(), terminal);
            UNIT_ASSERT(test.Table()->Columns.at(columnId).MatchesActiveBuild(test.BuildId));
        } else {
            // Both columns are valid targets on their own.
            reject({columnId, otherColumnId});
        }

        test.ExecuteSchemeTx(txId, tx);
        const auto& column = test.Table()->Columns.at(columnId);
        UNIT_ASSERT_VALUES_EQUAL(column.IsBuildInProgress, !Finalize);
        UNIT_ASSERT_VALUES_EQUAL(column.BuildIndexId, Finalize ? 0u : test.BuildId);
        if (Finalize) {
            UNIT_ASSERT(!test.FirstShard().GetBuildIndexScanManager().GetScans().contains(test.BuildId));
            test.ExpectRows({{100, 93}});
        } else {
            const auto& other = test.Table()->Columns.at(otherColumnId);
            UNIT_ASSERT(other.IsBuildingStoredColumn());
            UNIT_ASSERT_VALUES_EQUAL(other.BuildIndexId, 0u);
        }
    }

    Y_UNIT_TEST_QUAD(PreparedBuildRejectsOperationSwitch, Finalize, GeneratedFirst) {
        TGeneratedColumnScanTest test(/*seedRow=*/false, /*preassignBuildId=*/Finalize);
        const auto txId = test.BuildId + 1;
        const auto snapshot = Finalize ? test.TakeSnapshot() : TRowVersion::Min();
        const auto generated = test.MakeGeneratedBuildTx(Finalize);
        const auto legacy = Finalize
            ? test.MakeSnapshotFinalizeTx(snapshot, test.BuildId + 2)
            : test.MakeSnapshotInitiateTx();
        auto tx = GeneratedFirst ? generated : legacy;
        test.PrepareSchemeTx(txId, tx);
        test.RestartShard();

        const auto round = tx.GetSeqNo().GetRound();
        auto other = GeneratedFirst ? legacy : generated;
        other.MutableSeqNo()->SetRound(round + 2);
        auto mixed = tx;
        mixed.MergeFrom(other);
        test.ExpectSchemeError(txId, mixed, NKikimrTxDataShard::TError::BAD_ARGUMENT);
        test.ExpectSchemeChanged(txId, other);

        // A rejected retry must not advance SeqNo past the valid retry.
        tx.MutableSeqNo()->SetRound(round + 1);
        const auto step = test.ExecuteSchemeTx(txId, tx);
        const auto pathId = test.GetTableId().PathId;
        const auto table = test.Table();
        const auto& column = table->Columns.at(NDataShard::GetAllTags(*table).at("value"));
        const auto& snapshots = test.FirstShard().GetSnapshotManager();
        if (Finalize) {
            const NDataShard::TSnapshotKey key(pathId, snapshot.Step, snapshot.TxId);
            UNIT_ASSERT_VALUES_EQUAL(snapshots.FindAvailable(key) != nullptr, GeneratedFirst);
            UNIT_ASSERT_VALUES_EQUAL(column.IsBuildInProgress, !GeneratedFirst);
        } else {
            const NDataShard::TSnapshotKey key(pathId, step, txId);
            UNIT_ASSERT_VALUES_EQUAL(snapshots.FindAvailable(key) != nullptr, !GeneratedFirst);
            UNIT_ASSERT_VALUES_EQUAL(column.BuildIndexId, GeneratedFirst ? test.BuildId : 0u);
        }
    }

    Y_UNIT_TEST(SnapshotFinalizeRejectsStoredBuildId) {
        TGeneratedColumnScanTest test;
        const auto terminal = test.RunScanAndWaitForTerminalReport();
        const auto pathId = test.GetTableId().PathId;
        const auto txId = test.BuildId + 1;
        const auto snapshot = test.TakeSnapshot();
        const NDataShard::TSnapshotKey snapshotKey(pathId, snapshot.Step, snapshot.TxId);
        UNIT_ASSERT(test.FirstShard().GetSnapshotManager().FindAvailable(snapshotKey));
        auto tx = test.MakeSnapshotFinalizeTx(snapshot, test.BuildId);
        auto& legacy = *tx.MutableFinalizeBuildIndex();
        test.ExpectSchemeChanged(txId, tx);
        pathId.ToProto(legacy.MutableOutcome()->MutableApply()->MutableIndexPathId());
        test.ExpectSchemeChanged(txId, tx);
        TPathId(pathId.OwnerId, pathId.LocalPathId + 100).ToProto(legacy.MutablePathId());
        test.ExpectSchemeChanged(txId, tx);
        pathId.ToProto(legacy.MutablePathId());
        pathId.ToProto(legacy.MutableOutcome()->MutableCancel()->MutableIndexPathId());
        test.ExpectSchemeChanged(txId, tx);
        UNIT_ASSERT(test.FirstShard().GetSnapshotManager().FindAvailable(snapshotKey));
        UNIT_ASSERT_VALUES_EQUAL(test.WaitTerminalResponse().SerializeAsString(), terminal.SerializeAsString());
    }

    Y_UNIT_TEST(SnapshotFinalizePreservesGeneratedScan) {
        TGeneratedColumnScanTest test(/*seedRow=*/true, /*preassignBuildId=*/false);
        const auto snapshotBuildId = test.BuildId + 1;
        const auto snapshotTxId = snapshotBuildId + 1;
        const auto step = test.ExecuteSchemeTx(snapshotTxId, test.MakeSnapshotInitiateTx());
        const NDataShard::TSnapshotKey key(test.GetTableId().PathId, step, snapshotTxId);
        UNIT_ASSERT(test.FirstShard().GetSnapshotManager().FindAvailable(key));

        test.ExecuteSchemeTx(snapshotTxId + 1, test.MakeGeneratedBuildTx(/*finalize=*/false));
        test.UpdateSchemeCacheForUpload();
        const auto terminal = test.RunScanAndWaitForTerminalReport();
        UNIT_ASSERT(test.FirstShard().GetScanManager().Find(test.BuildId));

        const auto finalize = test.MakeSnapshotFinalizeTx(TRowVersion(step, snapshotTxId), snapshotBuildId);
        test.ExecuteSchemeTx(snapshotTxId + 2, finalize);
        UNIT_ASSERT(!test.FirstShard().GetSnapshotManager().FindAvailable(key));
        UNIT_ASSERT(test.FirstShard().GetScanManager().Find(test.BuildId));
        UNIT_ASSERT_VALUES_EQUAL(test.WaitTerminalResponse().SerializeAsString(), terminal.SerializeAsString());

        test.ExecuteSchemeTx(snapshotTxId + 3, test.MakeGeneratedBuildTx(/*finalize=*/true));
        UNIT_ASSERT(!test.FirstShard().GetScanManager().Find(test.BuildId));
        test.ExpectRows({{100, 93}});
    }

    Y_UNIT_TEST(PreparedSnapshotFinalizeRejectsStoredBuildId) {
        TGeneratedColumnScanTest test;
        const auto terminal = test.RunScanAndWaitForTerminalReport();
        const auto snapshot = test.TakeSnapshot();
        const NDataShard::TSnapshotKey key(test.GetTableId().PathId, snapshot.Step, snapshot.TxId);
        const auto txId = test.BuildId + 1;
        const auto snapshotBuildId = test.BuildId + 2;
        auto tx = test.MakeSnapshotFinalizeTx(snapshot, snapshotBuildId);
        auto& finalize = *tx.MutableFinalizeBuildIndex();
        auto& outcome = *finalize.MutableOutcome();
        test.ExpectSchemeChanged(txId, tx);
        outcome.MutableApply();
        test.ExpectSchemeChanged(txId, tx);
        finalize.ClearOutcome();
        test.PrepareSchemeTx(txId, tx);
        test.RestartShard();

        auto retry = test.MakeSnapshotFinalizeTx(snapshot, test.BuildId);
        test.ExpectSchemeChanged(txId, retry);
        UNIT_ASSERT(test.FirstShard().GetSnapshotManager().FindAvailable(key));

        retry.MutableFinalizeBuildIndex()->SetBuildIndexId(snapshotBuildId);
        test.ExecuteSchemeTx(txId, retry);
        UNIT_ASSERT(!test.FirstShard().GetSnapshotManager().FindAvailable(key));
        UNIT_ASSERT_VALUES_EQUAL(test.WaitTerminalResponse().SerializeAsString(), terminal.SerializeAsString());
    }

    Y_UNIT_TEST(GeneratedPublicationRejectsLateRollback) {
        TGeneratedColumnScanTest test(/*seedRow=*/false, /*preassignBuildId=*/false);
        const auto pathId = test.GetTableId().PathId;
        const auto columnId = NDataShard::GetAllTags(*test.Table()).at("value");
        const auto snapshot = test.TakeSnapshot();
        const auto initiateId = test.BuildId + 1;
        TBlockEvents<TEvDataShard::TEvSchemaChangedResult> acks(test.Runtime, [&](const auto& event) {
            return event->Get()->Record.GetTxId() == initiateId;
        });
        const auto step = test.ExecuteSchemeTx(initiateId, test.MakeGeneratedBuildTx(/*finalize=*/false));
        UNIT_ASSERT(step);
        UNIT_ASSERT(!test.FirstShard().GetSnapshotManager().FindAvailable(NDataShard::TSnapshotKey(pathId, step, initiateId)));
        UNIT_ASSERT(test.Table()->Columns.at(columnId).MatchesActiveBuild(test.BuildId));
        test.Runtime.WaitFor("Initiate acknowledgement in flight", [&] { return !acks.empty(); }, TDuration::Seconds(10));
        auto& shard = test.FirstShard();
        const auto* completed = shard.FindSchemaTx(initiateId);
        UNIT_ASSERT(completed && completed->Done);
        UNIT_ASSERT_VALUES_EQUAL(shard.TxInFly(), 0u);
        test.ExpectSchemeChanged(initiateId, test.MakeGeneratedBuildTx(/*finalize=*/true));
        test.ExpectSchemeChanged(initiateId, test.MakeAlterTx({columnId}));
        test.ExpectSchemeChanged(initiateId, test.MakeAlterTx());

        const auto alterId = initiateId + 1;
        completed = shard.FindSchemaTx(initiateId);
        UNIT_ASSERT(completed && completed->Done && completed->IsInitiateBuildGeneratedColumn());
        test.ExecuteSchemeTx(alterId, test.MakeAlterTx());
        UNIT_ASSERT(!shard.FindSchemaTx(initiateId));
        UNIT_ASSERT(!acks.empty());
        acks.Stop().Unblock();

        test.RunScanAndWaitForTerminalReport();
        auto rollback = test.MakeAlterTx({columnId});
        const auto finalizeId = alterId + 1;
        test.ExecuteSchemeTx(finalizeId, test.MakeGeneratedBuildTx(/*finalize=*/true));
        UNIT_ASSERT(!test.FirstShard().GetBuildIndexScanManager().GetScans().contains(test.BuildId));
        UNIT_ASSERT(test.FirstShard().GetSnapshotManager().FindAvailable(NDataShard::TSnapshotKey(pathId, snapshot.Step, snapshot.TxId)));

        const auto dropId = finalizeId + 1;
        auto drop = test.MakeAlterTx({columnId});
        *rollback.MutableSeqNo() = drop.GetSeqNo();
        test.ExpectSchemeChanged(dropId, rollback);

        // A delta without an expression inherits the published STORED expression.
        auto reopen = test.MakeAlterTx();
        auto& column = AddUint32Column(reopen, columnId, "value");
        column.SetIsBuildInProgress(true);
        column.SetBuildIndexId(test.BuildId + 1);
        test.ExpectSchemeChanged(dropId, reopen);
        UNIT_ASSERT(!test.Table()->Columns.at(columnId).IsBuildInProgress);
        UNIT_ASSERT_VALUES_EQUAL(test.Table()->Columns.at(columnId).BuildIndexId, 0u);

        // A fresh DROP of a visible column may still accompany a primary key extension.
        AddUint32Column(drop, 10, "new_key");
        drop.MutableAlterTable()->AddKeyColumnIds(NDataShard::GetAllTags(*test.Table()).at("key"));
        drop.MutableAlterTable()->AddKeyColumnIds(10);
        test.ExecuteSchemeTx(dropId, drop);
        UNIT_ASSERT(!test.Table()->Columns.contains(columnId));
        UNIT_ASSERT(test.Table()->Columns.at(10).IsKey);
    }

    Y_UNIT_TEST_TWIN(StoredColumnDropAfterSchemaVersionReset, Published) {
        TGeneratedColumnScanTest test(/*seedRow=*/false);
        const auto columnId = NDataShard::GetAllTags(*test.Table()).at("value");
        if (Published) {
            test.RunScanAndWaitForTerminalReport();
            test.ExecuteSchemeTx(test.BuildId + 1, test.MakeGeneratedBuildTx(/*finalize=*/true));
        }

        // SchemeShard keeps its version when the local schema version is reset.
        const auto drop = test.MakeAlterTx({columnId});
        const auto version = drop.GetAlterTable().GetTableSchemaVersion();
        UNIT_ASSERT(version > 1);
        const auto sender = test.Runtime.AllocateEdgeActor();
        test.Runtime.SendToPipe(test.GetShardId(), sender,
            new NMon::TEvRemoteHttpInfo("/app?action=reset-schema-version"), 0, GetPipeConfigWithRetries());
        UNIT_ASSERT(test.Runtime.GrabEdgeEventRethrow<NMon::TEvRemoteHttpInfoRes>(sender, TDuration::Seconds(10)));
        test.RestartShard();
        UNIT_ASSERT_VALUES_EQUAL(test.Table()->GetTableSchemaVersion(), 0u);

        const auto txId = test.BuildId + 2;
        auto rollback = drop;
        rollback.MutableAlterTable()->MutableDropColumns(0)->SetBuildIndexId(test.BuildId);
        test.ExpectSchemeChanged(txId, rollback);
        if (!Published) {
            test.ExpectSchemeChanged(txId, drop);
            UNIT_ASSERT(test.Table()->Columns.at(columnId).MatchesActiveBuild(test.BuildId));
            return;
        }

        auto missingVersion = drop;
        missingVersion.MutableAlterTable()->ClearTableSchemaVersion();
        test.ExpectSchemeChanged(txId, missingVersion);
        test.ExecuteSchemeTx(txId, drop);
        UNIT_ASSERT(!test.Table()->Columns.contains(columnId));
        UNIT_ASSERT_VALUES_EQUAL(test.Table()->GetTableSchemaVersion(), version);
    }

    TSchemeTx CheckRejectedWhileCommitting(TColumnBuildScanTest& test, ui64 txId, const TSchemeTx& tx,
        ui64 nextId, const auto& makeNextTx)
    {
        auto& runtime = test.Runtime;
        const auto prepared = test.PrepareSchemeTx(txId, tx);
        const auto shardActor = ResolveTablet(runtime, test.GetShardId());
        auto& shard = test.FirstShard();
        const auto executorId = shard.ExecutorID();
        auto* executor = dynamic_cast<NTabletFlatExecutor::NFlatExecutorSetup::IExecutor*>(runtime.FindActor(executorId));
        UNIT_ASSERT(executor);

        TBlockEvents<TEvTablet::TEvCommitResult> commits(runtime, [&](const auto& event) {
            const auto* operation = shard.FindSchemaTx(txId);
            return event->GetRecipientRewrite() == executorId && operation && !operation->Done && !shard.TxInFly();
        });
        test.PlanSchemeTx(txId, prepared);
        runtime.WaitFor("schema transaction waiting for commit", [&] { return !commits.empty(); }, TDuration::Seconds(10));
        const auto* operation = shard.FindSchemaTx(txId);
        UNIT_ASSERT(operation && !operation->Done);
        UNIT_ASSERT_VALUES_EQUAL(operation->IsAlter(), tx.HasAlterTable());
        UNIT_ASSERT_VALUES_EQUAL(shard.TxInFly(), 0u);

        const auto seqNo = shard.GetLastSchemeOpSeqNo();
        auto nextTx = makeNextTx();
        const auto sender = runtime.AllocateEdgeActor();
        const auto finished = [&] {
            return executor->GetCounters()->Cumulative()[NTabletFlatExecutor::TExecutorCounters::TX_FINISHED].Get();
        };
        const auto beforeProposal = finished();
        runtime.Send(new IEventHandle(shardActor, sender, new TEvDataShard::TEvProposeTransaction(
            NKikimrTxDataShard::TX_KIND_SCHEME, test.GetTableId().PathId.OwnerId, sender, nextId, nextTx.SerializeAsString(),
            NKikimrSubDomains::TProcessingParams())), 0, true);
        // The response waits for the earlier commit, so observe execution through the executor counter.
        runtime.WaitFor("proposal executed before commit confirmation", [&] { return finished() > beforeProposal; }, TDuration::Seconds(10));
        UNIT_ASSERT(!operation->Done);
        UNIT_ASSERT(shard.GetLastSchemeOpSeqNo() == seqNo);

        commits.Stop().Unblock();
        test.WaitSchemeTx(txId);
        const auto response = runtime.GrabEdgeEventRethrow<TEvDataShard::TEvProposeTransactionResult>(sender, TDuration::Seconds(10));
        UNIT_ASSERT(response);
        UNIT_ASSERT_VALUES_EQUAL(response->Get()->GetTxId(), nextId);
        const auto& result = response->Get()->Record;
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), TSchemeResult::ERROR, result.DebugString());
        UNIT_ASSERT_VALUES_EQUAL(result.ErrorSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(result.GetError(0).GetKind(), NKikimrTxDataShard::TError::SCHEME_CHANGED);
        return nextTx;
    }

    Y_UNIT_TEST(CompletedAlterRejectsIdReuseWhileCommitting) {
        TColumnBuildScanTest test;
        const auto txId = test.BuildId + 1;
        CheckRejectedWhileCommitting(test, txId, test.MakeAlterTx(), txId, [&] { return test.MakeAlterTx(); });
    }

    Y_UNIT_TEST(CompletedAlterRejectsIdReuseUntilAcknowledged) {
        TColumnBuildScanTest test;
        const auto txId = test.BuildId + 1;
        TBlockEvents<TEvDataShard::TEvSchemaChangedResult> acks(test.Runtime, [&](const auto& event) {
            return event->Get()->Record.GetTxId() == txId;
        });
        test.ExecuteSchemeTx(txId, test.MakeAlterTx());
        test.Runtime.WaitFor("ALTER acknowledgement in flight", [&] { return !acks.empty(); }, TDuration::Seconds(10));

        auto& shard = test.FirstShard();
        const auto checkAwaitingAck = [&] {
            const auto* completed = shard.FindSchemaTx(txId);
            UNIT_ASSERT(completed && completed->Done && completed->IsAlter());
            UNIT_ASSERT_VALUES_EQUAL(shard.TxInFly(), 0u);
        };
        checkAwaitingAck();
        const auto nextAlter = test.MakeAlterTx();
        test.ExpectSchemeChanged(txId, nextAlter);
        checkAwaitingAck();

        acks.Stop().Unblock();
        test.Runtime.WaitFor("ALTER acknowledged by SchemeShard", [&] { return !shard.FindSchemaTx(txId); }, TDuration::Seconds(10));
        test.PrepareSchemeTx(txId, nextAlter);
    }

    Y_UNIT_TEST_TWIN(GeneratedBuildRejectsAlterWhileCommitting, Finalize) {
        TGeneratedColumnScanTest test(/*seedRow=*/false, /*preassignBuildId=*/Finalize);
        const auto txId = test.BuildId + 1;
        const auto alter = CheckRejectedWhileCommitting(test, txId, test.MakeGeneratedBuildTx(Finalize), txId + 1,
            [&] { return test.MakeAlterTx(); });
        test.ExecuteSchemeTx(txId + 1, alter);
    }

    Y_UNIT_TEST_TWIN(SnapshotBuildRejectsAlterWhileCommitting, Finalize) {
        TColumnBuildScanTest test;
        const auto txId = test.BuildId + 1;
        const auto build = Finalize
            ? test.MakeSnapshotFinalizeTx(test.TakeSnapshot(), test.BuildId)
            : test.MakeSnapshotInitiateTx();
        const auto alter = CheckRejectedWhileCommitting(test, txId, build, txId + 1,
            [&] { return test.MakeAlterTx(); });
        test.ExecuteSchemeTx(txId + 1, alter);
    }

    Y_UNIT_TEST(GeneratedFinalizeRejectsSnapshotInitiateWhileCommitting) {
        TGeneratedColumnScanTest test(/*seedRow=*/false);
        const auto finalizeId = test.BuildId + 1;
        const auto initiateId = finalizeId + 1;
        const auto initiate = CheckRejectedWhileCommitting(test, finalizeId, test.MakeGeneratedBuildTx(/*finalize=*/true),
            initiateId, [&] { return test.MakeSnapshotInitiateTx(); });
        const auto step = test.ExecuteSchemeTx(initiateId, initiate);
        const NDataShard::TSnapshotKey key(test.GetTableId().PathId, step, initiateId);
        UNIT_ASSERT(test.FirstShard().GetSnapshotManager().FindAvailable(key));
    }

    Y_UNIT_TEST_TWIN(OnlyGeneratedPublicationEmitsCdcSchemaChange, Publish) {
        TColumnBuildScanTest test(TShardedTableOptions(), {}, {}, /*buildId=*/0);
        const auto pathId = test.GetTableId().PathId;
        constexpr ui32 columnId = 10;
        using TChangeExchange = NChangeExchange::TEvChangeExchange;
        const TPathId streamId(pathId.OwnerId, pathId.LocalPathId + 1);
        NKikimrSchemeOp::TCdcStreamDescription stream;
        streamId.ToProto(stream.MutablePathId());
        stream.SetName("changes");
        stream.SetState(NKikimrSchemeOp::ECdcStreamStateReady);
        stream.SetMode(NKikimrSchemeOp::ECdcStreamModeUpdate);
        stream.SetFormat(NKikimrSchemeOp::ECdcStreamFormatJson);
        stream.SetSchemaChanges(true);
        auto table = MakeIntrusive<NDataShard::TUserTable>(*test.Table());
        table->AddCdcStream(stream);
        auto& shard = test.FirstShard();
        shard.SetUserTable(pathId, table);

        // Intercept the DataShard output before it reaches the change sender.
        TBlockEvents<TChangeExchange::TEvEnqueueRecords> changes(test.Runtime, [&](const auto& event) {
            return event->GetRecipientRewrite() == shard.GetChangeSender();
        });
        const auto& snapshots = shard.GetSchemaSnapshotManager();
        const auto addId = test.BuildId + 1;
        test.ExecuteSchemeTx(addId, test.MakeHiddenAddTx(columnId));
        const auto checkHidden = [&] {
            const NDataShard::TSchemaSnapshotKey hidden(pathId, test.Table()->GetTableSchemaVersion());
            UNIT_ASSERT(snapshots.FindSnapshot(hidden));
            UNIT_ASSERT(!snapshots.HasReference(hidden));
            UNIT_ASSERT(changes.empty());
        };
        checkHidden();
        test.ExecuteSchemeTx(addId + 1, test.MakeGeneratedBuildTx(/*finalize=*/false, columnId));
        checkHidden();

        const auto finishId = addId + 2;
        const auto step = test.ExecuteSchemeTx(finishId,
            Publish ? test.MakeGeneratedBuildTx(/*finalize=*/true, columnId) : test.MakeAlterTx({columnId}));
        const auto version = test.Table()->GetTableSchemaVersion();
        const NDataShard::TSchemaSnapshotKey current(pathId, version);
        const auto* snapshot = snapshots.FindSnapshot(current);
        UNIT_ASSERT(snapshot);
        UNIT_ASSERT_VALUES_EQUAL(snapshot->TxId, finishId);
        UNIT_ASSERT_VALUES_EQUAL(snapshots.HasReference(current), Publish);
        if (Publish) {
            test.Runtime.WaitFor("generated column schema change", [&] { return !changes.empty(); }, TDuration::Seconds(10));
            UNIT_ASSERT_VALUES_EQUAL(changes.size(), 1u);
            const auto& event = changes.front();
            const auto& records = event->Get()->Records;
            UNIT_ASSERT_VALUES_EQUAL(records.size(), 1u);
            UNIT_ASSERT_VALUES_EQUAL(records.front().PathId, streamId);
            const auto sender = test.Runtime.AllocateEdgeActor();
            test.Runtime.Send(event->Sender, sender, new TChangeExchange::TEvRequestRecords({{records.front().Order}}));
            const auto reply = test.Runtime.GrabEdgeEventRethrow<TChangeExchange::TEvRecords>(sender, TDuration::Seconds(10));
            UNIT_ASSERT(reply);
            UNIT_ASSERT_VALUES_EQUAL(reply->Get()->Records.size(), 1u);
            const auto* record = dynamic_cast<const NDataShard::TChangeRecord*>(reply->Get()->Records.front().Get());
            UNIT_ASSERT(record);
            UNIT_ASSERT(record->GetKind() == NDataShard::TChangeRecord::EKind::CdcSchemaChange);
            UNIT_ASSERT_VALUES_EQUAL(record->GetTxId(), finishId);
            UNIT_ASSERT_VALUES_EQUAL(record->GetStep(), step);
            UNIT_ASSERT_VALUES_EQUAL(record->GetSchemaVersion(), version);
            UNIT_ASSERT(record->GetSchema());
            UNIT_ASSERT(!record->GetSchema()->Columns.at(columnId).IsBuildInProgress);
            UNIT_ASSERT_VALUES_EQUAL(changes.size(), 1u);
        } else {
            UNIT_ASSERT(!snapshot->Schema->Columns.contains(columnId));
            UNIT_ASSERT(changes.empty());
        }
        changes.Stop();
        test.RestartShard();
        const auto restored = test.Table();
        UNIT_ASSERT_VALUES_EQUAL(restored->GetTableSchemaVersion(), version);
        if (Publish) {
            UNIT_ASSERT(restored->Columns.at(columnId).IsStoredGenerated);
            UNIT_ASSERT(!restored->Columns.at(columnId).IsBuildInProgress);
        } else {
            UNIT_ASSERT(!restored->Columns.contains(columnId));
        }
    }

    void CheckCleanupWithDelayedTerminal(TTestActorRuntime& runtime, NDataShard::TDataShard& shard,
        const NKikimrTxDataShard::TEvBuildIndexProgressResponse& terminal, auto startCleanup, auto waitCleanup)
    {
        const auto& scans = shard.GetBuildIndexScanManager().GetScans();
        const TActorId shardActor = shard.SelfId();
        const auto executorId = shard.ExecutorID();
        TBlockEvents<TEvTxProcessing::TEvPlanStep> cleanupPlan(runtime, [&](const auto& event) {
            const auto& record = event->Get()->Record;
            return record.GetTabletID() == shard.TabletID() && record.TransactionsSize();
        });
        startCleanup();
        runtime.WaitFor("cleanup prepared", [&] { return !cleanupPlan.empty(); }, TDuration::Seconds(10));

        const auto sender = runtime.AllocateEdgeActor();
        TActorId reportPipe;
        size_t reportsSent = 0;
        auto reports = runtime.AddObserver<IEventHandle>([&](const auto& event) {
            if (event->Sender == shardActor && event->GetTypeRewrite() == TEvTabletPipe::EvSend
                && event->Type == TScanProgress::EventType)
            {
                reportPipe = event->GetRecipientRewrite();
                ++reportsSent;
            }
        });
        auto lateReport = MakeHolder<TScanProgress>();
        lateReport->Record = terminal;
        lateReport->Record.AddIssues()->set_message("late terminal during cleanup");
        const auto lateRecord = lateReport->Record.SerializeAsString();
        // Match the commit containing the injected response, not an earlier tablet commit.
        ui32 terminalStep = 0;
        auto commit = runtime.AddObserver<TEvTablet::TEvCommit>([&](const auto& event) {
            const auto* scan = scans.FindPtr(terminal.GetId());
            if (!terminalStep && event->Sender == executorId && scan && scan->FinalProgressRecordSerialized == lateRecord) {
                terminalStep = event->Get()->Step;
            }
        });
        TBlockEvents<TEvTablet::TEvCommitResult> commits(runtime, [&](const auto& event) {
            return terminalStep && event->GetRecipientRewrite() == executorId && event->Get()->Step == terminalStep;
        });
        runtime.Send(new IEventHandle(shardActor, sender, lateReport.Release()), 0, true);
        runtime.WaitFor("terminal report waiting for commit", [&] { return !commits.empty(); }, TDuration::Seconds(10));
        commit.Remove();

        cleanupPlan.Stop().Unblock();
        runtime.WaitFor("cleanup executed before the report committed", [&] {
            return !scans.contains(terminal.GetId());
        }, TDuration::Seconds(10));
        commits.Stop().Unblock();
        waitCleanup();
        UNIT_ASSERT(reportPipe);

        const auto beforeReconnect = reportsSent;
        // Drain the sends triggered by the disconnect before checking the count.
        TDispatchOptions closed;
        closed.FinalEvents.emplace_back([&](IEventHandle& event) {
            return event.GetTypeRewrite() == TEvTabletPipe::EvClientDestroyed && event.GetRecipientRewrite() == shardActor
                && event.Get<TEvTabletPipe::TEvClientDestroyed>()->ClientId == reportPipe;
        });
        runtime.Send(new IEventHandle(reportPipe, sender, new TEvTabletPipe::TEvShutdown()), 0, true);
        UNIT_ASSERT(runtime.DispatchEvents(closed, TDuration::Seconds(10)));
        UNIT_ASSERT_VALUES_EQUAL(reportsSent, beforeReconnect);
    }

    Y_UNIT_TEST(CancelIndexBuildDoesNotResendLateTerminalReport) {
        TPortManager ports;
        TServer::TPtr server = new TServer(TServerSettings(ports.GetPort(2134)).SetDomainName("Root").SetUseRealThreads(false));
        auto& runtime = *server->GetRuntime();
        const auto sender = runtime.AllocateEdgeActor();
        InitRoot(server, sender);
        const auto [shards, tableId] = CreateShardedTable(server, sender, "/Root", "Table");
        const auto shardActor = ResolveTablet(runtime, shards.at(0));
        auto* shard = dynamic_cast<NDataShard::TDataShard*>(runtime.FindActor(shardActor));
        UNIT_ASSERT(shard);

        TBlockEvents<TScanProgress> terminal(runtime, [&](const auto& event) {
            return event->GetRecipientRewrite() == shardActor && event->Get()->Record.GetStatus() == NKikimrIndexBuilder::DONE;
        });
        const auto buildId = AsyncAlterAddIndex(server, "/Root", "/Root/Table", {"by_value", {"value"}});
        runtime.WaitFor("index scan finished", [&] { return !terminal.empty(); }, TDuration::Seconds(10));
        terminal.Stop();
        const auto& record = terminal.front()->Get()->Record;
        UNIT_ASSERT_VALUES_EQUAL(record.GetId(), buildId);
        UNIT_ASSERT(!shard->GetUserTables().at(tableId.PathId.LocalPathId)->Indexes.empty());

        CheckCleanupWithDelayedTerminal(runtime, *shard, record,
            [&] { CancelAddIndex(server, "/Root", buildId); },
            [&] { WaitTxNotification(server, buildId); });
        UNIT_ASSERT(shard->GetUserTables().at(tableId.PathId.LocalPathId)->Indexes.empty());
    }

    Y_UNIT_TEST(GeneratedFinalizeDoesNotResendLateTerminalReport) {
        TGeneratedColumnScanTest test;
        const auto terminal = test.RunScanAndWaitForTerminalReport();
        const auto txId = test.BuildId + 1;
        const auto prepared = test.PrepareSchemeTx(txId, test.MakeGeneratedBuildTx(/*finalize=*/true));
        CheckCleanupWithDelayedTerminal(test.Runtime, test.FirstShard(), terminal,
            [&] { test.PlanSchemeTx(txId, prepared); },
            [&] { test.WaitSchemeTx(txId); });
        UNIT_ASSERT(!test.FirstShard().GetBuildIndexScanManager().GetScans().contains(test.BuildId));

        test.RestartShard();
        UNIT_ASSERT(!test.FirstShard().GetBuildIndexScanManager().GetScans().contains(test.BuildId));
        test.ExpectRows({{100, 93}});
    }

    Y_UNIT_TEST(DropGeneratedColumnCleansUpOnlyItsBuild) {
        TGeneratedColumnScanTest test;
        auto& runtime = test.Runtime;
        const auto pathId = test.GetTableId().PathId;
        const auto columnId = NDataShard::GetAllTags(*test.FirstShard().GetUserTables().at(pathId.LocalPathId)).at("value");

        const auto terminal = test.RunScanAndWaitForTerminalReport();

        // Reboot restores the progress row, with the scan slot available to validation.
        test.RestartShard();
        auto& shard = test.FirstShard();
        const auto& scans = shard.GetBuildIndexScanManager().GetScans();
        const auto* restored = scans.FindPtr(terminal.GetId());
        UNIT_ASSERT(restored);
        UNIT_ASSERT_VALUES_EQUAL(restored->FinalProgressRecordSerialized, terminal.SerializeAsString());
        TQueuedColumnValidation validation(test);

        NThreading::TFuture<Ydb::Table::ExecuteSchemeQueryResponse> drop;
        CheckCleanupWithDelayedTerminal(runtime, shard, terminal, [&] {
            drop = NDataShard::NKqpHelpers::KqpSchemeExecSend(runtime, "ALTER TABLE `/Root/Table` DROP COLUMN value;");
        }, [&] {
            UNIT_ASSERT_VALUES_EQUAL(NDataShard::NKqpHelpers::KqpSchemeExecWait(runtime, std::move(drop)), "SUCCESS");
        });
        UNIT_ASSERT(!shard.GetUserTables().at(pathId.LocalPathId)->Columns.contains(columnId));
        validation.ExpectDone();

        test.RestartShard();
        const auto& restarted = test.FirstShard();
        UNIT_ASSERT(!restarted.GetUserTables().at(pathId.LocalPathId)->Columns.contains(columnId));
        UNIT_ASSERT(!restarted.GetBuildIndexScanManager().GetScans().contains(terminal.GetId()));
    }

    Y_UNIT_TEST(DropTableDoesNotReplayGeneratedScanInPreOffline) {
        TGeneratedColumnScanTest test;
        auto& runtime = test.Runtime;
        auto& shard = test.FirstShard();
        const auto shardActor = shard.SelfId();
        const auto schemeShard = ResolveTablet(runtime, test.GetTableId().PathId.OwnerId);
        TBlockEvents<TUpload> uploads(runtime, [](const auto& event) {
            return event->Get()->Record.HasFillIfUnset();
        });
        test.SendScan(test.MakeScan(), runtime.AllocateEdgeActor());
        runtime.WaitFor("generated upload in flight", [&] { return !uploads.empty(); }, TDuration::Seconds(10));
        UNIT_ASSERT(shard.GetScanManager().Find(test.BuildId));
        UNIT_ASSERT(shard.GetBuildIndexScanManager().GetScans().contains(test.BuildId));

        // The fixture installs the build on DataShard without taking a SchemeShard path lock.
        // Keep the scan's abort in flight and hold DROP's acknowledgement across reboot.
        TBlockEvents<TScanProgress> cancelled(runtime, [&](const auto& event) {
            const auto& record = event->Get()->Record;
            return event->GetRecipientRewrite() == shardActor && record.GetId() == test.BuildId
                && record.GetStatus() == NKikimrIndexBuilder::ABORTED;
        });
        TBlockEvents<TEvDataShard::TEvSchemaChangedResult> acks(runtime);
        const auto dropId = AsyncDropTable(test.Server, runtime.AllocateEdgeActor(), "/Root", "Table");
        runtime.WaitFor("DROP committed and scan cancelled", [&] { return !acks.empty() && !cancelled.empty(); }, TDuration::Seconds(10));
        UNIT_ASSERT_VALUES_EQUAL(acks.front()->Get()->Record.GetTxId(), dropId);
        UNIT_ASSERT_VALUES_EQUAL(shard.GetState(), ui32(NDataShard::TShardState::PreOffline));
        const bool active = shard.GetScanManager().Find(test.BuildId) != nullptr;
        const bool tracked = shard.GetBuildIndexScanManager().GetScans().contains(test.BuildId);

        acks.clear();
        TBlockEvents<TScanProgress> reports(runtime, [&](const auto& event) {
            return event->GetRecipientRewrite() == schemeShard && event->Get()->Record.GetId() == test.BuildId;
        });
        test.RestartShard();
        auto& restored = test.FirstShard();
        runtime.WaitFor("DROP acknowledged again", [&] { return !acks.empty(); }, TDuration::Seconds(10));
        UNIT_ASSERT_VALUES_EQUAL(acks.front()->Get()->Record.GetTxId(), dropId);
        UNIT_ASSERT_VALUES_EQUAL(restored.GetState(), ui32(NDataShard::TShardState::PreOffline));
        UNIT_ASSERT(restored.GetUserTables().empty());
        const bool restoredProgress = restored.GetBuildIndexScanManager().GetScans().contains(test.BuildId);
        acks.Stop().Unblock();
        WaitTabletBecomesOffline(test.Server, test.GetShardId());
        WaitTxNotification(test.Server, dropId);
        UNIT_ASSERT_C(!active && !tracked && !restoredProgress && reports.empty(),
            "active scan: " << active << ", tracked build: " << tracked
            << ", restored progress: " << restoredProgress << ", replayed reports: " << reports.size());
    }

    Y_UNIT_TEST(DropTableDoesNotResendLateGeneratedBuildReport) {
        TGeneratedColumnScanTest test;
        auto& runtime = test.Runtime;
        const auto terminal = test.RunScanAndWaitForTerminalReport();
        TBlockEvents<TEvDataShard::TEvSchemaChangedResult> acks(runtime);
        ui64 dropId = 0;
        CheckCleanupWithDelayedTerminal(runtime, test.FirstShard(), terminal, [&] {
            dropId = AsyncDropTable(test.Server, runtime.AllocateEdgeActor(), "/Root", "Table");
        }, [&] {
            runtime.WaitFor("DROP committed", [&] { return !acks.empty(); }, TDuration::Seconds(10));
            UNIT_ASSERT_VALUES_EQUAL(acks.front()->Get()->Record.GetTxId(), dropId);
        });
        acks.Stop().Unblock();
        WaitTabletBecomesOffline(test.Server, test.GetShardId());
        WaitTxNotification(test.Server, dropId);
    }

    Y_UNIT_TEST_TWIN(GeneratedDropRetry, AfterCompletion) {
        TGeneratedColumnScanTest test;
        const auto terminal = test.RunScanAndWaitForTerminalReport();

        const auto pathId = test.GetTableId().PathId;
        auto& shard = test.FirstShard();
        const auto original = shard.GetUserTables().at(pathId.LocalPathId);
        const auto tags = NDataShard::GetAllTags(*original);
        const auto valueId = tags.at("value");
        const auto ordinaryId = tags.at("b");
        const auto buildId = terminal.GetId();
        const auto version = original->GetTableSchemaVersion() + 1;

        const auto txId = buildId + 1;
        auto tx = test.MakeAlterTx({valueId, ordinaryId});
        const auto prepared = test.PrepareSchemeTx(txId, tx);

        if constexpr (!AfterCompletion) {
            test.RestartShard();
            UNIT_ASSERT(test.FirstShard().GetBuildIndexScanManager().GetScans().contains(buildId));
            auto changed = test.MakeAlterTx({valueId, ordinaryId});
            auto& changedAlter = *changed.MutableAlterTable();
            changedAlter.SetTableSchemaVersion(version + 1);
            test.ExpectSchemeChanged(txId, changed);
            changedAlter.SetTableSchemaVersion(version);
            changedAlter.MutableDropColumns()->DeleteSubrange(0, 1);
            test.ExpectSchemeChanged(txId, changed);
            changedAlter.ClearDropColumns();
            test.ExpectSchemeChanged(txId, changed);

            const auto retry = test.MakeAlterTx({ordinaryId, valueId});
            test.PrepareSchemeTx(txId, retry);
            UNIT_ASSERT(test.FirstShard().GetLastSchemeOpSeqNo() == NDataShard::TSchemeOpSeqNo(retry.GetSeqNo()));
        }

        test.PlanSchemeTx(txId, prepared);
        test.WaitSchemeTx(txId);

        if constexpr (AfterCompletion) {
            test.Runtime.WaitFor("DROP acknowledged by SchemeShard", [&] { return !shard.FindSchemaTx(txId); }, TDuration::Seconds(10));
            const auto lastSeqNo = shard.GetLastSchemeOpSeqNo();
            tx.MutableSeqNo()->SetGeneration(lastSeqNo.Generation);
            tx.MutableSeqNo()->SetRound(lastSeqNo.Round + 1);
            test.ExpectSchemeChanged(txId, tx, NDataShard::TSchemeOpSeqNo(tx.GetSeqNo()));
        }

        test.RestartShard();
        const auto& restarted = test.FirstShard();
        const auto& updated = *restarted.GetUserTables().at(pathId.LocalPathId);
        UNIT_ASSERT_VALUES_EQUAL(updated.GetTableSchemaVersion(), version);
        UNIT_ASSERT(!updated.Columns.contains(valueId));
        UNIT_ASSERT(!updated.Columns.contains(ordinaryId));
        UNIT_ASSERT(!restarted.GetBuildIndexScanManager().GetScans().contains(buildId));
    }

    Y_UNIT_TEST_TWIN(PreparedDropRetryChecksStoredTargets, BeforeInitiate) {
        TGeneratedColumnScanTest test(/*seedRow=*/false, /*preassignBuildId=*/!BeforeInitiate);
        const auto tags = NDataShard::GetAllTags(*test.Table());
        const auto valueId = tags.at("value");
        const auto ordinaryId = tags.at("b");
        const auto txId = test.BuildId + 1;
        const auto prepared = test.PrepareSchemeTx(txId, BeforeInitiate ? test.MakeAlterTx({valueId}) : test.MakeAlterTx());
        test.RestartShard();
        const auto& restored = test.Table()->Columns.at(valueId);
        UNIT_ASSERT(restored.IsStoredGenerated && restored.IsBuildInProgress);
        UNIT_ASSERT_VALUES_EQUAL(restored.BuildIndexId, BeforeInitiate ? 0u : test.BuildId);

        test.ExpectSchemeChanged(txId, BeforeInitiate ? test.MakeAlterTx() : test.MakeAlterTx({valueId}));
        if constexpr (!BeforeInitiate) {
            auto changeOwner = test.MakeAlterTx();
            AddUint32Column(changeOwner, valueId, "value").SetBuildIndexId(test.BuildId + 1);
            test.ExpectSchemeChanged(txId, changeOwner);

            // An ordinary retry can still replace the prepared ALTER.
            const auto ordinaryDrop = test.MakeAlterTx({ordinaryId});
            test.PrepareSchemeTx(txId, ordinaryDrop);
            UNIT_ASSERT(test.FirstShard().GetLastSchemeOpSeqNo() == NDataShard::TSchemeOpSeqNo(ordinaryDrop.GetSeqNo()));
        }

        test.PlanSchemeTx(txId, prepared);
        test.WaitSchemeTx(txId);
        const auto& columns = test.Table()->Columns;
        UNIT_ASSERT_VALUES_EQUAL(columns.contains(valueId), !BeforeInitiate);
        UNIT_ASSERT_VALUES_EQUAL(columns.contains(ordinaryId), BeforeInitiate);
    }

    Y_UNIT_TEST_TWIN(GeneratedDropRejectsInvalidRequests, BeforeInitiate) {
        TGeneratedColumnScanTest test(/*seedRow=*/false, /*preassignBuildId=*/!BeforeInitiate);
        const auto tags = NDataShard::GetAllTags(*test.Table());
        const auto columnId = tags.at("value");
        const auto txId = test.BuildId + 1;
        auto tx = test.MakeAlterTx({columnId});
        auto& alter = *tx.MutableAlterTable();
        tx.SetReadOnly(true);
        test.ExpectSchemeChanged(txId, tx);
        tx.ClearReadOnly();
        const auto version = alter.GetTableSchemaVersion();
        alter.ClearTableSchemaVersion();
        test.ExpectSchemeChanged(txId, tx);
        alter.SetTableSchemaVersion(version - 1);
        test.ExpectSchemeChanged(txId, tx);
        alter.SetTableSchemaVersion(version);
        alter.MutableDropColumns(0)->SetBuildIndexId(test.BuildId + 1);
        test.ExpectSchemeChanged(txId, tx);
        alter.MutableDropColumns(0)->ClearBuildIndexId();
        alter.MutableDropColumns(0)->SetName("b");
        test.ExpectSchemeChanged(txId, tx);
        test.ExpectSchemeChanged(txId, test.MakeAlterTx({columnId, columnId}));
        test.ExpectSchemeChanged(txId, test.MakeAlterTx({columnId, tags.at("key")}));

        const auto drop = test.MakeAlterTx({columnId});
        const auto prepared = test.PrepareSchemeTx(txId, drop);
        test.ExpectSchemeChanged(txId + 1, test.MakeGeneratedBuildTx(/*finalize=*/!BeforeInitiate));
        test.ExpectSchemeChanged(txId + 1, test.MakeAlterTx({tags.at("b")}));
        test.PlanSchemeTx(txId, prepared);
        test.WaitSchemeTx(txId);
        UNIT_ASSERT(!test.Table()->Columns.contains(columnId));
        test.ExpectSchemeChanged(txId + 1, test.MakeGeneratedBuildTx(/*finalize=*/false, columnId));
        test.ExpectSchemeChanged(txId + 1, test.MakeGeneratedBuildTx(/*finalize=*/true, columnId));
    }

    Y_UNIT_TEST(GeneratedAlterCannotPublishOrReassignHiddenColumn) {
        TGeneratedColumnScanTest test(/*seedRow=*/false);
        const auto columnId = NDataShard::GetAllTags(*test.Table()).at("value");
        auto tx = test.MakeAlterTx();
        auto& column = AddUint32Column(tx, columnId, "value");
        column.SetIsBuildInProgress(false);
        test.ExpectSchemeChanged(test.BuildId + 1, tx);
        column.SetIsBuildInProgress(true);
        column.SetBuildIndexId(test.BuildId + 1);
        test.ExpectSchemeChanged(test.BuildId + 1, tx);
        auto changeKey = test.MakeAlterTx();
        changeKey.MutableAlterTable()->AddKeyColumnIds(NDataShard::GetAllTags(*test.Table()).at("key"));
        changeKey.MutableAlterTable()->AddKeyColumnIds(columnId);
        test.ExpectSchemeChanged(test.BuildId + 1, changeKey);
        UNIT_ASSERT(test.Table()->Columns.at(columnId).MatchesActiveBuild(test.BuildId));
    }

    Y_UNIT_TEST(GeneratedHiddenAddRequiresNewUnownedColumn) {
        TColumnBuildScanTest test(1);
        const auto txId = test.BuildId + 1;
        const auto initialVersion = test.Table()->GetTableSchemaVersion();
        constexpr ui32 columnId = 10;
        auto invalid = test.MakeHiddenAddTx(columnId);
        auto* target = invalid.MutableAlterTable()->MutableColumns(0);
        target->ClearIsBuildInProgress();
        test.ExpectSchemeChanged(txId, invalid);
        target->SetIsBuildInProgress(false);
        test.ExpectSchemeChanged(txId, invalid);
        target->SetIsBuildInProgress(true);
        target->SetBuildIndexId(0);
        test.ExpectSchemeChanged(txId, invalid);
        target->SetBuildIndexId(test.BuildId + 1);
        test.ExpectSchemeChanged(txId, invalid);
        target->ClearBuildIndexId();
        target->SetId(0);
        test.ExpectSchemeChanged(txId, invalid);
        // A DEFAULT build already owns this id. ALTER must not repurpose its owner.
        target->SetId(NDataShard::GetAllTags(*test.Table()).at("value"));
        target->SetName("value");
        test.ExpectSchemeChanged(txId, invalid);
        invalid = test.MakeHiddenAddTx(columnId);
        invalid.MutableAlterTable()->AddKeyColumnIds(NDataShard::GetAllTags(*test.Table()).at("key"));
        invalid.MutableAlterTable()->AddKeyColumnIds(columnId);
        test.ExpectSchemeChanged(txId, invalid);
        UNIT_ASSERT_VALUES_EQUAL(test.Table()->GetTableSchemaVersion(), initialVersion);
        UNIT_ASSERT(!test.Table()->Columns.contains(columnId));
    }

    Y_UNIT_TEST(GeneratedVisibleColumnAcceptsExpressionRefresh) {
        TColumnBuildScanTest test(1);
        const auto txId = test.BuildId + 1;
        constexpr ui32 columnId = 10;
        // An older schema may omit the expression for a visible STORED column.
        auto add = test.MakeAlterTx();
        AddUint32Column(add, columnId, "generated");
        test.ExecuteSchemeTx(txId, add);

        auto refresh = test.MakeHiddenAddTx(columnId);
        refresh.MutableAlterTable()->MutableColumns(0)->ClearIsBuildInProgress();
        auto split = refresh;
        AddUint32Column(split, columnId, "generated").SetIsBuildInProgress(true);
        test.ExpectSchemeChanged(txId + 1, split);
        split.MutableAlterTable()->MutableColumns()->SwapElements(0, 1);
        test.ExpectSchemeChanged(txId + 1, split);

        test.ExecuteSchemeTx(txId + 1, refresh);
        const auto table = test.Table();
        const auto& column = table->Columns.at(columnId);
        UNIT_ASSERT(column.IsStoredGenerated && !column.IsBuildInProgress);
        UNIT_ASSERT_VALUES_EQUAL(column.BuildIndexId, 0u);
    }

    Y_UNIT_TEST(GeneratedExpressionRefreshRequiresMatchingTable) {
        TGeneratedColumnScanTest test(/*seedRow=*/false);
        const auto txId = test.BuildId + 1;
        const auto pathId = test.GetTableId().PathId;
        const auto columnId = NDataShard::GetAllTags(*test.Table()).at("b");
        const auto reject = [&] {
            auto refresh = test.MakeHiddenAddTx(columnId);
            auto& alter = *refresh.MutableAlterTable();
            alter.MutableColumns(0)->SetName("b");
            alter.MutableColumns(0)->ClearIsBuildInProgress();
            alter.MutablePathId()->SetLocalId(pathId.LocalPathId + 1);
            test.ExpectSchemeChanged(txId, refresh);
            alter.MutablePathId()->SetLocalId(pathId.LocalPathId);
            alter.MutablePathId()->SetOwnerId(pathId.OwnerId + 1);
            test.ExpectSchemeChanged(txId, refresh);
        };
        reject();
        const auto prepared = test.PrepareSchemeTx(txId, test.MakeAlterTx({columnId}));
        test.RestartShard();
        reject();
        test.PlanSchemeTx(txId, prepared);
        test.WaitSchemeTx(txId);
        UNIT_ASSERT(!test.Table()->Columns.contains(columnId));
    }

    Y_UNIT_TEST(PreparedHiddenAddKeepsTargetAfterRestart) {
        TColumnBuildScanTest test(TShardedTableOptions(), {}, {}, /*buildId=*/0);
        const auto txId = test.BuildId + 1;
        constexpr ui32 columnId = 10;
        auto tx = test.MakeHiddenAddTx(columnId);
        const auto prepared = test.PrepareSchemeTx(txId, tx);
        test.RestartShard();
        test.ExpectSchemeChanged(txId, test.MakeAlterTx());
        *tx.MutableSeqNo() = test.MakeAlterTx().GetSeqNo();
        test.PrepareSchemeTx(txId, tx);
        auto changed = tx;
        *changed.MutableSeqNo() = test.MakeAlterTx().GetSeqNo();
        changed.MutableAlterTable()->MutableColumns(0)->MutableDefaultFromExpression()->SetExprText("key + 1");
        test.ExpectSchemeChanged(txId, changed);
        test.PlanSchemeTx(txId, prepared);
        test.WaitSchemeTx(txId);
        test.RestartShard();
        const auto table = test.Table();
        const auto& added = table->Columns.at(columnId);
        UNIT_ASSERT(added.IsStoredGenerated && added.IsBuildInProgress);
        UNIT_ASSERT_VALUES_EQUAL(added.BuildIndexId, 0u);
        NKikimrSchemeOp::TTableDescription schema;
        table->GetSchema(schema);
        const auto* saved = FindIfPtr(schema.GetColumns(), [](const auto& col) { return col.GetId() == columnId; });
        UNIT_ASSERT(saved);
        UNIT_ASSERT_VALUES_EQUAL(saved->GetDefaultFromExpression().SerializeAsString(),
            tx.GetAlterTable().GetColumns(0).GetDefaultFromExpression().SerializeAsString());

        test.ExecuteSchemeTx(txId + 1, test.MakeGeneratedBuildTx(/*finalize=*/false, columnId));
        const auto claimed = test.Table();
        UNIT_ASSERT(claimed->Columns.at(columnId).IsStoredGenerated);
        UNIT_ASSERT(claimed->Columns.at(columnId).MatchesActiveBuild(test.BuildId));
    }

    Y_UNIT_TEST_TWIN(AlterCannotBypassGeneratedOwnership, SplitTarget) {
        TGeneratedColumnScanTest test(/*seedRow=*/false);
        const auto txId = test.BuildId + 1;
        constexpr ui32 columnId = 10;
        auto ordinary = test.MakeAlterTx();
        TSchemeTx invalid;
        if constexpr (SplitTarget) {
            invalid = test.MakeHiddenAddTx(columnId);
            invalid.MutableAlterTable()->MutableColumns(0)->ClearIsBuildInProgress();
            auto& target = AddUint32Column(invalid, columnId, "generated");
            target.SetIsBuildInProgress(true);
            target.SetBuildIndexId(test.BuildId + 1);
        } else {
            auto& target = AddUint32Column(ordinary, columnId, "ordinary");
            target.SetIsBuildInProgress(true);
            target.SetBuildIndexId(test.BuildId + 1);
            invalid = ordinary;
            invalid.MutableAlterTable()->MutableColumns(0)->SetBuildIndexId(test.BuildId);
        }
        const auto reject = [&] {
            *invalid.MutableSeqNo() = test.MakeAlterTx().GetSeqNo();
            test.ExpectSchemeChanged(txId, invalid);
            if constexpr (SplitTarget) {
                invalid.MutableAlterTable()->MutableColumns()->SwapElements(0, 1);
                test.ExpectSchemeChanged(txId, invalid);
            }
        };
        reject();
        const auto prepared = test.PrepareSchemeTx(txId, ordinary);
        test.RestartShard();
        reject();
        test.PlanSchemeTx(txId, prepared);
        test.WaitSchemeTx(txId);
        const auto table = test.Table();
        if constexpr (SplitTarget) {
            UNIT_ASSERT(!table->Columns.contains(columnId));
        } else {
            UNIT_ASSERT(table->Columns.at(columnId).MatchesActiveBuild(test.BuildId + 1));
        }
        const auto generatedId = NDataShard::GetAllTags(*table).at("value");
        test.ExecuteSchemeTx(txId + 1, test.MakeGeneratedBuildTx(/*finalize=*/true, generatedId));
        const auto published = test.Table();
        UNIT_ASSERT(!published->Columns.at(generatedId).IsBuildInProgress);
        if constexpr (!SplitTarget) {
            UNIT_ASSERT(published->Columns.at(columnId).MatchesActiveBuild(test.BuildId + 1));
        }
    }

    Y_UNIT_TEST(DropGeneratedColumnCancelsActiveScan) {
        TGeneratedColumnScanTest test;
        auto& runtime = test.Runtime;
        const auto shardActor = ResolveTablet(runtime, test.GetShardId());
        TBlockEvents<TUpload> uploads(runtime, [](const auto& event) {
            return event->Get()->Record.HasFillIfUnset();
        });
        test.SendScan(test.MakeScan(), runtime.AllocateEdgeActor());
        runtime.WaitFor("generated upload in flight", [&] { return !uploads.empty(); }, TDuration::Seconds(10));
        UNIT_ASSERT(test.FirstShard().GetScanManager().Find(test.BuildId));

        bool aborted = false;
        auto observe = runtime.AddObserver<TScanProgress>([&](const auto& event) {
            const auto& record = event->Get()->Record;
            aborted |= event->GetRecipientRewrite() == shardActor && record.GetId() == test.BuildId
                && record.GetStatus() == NKikimrIndexBuilder::ABORTED;
        });
        UNIT_ASSERT_VALUES_EQUAL(NDataShard::NKqpHelpers::KqpSchemeExec(runtime, "ALTER TABLE `/Root/Table` DROP COLUMN value;"), "SUCCESS");
        runtime.WaitFor("generated scan cancelled by DROP", [&] { return aborted; }, TDuration::Seconds(10));
        UNIT_ASSERT(!test.FirstShard().GetScanManager().Find(test.BuildId));
        UNIT_ASSERT(!test.FirstShard().GetBuildIndexScanManager().GetScans().contains(test.BuildId));

        UNIT_ASSERT_VALUES_EQUAL(NDataShard::NKqpHelpers::KqpSchemeExec(runtime, "ALTER TABLE `/Root/Table` ADD COLUMN value Uint32;"), "SUCCESS");
        uploads.Stop();
        const auto sender = runtime.AllocateEdgeActor();
        auto late = uploads.front()->Release();
        UNIT_ASSERT_UNEQUAL(NDataShard::GetAllTags(*test.Table()).at("value"), late->Record.GetFillIfUnset().GetColumnId());
        // Exercise the target check even when the caller provides no schema version.
        late->Record.ClearSchemaVersion();
        late->Record.ClearCancelDeadlineMs();
        runtime.SendToPipe(test.GetShardId(), sender, late.Release(), 0, GetPipeConfigWithRetries());
        const auto response = runtime.GrabEdgeEventRethrow<TEvDataShard::TEvUploadRowsResponse>(sender, TDuration::Seconds(10));
        UNIT_ASSERT(response);
        UNIT_ASSERT_VALUES_EQUAL(response->Get()->Record.GetStatus(), ui32(NKikimrTxDataShard::TError::SCHEME_CHANGED));
        test.RestartShard();
        test.ExpectRows({{100, std::nullopt}});
        UNIT_ASSERT(!test.FirstShard().GetBuildIndexScanManager().GetScans().contains(test.BuildId));
        UNIT_ASSERT_VALUES_EQUAL(test.SendAndWait(test.MakeScan(2)).GetStatus(), NKikimrIndexBuilder::BAD_REQUEST);
    }

    Y_UNIT_TEST_TWIN(RawStoredValuesSurviveGeneratedBackfill, BeforeAcknowledgement) {
        TGeneratedColumnScanTest test;
        auto& runtime = test.Runtime;
        const auto client = runtime.AllocateEdgeActor();
        TBlockEvents<TUpload> uploads(runtime, [](const auto& event) {
            return event->Get()->Record.HasFillIfUnset();
        });
        test.SendScan(test.MakeScan(), client);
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
            auto* row = record.AddRows();
            row->SetKeyColumns(TSerializedCellVec::Serialize({TCell::Make<ui32>(100)}));
            if (provideGeneratedValue) {
                record.MutableRowScheme()->AddValueColumnIds(2);
            }
            record.MutableRowScheme()->AddValueColumnIds(3);
            row->SetValueColumns(provideGeneratedValue
                ? TSerializedCellVec::Serialize({TCell::Make<ui32>(123), TCell::Make<ui32>(20)})
                : TSerializedCellVec::Serialize({TCell::Make<ui32>(20)}));
            runtime.SendToPipe(test.GetShardId(), client, request.Release(), 0, GetPipeConfigWithRetries());
            const auto response = runtime.GrabEdgeEventRethrow<TEvDataShard::TEvUploadRowsResponse>(client, TDuration::Seconds(10));
            UNIT_ASSERT(response);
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
