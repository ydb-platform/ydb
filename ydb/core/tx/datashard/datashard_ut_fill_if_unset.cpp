#include "datashard_ut_common_kqp.h"

#include <ydb/core/base/blobstorage.h>
#include <ydb/core/tablet/resource_broker.h>
#include <ydb/core/testlib/actors/block_events.h>
#include <ydb/core/testlib/tablet_helpers.h>
#include <ydb/core/tx/datashard/ut_common/datashard_ut_common.h>
#include <ydb/core/tx/tx_processing.h>
#include <ydb/core/tx/tx_proxy/proxy.h>
#include <ydb/core/tx/tx_proxy/upload_rows.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/map.h>

#include <optional>

namespace NKikimr {
namespace {

using namespace Tests;
using TWrite = NKikimrDataEvents::TEvWrite;
using TUpload = TEvDataShard::TEvUploadRowsRequest;

class TFillIfUnsetTest {
    static constexpr ui32 KeyColumn = 1;
    static constexpr ui32 ValueColumn = 2;
    static constexpr ui64 BuildId = 42;

public:
    using TRows = TMap<ui32, std::optional<ui32>>;

    explicit TFillIfUnsetTest(ui32 shardCount = 1)
        : TFillIfUnsetTest(TShardedTableOptions().Shards(shardCount))
    {}

    explicit TFillIfUnsetTest(const TShardedTableOptions& options)
        : Server(new TServer(TServerSettings(Ports.GetPort(2134))
            .SetDomainName("Root").SetUseRealThreads(false).SetEnableDataShardVolatileTransactions(true)))
        , Runtime(*Server->GetRuntime())
        , Writer(Runtime.AllocateEdgeActor())
        , Uploader(Runtime.AllocateEdgeActor())
    {
        InitRoot(Server, Writer);
        // Supply the active build metadata at the SchemeShard-to-DataShard boundary.
        auto installBuild = Runtime.AddObserver<TEvDataShard::TEvProposeTransaction>([](auto& ev) {
            auto& record = ev->Get()->Record;
            if (record.GetTxKind() != NKikimrTxDataShard::TX_KIND_SCHEME) {
                return;
            }

            NKikimrTxDataShard::TFlatSchemeTransaction tx;
            UNIT_ASSERT(tx.ParseFromString(record.GetTxBody()));
            if (!tx.HasCreateTable() || tx.GetCreateTable().GetName() != "Table") {
                return;
            }

            for (auto& column : *tx.MutableCreateTable()->MutableColumns()) {
                if (column.GetId() == ValueColumn) {
                    column.SetIsBuildInProgress(true);
                    column.SetBuildIndexId(BuildId);
                }
            }
            record.SetTxBody(tx.SerializeAsString());
        });
        std::tie(Shards, TableId) = CreateShardedTable(Server, Writer, "/Root", "Table", options);
    }

    void InsertKeys(std::initializer_list<ui32> keys) {
        WriteKeys(TWrite::TOperation::OPERATION_UPSERT, keys);
    }

    void DeleteKeys(std::initializer_list<ui32> keys) {
        WriteKeys(TWrite::TOperation::OPERATION_DELETE, keys);
    }

    void UpsertRows(const TRows& rows) {
        Write(TWrite::TOperation::OPERATION_UPSERT, {KeyColumn, ValueColumn}, EncodeRows(rows));
    }

    void UpsertRow(ui32 key, const TCell& value) {
        Write(TWrite::TOperation::OPERATION_UPSERT, {KeyColumn, ValueColumn}, {TCell::Make(key), value});
    }

    void BulkUpsert(const TRows& values) {
        Ydb::Table::BulkUpsertRequest request;
        request.set_table("/Root/Table");
        auto& rows = *request.mutable_rows();
        auto& rowType = *rows.mutable_type()->mutable_list_type()->mutable_item()->mutable_struct_type();

        auto& keyType = *rowType.add_members();
        keyType.set_name("key");
        keyType.mutable_type()->set_type_id(Ydb::Type::UINT32);

        auto& valueType = *rowType.add_members();
        valueType.set_name("value");
        valueType.mutable_type()->mutable_optional_type()->mutable_item()->set_type_id(Ydb::Type::UINT32);

        for (const auto& [key, value] : values) {
            auto& row = *rows.mutable_value()->add_items();
            row.add_items()->set_uint32_value(key);
            auto& cell = *row.add_items();
            if (value) {
                cell.set_uint32_value(*value);
            } else {
                cell.set_null_flag_value(google::protobuf::NULL_VALUE);
            }
        }

        using TEvBulkUpsert = NGRpcService::TGrpcRequestOperationCall<Ydb::Table::BulkUpsertRequest, Ydb::Table::BulkUpsertResponse>;
        auto future = NRpcService::DoLocalRpc<TEvBulkUpsert>(std::move(request), "/Root", "", Runtime.GetActorSystem(0));
        const auto response = NDataShard::NKqpHelpers::AwaitResponse(Runtime, std::move(future));
        UNIT_ASSERT_VALUES_EQUAL_C(response.operation().status(), Ydb::StatusIds::SUCCESS, response.DebugString());
    }

    void BulkUpsertIfExists(const TRows& values) {
        Ydb::Type type;
        type.set_type_id(Ydb::Type::UINT32);
        auto types = std::make_shared<NTxProxy::TUploadTypes>(NTxProxy::TUploadTypes{{"key", type}, {"value", type}});

        auto rows = std::make_shared<NTxProxy::TUploadRows>();
        for (const auto& [key, value] : values) {
            const auto cell = value ? TCell::Make(*value) : TCell();
            rows->emplace_back(TSerializedCellVec({TCell::Make(key)}), TSerializedCellVec::Serialize({cell}));
        }

        Runtime.Register(NTxProxy::CreateUploadRowsInternal(Writer, "/Root", "/Root/Table", std::move(types), std::move(rows),
            NTxProxy::EUploadRowsMode::UpsertIfExists));
        const auto result = Runtime.GrabEdgeEventRethrow<TEvTxUserProxy::TEvUploadRowsResponse>(Writer);
        UNIT_ASSERT_VALUES_EQUAL_C(result->Get()->Status, Ydb::StatusIds::SUCCESS, result->Get()->Issues.ToString());
    }

    TActorId StartFillWithUploadActor(std::initializer_list<ui32> keys, ui32 value,
            TIntrusivePtr<NTxProxy::TUploadRowsRequestLimiter> limiter = {})
    {
        Ydb::Type type;
        type.set_type_id(Ydb::Type::UINT32);
        auto types = std::make_shared<NTxProxy::TUploadTypes>(NTxProxy::TUploadTypes{{"key", type}, {"value", type}});
        auto rows = std::make_shared<NTxProxy::TUploadRows>();
        const auto cells = TSerializedCellVec::Serialize({TCell::Make(value)});
        for (ui32 key : keys) {
            rows->emplace_back(TSerializedCellVec({TCell::Make(key)}), cells);
        }

        return Runtime.Register(NTxProxy::CreateUploadColumnBuild(Uploader, "/Root", "/Root/Table", std::move(types), std::move(rows),
            NTxProxy::TColumnBuildTarget{BuildId, ValueColumn}, 0, TBackoff(0), std::move(limiter)));
    }

    void FillWithUploadActor(std::initializer_list<ui32> keys, ui32 value) {
        bool sentFill = false;
        auto inspectUpload = Runtime.AddObserver<TUpload>([&](const auto& event) {
            const auto& record = event->Get()->Record;
            UNIT_ASSERT(record.HasFillIfUnset());
            UNIT_ASSERT_VALUES_EQUAL(record.GetFillIfUnset().GetBuildIndexId(), BuildId);
            UNIT_ASSERT_VALUES_EQUAL(record.GetFillIfUnset().GetColumnId(), ValueColumn);
            UNIT_ASSERT(record.GetUpsertIfExists());
            UNIT_ASSERT(record.GetDisableChangeCollection());
            UNIT_ASSERT(!record.GetWriteToTableShadow());
            sentFill = true;
        });

        StartFillWithUploadActor(keys, value);
        const auto result = Runtime.GrabEdgeEventRethrow<TEvTxUserProxy::TEvUploadRowsResponse>(Uploader);
        UNIT_ASSERT_VALUES_EQUAL_C(result->Get()->Status, Ydb::StatusIds::SUCCESS, result->Get()->Issues.ToString());
        UNIT_ASSERT(sentFill);
    }

    void CheckOverloadRetriesShareAttempt() {
        using NResourceBroker::TEvResourceBroker;
        constexpr ui64 taskId = 1;
        auto submit = MakeHolder<TEvResourceBroker::TEvSubmitTask>(taskId, "overload test",
            NResourceBroker::TResourceValues{{1, 4096}}, "build_index", 0, nullptr);
        auto reservation = submit->MakeReservation(*Runtime.GetActorSystem(0), Uploader);
        Runtime.Send(new IEventHandle(NResourceBroker::MakeResourceBrokerID(), Uploader, submit.Release()));
        UNIT_ASSERT_VALUES_EQUAL(Runtime.GrabEdgeEventRethrow<TEvResourceBroker::TEvResourceAllocated>(Uploader)->Get()->TaskId, taskId);
        auto limiter = MakeIntrusive<NTxProxy::TUploadRowsRequestLimiter>(std::move(reservation));
        TBlockEvents<TUpload> uploads(Runtime);
        constexpr ui32 secondKey = 1u << 31;
        const auto uploader = StartFillWithUploadActor({1, secondKey}, 100, std::move(limiter));
        Runtime.EnableScheduleForActor(uploader);
        Runtime.WaitFor("two initial requests", [&] { return uploads.size() == 2; }, TDuration::Seconds(10));

        size_t overloadReady = 0;
        auto observeReady = Runtime.AddObserver<TEvDataShard::TEvOverloadReady>([&](const auto& event) {
            overloadReady += event->GetRecipientRewrite() == uploader;
        });
        for (const auto& upload : uploads) {
            const auto& record = upload->Get()->Record;
            UNIT_ASSERT_VALUES_EQUAL(record.RowsSize(), 1);
            const TSerializedCellVec key(record.GetRows(0).GetKeyColumns());
            const auto tablet = Shards.at(key.GetCells()[0].AsValue<ui32>() == secondKey ? 1 : 0);
            const auto seqNo = record.GetOverloadSubscribe();
            UNIT_ASSERT_VALUES_EQUAL(seqNo, 1u);
            const auto shardActor = upload->GetRecipientRewrite();
            auto overloaded = MakeHolder<TEvDataShard::TEvUploadRowsResponse>(tablet, NKikimrTxDataShard::TError::WRONG_SHARD_STATE);
            overloaded->Record.SetOverloadSubscribed(seqNo);
            Runtime.Send(new IEventHandle(uploader, shardActor, overloaded.Release()), 0, true);
            Runtime.Send(new IEventHandle(uploader, shardActor, new TEvDataShard::TEvOverloadReady(tablet, seqNo)), 0, true);
        }
        Runtime.WaitFor("both overload notifications dispatched", [&] { return overloadReady == 2; });
        UNIT_ASSERT_VALUES_EQUAL(uploads.size(), 2u);

        // Keep both replacement requests blocked. Each shard must make progress
        // while the other still owns its share of the replacement attempt.
        uploads.clear();
        Runtime.WaitFor("both overload retries", [&] { return uploads.size() == 2; }, TDuration::Seconds(10));
        UNIT_ASSERT_VALUES_UNEQUAL(uploads[0]->GetRecipientRewrite(), uploads[1]->GetRecipientRewrite());
        for (const auto& upload : uploads) {
            UNIT_ASSERT_VALUES_EQUAL(upload->Get()->Record.GetOverloadSubscribe(), 2u);
        }
        uploads.Stop().Unblock();
        const auto result = Runtime.GrabEdgeEventRethrow<TEvTxUserProxy::TEvUploadRowsResponse>(Uploader);
        UNIT_ASSERT_VALUES_EQUAL_C(result->Get()->Status, Ydb::StatusIds::SUCCESS, result->Get()->Issues.ToString());
    }

    void StartVolatileWrite(ui64 txId, const TRows& values) {
        UNIT_ASSERT_VALUES_EQUAL(Shards.size(), 2u);
        auto prepare = [&](size_t partition, const TRows& rows) {
            auto request = MakeWriteRequest(txId, TWrite::MODE_VOLATILE_PREPARE, TWrite::TOperation::OPERATION_UPSERT, TableId,
                std::vector<ui32>{KeyColumn, ValueColumn}, EncodeRows(rows));
            auto& locks = *request->Record.MutableLocks();
            locks.SetOp(NKikimrDataEvents::TKqpLocks::Commit);
            for (ui64 shard : Shards) {
                locks.AddSendingShards(shard);
                locks.AddReceivingShards(shard);
            }
            Runtime.SendToPipe(Shards.at(partition), Writer, request.release(), 0, GetPipeConfigWithRetries());
            return WaitForWriteCompleted(Runtime, Writer, NKikimrDataEvents::TEvWriteResult::STATUS_PREPARED);
        };

        const auto first = prepare(0, values);
        const auto second = prepare(1, {{1u << 31, 11}});
        SendProposeToCoordinator(Runtime, Writer, {Shards.begin(), Shards.end()}, {
            .TxId = txId,
            .Coordinator = first.GetDomainCoordinators(0),
            .MinStep = Max(first.GetMinStep(), second.GetMinStep()),
            .MaxStep = Min(first.GetMaxStep(), second.GetMaxStep()),
            .Volatile = true,
        });
    }

    void WaitVolatileWrite() {
        for (size_t i = 0; i < Shards.size(); ++i) {
            WaitForWriteCompleted(Runtime, Writer);
        }
    }

    TActorId ResolveFirstShard() {
        return ResolveTablet(Runtime, Shards.front());
    }

    NDataShard::TDataShard& FirstShard() {
        auto* shard = dynamic_cast<NDataShard::TDataShard*>(Runtime.FindActor(ResolveFirstShard()));
        UNIT_ASSERT(shard);
        return *shard;
    }

    THolder<TUpload> MakeFillRequest(std::initializer_list<ui32> keys, ui32 value) const {
        return MakeFillRequest(keys, TCell::Make(value));
    }

    THolder<TUpload> MakeFillRequest(std::initializer_list<ui32> keys, const TCell& value) const {
        auto request = MakeHolder<TUpload>();
        auto& record = request->Record;
        record.SetTableId(TableId.PathId.LocalPathId);
        record.SetSchemaVersion(TableId.SchemaVersion);
        record.SetUpsertIfExists(true);
        record.SetDisableChangeCollection(true);
        auto& target = *record.MutableFillIfUnset();
        target.SetColumnId(ValueColumn);
        target.SetBuildIndexId(BuildId);
        record.MutableRowScheme()->AddKeyColumnIds(KeyColumn);
        record.MutableRowScheme()->AddValueColumnIds(ValueColumn);

        const auto cells = TSerializedCellVec::Serialize({value});
        for (ui32 key : keys) {
            auto* row = record.AddRows();
            row->SetKeyColumns(TSerializedCellVec::Serialize({TCell::Make(key)}));
            row->SetValueColumns(cells);
        }
        return request;
    }

    void SendFill(THolder<TUpload> request) {
        Runtime.SendToPipe(Shards.front(), Uploader, request.Release(), 0, GetPipeConfigWithRetries());
    }

    void SendFill(std::initializer_list<ui32> keys, ui32 value) {
        SendFill(MakeFillRequest(keys, value));
    }

    void WaitFill(NKikimrTxDataShard::TError::EKind expected = NKikimrTxDataShard::TError::OK) {
        const auto result = Runtime.GrabEdgeEventRethrow<TEvDataShard::TEvUploadRowsResponse>(Uploader);
        UNIT_ASSERT_VALUES_EQUAL_C(result->Get()->Record.GetStatus(), ui32(expected), result->Get()->Record.DebugString());
    }

    void Fill(std::initializer_list<ui32> keys, ui32 value) {
        SendFill(keys, value);
        WaitFill();
    }

    THolder<TBlockEvents<TUpload>> QueueFill(std::initializer_list<ui32> keys, ui32 value) {
        auto queued = MakeHolder<TBlockEvents<TUpload>>(Runtime, [](const auto& event) {
            return event->Get()->Record.HasFillIfUnset();
        });
        SendFill(keys, value);
        Runtime.WaitFor("queued conditional upload", [&] { return !queued->empty(); }, TDuration::Seconds(10));
        return queued;
    }

    void DeliverFill(TBlockEvents<TUpload>& queued) {
        queued.Stop().Unblock();
        WaitFill();
    }

    void RestartShard() {
        RebootTablet(Runtime, Shards.front(), Writer);
    }

    void CompactShard() {
        CompactTable(Runtime, Shards.front(), TableId);
    }

    void MoveValueToAlternateFamily() {
        bool buildingColumnInDelta = false;
        // Keep the mock build state when SchemeShard sends the real family change.
        auto keepBuilding = Runtime.AddObserver<TEvDataShard::TEvProposeTransaction>([&](auto& ev) {
            auto& record = ev->Get()->Record;
            if (record.GetTxKind() != NKikimrTxDataShard::TX_KIND_SCHEME) {
                return;
            }

            NKikimrTxDataShard::TFlatSchemeTransaction tx;
            UNIT_ASSERT(tx.ParseFromString(record.GetTxBody()));
            if (!tx.HasAlterTable() || tx.GetAlterTable().GetName() != "Table") {
                return;
            }

            for (auto& column : *tx.MutableAlterTable()->MutableColumns()) {
                if (column.GetId() == ValueColumn) {
                    UNIT_ASSERT(!column.HasBuildIndexId());
                    column.SetIsBuildInProgress(true);
                    buildingColumnInDelta = true;
                }
            }
            record.SetTxBody(tx.SerializeAsString());
        });
        WaitTxNotification(Server, AsyncSetColumnFamily(Server, "/Root", "Table", "value", {.Name = "alt"}));
        UNIT_ASSERT(buildingColumnInDelta);
        TableId = ResolveTableId(Server, Writer, "/Root/Table");
    }

    ui64 GetShardId() const {
        return Shards.front();
    }

    TRowVersion TakeSnapshot() {
        return CreateVolatileSnapshot(Server, {"/Root/Table"});
    }

    void PublishColumnForReads() {
        auto& shard = FirstShard();
        const auto& active = *shard.GetUserTables().at(TableId.PathId.LocalPathId);
        UNIT_ASSERT(active.Columns.at(ValueColumn).MatchesActiveBuild(BuildId));

        NKikimrSchemeOp::TTableDescription schema;
        active.GetSchema(schema);
        auto ready = MakeIntrusive<NDataShard::TUserTable>(active, schema);
        UNIT_ASSERT(ready->FinishColumnBuilding());
        UNIT_ASSERT(!ready->Columns.at(ValueColumn).IsBuildInProgress);
        UNIT_ASSERT_VALUES_EQUAL(ready->Columns.at(ValueColumn).BuildIndexId, 0u);

        ready->GetSchema(schema);
        const auto* column = FindIfPtr(schema.GetColumns(), [](const auto& column) { return column.GetId() == ValueColumn; });
        UNIT_ASSERT(column);
        UNIT_ASSERT(!column->GetIsBuildInProgress());
        UNIT_ASSERT(!column->HasBuildIndexId());
        shard.SetUserTable(TableId.PathId, std::move(ready));
    }

    std::unique_ptr<TEvDataShard::TEvReadResult> ReadRows(const TRowVersion& snapshot = {}) {
        const auto tables = GetTables(Server, Shards.front()).first;
        const auto& description = tables.at("Table").GetDescription();
        auto request = GetBaseReadRequest(TableId, description, ++ReadId, NKikimrDataEvents::FORMAT_CELLVEC, snapshot);
        AddFullRangeQuery(*request);
        auto response = SendRead(Server, Shards.front(), request.release(), Writer);
        UNIT_ASSERT(response);
        UNIT_ASSERT_VALUES_EQUAL_C(response->Record.GetStatus().GetCode(), Ydb::StatusIds::SUCCESS, response->Record.DebugString());
        UNIT_ASSERT(response->Record.GetFinished());
        return response;
    }

    void ExpectSnapshotRows(const TRowVersion& snapshot, const TRows& expected) {
        const auto response = ReadRows(snapshot);
        TRows actual;
        for (size_t i = 0; i < response->GetRowsCount(); ++i) {
            const auto cells = response->GetCells(i);
            UNIT_ASSERT_VALUES_EQUAL(cells.size(), 2u);
            const auto key = cells[0].AsValue<ui32>();
            const auto& value = cells[1];
            actual[key] = value.IsNull() ? std::nullopt : std::optional(value.AsValue<ui32>());
        }
        UNIT_ASSERT_C(actual == expected, response->Record.DebugString());
    }

    void ExpectRows(const TRows& expected) {
        // Inspect the building column through the tablet's local MiniKQL test interface.
        auto request = MakeHolder<TEvTablet::TEvLocalMKQL>();
        request->Record.MutableProgram()->MutableProgram()->SetText(R"((
            (let range '('('key (Null) (Void))))
            (let result (SelectRange '__user__Table range '('key 'value) '()))
            (return (AsList (SetResult 'Result result)))
        ))");
        Runtime.SendToPipe(Shards.front(), Writer, request.Release(), 0, GetPipeConfigWithRetries());
        const auto response = Runtime.GrabEdgeEventRethrow<TEvTablet::TEvLocalMKQLResponse>(Writer);
        const auto& record = response->Get()->Record;
        UNIT_ASSERT_VALUES_EQUAL_C(record.GetStatus(), NKikimrProto::OK, record.DebugString());
        const auto& result = record.GetExecutionEngineEvaluatedResponse();
        const auto& rows = result.GetValue().GetStruct(0).GetOptional().GetStruct(0).GetList();

        TRows actual;
        for (const auto& row : rows) {
            UNIT_ASSERT(row.GetStruct(0).HasOptional());
            const auto key = row.GetStruct(0).GetOptional().GetUint32();
            const auto& value = row.GetStruct(1);
            actual[key] = value.HasOptional() ? std::optional(value.GetOptional().GetUint32()) : std::nullopt;
        }
        UNIT_ASSERT_C(actual == expected, result.DebugString());
    }

private:
    static std::vector<TCell> EncodeRows(const TRows& rows) {
        std::vector<TCell> cells;
        cells.reserve(rows.size() * 2);
        for (const auto& [key, value] : rows) {
            cells.push_back(TCell::Make(key));
            cells.push_back(value ? TCell::Make(*value) : TCell());
        }
        return cells;
    }

    void WriteKeys(TWrite::TOperation::EOperationType op, std::initializer_list<ui32> keys) {
        std::vector<TCell> cells;
        cells.reserve(keys.size());
        for (ui32 key : keys) {
            cells.push_back(TCell::Make(key));
        }
        Write(op, {KeyColumn}, cells);
    }

    void Write(TWrite::TOperation::EOperationType op, const std::vector<ui32>& columns, const std::vector<TCell>& cells) {
        auto request = MakeWriteRequest(std::nullopt, TWrite::MODE_IMMEDIATE, op, TableId, columns, cells);
        Runtime.SendToPipe(Shards.front(), Writer, request.release(), 0, GetPipeConfigWithRetries());
        WaitForWriteCompleted(Runtime, Writer);
    }

    TPortManager Ports;
    const TServer::TPtr Server;

public:
    TTestActorRuntime& Runtime;

private:
    const TActorId Writer;
    const TActorId Uploader;
    TTableId TableId;
    TVector<ui64> Shards;
    ui64 ReadId = 0;
};

void CheckFillWaitsForVolatileWrite(bool commit) {
    TFillIfUnsetTest test(2);
    test.InsertKeys({1, 2, 3});
    const auto& shard = test.FirstShard();

    constexpr ui64 txId = 1001;
    TBlockEvents<TEvTxProcessing::TEvReadSet> readSets(test.Runtime, [](const auto& event) {
        return event->Get()->Record.GetTxId() == txId
            && !(event->Get()->Record.GetFlags() & NKikimrTx::TEvReadSet::FLAG_NO_DATA);
    });
    test.StartVolatileWrite(txId, {{1, 11}, {2, std::nullopt}});
    test.Runtime.WaitFor("two volatile write decisions", [&] { return readSets.size() >= 2; }, TDuration::Seconds(10));
    const auto* pending = shard.GetVolatileTxManager().FindByTxId(txId);
    UNIT_ASSERT(pending && pending->BlockedOperations.empty());

    bool replied = false;
    auto observeReply = test.Runtime.AddObserver<TEvDataShard::TEvUploadRowsResponse>([&](const auto&) {
        replied = true;
    });
    test.SendFill({1, 2, 3}, 100);
    test.Runtime.WaitFor("conditional upload blocked by the volatile write", [&] {
        const auto* pending = shard.GetVolatileTxManager().FindByTxId(txId);
        return replied || (pending && !pending->BlockedOperations.empty());
    }, TDuration::Seconds(10));
    UNIT_ASSERT_C(!replied, "conditional upload replied before the volatile write resolved");

    if (!commit) {
        NKikimrTx::TReadSetData abort;
        abort.SetDecision(NKikimrTx::TReadSetData::DECISION_ABORT);
        const auto decision = abort.SerializeAsString();
        for (const auto& event : readSets) {
            event->Get()->Record.SetReadSet(decision);
        }
    }
    readSets.Stop().Unblock();

    if (commit) {
        test.WaitVolatileWrite();
        test.WaitFill();
        test.ExpectRows({{1, 11}, {2, std::nullopt}, {3, 100}});
    } else {
        test.WaitFill();
        test.ExpectRows({{1, 100}, {2, 100}, {3, 100}});
    }
}

} // namespace

Y_UNIT_TEST_SUITE(DataShardFillIfUnset) {
    Y_UNIT_TEST(FillsUnsetCellsOfExistingRows) {
        TFillIfUnsetTest test;
        test.UpsertRows({{1, 11}, {2, std::nullopt}});
        test.InsertKeys({3});

        test.Fill({1, 2, 3, 4}, 100);
        test.ExpectRows({{1, 11}, {2, std::nullopt}, {3, 100}});
    }

    Y_UNIT_TEST(UploadActorFillsUnsetCellsOfExistingRows) {
        TFillIfUnsetTest test;
        test.UpsertRows({{1, 11}, {2, std::nullopt}});
        test.InsertKeys({3, 4});
        test.DeleteKeys({4});

        test.FillWithUploadActor({1, 2, 3, 4, 5}, 100);
        test.ExpectRows({{1, 11}, {2, std::nullopt}, {3, 100}});
    }

    Y_UNIT_TEST(UploadActorRetriesAllOverloadedShardsTogether) {
        TFillIfUnsetTest test(2);
        test.CheckOverloadRetriesShareAttempt();
    }

    Y_UNIT_TEST(ReplayPreservesLaterWrites) {
        TFillIfUnsetTest test;
        test.InsertKeys({1, 2, 3});
        test.Fill({1, 2, 3}, 100);
        test.ExpectRows({{1, 100}, {2, 100}, {3, 100}});

        test.UpsertRows({{1, 11}, {2, std::nullopt}});
        test.DeleteKeys({3});

        test.Fill({1, 2, 3}, 200);
        test.ExpectRows({{1, 11}, {2, std::nullopt}});
    }

    Y_UNIT_TEST(PreservesWritesWhileFillIsQueued) {
        TFillIfUnsetTest test;
        test.InsertKeys({1, 2, 3, 4});
        auto queuedFill = test.QueueFill({1, 2, 3, 4}, 100);

        test.UpsertRows({{1, 11}, {2, std::nullopt}});
        test.DeleteKeys({4});

        test.DeliverFill(*queuedFill);
        test.ExpectRows({{1, 11}, {2, std::nullopt}, {3, 100}});
    }

    Y_UNIT_TEST(PreservesPublicBulkUpsertWhileFillIsQueued) {
        TFillIfUnsetTest test;
        test.InsertKeys({1, 2, 3});
        auto queuedFill = test.QueueFill({1, 2, 3, 4}, 100);

        test.BulkUpsert({{1, 11}, {2, std::nullopt}, {4, 44}});

        test.DeliverFill(*queuedFill);
        test.ExpectRows({{1, 11}, {2, std::nullopt}, {3, 100}, {4, 44}});
    }

    Y_UNIT_TEST(PreservesBulkUpsertIfExistsWhileFillIsQueued) {
        TFillIfUnsetTest test;
        test.InsertKeys({1, 2, 3});
        auto queuedFill = test.QueueFill({1, 2, 3, 4}, 100);

        test.BulkUpsertIfExists({{1, 11}, {2, std::nullopt}, {4, 44}});

        test.DeliverFill(*queuedFill);
        test.ExpectRows({{1, 11}, {2, std::nullopt}, {3, 100}});
    }

    Y_UNIT_TEST(PreservesWritesAfterVolatileCommit) {
        CheckFillWaitsForVolatileWrite(true);
    }

    Y_UNIT_TEST(FillsUnsetCellsAfterVolatileAbort) {
        CheckFillWaitsForVolatileWrite(false);
    }

    Y_UNIT_TEST(PreservesSnapshotsBeforeAndAfterFill) {
        TFillIfUnsetTest test;
        test.UpsertRows({{1, 11}, {2, std::nullopt}});
        test.InsertKeys({3});
        const auto beforeFill = test.TakeSnapshot();

        test.Fill({1, 2, 3}, 100);
        const auto afterFill = test.TakeSnapshot();

        test.UpsertRows({{3, std::nullopt}});
        test.Fill({1, 2, 3}, 200);
        test.ExpectRows({{1, 11}, {2, std::nullopt}, {3, std::nullopt}});

        test.PublishColumnForReads();
        test.ExpectSnapshotRows(beforeFill, {{1, 11}, {2, std::nullopt}, {3, std::nullopt}});
        test.ExpectSnapshotRows(afterFill, {{1, 11}, {2, std::nullopt}, {3, 100}});
    }

    Y_UNIT_TEST(ReplayAfterShardRestartPreservesStoredValues) {
        TFillIfUnsetTest test;
        test.UpsertRows({{1, 11}, {2, std::nullopt}});
        test.InsertKeys({3, 4});
        test.Fill({1, 2, 3}, 100);

        test.RestartShard();
        test.ExpectRows({{1, 11}, {2, std::nullopt}, {3, 100}, {4, std::nullopt}});

        test.Fill({1, 2, 3, 4}, 200);
        test.ExpectRows({{1, 11}, {2, std::nullopt}, {3, 100}, {4, 200}});
    }

    Y_UNIT_TEST(SkipsReadingExternalValueDuringFill) {
        TFillIfUnsetTest test(TShardedTableOptions().ExternalStorage(true).Columns({
            {"key", "Uint32", true, false},
            {"value", "String", false, false},
        }));
        const TString payload(16 * 1024, 'v');
        test.UpsertRow(1, TCell(payload.data(), payload.size()));
        test.UpsertRow(2, TCell());
        test.InsertKeys({3});
        test.CompactShard();
        test.RestartShard();

        bool requestedPayload = false;
        auto observeReads = test.Runtime.AddObserver<TEvBlobStorage::TEvGet>([&](const auto& event) {
            const auto* get = event->Get();
            for (ui32 i = 0; i < get->QuerySize; ++i) {
                const auto& id = get->Queries[i].Id;
                if (!get->IsIndexOnly && id.TabletID() == test.GetShardId() && id.BlobSize() >= payload.size()) {
                    requestedPayload = true;
                }
            }
        });

        test.SendFill(test.MakeFillRequest({1, 2, 3}, TCell("fill", 4)));
        test.WaitFill();
        UNIT_ASSERT_C(!requestedPayload, "FillIfUnset fetched the stored blob");

        test.PublishColumnForReads();
        const auto result = test.ReadRows();
        UNIT_ASSERT_VALUES_EQUAL(result->GetRowsCount(), 3u);
        UNIT_ASSERT_VALUES_EQUAL(result->GetCells(0)[0].AsValue<ui32>(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(result->GetCells(0)[1].AsBuf(), payload);
        UNIT_ASSERT_VALUES_EQUAL(result->GetCells(1)[0].AsValue<ui32>(), 2u);
        UNIT_ASSERT(result->GetCells(1)[1].IsNull());
        UNIT_ASSERT_VALUES_EQUAL(result->GetCells(2)[0].AsValue<ui32>(), 3u);
        UNIT_ASSERT_VALUES_EQUAL(result->GetCells(2)[1].AsBuf(), "fill");
        UNIT_ASSERT_C(requestedPayload, "A regular read must fetch the cold blob");
    }

    Y_UNIT_TEST(PreservesBuildIdAcrossColumnFamilyChange) {
        TFillIfUnsetTest test;
        test.UpsertRows({{1, 11}, {2, std::nullopt}});
        test.InsertKeys({3});

        test.MoveValueToAlternateFamily();
        test.RestartShard();

        test.Fill({1, 2, 3}, 100);
        test.ExpectRows({{1, 11}, {2, std::nullopt}, {3, 100}});
    }

    Y_UNIT_TEST(RejectsStaleBuild) {
        TFillIfUnsetTest test;
        test.InsertKeys({1});
        auto request = test.MakeFillRequest({1}, 100);
        auto& target = *request->Record.MutableFillIfUnset();
        target.SetBuildIndexId(target.GetBuildIndexId() + 1);
        test.SendFill(std::move(request));
        test.WaitFill(NKikimrTxDataShard::TError::SCHEME_CHANGED);
        test.ExpectRows({{1, std::nullopt}});
    }

    Y_UNIT_TEST(RejectsEmptyFillIfUnset) {
        TFillIfUnsetTest test;
        test.UpsertRows({{1, 11}});
        auto request = test.MakeFillRequest({1}, 100);
        request->Record.MutableFillIfUnset()->Clear();
        test.SendFill(std::move(request));
        test.WaitFill(NKikimrTxDataShard::TError::SCHEME_CHANGED);
        test.ExpectRows({{1, 11}});
    }
}

} // namespace NKikimr
