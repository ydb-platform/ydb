#include "datashard_ut_common_kqp.h"

#include <ydb/core/base/blobstorage.h>
#include <ydb/core/base/tablet_pipecache.h>
#include <ydb/core/protos/generated_column.pb.h>
#include <ydb/core/testlib/actors/block_events.h>
#include <ydb/core/testlib/tablet_helpers.h>
#include <ydb/core/tx/datashard/ut_common/datashard_ut_common.h>
#include <ydb/core/tx/scheme_cache/scheme_cache.h>
#include <ydb/core/tx/tx_processing.h>
#include <ydb/core/tx/tx_proxy/proxy.h>
#include <ydb/core/tx/tx_proxy/upload_rows.h>
#include <ydb/library/generated_columns/row_program.h>

#include <yql/essentials/minikql/mkql_program_builder.h>
#include <yql/essentials/parser/pg_wrapper/interface/type_desc.h>
#include <yql/essentials/public/decimal/yql_decimal.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/map.h>

#include <optional>
#include <type_traits>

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

    explicit TFillIfUnsetTest(const TShardedTableOptions& options,
        const NKikimrSchemeOp::TDefaultExpressionColumnDescription& expression = {},
        const NKikimrConfig::TFeatureFlags& featureFlags = {})
        : Server(new TServer(TServerSettings(Ports.GetPort(2134))
            .SetDomainName("Root").SetUseRealThreads(false).SetEnableDataShardVolatileTransactions(true)))
        , Runtime(*Server->GetRuntime())
        , Writer(Runtime.AllocateEdgeActor())
        , Uploader(Runtime.AllocateEdgeActor())
    {
        Runtime.GetAppData().FeatureFlags.MergeFrom(featureFlags);
        InitRoot(Server, Writer);
        // Supply the active build metadata at the SchemeShard-to-DataShard boundary.
        auto installBuild = Runtime.AddObserver<TEvDataShard::TEvProposeTransaction>([&](auto& ev) {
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
                    if (expression.GetStored()) {
                        *column.MutableDefaultFromExpression() = expression;
                    }
                }
            }
            record.SetTxBody(tx.SerializeAsString());
        });
        std::tie(Shards, TableId) = CreateShardedTable(Server, Writer, "/Root", "Table", options);
    }

    void InsertKeys(std::initializer_list<ui32> keys) {
        WriteKeys(TWrite::TOperation::OPERATION_UPSERT, keys);
    }

    void InsertKeyOnShard(ui32 key, size_t shardIndex) {
        Write(TWrite::TOperation::OPERATION_UPSERT, {KeyColumn}, {TCell::Make(key)}, shardIndex);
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

    TActorId StartFillWithUploadActor(std::initializer_list<ui32> keys, ui32 value, ui64 sourceTabletId = 0) {
        Ydb::Type type;
        type.set_type_id(Ydb::Type::UINT32);
        auto types = std::make_shared<NTxProxy::TUploadTypes>(NTxProxy::TUploadTypes{{"key", type}, {"value", type}});
        auto rows = std::make_shared<NTxProxy::TUploadRows>();
        const auto cells = TSerializedCellVec::Serialize({TCell::Make(value)});
        for (ui32 key : keys) {
            rows->emplace_back(TSerializedCellVec({TCell::Make(key)}), cells);
        }

        return Runtime.Register(NTxProxy::CreateUploadColumnBuild(Uploader, "/Root", "/Root/Table", std::move(types), std::move(rows),
            NTxProxy::TColumnBuildTarget{BuildId, ValueColumn, sourceTabletId}));
    }

    TEvTxUserProxy::TEvUploadRowsResponse::TPtr WaitUploadActorResponse() {
        return Runtime.GrabEdgeEventRethrow<TEvTxUserProxy::TEvUploadRowsResponse>(Uploader);
    }

    void CheckUploadAfterSourceSplit() {
        InsertKeys({1, 100});
        const auto sourceTablet = GetShardId();
        TActorId uploader;
        TBlockEvents<TEvTxProxySchemeCache::TEvNavigateKeySet> resolving(Runtime, [&](const auto& event) {
            return event->Sender == uploader;
        });
        ui32 uploadCount = 0;
        auto observeUploads = Runtime.AddObserver<TUpload>([&](const auto&) { ++uploadCount; });
        uploader = StartFillWithUploadActor({1}, 555, sourceTablet);
        Runtime.WaitFor("uploader schema lookup", [&] { return !resolving.empty(); }, TDuration::Seconds(10));

        SetSplitMergePartCountLimit(&Runtime, -1);
        WaitTxNotification(Server, Writer, AsyncSplitTable(Server, Writer, "/Root/Table", sourceTablet, 50));
        Shards = GetTableShards(Server, Writer, "/Root/Table");
        UNIT_ASSERT_VALUES_EQUAL(Shards.size(), 2u);
        UNIT_ASSERT(Shards[0] != sourceTablet && Shards[1] != sourceTablet);

        resolving.Stop().Unblock();
        const auto response = WaitUploadActorResponse();
        UNIT_ASSERT_VALUES_EQUAL_C(response->Get()->Status, Ydb::StatusIds::UNAVAILABLE, response->Get()->Issues.ToString());
        UNIT_ASSERT_STRING_CONTAINS(response->Get()->Issues.ToString(), "source partition changed");
        UNIT_ASSERT_VALUES_EQUAL(uploadCount, 0u);
        ExpectRows({{1, std::nullopt}});
        ExpectRows({{100, std::nullopt}}, 1);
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

    void CheckOverloadRetriesAcrossShards() {
        TBlockEvents<TUpload> uploads(Runtime);
        constexpr ui32 secondKey = 1u << 31;
        const auto uploader = StartFillWithUploadActor({1, secondKey}, 100);
        Runtime.EnableScheduleForActor(uploader);
        Runtime.WaitFor("two initial requests", [&] { return uploads.size() == 2; }, TDuration::Seconds(10));

        size_t overloadReady = 0;
        auto observeReady = Runtime.AddObserver<TEvDataShard::TEvOverloadReady>([&](const auto& event) {
            overloadReady += event->GetRecipientRewrite() == uploader;
        });
        std::deque<TUpload::TPtr> originals;
        originals.swap(uploads);
        for (const auto& upload : originals) {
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

        // Both shards can retry while the original requests are still retained.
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

    ui64 GetShardId(size_t shardIndex = 0) const {
        return Shards.at(shardIndex);
    }

    const TTableId& GetTableId() const {
        return TableId;
    }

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

    TRowVersion TakeSnapshot() {
        return CreateVolatileSnapshot(Server, {"/Root/Table"});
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

    std::unique_ptr<TEvDataShard::TEvReadResult> ReadRows(const TRowVersion& snapshot = {}, const TVector<ui32>& columns = {}) {
        const auto tables = GetTables(Server, Shards.front()).first;
        const auto& description = tables.at("Table").GetDescription();
        auto request = GetBaseReadRequest(TableId, description, ++ReadId, NKikimrDataEvents::FORMAT_CELLVEC, snapshot);
        if (!columns.empty()) {
            request->Record.ClearColumns();
            for (ui32 column : columns) {
                request->Record.AddColumns(column);
            }
        }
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

    void ExpectRows(const TRows& expected, size_t shardIndex = 0) {
        // Inspect the building column through the tablet's local MiniKQL test interface.
        auto request = MakeHolder<TEvTablet::TEvLocalMKQL>();
        request->Record.MutableProgram()->MutableProgram()->SetText(R"((
            (let range '('('key (Null) (Void))))
            (let result (SelectRange '__user__Table range '('key 'value) '()))
            (return (AsList (SetResult 'Result result)))
        ))");
        Runtime.SendToPipe(Shards.at(shardIndex), Writer, request.Release(), 0, GetPipeConfigWithRetries());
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

    void Write(TWrite::TOperation::EOperationType op, const std::vector<ui32>& columns,
        const std::vector<TCell>& cells, size_t shardIndex = 0)
    {
        auto request = MakeWriteRequest(std::nullopt, TWrite::MODE_IMMEDIATE, op, TableId, columns, cells);
        Runtime.SendToPipe(Shards.at(shardIndex), Writer, request.release(), 0, GetPipeConfigWithRetries());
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

class TGeneratedColumnScanTest : public TFillIfUnsetTest {
public:
    static constexpr ui64 BuildId = 42;

    explicit TGeneratedColumnScanTest(bool seedRow = true)
        : TFillIfUnsetTest(TShardedTableOptions().Columns({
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
    TFillIfUnsetTest test(TShardedTableOptions().Columns(columns), expression, flags);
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
        TFillIfUnsetTest test;
        test.SendAndWait(test.MakeDefaultScan(1, test.TakeSnapshot()));
        const auto response = test.WaitTerminalResponse();
        UNIT_ASSERT_VALUES_EQUAL_C(response.GetStatus(), NKikimrIndexBuilder::DONE, response.DebugString());
        UNIT_ASSERT_C(!response.HasMeteringStats(), response.DebugString());
        UNIT_ASSERT(!response.HasLastKeyAck());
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

    Y_UNIT_TEST_TWIN(RetriedUploadDiagnostics, Generated) {
        std::conditional_t<Generated, TGeneratedColumnScanTest, TFillIfUnsetTest> test;
        auto request = [&] {
            if constexpr (Generated) {
                return test.MakeScan();
            } else {
                test.InsertKeys({100});
                return test.MakeDefaultScan(1, test.TakeSnapshot());
            }
        }();
        request->Record.MutableScanSettings()->SetMaxBatchRetries(1);
        const auto buildId = request->Record.GetId();
        TTestActorRuntime& runtime = test.Runtime;
        const auto client = runtime.AllocateEdgeActor();
        std::optional<NKikimrTxDataShard::TEvBuildIndexProgressResponse> progress;
        auto observeProgress = runtime.AddObserver<TEvDataShard::TEvBuildIndexProgressResponse>([&](const auto& event) {
            const auto& record = event->Get()->Record;
            if (record.GetId() == buildId && record.GetStatus() == NKikimrIndexBuilder::IN_PROGRESS) {
                progress = record;
            }
        });

        TBlockEvents<TUpload> uploads(runtime);
        runtime.SendToPipe(test.GetShardId(), client, request.Release(), 0, GetPipeConfigWithRetries());
        runtime.WaitFor("first upload attempt", [&] { return !uploads.empty(); }, TDuration::Seconds(10));
        UNIT_ASSERT_VALUES_EQUAL(uploads.size(), 1u);
        const auto firstUploader = uploads.front()->Sender;
        uploads.clear();

        bool sawFailedAttempt = false;
        auto observeFailure = runtime.AddObserver<TEvTxUserProxy::TEvUploadRowsResponse>([&](const auto& event) {
            if (event->Sender == firstUploader) {
                UNIT_ASSERT_VALUES_EQUAL(event->Get()->Status, Ydb::StatusIds::UNAVAILABLE);
                UNIT_ASSERT_STRING_CONTAINS(event->Get()->Issues.ToString(), "Failed to connect to shard");
                sawFailedAttempt = true;
            }
        });
        runtime.Send(new IEventHandle(firstUploader, client, new TEvPipeCache::TEvDeliveryProblem(test.GetShardId(), false)));
        runtime.WaitFor("retried upload attempt", [&] { return !uploads.empty(); }, TDuration::Seconds(10));
        UNIT_ASSERT(sawFailedAttempt);
        UNIT_ASSERT(!progress);
        UNIT_ASSERT_VALUES_EQUAL(uploads.size(), 1u);
        UNIT_ASSERT_VALUES_UNEQUAL(uploads.front()->Sender, firstUploader);
        uploads.Stop().Unblock();

        const auto terminal = test.WaitTerminalResponse();
        UNIT_ASSERT_VALUES_EQUAL_C(terminal.GetStatus(), NKikimrIndexBuilder::DONE, terminal.DebugString());
        UNIT_ASSERT(progress);
        UNIT_ASSERT_VALUES_EQUAL(progress->GetUploadStatus(), Ydb::StatusIds::SUCCESS);
        UNIT_ASSERT_VALUES_EQUAL(terminal.GetUploadStatus(), Ydb::StatusIds::SUCCESS);
        const int expectedIssues = Generated ? 0 : 1;
        UNIT_ASSERT_VALUES_EQUAL_C(progress->IssuesSize(), expectedIssues, progress->DebugString() + terminal.DebugString());
        UNIT_ASSERT_VALUES_EQUAL_C(terminal.IssuesSize(), expectedIssues, terminal.DebugString());
        if constexpr (!Generated) {
            UNIT_ASSERT_STRING_CONTAINS(progress->GetIssues(0).message(), "Failed to connect to shard");
            UNIT_ASSERT_VALUES_EQUAL(terminal.GetIssues(0).message(), progress->GetIssues(0).message());
        }
        test.ExpectRows({{100, Generated ? 93u : 555u}});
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
            auto request = test.MakeFillRequest({100}, 123);
            auto& record = request->Record;
            record.ClearFillIfUnset();
            record.ClearUpsertIfExists();
            record.ClearDisableChangeCollection();
            record.ClearSchemaVersion();
            record.MutableRowScheme()->ClearValueColumnIds();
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

    Y_UNIT_TEST(UploadActorAcceptsMatchingSourceShard) {
        TFillIfUnsetTest test;
        test.InsertKeys({1});
        ui32 uploads = 0;
        auto observe = test.Runtime.AddObserver<TUpload>([&](const auto&) { ++uploads; });

        test.StartFillWithUploadActor({1}, 555, test.GetShardId());
        const auto response = test.WaitUploadActorResponse();
        UNIT_ASSERT_VALUES_EQUAL_C(response->Get()->Status, Ydb::StatusIds::SUCCESS, response->Get()->Issues.ToString());
        UNIT_ASSERT_VALUES_EQUAL(uploads, 1u);
        test.ExpectRows({{1, 555}});
    }

    Y_UNIT_TEST_TWIN(UploadActorRejectsChangedSourcePartition, MultipleShards) {
        constexpr ui32 secondKey = 1u << 31;
        TFillIfUnsetTest test(MultipleShards ? 2 : 1);
        test.InsertKeys({1});
        if (MultipleShards) {
            test.InsertKeyOnShard(secondKey, 1);
        }
        ui32 uploads = 0;
        auto observe = test.Runtime.AddObserver<TUpload>([&](const auto&) { ++uploads; });

        if (MultipleShards) {
            test.StartFillWithUploadActor({1, secondKey}, 555, test.GetShardId());
        } else {
            test.StartFillWithUploadActor({1}, 555, test.GetShardId() + 1);
        }
        const auto response = test.WaitUploadActorResponse();
        UNIT_ASSERT_VALUES_EQUAL_C(response->Get()->Status, Ydb::StatusIds::UNAVAILABLE, response->Get()->Issues.ToString());
        UNIT_ASSERT_STRING_CONTAINS(response->Get()->Issues.ToString(), "source partition changed");
        UNIT_ASSERT_VALUES_EQUAL(uploads, 0u);
        test.ExpectRows({{1, std::nullopt}});
        if (MultipleShards) {
            test.ExpectRows({{secondKey, std::nullopt}}, 1);
        }
    }

    Y_UNIT_TEST(UploadActorRejectsSplitSourceBeforeResolving) {
        TFillIfUnsetTest test;
        test.CheckUploadAfterSourceSplit();
    }

    Y_UNIT_TEST(UploadActorRetriesAllOverloadedShardsTogether) {
        TFillIfUnsetTest test(2);
        test.CheckOverloadRetriesAcrossShards();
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
