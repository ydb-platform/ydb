#pragma once

#include <ydb/core/protos/generated_column.pb.h>
#include <ydb/core/testlib/tablet_helpers.h>
#include <ydb/core/tx/datashard/datashard_ut_common_kqp.h>
#include <ydb/core/tx/datashard/ut_common/datashard_ut_common.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/map.h>

#include <optional>

namespace NKikimr::NDataShard::NTest {

using namespace Tests;
using TWrite = NKikimrDataEvents::TEvWrite;

class TColumnBuildTest {
protected:
    static constexpr ui32 KeyColumn = 1;
    static constexpr ui32 ValueColumn = 2;

public:
    static constexpr ui64 BuildId = 42;
    using TRows = TMap<ui32, std::optional<ui32>>;

    explicit TColumnBuildTest(ui32 shardCount = 1)
        : TColumnBuildTest(TShardedTableOptions().Shards(shardCount))
    {}

    explicit TColumnBuildTest(const TShardedTableOptions& options,
        const NKikimrSchemeOp::TDefaultExpressionColumnDescription& expression = {},
        const NKikimrConfig::TFeatureFlags& featureFlags = {})
        : Server(new TServer(TServerSettings(Ports.GetPort(2134))
            .SetDomainName("Root").SetUseRealThreads(false).SetEnableDataShardVolatileTransactions(true)))
        , Runtime(*Server->GetRuntime())
        , Writer(Runtime.AllocateEdgeActor())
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

    TActorId ResolveFirstShard() {
        return ResolveTablet(Runtime, Shards.front());
    }

    NDataShard::TDataShard& FirstShard() {
        auto* shard = dynamic_cast<NDataShard::TDataShard*>(Runtime.FindActor(ResolveFirstShard()));
        UNIT_ASSERT(shard);
        return *shard;
    }

    void RestartShard() {
        RebootTablet(Runtime, Shards.front(), Writer);
    }

    ui64 GetShardId(size_t shardIndex = 0) const {
        return Shards.at(shardIndex);
    }

    const TTableId& GetTableId() const {
        return TableId;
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

protected:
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

private:
    TPortManager Ports;

protected:
    const TServer::TPtr Server;

public:
    TTestActorRuntime& Runtime;

protected:
    const TActorId Writer;
    TTableId TableId;
    TVector<ui64> Shards;

private:
    ui64 ReadId = 0;
};

} // namespace NKikimr::NDataShard::NTest
