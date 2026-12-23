#pragma once

#include <ydb/core/testlib/tablet_helpers.h>
#include <ydb/core/tx/datashard/datashard_ut_common_kqp.h>
#include <ydb/core/tx/datashard/ut_common/datashard_ut_common.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/map.h>

#include <functional>
#include <optional>

namespace NKikimr::NDataShard::NTest {

using namespace Tests;
using TWrite = NKikimrDataEvents::TEvWrite;

class TUploadTestTable {
protected:
    static constexpr ui32 KeyColumn = 1;
    static constexpr ui32 ValueColumn = 2;

public:
    using TRows = TMap<ui32, std::optional<ui32>>;

    TUploadTestTable(const TShardedTableOptions& options,
        const std::function<void(NKikimrSchemeOp::TColumnDescription&)>& configureValueColumn,
        const NKikimrConfig::TFeatureFlags& featureFlags = {})
        : Server(new TServer(TServerSettings(Ports.GetPort(2134))
            .SetDomainName("Root").SetUseRealThreads(false).SetEnableDataShardVolatileTransactions(true)))
        , Runtime(*Server->GetRuntime())
        , Writer(Runtime.AllocateEdgeActor())
    {
        Runtime.GetAppData().FeatureFlags.MergeFrom(featureFlags);
        InitRoot(Server, Writer);
        auto configureTable = Runtime.AddObserver<TEvDataShard::TEvProposeTransaction>([&](auto& ev) {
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
                    configureValueColumn(column);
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
        // Inspect stored cells through the tablet's local MiniKQL test interface.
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
