#include "datashard_ut_common_kqp.h"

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
        std::tie(Shards, TableId) = CreateShardedTable(Server, Writer, "/Root", "Table", TShardedTableOptions().Shards(shardCount));
    }

    void WriteKeys(std::initializer_list<ui32> keys, bool erase = false) {
        std::vector<TCell> cells;
        for (ui32 key : keys) {
            cells.push_back(TCell::Make(key));
        }
        Write(erase ? TWrite::TOperation::OPERATION_DELETE : TWrite::TOperation::OPERATION_UPSERT, {KeyColumn}, cells);
    }

    void WriteValue(ui32 key, std::optional<ui32> value) {
        Write(TWrite::TOperation::OPERATION_UPSERT, {KeyColumn, ValueColumn},
            {TCell::Make(key), value ? TCell::Make(*value) : TCell()});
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

    void StartVolatileWrite(ui64 txId, const TRows& values) {
        UNIT_ASSERT_VALUES_EQUAL(Shards.size(), 2u);
        auto prepare = [&](size_t partition, const TRows& rows) {
            std::vector<TCell> cells;
            for (const auto& [key, value] : rows) {
                cells.push_back(TCell::Make(key));
                cells.push_back(value ? TCell::Make(*value) : TCell());
            }
            auto request = MakeWriteRequest(txId, TWrite::MODE_VOLATILE_PREPARE, TWrite::TOperation::OPERATION_UPSERT, TableId,
                std::vector<ui32>{KeyColumn, ValueColumn}, cells);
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

    THolder<TUpload> MakeFillRequest(std::initializer_list<ui32> keys, ui32 value) const {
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

        const auto cells = TSerializedCellVec::Serialize({TCell::Make(value)});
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

    void CheckRows(const TRows& expected) {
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
};

} // namespace

Y_UNIT_TEST_SUITE(DataShardFillIfUnset) {
    Y_UNIT_TEST(PreservesWritesAndDeletedRows) {
        TFillIfUnsetTest test;
        test.WriteKeys({1, 2, 3, 4});

        TBlockEvents<TUpload> fills(test.Runtime);
        test.SendFill({1, 2, 3, 4, 5}, 100);
        test.Runtime.WaitFor("queued conditional upload", [&] { return !fills.empty(); }, TDuration::Seconds(10));

        test.WriteValue(1, 11);
        test.WriteValue(2, std::nullopt);
        test.WriteKeys({4}, true);
        fills.Stop().Unblock();
        test.WaitFill();

        const TFillIfUnsetTest::TRows expected{{1, 11}, {2, std::nullopt}, {3, 100}};
        test.CheckRows(expected);
        test.SendFill({1, 2, 3, 4, 5}, 200);
        test.WaitFill();
        test.CheckRows(expected);
    }

    Y_UNIT_TEST_TWIN(PreservesBulkUpsertValues, UpsertIfExists) {
        TFillIfUnsetTest test;
        test.WriteKeys({1, 2, 3});

        TBlockEvents<TUpload> fills(test.Runtime, [](const auto& event) {
            return event->Get()->Record.HasFillIfUnset();
        });
        test.SendFill({1, 2, 3, 4}, 100);
        test.Runtime.WaitFor("queued conditional upload", [&] { return !fills.empty(); }, TDuration::Seconds(10));

        const TFillIfUnsetTest::TRows values{{1, 11}, {2, std::nullopt}, {4, 44}};
        TFillIfUnsetTest::TRows expected{{1, 11}, {2, std::nullopt}, {3, 100}};
        if (UpsertIfExists) {
            test.BulkUpsertIfExists(values);
        } else {
            test.BulkUpsert(values);
            expected.emplace(4, 44);
        }

        fills.Stop().Unblock();
        test.WaitFill();
        test.CheckRows(expected);
    }

    Y_UNIT_TEST(PreservesPendingVolatileWrite) {
        TFillIfUnsetTest test(2);
        test.WriteKeys({1, 2, 3});
        const auto shardActor = test.ResolveFirstShard();

        constexpr ui64 txId = 1001;
        TBlockEvents<TEvTxProcessing::TEvReadSet> readSets(test.Runtime, [](const auto& event) {
            return event->Get()->Record.GetTxId() == txId;
        });
        test.StartVolatileWrite(txId, {{1, 11}, {2, std::nullopt}});
        test.Runtime.WaitFor("pending write exchanged readsets", [&] { return readSets.size() >= 2; }, TDuration::Seconds(10));

        // Deliver the upload to the tablet while the conflicting write is still pending.
        bool delivered = false;
        auto observeUpload = test.Runtime.AddObserver<TUpload>([&](const auto& event) {
            delivered |= event->GetRecipientRewrite() == shardActor;
        });
        test.SendFill({1, 2, 3}, 100);
        test.Runtime.WaitFor("conditional upload delivered", [&] { return delivered; }, TDuration::Seconds(10));

        readSets.Stop().Unblock();
        test.WaitVolatileWrite();
        test.WaitFill();
        test.CheckRows({{1, 11}, {2, std::nullopt}, {3, 100}});
    }

    Y_UNIT_TEST(RejectsStaleBuild) {
        TFillIfUnsetTest test;
        test.WriteKeys({1});
        auto request = test.MakeFillRequest({1}, 100);
        auto& target = *request->Record.MutableFillIfUnset();
        target.SetBuildIndexId(target.GetBuildIndexId() + 1);
        test.SendFill(std::move(request));
        test.WaitFill(NKikimrTxDataShard::TError::SCHEME_CHANGED);
        test.CheckRows({{1, std::nullopt}});
    }

    Y_UNIT_TEST(RejectsEmptyFillIfUnset) {
        TFillIfUnsetTest test;
        test.WriteValue(1, 11);
        auto request = test.MakeFillRequest({1}, 100);
        request->Record.MutableFillIfUnset()->Clear();
        test.SendFill(std::move(request));
        test.WaitFill(NKikimrTxDataShard::TError::SCHEME_CHANGED);
        test.CheckRows({{1, 11}});
    }
}

} // namespace NKikimr
