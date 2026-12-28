#include "ut_common/upload_test_table.h"

#include <ydb/core/base/blobstorage.h>
#include <ydb/core/testlib/actors/block_events.h>
#include <ydb/core/testlib/tablet_helpers.h>
#include <ydb/core/tx/datashard/ut_common/datashard_ut_common.h>
#include <ydb/core/tx/tx_processing.h>
#include <ydb/core/tx/tx_proxy/proxy.h>
#include <ydb/core/tx/tx_proxy/upload_rows.h>

#include <library/cpp/testing/unittest/registar.h>

#include <optional>

namespace NKikimr {
namespace {

using namespace Tests;
using TWrite = NKikimrDataEvents::TEvWrite;
using TUpload = TEvDataShard::TEvUploadRowsRequest;

class TFillIfUnsetTest : public NDataShard::NTest::TUploadTestTable {
    static constexpr ui64 TargetId = 42;

public:
    explicit TFillIfUnsetTest(ui32 shardCount = 1)
        : TFillIfUnsetTest(TShardedTableOptions().Shards(shardCount))
    {}

    explicit TFillIfUnsetTest(const TShardedTableOptions& options)
        : TUploadTestTable(options, [](auto& value) {
            // Supply the target identity checked by the conditional upload.
            value.SetIsBuildInProgress(true);
            value.SetBuildIndexId(TargetId);
        })
    {}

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
        record.MutableFillIfUnset()->SetBuildIndexId(TargetId);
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
        Runtime.SendToPipe(Shards.front(), FillReplyTo, request.Release(), 0, GetPipeConfigWithRetries());
    }

    void SendFill(std::initializer_list<ui32> keys, ui32 value) {
        SendFill(MakeFillRequest(keys, value));
    }

    void WaitFill(NKikimrTxDataShard::TError::EKind expected = NKikimrTxDataShard::TError::OK) {
        const auto result = Runtime.GrabEdgeEventRethrow<TEvDataShard::TEvUploadRowsResponse>(FillReplyTo);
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

    void CompactShard() {
        CompactTable(Runtime, Shards.front(), TableId);
    }

    void MakeValueReadable() {
        // Clear the fixture's target metadata for read assertions after the last upload.
        auto& shard = FirstShard();
        const auto& table = *shard.GetUserTables().at(TableId.PathId.LocalPathId);
        NKikimrSchemeOp::TTableDescription schema;
        table.GetSchema(schema);
        auto* value = FindIfPtr(*schema.MutableColumns(), [](const auto& column) {
            return column.GetId() == ValueColumn;
        });
        UNIT_ASSERT(value);
        value->SetIsBuildInProgress(false);
        value->ClearBuildIndexId();
        shard.SetUserTable(TableId.PathId, MakeIntrusive<NDataShard::TUserTable>(table, schema));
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

private:
    const TActorId FillReplyTo = Runtime.AllocateEdgeActor();
};

void CheckFillWaitsForVolatileWrite(bool commit, const TFillIfUnsetTest::TRows& expectedRows) {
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
    }
    test.WaitFill();
    test.ExpectRows(expectedRows);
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

    Y_UNIT_TEST(AcceptsLegacyColumnIdOnWire) {
        TFillIfUnsetTest test;
        test.InsertKeys({1});

        auto request = test.MakeFillRequest({1}, 100);
        auto& target = *request->Record.MutableFillIfUnset();
        target.mutable_unknown_fields()->AddVarint(2, request->Record.GetRowScheme().GetValueColumnIds(0));
        UNIT_ASSERT(target.ParseFromString(target.SerializeAsString()));
        test.SendFill(std::move(request));
        test.WaitFill();
        test.ExpectRows({{1, 100}});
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
        CheckFillWaitsForVolatileWrite(/*commit=*/true, {{1, 11}, {2, std::nullopt}, {3, 100}});
    }

    Y_UNIT_TEST(FillsUnsetCellsAfterVolatileAbort) {
        CheckFillWaitsForVolatileWrite(/*commit=*/false, {{1, 100}, {2, 100}, {3, 100}});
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

        test.MakeValueReadable();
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

        test.MakeValueReadable();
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

    Y_UNIT_TEST(RejectsMismatchedTargetId) {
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
