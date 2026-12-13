#include <ydb/core/base/tablet.h>
#include <ydb/core/control/lib/immediate_control_board_impl.h>
#include <ydb/core/formats/arrow/arrow_helpers.h>
#include <ydb/core/testlib/actors/block_events.h>
#include <ydb/core/testlib/tx_helpers.h>
#include <ydb/core/tx/columnshard/blobs_action/abstract/write.h>
#include <ydb/core/tx/columnshard/columnshard_impl.h>
#include <ydb/core/tx/columnshard/engines/reader/actor/actor.h>
#include <ydb/core/tx/columnshard/engines/writer/buffer/events.h>
#include <ydb/core/tx/columnshard/hooks/testing/controller.h>
#include <ydb/core/tx/columnshard/operations/events.h>
#include <ydb/core/tx/columnshard/overload_manager/overload_manager_service.h>
#include <ydb/core/tx/columnshard/test_helper/columnshard_ut_common.h>
#include <ydb/core/tx/columnshard/test_helper/shard_reader.h>
#include <ydb/core/tx/columnshard/test_helper/shard_writer.h>
#include <ydb/core/tx/columnshard/transactions/operators/ev_write/sync.h>

#include <contrib/libs/apache/arrow/cpp/src/arrow/array/util.h>
#include <util/generic/size_literals.h>

namespace NKikimr::NColumnShard {

using namespace NTxUT;

namespace {

using TOverload = NOverload::TOverloadManagerServiceOperator;

constexpr ui64 TableId = 1;
constexpr ui64 TxId = 100;
constexpr ui64 SecondTxId = TxId + 2;
constexpr auto Timeout = TDuration::Seconds(10);

class TTestShard {
    using TController = NYDBTest::NColumnShard::TController;

public:
    NYDBTest::TControllers::TGuard<TController> Controller = NYDBTest::TControllers::RegisterCSControllerGuard<TController>();
    TTestBasicRuntime Runtime;
    TActorId Sender;
    TestTableDescription Table;

    explicit TTestShard(bool enableWriteBatching = false) {
        TTester::Setup(Runtime);
        if (enableWriteBatching) {
            auto& config = Runtime.GetAppData(0).ColumnShardConfig;
            config.SetOnlyBulkUpsertWritingBuffer(false);
            config.SetWritingBufferDurationMs(TDuration::Minutes(1).MilliSeconds());
        }
        Sender = Runtime.AllocateEdgeActor();
        Y_UNUSED(PrepareTablet(Runtime, TableId, Table.Schema, Table.Pk.size(), Table.Standalone));
    }

    const TColumnShard& Tablet() {
        return *Controller->GetTheOnlyShard();
    }

    auto BlockCommitCompletion() {
        return TBlockEvents<TEvTablet::TEvCommitResult>(Runtime, [this](const auto& ev) {
            if (ev->Get()->TabletID != TTestTxConfig::TxTablet0) {
                return false;
            }
            const auto& controller = Tablet().GetProgressTxController();
            return controller.GetFirstPendingSnapshot() && !controller.GetNextTxToExecute();
        });
    }

    auto BlockNoTxEnqueueCompletion() {
        return TBlockEvents<TEvTablet::TEvCommitResult>(Runtime, [this](const auto& ev) {
            if (ev->Get()->TabletID != TTestTxConfig::TxTablet0) {
                return false;
            }
            const auto next = Tablet().GetProgressTxController().GetNextTxToExecute();
            return next && next->Kind == IPlannedTxs::EQueueEntryKind::NoTxWrite;
        });
    }

    TPlanStep ProposeSchemaV2() {
        NKikimrTxColumnShard::TSchemaTxBody tx;
        UNIT_ASSERT(tx.ParseFromString(TTestSchema::AlterTableTxBody(TableId, true, 2, Table.Schema, Table.Pk, {})));
        tx.MutableAlterTable()->MutableSchema()->SetVersion(2);
        return ProposeSchemaTx(Runtime, Sender, tx.SerializeAsString(), TxId);
    }

    TPlanStep PrepareTwoWrites() {
        const auto& schema = Table.Schema;
        UNIT_ASSERT(WriteData(Runtime, Sender, SecondTxId, TableId, MakeTestBlob({ 1, 2 }, schema), schema, false, nullptr,
            NEvWrite::EModificationType::Replace, SecondTxId));
        auto write = Runtime.GrabEdgeEvent<NEvents::TDataEvents::TEvWriteResult>(Sender);
        UNIT_ASSERT_VALUES_EQUAL(write->Get()->Record.TxLocksSize(), 1);
        TShardWriter writer(Runtime, TTestTxConfig::TxTablet0, TableId, SecondTxId);
        UNIT_ASSERT_VALUES_EQUAL(
            writer.StartCommitWithLock(SecondTxId, write->Get()->Record.GetTxLocks(0)), NKikimrDataEvents::TEvWriteResult::STATUS_PREPARED);

        std::vector<ui64> writeIds;
        UNIT_ASSERT(WriteData(Runtime, Sender, TxId, TableId, MakeTestBlob({ 0, 1 }, schema), schema, true, &writeIds));
        return ProposeCommit(Runtime, Sender, TxId, writeIds);
    }

    void Plan(TPlanStep step, std::initializer_list<ui64> txIds) {
        auto plan = MakeHolder<TEvTxProcessing::TEvPlanStep>(step.Val(), 0, TTestTxConfig::TxTablet0);
        for (ui64 txId : txIds) {
            plan->Record.AddTransactions()->SetTxId(txId);
        }
        ForwardToTablet(Runtime, TTestTxConfig::TxTablet0, Sender, plan.Release());
    }

    TPlanStep StartDistributedCommit(ui64 peerTabletId) {
        UNIT_ASSERT(WriteData(Runtime, Sender, TxId, TableId, MakeTestBlob({ 2, 3 }, Table.Schema), Table.Schema, false, nullptr,
            NEvWrite::EModificationType::Replace, TxId));
        const auto write = Runtime.GrabEdgeEvent<NEvents::TDataEvents::TEvWriteResult>(Sender, Timeout);
        UNIT_ASSERT(write);
        UNIT_ASSERT_VALUES_EQUAL(write->Get()->Record.TxLocksSize(), 1);

        auto commit = MakeHolder<NEvents::TDataEvents::TEvWrite>(TxId, NKikimrDataEvents::TEvWrite::MODE_PREPARE);
        auto& locks = *commit->Record.MutableLocks();
        locks.SetOp(NKikimrDataEvents::TKqpLocks::Commit);
        *locks.AddLocks() = write->Get()->Record.GetTxLocks(0);
        locks.AddSendingShards(Tablet().TabletID());
        locks.AddSendingShards(peerTabletId);
        locks.AddReceivingShards(Tablet().TabletID());
        locks.SetArbiterColumnShard(Tablet().TabletID());
        ForwardToTablet(Runtime, Tablet().TabletID(), Sender, commit.Release());
        const auto prepared = Runtime.GrabEdgeEvent<NEvents::TDataEvents::TEvWriteResult>(Sender, Timeout);
        UNIT_ASSERT(prepared);
        UNIT_ASSERT_VALUES_EQUAL(prepared->Get()->Record.GetStatus(), NKikimrDataEvents::TEvWriteResult::STATUS_PREPARED);

        const TPlanStep step(prepared->Get()->Record.GetMinStep());
        Plan(step, { TxId });
        const auto op =
            Tablet().GetProgressTxController().GetTxOperatorAs<TEvWriteCommitSyncTransactionOperator>(TxId, ETxOperatorStatus::InProgress);
        Runtime.WaitFor("local vote cast, waiting for peer", [&] {
            return op->SerializeToProto().GetPrimaryTabletData().HasTxBroken();
        }, Timeout);
        return step;
    }

    void WaitForBlockedCommit(const TBlockEvents<TEvTablet::TEvCommitResult>& commits) {
        Runtime.WaitFor("local commit awaiting completion", [&] {
            return !commits.empty();
        }, Timeout);
    }

    TString MakeWriteWithLargeNonKeyColumn() const {
        const auto schema = NArrow::MakeArrowSchema(Table.Schema);
        auto batch = NArrow::DeserializeBatch(MakeTestBlob({ 1, 2 }, Table.Schema), schema);
        const int nonKey = schema->GetFieldIndex("request_id");
        auto values = NArrow::TStatusValidator::GetValid(arrow::MakeArrayFromScalar(arrow::StringScalar(std::string(8_KB, 'x')), 1));
        batch = NArrow::TStatusValidator::GetValid(batch->SetColumn(nonKey, schema->field(nonKey), values));
        return NArrow::SerializeBatchNoCompression(batch);
    }

    NOlap::TSnapshot QueueNoTxWriteAfterScan(ui64 minStep = 0) {
        return QueueNoTxWriteAfterScan(MakeTestBlob({ 1, 2 }, Table.Schema), minStep);
    }

    NOlap::TSnapshot QueueNoTxWriteAfterScan(const TString& data, ui64 minStep = 0) {
        return QueueNoTxPackAfterScan({ data }, minStep);
    }

    NOlap::TSnapshot QueueNoTxPackAfterScan(std::initializer_list<TString> writes, ui64 minStep = 0) {
        const ui64 step = std::max(minStep, Tablet().GetSnapshotOrdering().GetMaxObservedStep() + 2);
        AdvanceMediatorTime(Runtime, Sender, step);
        TShardReader reader(Runtime, Tablet().TabletID(), TableId, NOlap::TSnapshot::MaxForPlanStep(step));
        reader.SetReplyColumnIds(Table.GetColumnIds({ "timestamp" }));
        reader.ReadAll();
        UNIT_ASSERT(reader.IsCorrectlyFinished());

        ui64 writeId = SecondTxId;
        for (const auto& data : writes) {
            UNIT_ASSERT(WriteData(
                Runtime, Sender, writeId++, TableId, data, Table.Schema, false, nullptr, NEvWrite::EModificationType::Upsert, /*lockId=*/0));
        }
        const NOlap::TSnapshot snapshot(step + 1, 1);
        Runtime.WaitFor("NoTx pack waiting for its step", [&] {
            const auto next = Tablet().GetProgressTxController().GetNextTxToExecute();
            return next && next->Kind == IPlannedTxs::EQueueEntryKind::NoTxWrite && next->Snapshot == snapshot;
        }, Timeout);
        return snapshot;
    }

    void ExpectPlannedTxReply(ui64 txId) {
        const auto reply = Runtime.GrabEdgeEvent<NEvents::TDataEvents::TEvWriteResult>(Sender, Timeout);
        UNIT_ASSERT(reply);
        UNIT_ASSERT_VALUES_EQUAL(reply->Get()->Record.GetTxId(), txId);
        UNIT_ASSERT_VALUES_EQUAL(reply->Get()->Record.GetStatus(), NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED);
    }

    void ExpectNoTxReplies(ui32 count) {
        for (ui32 i = 0; i < count; ++i) {
            const auto reply = Runtime.GrabEdgeEvent<NEvents::TDataEvents::TEvWriteResult>(Sender, Timeout);
            UNIT_ASSERT(reply);
            UNIT_ASSERT(!reply->Get()->Record.HasTxId());
            UNIT_ASSERT_VALUES_EQUAL(reply->Get()->Record.GetStatus(), NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED);
        }
    }

    auto FinishNoTxWriteAfterDrop(NEvWrite::EModificationType modification) {
        constexpr ui64 otherTableId = TableId + 1;
        Y_UNUSED(SetupSchema(
            Runtime, Sender, TTestSchema::CreateTableTxBody(otherTableId, Table.Standalone, Table.Schema, Table.Pk, {}, 1), TxId - 1));
        TBlockEvents<NPrivateEvents::NWrite::TEvWritePortionResult> publication(Runtime);
        UNIT_ASSERT(WriteData(
            Runtime, Sender, TxId, TableId, MakeTestBlob({ 1, 2 }, Table.Schema), Table.Schema, false, nullptr, modification, /*lockId=*/0));
        Runtime.WaitFor("pack ready to publish", [&] {
            return !publication.empty();
        }, Timeout);
        const auto drop = SetupSchema(Runtime, Sender, TTestSchema::DropTableTxBody(TableId, 2), SecondTxId);

        const auto step = drop.Val() + 1;
        AdvanceMediatorTime(Runtime, Sender, step);
        TShardReader reader(Runtime, Tablet().TabletID(), otherTableId, NOlap::TSnapshot::MaxForPlanStep(step));
        reader.SetReplyColumnIds(Table.GetColumnIds({ "timestamp" }));
        reader.ReadAll();
        UNIT_ASSERT(reader.IsCorrectlyFinished());
        UNIT_ASSERT(Tablet().GetSnapshotOrdering().GetPlanForNoTxWrite(Tablet().GetProgressTxController()).MustQueue);

        publication.Stop().Unblock();
        const auto reply = Runtime.GrabEdgeEvent<NEvents::TDataEvents::TEvWriteResult>(Sender, Timeout);
        UNIT_ASSERT(reply);
        return reply->Get()->Record.GetStatus();
    }

    void StartLockingScan(TShardReader& reader, ui64 lockId) {
        const auto configureScan = Runtime.AddObserver<TEvDataShard::TEvKqpScan>([lockId](const auto& ev) {
            ev->Get()->Record.SetTxId(lockId);
            ev->Get()->Record.SetScanId(1);
            ev->Get()->Record.SetLockTxId(lockId);
        });
        reader.SetReplyColumnIds(Table.GetColumnIds({ "timestamp" }));
        reader.StartScanner();
        Runtime.WaitFor("scan registered its lock", [&] {
            return Tablet().GetOperationsManager().GetLockOptional(lockId) != nullptr;
        }, Timeout);
    }

    void WaitForScanQueuedBySnapshot() {
        Runtime.WaitFor("scan queued for its snapshot", [&] {
            return Tablet().GetTabletCounters().GetValue(COUNTER_SCANS_WAITING_SNAPSHOT) == 1;
        }, Timeout);
    }
};

}   // namespace

Y_UNIT_TEST_SUITE(TSnapshotOrdering) {
    Y_UNIT_TEST(NoTxUpdateOfMissingRowDoesNotConsumeSnapshot) {
        TTestShard shard;
        const auto& ordering = shard.Tablet().GetSnapshotOrdering();
        const auto step = ordering.GetMaxObservedStep() + 2;
        TBlockEvents<NPrivateEvents::NWrite::TEvWritePortionResult> publication(shard.Runtime);
        UNIT_ASSERT(WriteData(shard.Runtime, shard.Sender, TxId, TableId, MakeTestBlob({ 1, 2 }, shard.Table.Schema), shard.Table.Schema, false,
            nullptr, NEvWrite::EModificationType::Update, /*lockId=*/0));
        shard.Runtime.WaitFor("update ready to publish", [&] {
            return !publication.empty();
        }, Timeout);
        AdvanceMediatorTime(shard.Runtime, shard.Sender, step);
        shard.Runtime.WaitFor("new mediator step", [&] {
            return ordering.GetMaxObservedStep() == step;
        }, Timeout);
        publication.Stop().Unblock();
        const auto result = shard.Runtime.GrabEdgeEvent<NEvents::TDataEvents::TEvWriteResult>(shard.Sender, Timeout);
        UNIT_ASSERT(result);
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->Record.GetStatus(), NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED);
        UNIT_ASSERT_VALUES_EQUAL(ordering.GetPlanForNoTxWrite(shard.Tablet().GetProgressTxController()).Snapshot, NOlap::TSnapshot(step, 1));
    }

    Y_UNIT_TEST(MediatorAdvanceReleasesQueuedNoTxWrite) {
        TTestShard shard;
        const auto step = shard.Tablet().GetSnapshotOrdering().GetMaxObservedStep() + 2;
        const auto replies = shard.Runtime.AddObserver<NEvents::TDataEvents::TEvWriteResult>([&](const auto& ev) {
            if (ev->Recipient == shard.Sender) {
                UNIT_ASSERT_GT(shard.Tablet().GetSnapshotOrdering().GetMaxObservedStep(), step);
            }
        });
        const auto pack = shard.QueueNoTxWriteAfterScan(step);
        AdvanceMediatorTime(shard.Runtime, shard.Sender, pack.GetPlanStep());
        const auto reply = shard.Runtime.GrabEdgeEvent<NEvents::TDataEvents::TEvWriteResult>(shard.Sender, Timeout);
        UNIT_ASSERT(reply);
        UNIT_ASSERT_VALUES_EQUAL(reply->Get()->Record.GetStatus(), NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED);
    }

    Y_UNIT_TEST(QueuedNoTxWriteAccountsForPrimaryKeys) {
        TTestShard shard;
        const auto& controller = shard.Tablet().GetProgressTxController();
        const auto baseline = controller.GetMemoryUsage();
        const auto measureWrite = [&](ui64 rows) {
            const auto snapshot = shard.QueueNoTxWriteAfterScan(MakeTestBlob({ 1, 1 + rows }, shard.Table.Schema));
            const auto queued = controller.GetMemoryUsage();

            auto commits = shard.BlockCommitCompletion();
            AdvanceMediatorTime(shard.Runtime, shard.Sender, snapshot.GetPlanStep());
            shard.WaitForBlockedCommit(commits);
            UNIT_ASSERT_GE(controller.GetMemoryUsage(), baseline + rows * sizeof(ui64));

            commits.Stop().Unblock();
            const auto reply = shard.Runtime.GrabEdgeEvent<NEvents::TDataEvents::TEvWriteResult>(shard.Sender, Timeout);
            UNIT_ASSERT(reply);
            UNIT_ASSERT_VALUES_EQUAL(reply->Get()->Record.GetStatus(), NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED);
            UNIT_ASSERT_VALUES_EQUAL(controller.GetMemoryUsage(), baseline);
            return queued;
        };

        constexpr ui64 rowCount = 1024;
        const auto oneRow = measureWrite(1);
        const auto manyRows = measureWrite(rowCount);
        UNIT_ASSERT_GE(manyRows, oneRow + (rowCount - 1) * sizeof(ui64));
    }

    Y_UNIT_TEST(TabletReportsQueuedNoTxWriteMemoryToExecutor) {
        TTestShard shard;
        const NTabletFlatExecutor::NFlatExecutorSetup::ITablet& tablet = shard.Tablet();
        const auto& controller = shard.Tablet().GetProgressTxController();
        const auto tabletBefore = tablet.GetMemoryUsage();
        const auto controllerBefore = controller.GetMemoryUsage();

        const auto snapshot = shard.QueueNoTxWriteAfterScan();
        const auto queuedBytes = controller.GetMemoryUsage() - controllerBefore;
        UNIT_ASSERT_GT(queuedBytes, 0);
        UNIT_ASSERT_GE(tablet.GetMemoryUsage(), tabletBefore + queuedBytes);

        AdvanceMediatorTime(shard.Runtime, shard.Sender, snapshot.GetPlanStep());
        shard.ExpectNoTxReplies(1);
    }

    Y_UNIT_TEST(NoTxQueueCountsMemoryForBothWrites) {
        TTestShard shard;
        const auto& controller = shard.Tablet().GetProgressTxController();
        const auto baseline = controller.GetMemoryUsage();
        const auto data = MakeTestBlob({ 1, 2 }, shard.Table.Schema);
        const auto first = shard.QueueNoTxWriteAfterScan(data);
        const auto bytesPerWrite = controller.GetMemoryUsage() - baseline;

        UNIT_ASSERT(WriteData(shard.Runtime, shard.Sender, TxId, TableId, data, shard.Table.Schema, false, nullptr,
            NEvWrite::EModificationType::Upsert, /*lockId=*/0));
        shard.Runtime.WaitFor("second NoTx write queued", [&] {
            return controller.GetLastPendingNoTxSnapshot() > first;
        }, Timeout);
        UNIT_ASSERT_VALUES_EQUAL(controller.GetMemoryUsage(), baseline + 2 * bytesPerWrite);

        AdvanceMediatorTime(shard.Runtime, shard.Sender, first.GetPlanStep());
        shard.ExpectNoTxReplies(2);
        UNIT_ASSERT_VALUES_EQUAL(controller.GetMemoryUsage(), baseline);
    }

    Y_UNIT_TEST(DetachPrimaryKeysCopiesOnlySharedBuffers) {
        const auto payload = arrow::Buffer::FromString("value-key");
        const auto offsets = MakeArray<arrow::Int32Type>({ 0, 3 })->data()->buffers[1];
        const auto key = arrow::ArrayData::Make(arrow::utf8(), 1, { nullptr, offsets, arrow::SliceBuffer(payload, 6, 3) });
        const auto schema = arrow::schema({ arrow::field("key", arrow::utf8()) });
        const auto batch = arrow::RecordBatch::Make(schema, 1, arrow::ArrayDataVector{ key });
        const auto path = TUnifiedPathId::BuildValid(TInternalPathId::FromRawValue(1), TSchemeShardLocalPathId::FromRawValue(1));
        auto meta =
            std::make_shared<NEvWrite::TWriteMeta>(1, path, TActorId(), std::nullopt, "write", std::make_shared<NEvWrite::TWriteFlowCounters>());
        TWriteResult result(meta, payload->size(), batch, false, 1);

        result.DetachPrimaryKeysFromPayload();

        const auto& detached = result.GetPKBatchVerified();
        UNIT_ASSERT(detached->Equals(*batch));
        UNIT_ASSERT(detached->column_data(0)->buffers[1] == offsets);
        UNIT_ASSERT(!detached->column_data(0)->buffers[2]->parent());
        UNIT_ASSERT(key->buffers[2]->parent() == payload);
    }

    Y_UNIT_TEST(QueuedNoTxWriteReleasesNonKeyData) {
        TTestShard shard;
        std::optional<std::weak_ptr<arrow::Buffer>> payload;
        const auto observe = shard.Runtime.AddObserver<NOlap::NWritingPortions::TEvAddInsertedDataToBuffer>([&](const auto& ev) {
            auto buffer = ev->Get()->GetRecordBatch()->GetColumnByName("request_id")->data()->buffers.back();
            while (buffer->parent()) {
                buffer = buffer->parent();
            }
            payload = buffer;
        });
        shard.QueueNoTxWriteAfterScan(shard.MakeWriteWithLargeNonKeyColumn());
        UNIT_ASSERT(payload);
        UNIT_ASSERT_C(payload->expired(), "Queued primary keys still retain the non-key column");
    }

    Y_UNIT_TEST(QueuedNoTxWriteReleasesPayloadBytesAfterBlobCommit) {
        TTestShard shard;
        const auto data = shard.MakeWriteWithLargeNonKeyColumn();
        shard.Runtime.GetAppData(0).ColumnShardConfig.SetWritingInFlightRequestBytesLimit(data.size());
        auto commits = shard.BlockNoTxEnqueueCompletion();
        const auto snapshot = shard.QueueNoTxWriteAfterScan(data);
        shard.WaitForBlockedCommit(commits);
        UNIT_ASSERT_VALUES_EQUAL(TOverload::GetShardWritesSizeInFly(), data.size());
        UNIT_ASSERT(TOverload::IsWriteSideOverloaded());

        commits.Stop().Unblock();
        shard.Runtime.WaitFor("queued write released the payload reservation", [] {
            return !TOverload::IsWriteSideOverloaded();
        }, Timeout);
        UNIT_ASSERT_VALUES_EQUAL(TOverload::GetShardWritesInFly(), 1);
        UNIT_ASSERT_GT(TOverload::GetShardWritesSizeInFly(), 0);
        UNIT_ASSERT_LT(TOverload::GetShardWritesSizeInFly(), data.size());

        AdvanceMediatorTime(shard.Runtime, shard.Sender, snapshot.GetPlanStep());
        const auto reply = shard.Runtime.GrabEdgeEvent<NEvents::TDataEvents::TEvWriteResult>(shard.Sender, Timeout);
        UNIT_ASSERT(reply);
        UNIT_ASSERT_VALUES_EQUAL(reply->Get()->Record.GetStatus(), NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED);
        UNIT_ASSERT_VALUES_EQUAL(TOverload::GetShardWritesInFly(), 0);
        UNIT_ASSERT_VALUES_EQUAL(TOverload::GetShardWritesSizeInFly(), 0);
    }

    Y_UNIT_TEST(NoTxBatchCountsBothWritesUntilCommit) {
        TTestShard shard(/*enableWriteBatching=*/true);
        const auto first = shard.MakeWriteWithLargeNonKeyColumn();
        const auto second = MakeTestBlob({ 2, 3 }, shard.Table.Schema);
        const auto payloadBytes = first.size() + second.size();
        shard.Runtime.GetAppData(0).ColumnShardConfig.SetWritingBufferVolumeBytes(payloadBytes - 1);
        ui32 packs = 0;
        const auto observe = shard.Runtime.AddObserver<NPrivateEvents::NWrite::TEvWritePortionResult>([&](const auto&) {
            ++packs;
        });

        const auto snapshot = shard.QueueNoTxPackAfterScan({ first, second });
        shard.Runtime.WaitFor("batch reservation adjusted", [&] {
            return TOverload::GetShardWritesSizeInFly() < payloadBytes;
        }, Timeout);
        UNIT_ASSERT_VALUES_EQUAL(TOverload::GetShardWritesInFly(), 2);
        UNIT_ASSERT_GT(TOverload::GetShardWritesSizeInFly(), 0);

        AdvanceMediatorTime(shard.Runtime, shard.Sender, snapshot.GetPlanStep());
        shard.ExpectNoTxReplies(2);
        UNIT_ASSERT_VALUES_EQUAL(packs, 1);
        UNIT_ASSERT_VALUES_EQUAL(TOverload::GetShardWritesInFly(), 0);
        UNIT_ASSERT_VALUES_EQUAL(TOverload::GetShardWritesSizeInFly(), 0);
    }

    Y_UNIT_TEST(QueuedNoTxWriteCanTriggerOverload) {
        TTestShard shard;
        const auto data = MakeTestBlob({ 1, 2 }, shard.Table.Schema);
        shard.Runtime.GetAppData(0).ColumnShardConfig.SetWritingInFlightRequestBytesLimit(data.size() + 1);
        shard.QueueNoTxWriteAfterScan(data);
        shard.Runtime.WaitFor("queued metadata pushed the write over the byte limit", [] {
            return TOverload::IsWriteSideOverloaded();
        }, Timeout);
        UNIT_ASSERT_GT(TOverload::GetShardWritesSizeInFly(), data.size());
        UNIT_ASSERT_VALUES_EQUAL(TOverload::GetShardWritesInFly(), 1);

        RebootTablet(shard.Runtime, TTestTxConfig::TxTablet0, shard.Sender);
        UNIT_ASSERT_VALUES_EQUAL(TOverload::GetShardWritesSizeInFly(), 0);
        UNIT_ASSERT_VALUES_EQUAL(TOverload::GetShardWritesInFly(), 0);
        UNIT_ASSERT(!TOverload::IsWriteSideOverloaded());
    }

    Y_UNIT_TEST(BlobGCPassesQueuedNoTxWrite) {
        TTestShard shard;
        const auto tabletId = shard.Tablet().TabletID();
        constexpr auto gc = NYDBTest::ICSController::EBackground::GC;
        shard.Controller->DisableBackground(gc);
        TControlBoard::SetValue(0, shard.Runtime.GetAppData().Icb->ColumnShardControls.CacheDataAfterIndexing);

        NOlap::TUnifiedBlobId queuedBlobId;
        auto captureBlob = shard.Runtime.AddObserver<NPrivateEvents::NWrite::TEvWritePortionResult>([&](const auto& ev) {
            const auto& blobs = ev->Get()->GetWriteAction()->GetBlobsForWrite();
            UNIT_ASSERT(!blobs.empty());
            queuedBlobId = blobs.begin()->first;
        });
        const auto snapshot = shard.QueueNoTxWriteAfterScan();
        captureBlob.Remove();
        const auto& queuedBlob = queuedBlobId.GetLogoBlobId();
        UNIT_ASSERT_VALUES_EQUAL(queuedBlob.TabletID(), tabletId);
        const auto isBlobPending = [&] {
            const auto query = Sprintf(R"(
                (
                    (let key '('('BlobId (String '"%s"))))
                    (return (AsList (SetResult 'Result (SelectRow 'PendingNoTxBlobs key '('BlobId)))))
                )
            )", queuedBlobId.ToStringNew().c_str());
            NKikimrMiniKQL::TResult result;
            UNIT_ASSERT_VALUES_EQUAL(LocalQuery(shard.Runtime, tabletId, query, result), NKikimrProto::OK);
            return result.GetValue().GetStruct(0).GetOptional().HasOptional();
        };
        UNIT_ASSERT_C(isBlobPending(), "queued blob is missing from PendingNoTxBlobs");

        // A locked write creates a later blob batch without advancing mediator time.
        UNIT_ASSERT(WriteData(shard.Runtime, shard.Sender, TxId, TableId, MakeTestBlob({ 2, 3 }, shard.Table.Schema), shard.Table.Schema, true,
            nullptr, NEvWrite::EModificationType::Replace, TxId));

        TActorId gcActor;
        const auto requests = shard.Runtime.AddObserver<TEvBlobStorage::TEvCollectGarbage>([&](const auto& ev) {
            const auto& request = *ev->Get();
            if (request.TabletId == tabletId && request.Channel == queuedBlob.Channel() && request.Collect &&
                TGenStep(request.CollectGeneration, request.CollectStep) > TGenStep(queuedBlob)) {
                gcActor = ev->Sender;
            }
        });
        bool collected = false;
        const auto completions = shard.Runtime.AddObserver<TEvPrivate::TEvGarbageCollectionFinished>([&](const auto& ev) {
            if (gcActor && ev->Sender == gcActor) {
                collected = true;
            }
        });
        shard.Controller->EnableBackground(gc);
        Wakeup(shard.Runtime, shard.Sender, tabletId);
        shard.Runtime.WaitFor("GC completed past the queued blob", [&] {
            return collected;
        }, Timeout);
        const auto next = shard.Tablet().GetProgressTxController().GetNextTxToExecute();
        UNIT_ASSERT(next && next->Kind == IPlannedTxs::EQueueEntryKind::NoTxWrite && next->Snapshot == snapshot);

        AdvanceMediatorTime(shard.Runtime, shard.Sender, snapshot.GetPlanStep());
        const auto reply = shard.Runtime.GrabEdgeEvent<NEvents::TDataEvents::TEvWriteResult>(shard.Sender, Timeout);
        UNIT_ASSERT(reply);
        UNIT_ASSERT_VALUES_EQUAL(reply->Get()->Record.GetStatus(), NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED);
        UNIT_ASSERT_C(!isBlobPending(), "published blob is still in PendingNoTxBlobs");
        TShardReader reader(shard.Runtime, tabletId, TableId, snapshot);
        reader.SetReplyColumnIds(shard.Table.GetColumnIds({ "message" }));
        const auto rows = reader.ReadAll();
        UNIT_ASSERT(reader.IsCorrectlyFinished());
        UNIT_ASSERT(rows);
        UNIT_ASSERT_VALUES_EQUAL(rows->num_rows(), 1);
        const auto messages = std::dynamic_pointer_cast<arrow::StringArray>(rows->GetColumnByName("message"));
        UNIT_ASSERT(messages);
        UNIT_ASSERT_VALUES_EQUAL(TString(messages->GetString(0)), "1");
    }

    Y_UNIT_TEST(ScanAtExecutedNoTxWriteWaitsForCompletion) {
        TTestShard shard;
        const auto pack = shard.QueueNoTxWriteAfterScan();
        auto commits = shard.BlockCommitCompletion();
        AdvanceMediatorTime(shard.Runtime, shard.Sender, pack.GetPlanStep());
        shard.WaitForBlockedCommit(commits);

        TShardReader reader(shard.Runtime, shard.Tablet().TabletID(), TableId, pack);
        reader.SetReplyColumnIds(shard.Table.GetColumnIds({ "timestamp" }));
        reader.StartScanner();
        shard.WaitForScanQueuedBySnapshot();

        commits.Stop().Unblock();
        UNIT_ASSERT(reader.WaitScannerAnswer(Timeout));
        reader.Ack();
        reader.ContinueReadAll();
        UNIT_ASSERT(reader.IsCorrectlyFinished());
        UNIT_ASSERT_VALUES_EQUAL(reader.GetRecordsCount(), 1);
    }

    Y_UNIT_TEST(NoTxWriteWaitsForDistributedCommit) {
        TTestShard shard;
        constexpr ui64 peerTabletId = TTestTxConfig::TxTablet0 + 1;
        const auto step = shard.StartDistributedCommit(peerTabletId);
        UNIT_ASSERT(WriteData(shard.Runtime, shard.Sender, SecondTxId, TableId, MakeTestBlob({ 1, 2 }, shard.Table.Schema), shard.Table.Schema,
            false, nullptr, NEvWrite::EModificationType::Upsert, /*lockId=*/0));

        const auto& controller = shard.Tablet().GetProgressTxController();
        shard.Runtime.WaitFor("NoTx write queued behind distributed commit", [&] {
            return controller.GetLastPendingNoTxSnapshot().has_value();
        }, Timeout);
        UNIT_ASSERT(controller.GetLastPendingNoTxSnapshot() == NOlap::TSnapshot(step.Val(), TxId + 1));

        NKikimrTx::TReadSetData vote;
        vote.SetDecision(NKikimrTx::TReadSetData::DECISION_COMMIT);
        ForwardToTablet(shard.Runtime, TTestTxConfig::TxTablet0, shard.Sender,
            new TEvTxProcessing::TEvReadSet(step.Val(), TxId, peerTabletId, TTestTxConfig::TxTablet0, peerTabletId, vote.SerializeAsString()));

        shard.ExpectPlannedTxReply(TxId);
        shard.ExpectNoTxReplies(1);
    }

    Y_UNIT_TEST(QueuedNoTxWriteCompletesBeforeLaterPlanAtSameStep) {
        TTestShard shard;
        std::vector<ui64> writeIds;
        UNIT_ASSERT(WriteData(
            shard.Runtime, shard.Sender, TxId, TableId, MakeTestBlob({ 2, 3 }, shard.Table.Schema), shard.Table.Schema, true, &writeIds));
        const auto minStep = ProposeCommit(shard.Runtime, shard.Sender, TxId, writeIds);
        const auto pack = shard.QueueNoTxWriteAfterScan(minStep.Val());

        shard.Plan(TPlanStep(pack.GetPlanStep()), { TxId });
        shard.ExpectNoTxReplies(1);
        shard.ExpectPlannedTxReply(TxId);
    }

    Y_UNIT_TEST(QueuedNoTxWriteAbortsConflictingPreparedTx) {
        TTestShard shard;
        constexpr ui64 lockId = 123;
        const auto snapshot = NOlap::TSnapshot::MaxForPlanStep(shard.Tablet().GetSnapshotOrdering().GetMaxObservedStep());
        TShardReader reader(shard.Runtime, shard.Tablet().TabletID(), TableId, snapshot);
        reader.AddRange(MakeTestRange({ 1, 1 }, true, true, shard.Table.Pk));
        shard.StartLockingScan(reader, lockId);
        UNIT_ASSERT(reader.WaitScannerAnswer(Timeout));
        UNIT_ASSERT(!reader.IsError());
        reader.Ack();
        reader.ContinueReadAll();
        UNIT_ASSERT(reader.IsCorrectlyFinished());

        TShardWriter writer(shard.Runtime, shard.Tablet().TabletID(), TableId, lockId);
        UNIT_ASSERT(WriteData(shard.Runtime, shard.Sender, TxId, TableId, MakeTestBlob({ 2, 3 }, shard.Table.Schema), shard.Table.Schema, true,
            nullptr, NEvWrite::EModificationType::Replace, lockId));
        const auto minStep = writer.StartCommit(TxId);
        const auto pack = shard.QueueNoTxWriteAfterScan(MakeTestBlob({ 1, 2 }, shard.Table.Schema), minStep.Val());

        shard.Plan(TPlanStep(pack.GetPlanStep()), { TxId });
        shard.ExpectNoTxReplies(1);
        const auto commit = shard.Runtime.GrabEdgeEvent<NEvents::TDataEvents::TEvWriteResult>(writer.GetSender(), Timeout);
        UNIT_ASSERT(commit);
        UNIT_ASSERT_VALUES_EQUAL(commit->Get()->Record.GetStatus(), NKikimrDataEvents::TEvWriteResult::STATUS_LOCKS_BROKEN);
    }

    Y_UNIT_TEST(DroppedTableRejectsNoTxWriteWithoutWaitingForMediator) {
        TTestShard shard;
        UNIT_ASSERT_VALUES_EQUAL(
            shard.FinishNoTxWriteAfterDrop(NEvWrite::EModificationType::Upsert), NKikimrDataEvents::TEvWriteResult::STATUS_BAD_REQUEST);
        const auto& ordering = shard.Tablet().GetSnapshotOrdering();
        UNIT_ASSERT_VALUES_EQUAL(ordering.GetPlanForNoTxWrite(shard.Tablet().GetProgressTxController()).Snapshot,
            NOlap::TSnapshot(ordering.GetMaxObservedStep() + 1, 1));
    }

    Y_UNIT_TEST(NoTxUpdateOfMissingRowSucceedsAfterDrop) {
        TTestShard shard;
        UNIT_ASSERT_VALUES_EQUAL(
            shard.FinishNoTxWriteAfterDrop(NEvWrite::EModificationType::Update), NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED);
    }

    Y_UNIT_TEST(NoTxUpsertsAtOneStepKeepBothVersions) {
        TTestShard shard;
        // Catch-up may have reserved txId 1 at the next step.
        const ui64 step = shard.Tablet().GetSnapshotOrdering().GetMaxObservedStep() + 2;
        AdvanceMediatorTime(shard.Runtime, shard.Sender, step);
        const auto upsert = [&](ui32 value) {
            TTestBlobOptions options;
            options.SameValueColumns.insert("message");
            options.SameValue = value;
            UNIT_ASSERT(WriteData(shard.Runtime, shard.Sender, value, TableId, MakeTestBlob({ 1, 2 }, shard.Table.Schema, options),
                shard.Table.Schema, true, nullptr, NEvWrite::EModificationType::Upsert, /*lockId=*/0));
        };
        const auto checkValue = [&](ui64 txId, const TString& expected) {
            TShardReader reader(shard.Runtime, TTestTxConfig::TxTablet0, TableId, { step, txId });
            reader.SetReplyColumnIds(shard.Table.GetColumnIds({ "message" }));
            const auto rows = reader.ReadAll();
            UNIT_ASSERT(reader.IsCorrectlyFinished());
            UNIT_ASSERT(rows);
            UNIT_ASSERT_VALUES_EQUAL(rows->num_rows(), 1);
            const auto messages = std::dynamic_pointer_cast<arrow::StringArray>(rows->GetColumnByName("message"));
            UNIT_ASSERT(messages);
            UNIT_ASSERT_VALUES_EQUAL(TString(messages->GetString(0)), expected);
        };

        upsert(1);
        checkValue(1, "1");
        upsert(2);
        checkValue(Max<ui64>(), "2");
        RebootTablet(shard.Runtime, TTestTxConfig::TxTablet0, shard.Sender);
        checkValue(1, "1");
        checkValue(2, "2");
    }

    Y_UNIT_TEST(NoTxWriteBreaksReadLockBeforeScanStarts) {
        TTestShard shard;
        auto commits = shard.BlockNoTxEnqueueCompletion();
        const auto pack = shard.QueueNoTxWriteAfterScan();
        shard.WaitForBlockedCommit(commits);

        constexpr ui64 lockId = SecondTxId + 1;
        const auto snapshot = NOlap::TSnapshot::MaxForPlanStep(pack.GetPlanStep() - 1);
        TShardReader reader(shard.Runtime, shard.Tablet().TabletID(), TableId, snapshot);
        reader.AddRange(MakeTestRange({ 1, 1 }, true, true, shard.Table.Pk));
        shard.StartLockingScan(reader, lockId);
        AdvanceMediatorTime(shard.Runtime, shard.Sender, pack.GetPlanStep());
        shard.Runtime.WaitFor("NoTx write broke the scan lock", [&] {
            return shard.Tablet().GetOperationsManager().GetLockVerified(lockId).IsBroken();
        }, Timeout);
        UNIT_ASSERT_VALUES_EQUAL(shard.Tablet().GetTabletCounters().GetValue(COUNTER_SCAN_IN_FLY), 0);
        commits.Stop().Unblock();
    }

    Y_UNIT_TEST(RollbackBeforeScanStartsReleasesReadRange) {
        TTestShard shard;
        const auto step = shard.PrepareTwoWrites();
        auto commits = shard.BlockCommitCompletion();
        shard.Plan(step, { TxId });
        shard.WaitForBlockedCommit(commits);

        constexpr ui64 lockId = SecondTxId + 1;
        TShardReader reader(shard.Runtime, shard.Tablet().TabletID(), TableId, { step.Val(), TxId - 1 });
        reader.AddRange(MakeTestRange({ 1, 2 }, true, true, shard.Table.Pk));
        shard.StartLockingScan(reader, lockId);
        const auto pathId = *shard.Tablet().GetTablesManager().ResolveInternalPathId(TSchemeShardLocalPathId::FromRawValue(TableId), false);
        UNIT_ASSERT(shard.Tablet().GetOperationsManager().HasReadLocks(pathId));
        TShardWriter writer(shard.Runtime, shard.Tablet().TabletID(), TableId, lockId);
        UNIT_ASSERT_VALUES_EQUAL(writer.Abort(), NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED);
        commits.Stop().Unblock();

        const auto error = shard.Runtime.GrabEdgeEvent<NKqp::TEvKqpCompute::TEvScanError>(Timeout);
        UNIT_ASSERT(error);
        UNIT_ASSERT_VALUES_EQUAL(error->Record.GetStatus(), Ydb::StatusIds::ABORTED);
        UNIT_ASSERT_VALUES_EQUAL(error->Record.IssuesSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(error->Record.GetIssues(0).issue_code(), ui32(NYql::TIssuesIds::KIKIMR_LOCKS_INVALIDATED));
        UNIT_ASSERT_VALUES_EQUAL(shard.Tablet().GetTabletCounters().GetValue(COUNTER_SCAN_IN_FLY), 0);
        shard.Runtime.WaitFor("rollback removed the read range", [&] {
            return !shard.Tablet().GetOperationsManager().HasReadLocks(pathId);
        }, Timeout);
        UNIT_ASSERT(!shard.Tablet().GetOperationsManager().GetLockOptional(lockId));
    }

    Y_UNIT_TEST(LockingScanSkipsRowsAbortedAfterSelection) {
        TTestShard shard;
        std::vector<ui64> writeIds;
        UNIT_ASSERT(WriteData(
            shard.Runtime, shard.Sender, TxId, TableId, MakeTestBlob({ 0, 1 }, shard.Table.Schema), shard.Table.Schema, true, &writeIds));
        Y_UNUSED(ProposeCommit(shard.Runtime, shard.Sender, TxId, writeIds));
        const auto snapshot = NOlap::TSnapshot::MaxForPlanStep(shard.Tablet().GetSnapshotOrdering().GetMaxObservedStep());
        TBlockEvents<TEvMediatorTimecast::TEvSubscribeReadStepResult> coordinator(shard.Runtime);
        RebootTablet(shard.Runtime, TTestTxConfig::TxTablet0, shard.Sender);
        shard.Runtime.WaitFor("mediator catch-up", [&] {
            return !coordinator.empty();
        }, Timeout);

        const auto configureScan = shard.Runtime.AddObserver<TEvDataShard::TEvKqpScan>([](const auto& ev) {
            ev->Get()->Record.SetCSScanPolicy("PLAIN");
            ev->Get()->Record.SetTxId(TxId + 1);
            ev->Get()->Record.SetScanId(1);
            ev->Get()->Record.SetLockTxId(TxId + 1);
            ev->Get()->Record.SetLockNodeId(1);
        });
        TBlockEvents<TEvents::TEvBootstrap> scanStart(shard.Runtime, [&](const auto& ev) {
            return dynamic_cast<NOlap::NReader::TColumnShardScan*>(shard.Runtime.FindActor(ev->Recipient)) != nullptr;
        });
        TShardReader reader(shard.Runtime, TTestTxConfig::TxTablet0, TableId, snapshot);
        reader.AddRange(MakeTestRange({ 0, 0 }, true, true, shard.Table.Pk));
        reader.SetReplyColumnIds(shard.Table.GetColumnIds({ "timestamp" }));
        reader.StartScanner();
        shard.Runtime.WaitFor("scan selected the uncommitted portion", [&] {
            return !scanStart.empty();
        }, Timeout);
        UNIT_ASSERT(shard.Tablet().GetProgressTxController().GetTxOperator(TxId, ETxOperatorStatus::Any, true));
        ForwardToTablet(shard.Runtime, TTestTxConfig::TxTablet0, shard.Sender, new TEvDataShard::TEvCancelTransactionProposal(TxId));
        shard.Runtime.WaitFor("write aborted", [&] {
            return !shard.Tablet().GetProgressTxController().GetTxOperator(TxId, ETxOperatorStatus::Any, true);
        }, Timeout);
        scanStart.Stop().Unblock();
        UNIT_ASSERT(reader.WaitScannerAnswer(Timeout));
        UNIT_ASSERT(!reader.IsError());
        reader.Ack();
        reader.ContinueReadAll();
        UNIT_ASSERT(reader.IsCorrectlyFinished());
        UNIT_ASSERT_VALUES_EQUAL(reader.GetRecordsCount(), 0);
    }

    Y_UNIT_TEST(InternalCommitAdvancesAsPlansExecute) {
        TTestShard shard;
        const auto& controller = shard.Tablet().GetProgressTxController();
        const auto& ordering = shard.Tablet().GetSnapshotOrdering();
        auto plan = MakeHolder<TEvTxProcessing::TEvPlanStep>(0, 0, shard.Tablet().TabletID());
        ui64 step = 0;
        for (ui64 txId : { TxId, TxId + 1 }) {
            std::vector<ui64> writeIds;
            UNIT_ASSERT(WriteData(shard.Runtime, shard.Sender, txId, TableId, MakeTestBlob({ txId, txId + 1 }, shard.Table.Schema),
                shard.Table.Schema, true, &writeIds, NEvWrite::EModificationType::Replace, txId));
            step = std::max(step, ProposeCommit(shard.Runtime, shard.Sender, txId, writeIds, txId).Val());
            plan->Record.AddTransactions()->SetTxId(txId);
        }
        plan->Record.SetStep(step);
        auto commits = shard.BlockCommitCompletion();
        ForwardToTablet(shard.Runtime, shard.Tablet().TabletID(), shard.Sender, plan.Release());
        for (ui64 txId : { TxId, TxId + 1 }) {
            shard.Runtime.WaitFor("next planned transaction", [&] {
                const auto next = controller.GetNextTxToExecute();
                return next && next->Snapshot.GetTxId() == txId;
            }, Timeout);
            UNIT_ASSERT_VALUES_EQUAL(ordering.GetSnapshotForInternalModification(controller), NOlap::TSnapshot(step, txId));
        }
        shard.Runtime.WaitFor("last plan executed, completion blocked", [&] {
            return !commits.empty();
        }, Timeout);
        UNIT_ASSERT(controller.GetFirstPendingSnapshot());
        UNIT_ASSERT(!controller.GetNextTxToExecute());
        UNIT_ASSERT_VALUES_EQUAL(ordering.GetSnapshotForInternalModification(controller), NOlap::TSnapshot(step, TxId + 2));
        commits.Stop().Unblock();
    }

    Y_UNIT_TEST(ScanBeforeRunningTxReadsEarlierCommit) {
        TTestShard shard;
        const auto step = shard.PrepareTwoWrites();
        const NOlap::TSnapshot readSnapshot(step.Val(), SecondTxId - 1);
        TShardReader reader(shard.Runtime, TTestTxConfig::TxTablet0, TableId, readSnapshot);
        reader.SetReplyColumnIds(shard.Table.GetColumnIds({ "timestamp" }));
        reader.StartScanner();
        shard.WaitForScanQueuedBySnapshot();

        auto commits = shard.BlockCommitCompletion();
        shard.Plan(step, { TxId, SecondTxId });
        shard.WaitForBlockedCommit(commits);
        UNIT_ASSERT_VALUES_EQUAL(shard.Tablet().GetSnapshotOrdering().GetLastCompletedTx(), NOlap::TSnapshot(step, TxId));
        shard.Runtime.WaitFor("scan released from the snapshot queue before the second commit completes", [&] {
            return shard.Tablet().GetTabletCounters().GetValue(COUNTER_SCANS_WAITING_SNAPSHOT) == 0;
        }, Timeout);

        commits.Stop().Unblock();
        UNIT_ASSERT(reader.WaitScannerAnswer(Timeout));
        UNIT_ASSERT(!reader.IsError());
        UNIT_ASSERT_VALUES_EQUAL(shard.Tablet().GetTabletCounters().GetValue(COUNTER_SCAN_IN_FLY), 1);
        reader.Ack();
        const auto rows = reader.ContinueReadAll();
        UNIT_ASSERT(reader.IsCorrectlyFinished());
        UNIT_ASSERT(rows);
        UNIT_ASSERT_VALUES_EQUAL(rows->num_rows(), 1);
        const auto timestamps = std::dynamic_pointer_cast<arrow::TimestampArray>(rows->column(0));
        UNIT_ASSERT(timestamps);
        UNIT_ASSERT_VALUES_EQUAL(timestamps->Value(0), 0);
    }

    Y_UNIT_TEST(LockingScanWithoutKeyRangesReturnsBadRequest) {
        TTestShard shard;
        auto scan = std::make_unique<TEvDataShard::TEvKqpScan>();
        scan->Record.SetLocalPathId(TableId);
        scan->Record.MutableSnapshot()->SetStep(shard.Tablet().GetSnapshotOrdering().GetMaxObservedStep() + 1);
        scan->Record.MutableSnapshot()->SetTxId(TxId);
        scan->Record.SetLockTxId(TxId);
        ForwardToTablet(shard.Runtime, shard.Tablet().TabletID(), shard.Sender, scan.release());

        const auto error = shard.Runtime.GrabEdgeEvent<NKqp::TEvKqpCompute::TEvScanError>(shard.Sender, Timeout);
        UNIT_ASSERT(error);
        UNIT_ASSERT_VALUES_EQUAL(error->Get()->Record.GetStatus(), Ydb::StatusIds::BAD_REQUEST);
        UNIT_ASSERT_VALUES_EQUAL(error->Get()->Record.IssuesSize(), 1);
        UNIT_ASSERT_STRING_CONTAINS(error->Get()->Record.GetIssues(0).message(), "a locking scan requires at least one key range");
    }

    Y_UNIT_TEST(CopyScanAtDropStepWaitsForDrop) {
        TTestShard shard;
        constexpr ui64 copyPathId = 2;
        Y_UNUSED(SetupSchema(shard.Runtime, shard.Sender, TTestSchema::CopyTableTxBody(TableId, copyPathId, 1), TxId));
        const auto dropStep = ProposeSchemaTx(shard.Runtime, shard.Sender, TTestSchema::DropTableTxBody(copyPathId, 2), SecondTxId);

        TShardReader reader(shard.Runtime, TTestTxConfig::TxTablet0, copyPathId, NOlap::TSnapshot::MaxForPlanStep(dropStep.Val()));
        reader.SetReplyColumnIds(shard.Table.GetColumnIds({ "timestamp" }));
        reader.StartScanner();
        shard.WaitForScanQueuedBySnapshot();

        PlanSchemaTx(shard.Runtime, shard.Sender, { dropStep, SecondTxId });
        UNIT_ASSERT(reader.WaitScannerAnswer(Timeout));
        UNIT_ASSERT(reader.IsError());
    }

    Y_UNIT_TEST(WriteReadUsesSnapshotJustBeforeRunningTx) {
        TTestShard shard;
        const auto& tablet = shard.Tablet();
        const auto step = shard.PrepareTwoWrites();
        auto commits = shard.BlockCommitCompletion();
        shard.Plan(step, { TxId, SecondTxId });
        shard.WaitForBlockedCommit(commits);
        const auto& versions = tablet.GetIndexVerified().GetVersionedIndex();
        UNIT_ASSERT_VALUES_EQUAL(tablet.GetSnapshotOrdering().GetReadSnapshotForSchema(*versions.GetLastSchema(), versions,
                                     tablet.GetProgressTxController()), NOlap::TSnapshot(step, SecondTxId - 1));
        commits.Stop().Unblock();
    }

    Y_UNIT_TEST(SchemaMismatchDoesNotReserveWriteCapacity) {
        TTestShard shard;
        const auto beforeAlter = shard.Tablet().GetSnapshotOrdering().GetLastCompletedTx();
        const NOlap::TSnapshot alter(shard.ProposeSchemaV2(), TxId);
        PlanSchemaTx(shard.Runtime, shard.Sender, alter);
        shard.Runtime.GetAppData(0).ColumnShardConfig.SetWritingInFlightRequestsCountLimit(1);

        const auto writeAt = [&](const NOlap::TSnapshot& snapshot, ui64 writeId) {
            const auto setSnapshot = shard.Runtime.AddObserver<NEvents::TDataEvents::TEvWrite>([&](const auto& ev) {
                auto* mvcc = ev->Get()->Record.MutableMvccSnapshot();
                mvcc->SetStep(snapshot.GetPlanStep());
                mvcc->SetTxId(snapshot.GetTxId());
            });
            const auto& schema = shard.Table.Schema;
            UNIT_ASSERT(WriteData(shard.Runtime, shard.Sender, writeId, TableId, MakeTestBlob({ 1, 2 }, schema), schema, false, nullptr,
                NEvWrite::EModificationType::Upsert, /*lockId=*/writeId, /*schemaVersion=*/2));
            const auto reply = shard.Runtime.GrabEdgeEvent<NEvents::TDataEvents::TEvWriteResult>(shard.Sender, Timeout);
            UNIT_ASSERT(reply);
            return reply->Get()->Record;
        };

        const auto rejected = writeAt(beforeAlter, TxId + 1);
        UNIT_ASSERT_VALUES_EQUAL(rejected.GetStatus(), NKikimrDataEvents::TEvWriteResult::STATUS_BAD_REQUEST);
        UNIT_ASSERT_VALUES_EQUAL(rejected.IssuesSize(), 1);
        UNIT_ASSERT_STRING_CONTAINS(rejected.GetIssues(0).message(), "schema version mismatch");
        UNIT_ASSERT_VALUES_EQUAL(TOverload::GetShardWritesInFly(), 0);
        UNIT_ASSERT_VALUES_EQUAL(TOverload::GetShardWritesSizeInFly(), 0);
        UNIT_ASSERT_VALUES_EQUAL(writeAt(alter, TxId + 2).GetStatus(), NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED);
    }

    Y_UNIT_TEST(WriteUsingNewSchemaWaitsForSchemaCommit) {
        TTestShard shard;
        const auto step = shard.ProposeSchemaV2();
        auto commits = shard.BlockCommitCompletion();
        shard.Plan(step, { TxId });
        shard.WaitForBlockedCommit(commits);

        const auto checkSnapshot = shard.Runtime.AddObserver<TEvColumnShard::TEvInternalScan>([&](const auto& scan) {
            UNIT_ASSERT_VALUES_EQUAL(scan->Get()->GetSnapshot(), NOlap::TSnapshot(step.Val(), TxId));
        });
        constexpr ui64 writeId = TxId + 1;
        const auto& schema = shard.Table.Schema;
        UNIT_ASSERT(WriteData(shard.Runtime, shard.Sender, writeId, TableId, MakeTestBlob({ 0, 1 }, schema), schema, false, nullptr,
            NEvWrite::EModificationType::Insert, writeId, 2));
        shard.WaitForScanQueuedBySnapshot();

        commits.Stop().Unblock();
        const auto result = shard.Runtime.GrabEdgeEvent<NEvents::TDataEvents::TEvWriteResult>(shard.Sender, Timeout);
        UNIT_ASSERT(result);
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->Record.GetStatus(), NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED);
    }
}

}   // namespace NKikimr::NColumnShard
