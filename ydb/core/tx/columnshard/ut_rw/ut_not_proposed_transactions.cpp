#include <ydb/core/base/tablet.h>
#include <ydb/core/formats/arrow/arrow_helpers.h>
#include <ydb/core/kqp/common/events/scan.h>
#include <ydb/core/protos/long_tx_service_config.pb.h>
#include <ydb/core/testlib/actors/block_events.h>
#include <ydb/core/tx/columnshard/columnshard_impl.h>
#include <ydb/core/tx/columnshard/engines/column_engine_logs.h>
#include <ydb/core/tx/columnshard/hooks/testing/controller.h>
#include <ydb/core/tx/columnshard/operations/events.h>
#include <ydb/core/tx/columnshard/test_helper/columnshard_ut_common.h>
#include <ydb/core/tx/columnshard/test_helper/shard_writer.h>
#include <ydb/core/tx/columnshard/test_helper/test_combinator.h>
#include <ydb/core/tx/data_events/events.h>
#include <ydb/core/tx/data_events/payload_helper.h>
#include <ydb/core/tx/long_tx_service/public/events.h>
#include <ydb/core/tx/long_tx_service/public/snapshot_registry.h>

namespace NKikimr::NColumnShard {

using namespace Tests;
using namespace NTxUT;

namespace {

constexpr ui64 TableId = 1;
constexpr ui64 LockId = 222;
constexpr ui64 TxId = 111;
constexpr ui64 DropTxId = 200;
constexpr auto Timeout = TDuration::Seconds(10);

class TShardFixture {
public:
    NYDBTest::TControllers::TGuard<NYDBTest::NColumnShard::TController> Controller =
        NYDBTest::TControllers::RegisterCSControllerGuard<NYDBTest::NColumnShard::TController>();
    TTestBasicRuntime Runtime;
    TActorId Sender;
    TShardWriter Writer;

    TShardFixture()
        : Sender(Setup(Runtime))
        , Writer(Runtime, TTestTxConfig::TxTablet0, TableId, LockId)
    {
    }

    const TColumnShard& Shard() {
        return *Controller->GetTheOnlyShard();
    }

    void SendWriteUnderLock() {
        Writer.SendWrite(MakeTestBatch<arrow::UInt64Type>({ "key" }, std::vector<ui64>{ 1, 2, 3 }), { 1 }, TxId);
    }

    void CommitRow() {
        TShardWriter writer(Runtime, TTestTxConfig::TxTablet0, TableId, LockId + 1);
        auto batch = MakeTestBatch<arrow::UInt64Type>({ "key" }, std::vector<ui64>{ 1 });
        UNIT_ASSERT_VALUES_EQUAL(writer.Write(batch, { 1 }, TxId), NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED);
        PlanCommit(Runtime, Sender, writer.StartCommit(TxId), TxId);
    }

    void SendInsert(ui64 lockId, std::optional<ui64> readStep = std::nullopt) {
        auto write = std::make_unique<NEvents::TDataEvents::TEvWrite>(TxId + 1, NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE);
        if (lockId) {
            write->SetLockId(lockId, 1);
        }
        if (readStep) {
            write->Record.MutableMvccSnapshot()->SetStep(*readStep);
            write->Record.MutableMvccSnapshot()->SetTxId(Max<ui64>());
        }
        auto batch = MakeTestBatch<arrow::UInt64Type>({ "key" }, std::vector<ui64>{ 1 });
        NEvWrite::TPayloadWriter<NEvents::TDataEvents::TEvWrite> payload(*write);
        const auto index = payload.AddDataToPayload(NArrow::SerializeBatchNoCompression(batch));
        write->AddOperation(
            NKikimrDataEvents::TEvWrite::TOperation::OPERATION_INSERT, { 0, TableId, 1 }, { 1 }, index, NKikimrDataEvents::FORMAT_ARROW);
        ForwardToTablet(Runtime, TTestTxConfig::TxTablet0, Sender, write.release());
    }

    void WaitForInsertError(NKikimrDataEvents::TEvWriteResult::EStatus status) {
        const auto result = Runtime.GrabEdgeEvent<NEvents::TDataEvents::TEvWriteResult>(Sender, Timeout);
        UNIT_ASSERT(result);
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->Record.GetStatus(), status);
    }

    void WaitForWriteCleanup() {
        const auto& operations = Shard().GetOperationsManager();
        const auto pathId = *Shard().GetTablesManager().ResolveInternalPathId(TSchemeShardLocalPathId::FromRawValue(TableId), false);
        Runtime.WaitFor("failed write released its lock", [&] {
            return operations.GetLockIdsOfNotProposedTransactions().empty();
        }, Timeout);
        UNIT_ASSERT(!operations.HasWriteOperations(pathId));
        UNIT_ASSERT(!operations.HasReadLocks(pathId));
    }

    void NotifyTransactionGone() {
        ForwardToTablet(
            Runtime, TTestTxConfig::TxTablet0, Sender, new NLongTxService::TEvLongTxService::TEvLockStatus(LockId, Runtime.GetNodeId(),
                                                           NKikimrLongTxService::TEvLockStatus::STATUS_NOT_FOUND));
    }

    NKikimrDataEvents::TLock WriteUnderLock() {
        SendWriteUnderLock();
        const auto result = Writer.WaitWriteResult();
        UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED);
        UNIT_ASSERT_VALUES_EQUAL(result.TxLocksSize(), 1);
        return result.GetTxLocks(0);
    }

    ui64 CountOperations() {
        return CountLocalDbTableRows(Runtime, TTestTxConfig::TxTablet0, "Operations", "'('('WriteId (Null) (Void)))", "'('WriteId)");
    }

    ui64 CountInsertedPortions() {
        const auto& tables = Shard().GetIndexAs<NOlap::TColumnEngineForLogs>().GetTables();
        UNIT_ASSERT_VALUES_EQUAL(tables.size(), 1);
        return tables.begin()->second->GetInsertedPortions().size();
    }

    bool IsWritePrepared() {
        const auto* lock = Shard().GetOperationsManager().GetLockOptional(LockId);
        if (!lock) {
            return false;
        }
        for (const auto& operation : lock->GetWriteOperations()) {
            if (operation->GetStatus() == EOperationStatus::Prepared) {
                return true;
            }
        }
        return false;
    }

    void WaitTransactionsAborted() {
        for (ui32 attempt = 0; CountOperations() && attempt < 100; ++attempt) {
            Runtime.SimulateSleep(TDuration::MilliSeconds(10));
        }
        UNIT_ASSERT_VALUES_EQUAL(CountOperations(), 0);
    }

    void RebootAndWaitTransactionsAborted() {
        RebootTablet(Runtime, TTestTxConfig::TxTablet0, Sender);
        WaitTransactionsAborted();
    }

    void PlanCommitAtNextStep(const ui64 txId) {
        PlanCommit(Runtime, Sender, TPlanStep{ Shard().GetSnapshotOrdering().GetMaxObservedStep() + 1 }, txId);
    }

    TInternalPathId DropTable() {
        Y_UNUSED(SetupSchema(Runtime, Sender, TTestSchema::DropTableTxBody(TableId, 2), DropTxId));
        return *Shard().GetTablesManager().ResolveInternalPathId(TSchemeShardLocalPathId::FromRawValue(TableId), false);
    }

    bool IsPendingDrop(const TInternalPathId pathId) {
        for (const auto& [_, pathIds] : Shard().GetTablesManager().GetPathsToDrop()) {
            if (pathIds.contains(pathId)) {
                return true;
            }
        }
        return false;
    }

    bool HasTable(const TInternalPathId pathId) {
        return Shard().GetTablesManager().HasTable(pathId, true);
    }

    void PassReadWindow() {
        const auto& longTx = Runtime.GetAppData(0).LongTxServiceConfig;
        const auto registryLag =
            TDuration::Seconds(longTx.GetLocalSnapshotPromotionTimeSeconds()) + TDuration::MilliSeconds(longTx.GetMaxClockSkewMs());
        Runtime.SimulateSleep(registryLag + TDuration::Seconds(1));
        AdvanceMediatorTime(Runtime, Sender, Runtime.GetCurrentTime().MilliSeconds());
    }

    void TryCleanupTables(const TInternalPathId pathId, const ui32 attempts) {
        for (ui32 attempt = 0; attempt < attempts && IsPendingDrop(pathId); ++attempt) {
            PublishEmptySnapshotRegistry();
            Wakeup(Runtime, Sender, TTestTxConfig::TxTablet0);
            Runtime.SimulateSleep(TDuration::MilliSeconds(200));
        }
    }

private:
    static TActorId Setup(TTestBasicRuntime& runtime) {
        TTester::Setup(runtime);
        const std::vector<NArrow::NTest::TTestColumn> schema = { NArrow::NTest::TTestColumn(
            "key", NScheme::TTypeInfo(NScheme::NTypeIds::Uint64)) };
        Y_UNUSED(PrepareTablet(runtime, TableId, schema));
        return runtime.AllocateEdgeActor();
    }

    void PublishEmptySnapshotRegistry() {
        auto registryBuilder = CreateImmutableSnapshotRegistryBuilder();
        registryBuilder->SetOldestCollectionTime(Runtime.GetCurrentTime());
        Runtime.GetAppData(0).SnapshotRegistryHolder->Set(std::move(*registryBuilder).Build());
    }
};

}   // namespace

Y_UNIT_TEST_SUITE(TColumnShardNotProposedTransactions) {
    Y_UNIT_TEST(NoTxInsertDoesNotSubscribeToLongTxService) {
        TShardFixture shard;
        TBlockEvents<TEvColumnShard::TEvInternalScan> scans(shard.Runtime);
        shard.SendInsert(/*lockId=*/0);
        shard.Runtime.WaitFor("internal scan of NoTx insert", [&] {
            return !scans.empty();
        }, Timeout);

        const auto lockId = scans.front()->Get()->GetLockId();
        UNIT_ASSERT(!shard.Shard().GetOperationsManager().GetLockVerified(lockId).IsSubscribed());
    }

    Y_UNIT_TEST_DUO(InsertRegistersReadRangeOnlyInTransaction, WithLock) {
        TShardFixture shard;
        TBlockEvents<NKqp::TEvKqpCompute::TEvScanInitActor> scans(shard.Runtime);
        shard.SendInsert(WithLock ? LockId : 0);
        shard.Runtime.WaitFor("internal scan started", [&] {
            return !scans.empty();
        }, Timeout);

        const auto pathId = *shard.Shard().GetTablesManager().ResolveInternalPathId(TSchemeShardLocalPathId::FromRawValue(TableId), false);
        UNIT_ASSERT_VALUES_EQUAL(shard.Shard().GetOperationsManager().HasReadLocks(pathId), WithLock);
    }

    Y_UNIT_TEST(RollbackWhileInternalScanWaitsForSnapshot) {
        TShardFixture shard;
        SetFakeMediatorAutoAdvance(shard.Runtime, false);
        const auto step = shard.Shard().GetSnapshotOrdering().GetMaxObservedStep() + 1;
        shard.SendInsert(LockId, step);
        shard.Runtime.WaitFor("internal scan waiting for its snapshot", [&] {
            return shard.Shard().GetTabletCounters().GetValue(COUNTER_SCANS_WAITING_SNAPSHOT) == 1;
        }, Timeout);

        UNIT_ASSERT_VALUES_EQUAL(shard.Writer.Abort(), NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED);
        AdvanceMediatorTime(shard.Runtime, shard.Sender, step);
        shard.WaitForInsertError(NKikimrDataEvents::TEvWriteResult::STATUS_LOCKS_BROKEN);
        shard.WaitForWriteCleanup();
    }

    Y_UNIT_TEST(RollbackAfterFailedInsertReleasesLock) {
        TShardFixture shard;
        shard.CommitRow();
        shard.SendInsert(LockId);
        shard.WaitForInsertError(NKikimrDataEvents::TEvWriteResult::STATUS_CONSTRAINT_VIOLATION);
        UNIT_ASSERT(!shard.Shard().GetOperationsManager().GetLockVerified(LockId).NeedsAborting());
        UNIT_ASSERT_VALUES_EQUAL(shard.Writer.Abort(), NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED);
        shard.WaitForWriteCleanup();
    }

    Y_UNIT_TEST(FailedNoTxInsertReleasesLock) {
        TShardFixture shard;
        shard.CommitRow();
        shard.SendInsert(/*lockId=*/0);
        shard.WaitForInsertError(NKikimrDataEvents::TEvWriteResult::STATUS_CONSTRAINT_VIOLATION);
        shard.WaitForWriteCleanup();
    }

    Y_UNIT_TEST(AbortedOnRestart) {
        TShardFixture shard;
        Y_UNUSED(shard.WriteUnderLock());
        UNIT_ASSERT_VALUES_EQUAL(shard.CountOperations(), 1);

        shard.RebootAndWaitTransactionsAborted();

        UNIT_ASSERT_VALUES_EQUAL(shard.CountInsertedPortions(), 0);
    }

    Y_UNIT_TEST(AbortCountedAsAbortLock) {
        TShardFixture shard;
        Y_UNUSED(shard.WriteUnderLock());
        shard.NotifyTransactionGone();
        shard.WaitTransactionsAborted();

        UNIT_ASSERT_GT(GetTabletTxCompleted(shard.Runtime, TTestTxConfig::TxTablet0, "ColumnShard/TxAbortLock"), 0);
    }

    Y_UNIT_TEST(RollbackAfterRestartIsAccepted) {
        TShardFixture shard;
        Y_UNUSED(shard.WriteUnderLock());
        shard.RebootAndWaitTransactionsAborted();

        UNIT_ASSERT_VALUES_EQUAL(shard.Writer.Abort(), NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED);
    }

    Y_UNIT_TEST(CommitAfterRestartIsRefused) {
        TShardFixture shard;
        const auto lock = shard.WriteUnderLock();
        shard.RebootAndWaitTransactionsAborted();

        UNIT_ASSERT_VALUES_EQUAL(shard.Writer.StartCommitWithLock(TxId, lock), NKikimrDataEvents::TEvWriteResult::STATUS_LOCKS_BROKEN);
    }

    Y_UNIT_TEST(WriteAfterRestartCannotCommitWithOldLock) {
        TShardFixture shard;
        const auto lockBeforeRestart = shard.WriteUnderLock();
        shard.RebootAndWaitTransactionsAborted();

        const auto lockAfterRestart = shard.WriteUnderLock();
        UNIT_ASSERT_VALUES_UNEQUAL(lockAfterRestart.GetGeneration(), lockBeforeRestart.GetGeneration());
        UNIT_ASSERT_VALUES_EQUAL(
            shard.Writer.StartCommitWithLock(TxId, lockBeforeRestart), NKikimrDataEvents::TEvWriteResult::STATUS_LOCKS_BROKEN);
    }

    Y_UNIT_TEST(CommitDuringAbortIsRefused) {
        TShardFixture shard;
        const auto lock = shard.WriteUnderLock();
        shard.SendWriteUnderLock();
        shard.NotifyTransactionGone();

        UNIT_ASSERT_VALUES_EQUAL(shard.Writer.StartCommitWithLock(TxId, lock), NKikimrDataEvents::TEvWriteResult::STATUS_LOCKS_BROKEN);

        Y_UNUSED(shard.Writer.WaitWriteResult());
        shard.WaitTransactionsAborted();
    }

    Y_UNIT_TEST(RepeatedProposeAfterLockDisappears) {
        TShardFixture shard;
        const auto lock = shard.WriteUnderLock();
        UNIT_ASSERT_VALUES_EQUAL(shard.Writer.StartCommitWithLock(TxId, lock), NKikimrDataEvents::TEvWriteResult::STATUS_PREPARED);

        shard.NotifyTransactionGone();

        // Current KQP uses attach after PREPARED, so it does not send this repeated proposal.
        UNIT_ASSERT_VALUES_EQUAL(shard.Writer.StartCommitWithLock(TxId, lock), NKikimrDataEvents::TEvWriteResult::STATUS_PREPARED);
    }

    Y_UNIT_TEST(DroppedTableKeptWhileTransactionProposed) {
        TShardFixture shard;
        Y_UNUSED(shard.WriteUnderLock());
        Y_UNUSED(shard.Writer.StartCommit(TxId));
        const auto pathId = shard.DropTable();

        shard.PassReadWindow();
        shard.TryCleanupTables(pathId, 10);
        UNIT_ASSERT(shard.IsPendingDrop(pathId));
        UNIT_ASSERT_VALUES_EQUAL(shard.CountOperations(), 1);

        shard.PlanCommitAtNextStep(TxId);
        shard.PassReadWindow();
        shard.TryCleanupTables(pathId, 60);
        UNIT_ASSERT(!shard.IsPendingDrop(pathId));
        UNIT_ASSERT(!shard.HasTable(pathId));
    }

    Y_UNIT_TEST(DroppedTableKeptWhileWriteIsBeingPersisted) {
        TShardFixture shard;
        TBlockEvents<NPrivateEvents::NWrite::TEvWritePortionResult> blockedWrittenPortions(shard.Runtime);
        shard.SendWriteUnderLock();
        shard.Runtime.WaitFor("portion written", [&] {
            return !blockedWrittenPortions.empty();
        }, TDuration::Seconds(30));
        const auto pathId = shard.DropTable();

        TBlockEvents<TEvTablet::TEvCommitResult> blockedCommits(shard.Runtime);
        blockedWrittenPortions.Stop().Unblock();
        shard.Runtime.WaitFor("write persisting", [&] {
            return shard.IsWritePrepared();
        }, TDuration::Seconds(30));
        shard.PassReadWindow();
        shard.TryCleanupTables(pathId, 1);
        blockedCommits.Stop().Unblock();

        UNIT_ASSERT_VALUES_EQUAL(shard.Writer.WaitWriteResult().GetStatus(), NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED);
        shard.TryCleanupTables(pathId, 10);
        UNIT_ASSERT(shard.HasTable(pathId));

        shard.NotifyTransactionGone();
        shard.WaitTransactionsAborted();
        shard.PassReadWindow();
        shard.TryCleanupTables(pathId, 60);
        UNIT_ASSERT(!shard.HasTable(pathId));
    }

    Y_UNIT_TEST(QueuedWriteOfAbortedLockFails) {
        TShardFixture shard;
        Y_UNUSED(shard.WriteUnderLock());
        PlanCommit(shard.Runtime, shard.Sender, shard.Writer.StartCommit(TxId), TxId);
        // a write of the lock in progress keeps the lock registered
        TBlockEvents<NPrivateEvents::NWrite::TEvWritePortionResult> blockedWrittenPortions(shard.Runtime);
        shard.SendWriteUnderLock();
        shard.Runtime.WaitFor("portion written", [&] {
            return !blockedWrittenPortions.empty();
        }, TDuration::Seconds(30));
        // any loaded portion is over a zero metadata limit, so the queue holds the next write
        shard.Runtime.GetAppData().ColumnShardConfig.MutableIndexMetadataMemoryLimit()->SetAbsoluteValue(0);
        shard.SendWriteUnderLock();
        // in the queue before the abort, not rejected on arrival
        shard.Runtime.SimulateSleep(TDuration::MilliSeconds(100));

        // the abort answers the queued write itself: the queue is not drained again
        shard.NotifyTransactionGone();

        // a queue answer carries the request's tx id, not the lock id the writer checks
        TAutoPtr<IEventHandle> handle;
        const auto result = shard.Runtime.GrabEdgeEvent<NEvents::TDataEvents::TEvWriteResult>(handle, TDuration::Seconds(30));
        UNIT_ASSERT(result);
        UNIT_ASSERT_VALUES_EQUAL(result->Record.GetStatus(), NKikimrDataEvents::TEvWriteResult::STATUS_LOCKS_BROKEN);
    }
}

}   // namespace NKikimr::NColumnShard
