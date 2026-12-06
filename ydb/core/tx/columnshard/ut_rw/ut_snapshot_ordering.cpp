#include <ydb/core/base/tablet.h>
#include <ydb/core/testlib/actors/block_events.h>
#include <ydb/core/tx/columnshard/columnshard_impl.h>
#include <ydb/core/tx/columnshard/hooks/testing/controller.h>
#include <ydb/core/tx/columnshard/test_helper/columnshard_ut_common.h>
#include <ydb/core/tx/columnshard/test_helper/shard_reader.h>
#include <ydb/core/tx/columnshard/test_helper/shard_writer.h>

namespace NKikimr::NColumnShard {

using namespace NTxUT;

namespace {

constexpr ui64 TableId = 1;
constexpr ui64 TxId = 100;
constexpr auto Timeout = TDuration::Seconds(10);

class TTestShard {
    using TController = NYDBTest::NColumnShard::TController;
    NYDBTest::TControllers::TGuard<TController> Controller = NYDBTest::TControllers::RegisterCSControllerGuard<TController>();

public:
    TTestBasicRuntime Runtime;
    TActorId Sender;
    TestTableDescription Table;

    TTestShard() {
        TTester::Setup(Runtime);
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
            return controller.GetFirstPlannedTx() && !controller.GetNextTxToExecute();
        });
    }

    void PlanAndWaitForBlockedCommit(TPlanStep step, const TBlockEvents<TEvTablet::TEvCommitResult>& commits) {
        auto plan = MakeHolder<TEvTxProcessing::TEvPlanStep>(step.Val(), 0, TTestTxConfig::TxTablet0);
        plan->Record.AddTransactions()->SetTxId(TxId);
        ForwardToTablet(Runtime, TTestTxConfig::TxTablet0, Sender, plan.Release());
        Runtime.WaitFor("planned transaction executing", [&] {
            return !commits.empty();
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
    Y_UNIT_TEST(ScanWithEarlierTxIdWaitsForStepToFinish) {
        TTestShard shard;
        std::vector<ui64> writeIds;
        UNIT_ASSERT(WriteData(
            shard.Runtime, shard.Sender, TxId, TableId, MakeTestBlob({ 0, 1 }, shard.Table.Schema), shard.Table.Schema, true, &writeIds));
        const auto step = ProposeCommit(shard.Runtime, shard.Sender, TxId, writeIds);
        auto commits = shard.BlockCommitCompletion();
        shard.PlanAndWaitForBlockedCommit(step, commits);

        TShardReader reader(shard.Runtime, TTestTxConfig::TxTablet0, TableId, { step.Val(), TxId - 1 });
        reader.SetReplyColumnIds(shard.Table.GetColumnIds({ "timestamp" }));
        reader.StartScanner();
        shard.WaitForScanQueuedBySnapshot();

        commits.Stop().Unblock();
        UNIT_ASSERT(reader.WaitScannerAnswer(Timeout));
        UNIT_ASSERT(!reader.IsError());
        reader.Ack();
        reader.ContinueReadAll();
        UNIT_ASSERT(reader.IsCorrectlyFinished());
        UNIT_ASSERT_VALUES_EQUAL(reader.GetRecordsCount(), 0);
    }

    Y_UNIT_TEST(WriteReadUsesLastCompletedTxAtPendingStep) {
        TTestShard shard;
        const auto& tablet = shard.Tablet();
        const ui64 tabletId = tablet.TabletID();
        constexpr ui64 secondTxId = TxId + 1;
        const auto& schema = shard.Table.Schema;
        UNIT_ASSERT(WriteData(shard.Runtime, shard.Sender, secondTxId, TableId, MakeTestBlob({ 1, 2 }, schema), schema, false, nullptr,
            NEvWrite::EModificationType::Replace, secondTxId));
        auto write = shard.Runtime.GrabEdgeEvent<NEvents::TDataEvents::TEvWriteResult>(shard.Sender);
        UNIT_ASSERT_VALUES_EQUAL(write->Get()->Record.TxLocksSize(), 1);
        TShardWriter writer(shard.Runtime, tabletId, TableId, secondTxId);
        UNIT_ASSERT_VALUES_EQUAL(
            writer.StartCommitWithLock(secondTxId, write->Get()->Record.GetTxLocks(0)), NKikimrDataEvents::TEvWriteResult::STATUS_PREPARED);

        std::vector<ui64> writeIds;
        UNIT_ASSERT(WriteData(shard.Runtime, shard.Sender, TxId, TableId, MakeTestBlob({ 0, 1 }, schema), schema, true, &writeIds));
        const auto step = ProposeCommit(shard.Runtime, shard.Sender, TxId, writeIds);
        auto plan = MakeHolder<TEvTxProcessing::TEvPlanStep>(step.Val(), 0, tabletId);
        plan->Record.AddTransactions()->SetTxId(TxId);
        plan->Record.AddTransactions()->SetTxId(secondTxId);
        ForwardToTablet(shard.Runtime, tabletId, shard.Sender, plan.Release());

        const NOlap::TSnapshot firstCommit(step.Val(), TxId);
        const auto& ordering = tablet.GetSnapshotOrdering();
        shard.Runtime.WaitFor("first transaction completed", [&] {
            return ordering.GetLastCompletedTx() == firstCommit;
        }, Timeout);
        const auto& versions = tablet.GetIndexVerified().GetVersionedIndex();
        UNIT_ASSERT_VALUES_EQUAL(
            ordering.GetReadSnapshotForSchema(*versions.GetLastSchema(), versions, tablet.GetProgressTxController()), firstCommit);
    }

    Y_UNIT_TEST(WriteUsingNewSchemaWaitsForSchemaCommit) {
        TTestShard shard;
        NKikimrTxColumnShard::TSchemaTxBody tx;
        UNIT_ASSERT(tx.ParseFromString(TTestSchema::AlterTableTxBody(TableId, true, 2, shard.Table.Schema, shard.Table.Pk, {})));
        tx.MutableAlterTable()->MutableSchema()->SetVersion(2);
        const auto step = ProposeSchemaTx(shard.Runtime, shard.Sender, tx.SerializeAsString(), TxId);
        auto commits = shard.BlockCommitCompletion();
        shard.PlanAndWaitForBlockedCommit(step, commits);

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
