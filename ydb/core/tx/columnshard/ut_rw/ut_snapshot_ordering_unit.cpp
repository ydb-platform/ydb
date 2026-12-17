#include <ydb/core/base/appdata_fwd.h>
#include <ydb/core/tx/columnshard/defs.h>
#include <ydb/core/tx/columnshard/engines/scheme/index_info.h>
#include <ydb/core/tx/columnshard/engines/scheme/objects_cache.h>
#include <ydb/core/tx/columnshard/engines/scheme/versions/versioned_index.h>
#include <ydb/core/tx/columnshard/mediator_time/mediator_time.h>
#include <ydb/core/tx/columnshard/snapshot_ordering.h>
#include <ydb/core/tx/columnshard/test_helper/helper.h>
#include <ydb/core/tx/columnshard/transactions/tx_controller.h>

#include <library/cpp/testing/unittest/registar.h>
#include <library/cpp/time_provider/time_provider.h>
#include <util/generic/scope.h>

#include <set>
#include <vector>

namespace NKikimr::NColumnShard {
namespace {

using NOlap::TSnapshot;

struct TTestMediatorTime: IMediatorTime {
    std::optional<ui64> Step;

    explicit TTestMediatorTime(std::optional<ui64> step)
        : Step(step)
    {
    }

    bool Ready() const override {
        return Step.has_value();
    }

    ui64 GetStepVerified() const override {
        return Step.value();
    }
};

struct TTestPlannedTxs: IPlannedTxs {
    std::optional<TSnapshot> AwaitingCompletion;
    std::set<TSnapshot> QueuedPlans;

    std::vector<TSnapshot> QueuedNoTxWrites;

    void ExecuteNextPlannedTx() {
        AwaitingCompletion = *QueuedPlans.begin();
        QueuedPlans.erase(QueuedPlans.begin());
    }

    std::optional<TSnapshot> GetFirstPendingSnapshot() const override {
        const auto planned = GetFirstPlannedSnapshot();
        if (!QueuedNoTxWrites.empty() && (!planned || QueuedNoTxWrites.front() < *planned)) {
            return QueuedNoTxWrites.front();
        }
        return planned;
    }

    std::optional<TSnapshot> GetLastPendingNoTxSnapshot() const override {
        if (QueuedNoTxWrites.empty()) {
            return std::nullopt;
        }
        return QueuedNoTxWrites.back();
    }

    std::optional<TSnapshot> GetFirstPlannedSnapshot() const override {
        if (!AwaitingCompletion && !QueuedPlans.empty()) {
            return *QueuedPlans.begin();
        }
        return AwaitingCompletion;
    }

    const std::set<TSnapshot>& GetQueuedPlannedTxs() const override {
        return QueuedPlans;
    }

    std::optional<TNextTx> GetNextTxToExecute() const override {
        if (!QueuedNoTxWrites.empty() && (QueuedPlans.empty() || QueuedNoTxWrites.front() < *QueuedPlans.begin())) {
            return TNextTx{ QueuedNoTxWrites.front(), EQueueEntryKind::NoTxWrite };
        }
        if (!QueuedPlans.empty()) {
            return TNextTx{ *QueuedPlans.begin(), EQueueEntryKind::PlannedTx };
        }
        return std::nullopt;
    }
};

void CheckEmptyQueueCommit(ui64 mediatorStep, TSnapshot lastPlan, TSnapshot lastScan, TSnapshot expected) {
    const TTestMediatorTime mediator(mediatorStep);
    TSnapshotOrdering ordering(mediator);
    ordering.SetLastPlannedSnapshot(lastPlan);
    ordering.OnScanAdmitted(lastScan);
    UNIT_ASSERT_VALUES_EQUAL_C(ordering.GetSnapshotForInternalModification(TTestPlannedTxs{}), expected,
        "mediatorStep=" << mediatorStep << " lastPlan=" << lastPlan << " lastScan=" << lastScan);
}

}   // namespace

Y_UNIT_TEST_SUITE(TInternalCommitSnapshot) {
    Y_UNIT_TEST(FirstCommitStartsAtOne) {
        CheckEmptyQueueCommit(0, { 0, 0 }, { 0, 0 }, { 1, 1 });
    }

    Y_UNIT_TEST(NewStepStartsAtTxIdOne) {
        CheckEmptyQueueCommit(15, { 10, 50 }, { 10, Max<ui64>() }, { 15, 1 });
    }

    Y_UNIT_TEST(AfterLastPlan) {
        CheckEmptyQueueCommit(10, { 10, 50 }, { 9, Max<ui64>() }, { 10, 51 });
        CheckEmptyQueueCommit(9, { 10, 50 }, { 10, 49 }, { 10, 51 });
        CheckEmptyQueueCommit(10, { 10, 50 }, { 10, 50 }, { 10, 51 });
    }

    Y_UNIT_TEST(AfterLastScan) {
        CheckEmptyQueueCommit(10, { 10, 50 }, { 10, 60 }, { 10, 61 });
        CheckEmptyQueueCommit(11, { 10, 50 }, { 11, 1 }, { 11, 2 });
    }

    Y_UNIT_TEST(MaxTxIdFitsOnCurrentStep) {
        CheckEmptyQueueCommit(10, { 10, 50 }, { 10, Max<ui64>() - 1 }, { 10, Max<ui64>() });
    }

    Y_UNIT_TEST(MaxTxIdRollsOverToNextStep) {
        CheckEmptyQueueCommit(10, { 10, 50 }, { 10, Max<ui64>() }, { 11, 1 });
        CheckEmptyQueueCommit(10, { 10, Max<ui64>() }, { 10, 50 }, { 11, 1 });
        CheckEmptyQueueCommit(0, { 0, 0 }, { 0, Max<ui64>() }, { 1, 1 });
    }

    Y_UNIT_TEST(OlderScanCannotLowerSnapshot) {
        const TTestMediatorTime mediator(10);
        TSnapshotOrdering ordering(mediator);
        ordering.OnScanAdmitted({ 10, 60 });
        ordering.OnScanAdmitted({ 10, 50 });
        UNIT_ASSERT_VALUES_EQUAL(ordering.GetSnapshotForInternalModification(TTestPlannedTxs{}), TSnapshot(10, 61));
    }

    Y_UNIT_TEST(AfterExecutedPlan) {
        const TTestMediatorTime mediator(10);
        TSnapshotOrdering ordering(mediator);
        ordering.SetLastPlannedSnapshot({ 10, 50 });
        TTestPlannedTxs plans;
        plans.AwaitingCompletion = TSnapshot(10, 50);
        UNIT_ASSERT_VALUES_EQUAL(ordering.GetSnapshotForInternalModification(plans), TSnapshot(10, 51));
    }

    Y_UNIT_TEST(AtNextUnexecutedPlan) {
        const TTestMediatorTime mediator(9);
        TSnapshotOrdering ordering(mediator);
        ordering.SetLastPlannedSnapshot({ 12, 80 });
        TTestPlannedTxs plans;
        plans.AwaitingCompletion = TSnapshot(10, 50);
        plans.QueuedPlans = { { 12, 70 } };

        UNIT_ASSERT_VALUES_EQUAL(ordering.GetSnapshotForInternalModification(plans), TSnapshot(12, 70));
    }

    Y_UNIT_TEST(CompactionFollowsNoTxCommittedAheadOfPlan) {
        const TTestMediatorTime mediator(10);
        TSnapshotOrdering ordering(mediator);
        TTestPlannedTxs plans;
        plans.QueuedPlans = { { 10, 50 } };
        ordering.SetLastPlannedSnapshot({ 10, 50 });
        ordering.OnNoTxWriteCommitted({ 10, 51 });

        UNIT_ASSERT_VALUES_EQUAL(ordering.AssignSnapshotForInternalModification(plans), TSnapshot(10, 52));
    }

    Y_UNIT_TEST(CompactionFollowsNoTxCommittedAheadOfQueuedWrite) {
        const TTestMediatorTime mediator(10);
        TSnapshotOrdering ordering(mediator);
        TTestPlannedTxs plans;
        plans.QueuedNoTxWrites = { { 11, 1 } };
        ordering.OnNoTxWriteCommitted({ 11, 2 });

        UNIT_ASSERT_VALUES_EQUAL(ordering.AssignSnapshotForInternalModification(plans), TSnapshot(11, 3));
    }

    Y_UNIT_TEST(CompactionRollsOverAfterLastNoTxId) {
        const TTestMediatorTime mediator(10);
        TSnapshotOrdering ordering(mediator);
        TTestPlannedTxs plans;
        plans.QueuedPlans = { { 10, 50 } };
        ordering.SetLastPlannedSnapshot({ 10, 50 });
        ordering.OnNoTxWriteCommitted(TSnapshot::MaxForPlanStep(10));

        UNIT_ASSERT_VALUES_EQUAL(ordering.AssignSnapshotForInternalModification(plans), TSnapshot(11, 1));
    }

    Y_UNIT_TEST(RestartSkipsLastPlannedStep) {
        TTestMediatorTime mediator(std::nullopt);
        TSnapshotOrdering ordering(mediator);
        ordering.SetLastPlannedSnapshot({ 10, 50 });
        const TTestPlannedTxs plans;
        mediator.Step = 9;
        ordering.OnMediatorTimeReady();
        UNIT_ASSERT_VALUES_EQUAL(ordering.GetSnapshotForInternalModification(plans), TSnapshot(11, 1));
        mediator.Step = 12;
        UNIT_ASSERT_VALUES_EQUAL(ordering.GetSnapshotForInternalModification(plans), TSnapshot(12, 1));
    }

    Y_UNIT_TEST(RestartSkipsLastMediatorStep) {
        const TTestMediatorTime mediator(12);
        TSnapshotOrdering ordering(mediator);
        ordering.SetLastPlannedSnapshot({ 10, 50 });
        ordering.OnMediatorTimeReady();
        UNIT_ASSERT_VALUES_EQUAL(ordering.GetSnapshotForInternalModification(TTestPlannedTxs{}), TSnapshot(13, 1));
    }

    Y_UNIT_TEST(CompactionAfterRestartStaysAbovePendingPlan) {
        const TTestMediatorTime mediator(11);
        TSnapshotOrdering ordering(mediator);
        TTestPlannedTxs plans;
        plans.QueuedPlans = { { 10, 50 } };
        ordering.SetLastPlannedSnapshot(*plans.QueuedPlans.begin());
        ordering.OnMediatorTimeReady();
        UNIT_ASSERT_VALUES_EQUAL(ordering.GetSnapshotForInternalModification(plans), TSnapshot(12, 1));
        plans.ExecuteNextPlannedTx();
        UNIT_ASSERT_VALUES_EQUAL(ordering.GetSnapshotForInternalModification(plans), TSnapshot(12, 1));
    }

    Y_UNIT_TEST(CompactionAdvancesAfterRestartDropsQueuedNoTxWrite) {
        TTestMediatorTime mediator(10);
        TSnapshotOrdering beforeRestart(mediator);
        TTestPlannedTxs plans;
        plans.QueuedNoTxWrites.emplace_back(11, 5);
        UNIT_ASSERT_VALUES_EQUAL(beforeRestart.AssignSnapshotForInternalModification(plans), TSnapshot(11, 5));

        TMediatorTimeCatchUp catchUp({ 1 }, /*lastPlannedStep=*/0);
        catchUp.OnNextReadStep(1, 10);
        mediator.Step = catchUp.Check(10).TargetStep;
        TSnapshotOrdering afterRestart(mediator);
        afterRestart.OnMediatorTimeReady();
        UNIT_ASSERT_VALUES_EQUAL(afterRestart.AssignSnapshotForInternalModification(TTestPlannedTxs{}), TSnapshot(12, 1));
    }
}

Y_UNIT_TEST_SUITE(TNoTxWriteSnapshot) {
    Y_UNIT_TEST(EmptyQueueReadsMediatorStepOnce) {
        struct TAdvancingMediatorTime: IMediatorTime {
            mutable ui64 NextStep = 10;

            bool Ready() const override {
                return true;
            }

            ui64 GetStepVerified() const override {
                return NextStep++;
            }
        } mediator;

        TSnapshotOrdering ordering(mediator);
        TTestPlannedTxs plans;
        ordering.OnScanAdmitted(TSnapshot::MaxForPlanStep(10));

        const auto first = ordering.GetPlanForNoTxWrite(plans);
        UNIT_ASSERT(first.MustQueue);
        UNIT_ASSERT_VALUES_EQUAL(first.Snapshot, TSnapshot(11, 1));
        UNIT_ASSERT_VALUES_EQUAL(mediator.NextStep, 11);
    }

    Y_UNIT_TEST(ScanCanStartBeforeNoTxQueueDrains) {
        TTestMediatorTime mediator(11);
        TSnapshotOrdering ordering(mediator);
        TTestPlannedTxs plans;
        plans.QueuedNoTxWrites.emplace_back(11, 1);

        const auto scan = TSnapshot::MaxForPlanStep(19);
        mediator.Step = 20;
        UNIT_ASSERT(ordering.GetMaxAllowedScanSnapshot(plans) < scan);
        const auto next = ordering.GetPlanForNoTxWrite(plans);
        UNIT_ASSERT(next.MustQueue);
        UNIT_ASSERT_VALUES_EQUAL(next.Snapshot, TSnapshot(20, 1));
        plans.QueuedNoTxWrites.push_back(next.Snapshot);

        ordering.OnNoTxWriteCommitted(plans.QueuedNoTxWrites.front());
        plans.QueuedNoTxWrites.erase(plans.QueuedNoTxWrites.begin());
        UNIT_ASSERT_VALUES_EQUAL(ordering.GetMaxAllowedScanSnapshot(plans), scan);
        UNIT_ASSERT_VALUES_EQUAL(ordering.GetPlanForNoTxWrite(plans).Snapshot, TSnapshot(20, 2));
    }

    Y_UNIT_TEST(FirstPackAtNewStepCommitsDirectly) {
        TTestMediatorTime mediator(0);
        TSnapshotOrdering ordering(mediator);
        UNIT_ASSERT(ordering.GetPlanForNoTxWrite(TTestPlannedTxs{}).MustQueue);
        mediator.Step = 11;
        const auto pack = ordering.GetPlanForNoTxWrite(TTestPlannedTxs{});
        UNIT_ASSERT(!pack.MustQueue);
        UNIT_ASSERT_VALUES_EQUAL(pack.Snapshot, TSnapshot(11, 1));
    }

    Y_UNIT_TEST(AfterLastPlanScanAndPack) {
        const TTestMediatorTime mediator(9);
        TSnapshotOrdering ordering(mediator);
        const TTestPlannedTxs plans;
        ordering.SetLastPlannedSnapshot({ 10, 50 });
        UNIT_ASSERT_VALUES_EQUAL(ordering.GetPlanForNoTxWrite(plans).Snapshot, TSnapshot(10, 51));
        ordering.OnScanAdmitted({ 10, 60 });
        const auto pack = ordering.GetPlanForNoTxWrite(plans);
        UNIT_ASSERT_VALUES_EQUAL(pack.Snapshot, TSnapshot(10, 61));
        ordering.OnNoTxWriteCommitted(pack.Snapshot);
        const auto nextPack = ordering.GetPlanForNoTxWrite(plans);
        UNIT_ASSERT(!nextPack.MustQueue);
        UNIT_ASSERT_VALUES_EQUAL(nextPack.Snapshot, TSnapshot(10, 62));
    }

    Y_UNIT_TEST(CompactionBetweenPacks) {
        const TTestMediatorTime mediator(10);
        TSnapshotOrdering ordering(mediator);
        const TTestPlannedTxs plans;
        const auto firstPack = ordering.GetPlanForNoTxWrite(plans);
        UNIT_ASSERT_VALUES_EQUAL(firstPack.Snapshot, TSnapshot(10, 1));
        ordering.OnNoTxWriteCommitted(firstPack.Snapshot);
        UNIT_ASSERT_VALUES_EQUAL(ordering.AssignSnapshotForInternalModification(plans), TSnapshot(10, 2));
        UNIT_ASSERT_VALUES_EQUAL(ordering.GetPlanForNoTxWrite(plans).Snapshot, TSnapshot(10, 3));
    }

    Y_UNIT_TEST(OlderQueuedCommitCannotLowerNextWriteSnapshot) {
        const TTestMediatorTime mediator(10);
        TSnapshotOrdering ordering(mediator);
        ordering.OnNoTxWriteCommitted({ 10, 52 });
        ordering.OnNoTxWriteCommitted({ 10, 51 });

        UNIT_ASSERT_VALUES_EQUAL(ordering.GetPlanForNoTxWrite(TTestPlannedTxs{}).Snapshot, TSnapshot(10, 53));
    }

    Y_UNIT_TEST(UnobservedStepReservesDistributedTxIds) {
        TTestMediatorTime mediator(10);
        TSnapshotOrdering ordering(mediator);
        const TTestPlannedTxs plans;
        ordering.OnNoTxWriteCommitted({ 11, FirstDistributedTxId - 2 });
        const auto lastLocal = ordering.GetPlanForNoTxWrite(plans).Snapshot;
        UNIT_ASSERT_VALUES_EQUAL(lastLocal, TSnapshot(11, FirstDistributedTxId - 1));
        ordering.OnNoTxWriteCommitted(lastLocal);
        UNIT_ASSERT_EXCEPTION(ordering.GetPlanForNoTxWrite(plans), yexception);

        mediator.Step = 11;
        UNIT_ASSERT_VALUES_EQUAL(ordering.GetPlanForNoTxWrite(plans).Snapshot, TSnapshot(11, FirstDistributedTxId));
    }

    Y_UNIT_TEST(ConsecutiveRestartsCannotReuseFutureNoTxSnapshots) {
        const TTestPlannedTxs plans;
        ui64 observedStep = 10;
        TSnapshot lastCommit(11, 5);
        for (int restart = 0; restart < 2; ++restart) {
            TMediatorTimeCatchUp catchUp({ 1 }, /*lastPlannedStep=*/0);
            catchUp.OnNextReadStep(1, observedStep);
            observedStep = catchUp.Check(observedStep).TargetStep;
            const TTestMediatorTime mediator(observedStep);
            TSnapshotOrdering ordering(mediator);
            ordering.OnMediatorTimeReady();
            const auto snapshot = ordering.GetPlanForNoTxWrite(plans).Snapshot;
            UNIT_ASSERT(snapshot > lastCommit);
            lastCommit = snapshot;
        }
    }

    Y_UNIT_TEST(LastTxIdAtObservedStep) {
        const TTestMediatorTime mediator(10);
        TSnapshotOrdering ordering(mediator);
        const TTestPlannedTxs plans;
        ordering.OnScanAdmitted({ 10, Max<ui64>() - 1 });
        const auto last = ordering.GetPlanForNoTxWrite(plans).Snapshot;
        UNIT_ASSERT_VALUES_EQUAL(last, TSnapshot::MaxForPlanStep(10));
        ordering.OnNoTxWriteCommitted(last);
        UNIT_ASSERT(ordering.GetPlanForNoTxWrite(plans).MustQueue);
    }

    Y_UNIT_TEST(PendingPlannedTxQueuesNoTxWrite) {
        const TTestMediatorTime mediator(10);
        TSnapshotOrdering ordering(mediator);
        TTestPlannedTxs plans;
        plans.QueuedPlans = { { 10, 50 } };
        ordering.SetLastPlannedSnapshot(*plans.QueuedPlans.begin());
        UNIT_ASSERT(ordering.GetPlanForNoTxWrite(plans).MustQueue);
        plans.ExecuteNextPlannedTx();
        const auto writePlan = ordering.GetPlanForNoTxWrite(plans);
        UNIT_ASSERT(writePlan.MustQueue);
        UNIT_ASSERT_VALUES_EQUAL(writePlan.Snapshot, TSnapshot(10, 51));
        plans.AwaitingCompletion.reset();
        UNIT_ASSERT(!ordering.GetPlanForNoTxWrite(plans).MustQueue);
    }

    Y_UNIT_TEST(NoTxWritesFillGapsAfterTheHeadPlan) {
        const TTestMediatorTime mediator(13);
        TSnapshotOrdering ordering(mediator);
        TTestPlannedTxs plans;
        plans.AwaitingCompletion = TSnapshot(10, 40);
        plans.QueuedPlans = { { 10, 50 }, { 10, 52 }, { 10, 53 }, { 12, 70 } };
        ordering.SetLastPlannedSnapshot({ 12, 70 });

        const auto first = ordering.GetPlanForNoTxWrite(plans);
        UNIT_ASSERT(first.MustQueue);
        UNIT_ASSERT_VALUES_EQUAL(first.Snapshot, TSnapshot(10, 51));
        plans.QueuedNoTxWrites.push_back(first.Snapshot);

        const auto second = ordering.GetPlanForNoTxWrite(plans);
        UNIT_ASSERT(second.MustQueue);
        UNIT_ASSERT_VALUES_EQUAL(second.Snapshot, TSnapshot(10, 54));
    }

    Y_UNIT_TEST(NewNoTxWritesQueueBehindTheNextPlannedTx) {
        const TTestMediatorTime mediator(20);
        TSnapshotOrdering ordering(mediator);
        TTestPlannedTxs plans;
        plans.QueuedPlans = { { 10, 50 }, { 15, 70 }, { 20, 90 } };
        ordering.SetLastPlannedSnapshot({ 20, 90 });

        const auto first = ordering.GetPlanForNoTxWrite(plans);
        UNIT_ASSERT_VALUES_EQUAL(first.Snapshot, TSnapshot(10, 51));
        plans.QueuedNoTxWrites.push_back(first.Snapshot);
        plans.ExecuteNextPlannedTx();

        const auto second = ordering.GetPlanForNoTxWrite(plans);
        UNIT_ASSERT(second.MustQueue);
        UNIT_ASSERT_VALUES_EQUAL(second.Snapshot, TSnapshot(15, 71));
    }

    Y_UNIT_TEST(FullPlanStepUsesGapBeforeLaterPlan) {
        const TTestMediatorTime mediator(13);
        TSnapshotOrdering ordering(mediator);
        TTestPlannedTxs plans;
        plans.QueuedPlans = { { 10, Max<ui64>() - 1 }, TSnapshot::MaxForPlanStep(10), { 12, 70 } };
        ordering.SetLastPlannedSnapshot({ 12, 70 });

        UNIT_ASSERT_VALUES_EQUAL(ordering.GetPlanForNoTxWrite(plans).Snapshot, TSnapshot(11, 1));
    }

    Y_UNIT_TEST(RestartReservesFirstTxIdAtNextStep) {
        TTestMediatorTime mediator(10);
        TSnapshotOrdering ordering(mediator);
        const TTestPlannedTxs plans;
        ordering.OnMediatorTimeReady();
        UNIT_ASSERT(ordering.GetPlanForNoTxWrite(plans).MustQueue);
        mediator.Step = 11;
        UNIT_ASSERT_VALUES_EQUAL(ordering.GetPlanForNoTxWrite(plans).Snapshot, TSnapshot(11, 2));
    }

    Y_UNIT_TEST(PacksQueuedAfterRestartGetConsecutiveTxIds) {
        TTestMediatorTime mediator(10);
        TSnapshotOrdering ordering(mediator);
        ordering.OnMediatorTimeReady();
        TTestPlannedTxs plans;
        const auto first = ordering.GetPlanForNoTxWrite(plans);
        UNIT_ASSERT(first.MustQueue);
        UNIT_ASSERT_VALUES_EQUAL(first.Snapshot, TSnapshot(11, 2));
        plans.QueuedNoTxWrites.push_back(first.Snapshot);
        const auto second = ordering.GetPlanForNoTxWrite(plans);
        UNIT_ASSERT(second.MustQueue);
        UNIT_ASSERT_VALUES_EQUAL(second.Snapshot, TSnapshot(11, 3));
        plans.QueuedNoTxWrites.push_back(second.Snapshot);
        UNIT_ASSERT_VALUES_EQUAL(ordering.GetPlanForNoTxWrite(plans).Snapshot, TSnapshot(11, 4));
    }

    Y_UNIT_TEST(PendingPlanCannotLowerRestartBound) {
        TTestMediatorTime mediator(11);
        TSnapshotOrdering ordering(mediator);
        TTestPlannedTxs plans;
        plans.QueuedPlans = { { 10, 50 } };
        ordering.SetLastPlannedSnapshot(*plans.QueuedPlans.begin());
        ordering.OnMediatorTimeReady();
        UNIT_ASSERT_VALUES_EQUAL(ordering.AssignSnapshotForInternalModification(plans), TSnapshot(12, 1));
        UNIT_ASSERT_VALUES_EQUAL(ordering.GetPlanForNoTxWrite(plans).Snapshot, TSnapshot(12, 2));
        plans.QueuedPlans.clear();
        mediator.Step = 12;
        UNIT_ASSERT_VALUES_EQUAL(ordering.GetPlanForNoTxWrite(plans).Snapshot, TSnapshot(12, 2));
    }
}

Y_UNIT_TEST_SUITE(TWriteAbortSnapshot) {
    Y_UNIT_TEST(CatchUpWithNoPlansUsesNextStep) {
        const TTestMediatorTime mediator(std::nullopt);
        TSnapshotOrdering ordering(mediator);
        TTestPlannedTxs plans;
        UNIT_ASSERT_VALUES_EQUAL(ordering.GetSnapshotForWriteAbort(plans), TSnapshot(1, 1));
        ordering.SetLastPlannedSnapshot({ 12, 80 });
        UNIT_ASSERT_VALUES_EQUAL(ordering.GetSnapshotForWriteAbort(plans), TSnapshot(13, 1));
    }

    Y_UNIT_TEST(CatchUpAbortStaysAboveReadableSnapshot) {
        const TTestMediatorTime mediator(std::nullopt);
        TSnapshotOrdering ordering(mediator);
        TTestPlannedTxs plans;
        ordering.SetLastPlannedSnapshot({ 12, 70 });
        plans.QueuedPlans = { { 10, 50 } };
        const auto scan = ordering.GetMaxAllowedScanSnapshot(plans);
        UNIT_ASSERT_VALUES_EQUAL(scan, TSnapshot(10, 49));
        ordering.OnScanAdmitted(scan);
        UNIT_ASSERT_VALUES_EQUAL(ordering.GetSnapshotForWriteAbort(plans), TSnapshot(10, 50));
        plans.ExecuteNextPlannedTx();
        plans.QueuedPlans.insert(ordering.GetLastPlannedSnapshot());
        UNIT_ASSERT_VALUES_EQUAL(ordering.GetSnapshotForWriteAbort(plans), TSnapshot(10, 50));
        plans.ExecuteNextPlannedTx();
        UNIT_ASSERT_VALUES_EQUAL(ordering.GetSnapshotForWriteAbort(plans), TSnapshot(12, 70));
    }

    Y_UNIT_TEST(ReadyMediatorUsesInternalCommitSnapshot) {
        const TTestMediatorTime mediator(10);
        TSnapshotOrdering ordering(mediator);
        TTestPlannedTxs plans;
        ordering.SetLastPlannedSnapshot({ 10, 50 });
        plans.QueuedPlans = { { 10, 50 } };
        UNIT_ASSERT_VALUES_EQUAL(ordering.GetSnapshotForWriteAbort(plans), TSnapshot(10, 50));
        plans.QueuedPlans.clear();
        ordering.OnScanAdmitted(TSnapshot::MaxForPlanStep(10));
        UNIT_ASSERT_VALUES_EQUAL(ordering.GetSnapshotForWriteAbort(plans), TSnapshot(11, 1));
    }
}

Y_UNIT_TEST_SUITE(TScanSnapshotLimit) {
    Y_UNIT_TEST(ScanAtPlannedTxWaitsForCompletion) {
        const TTestMediatorTime mediator(10);
        TSnapshotOrdering ordering(mediator);
        ordering.SetLastPlannedSnapshot({ 10, 51 });
        TTestPlannedTxs plans;
        ordering.OnTxCompleted({ 10, 50 });
        plans.QueuedPlans = { { 10, 51 } };
        UNIT_ASSERT_VALUES_EQUAL(ordering.GetMaxAllowedScanSnapshot(plans), TSnapshot(10, 50));
        plans.ExecuteNextPlannedTx();
        UNIT_ASSERT_VALUES_EQUAL(ordering.GetMaxAllowedScanSnapshot(plans), TSnapshot(10, 50));
        ordering.OnTxCompleted(*plans.AwaitingCompletion);
        plans.AwaitingCompletion.reset();
        UNIT_ASSERT_VALUES_EQUAL(ordering.GetMaxAllowedScanSnapshot(plans), TSnapshot::MaxForPlanStep(10));
    }

    Y_UNIT_TEST(RunningTxLimitsScansBeforeNextPlan) {
        const TTestMediatorTime mediator(9);
        TSnapshotOrdering ordering(mediator);
        TTestPlannedTxs plans;
        plans.AwaitingCompletion = TSnapshot(10, 50);
        plans.QueuedPlans = { { 12, 70 } };
        ordering.SetLastPlannedSnapshot(*plans.QueuedPlans.begin());
        UNIT_ASSERT_VALUES_EQUAL(ordering.GetMaxAllowedScanSnapshot(plans), TSnapshot(10, 49));
        ordering.OnTxCompleted(*plans.AwaitingCompletion);
        plans.AwaitingCompletion.reset();
        UNIT_ASSERT_VALUES_EQUAL(ordering.GetMaxAllowedScanSnapshot(plans), TSnapshot(12, 69));
    }

    Y_UNIT_TEST(ScanWaitsForFirstNoTxPackAtNextStep) {
        const TTestMediatorTime mediator(11);
        TSnapshotOrdering ordering(mediator);
        TTestPlannedTxs plans;
        plans.QueuedNoTxWrites.emplace_back(11, 1);
        UNIT_ASSERT_VALUES_EQUAL(ordering.GetMaxAllowedScanSnapshot(plans), TSnapshot::MaxForPlanStep(10));
    }

    Y_UNIT_TEST(FutureNoTxPackCannotMakeItsStepReadable) {
        TTestMediatorTime mediator(10);
        TSnapshotOrdering ordering(mediator);
        TTestPlannedTxs plans;
        plans.QueuedNoTxWrites.emplace_back(11, 2);
        UNIT_ASSERT_VALUES_EQUAL(ordering.GetMaxAllowedScanSnapshot(plans), TSnapshot::MaxForPlanStep(10));
        mediator.Step = 11;
        UNIT_ASSERT_VALUES_EQUAL(ordering.GetMaxAllowedScanSnapshot(plans), TSnapshot(11, 1));
    }

    Y_UNIT_TEST(CommittedNoTxCannotAdvanceScanLimit) {
        TTestMediatorTime mediator(10);
        TSnapshotOrdering ordering(mediator);
        TTestPlannedTxs plans;
        plans.QueuedPlans = { { 10, 50 } };
        ordering.SetLastPlannedSnapshot({ 10, 50 });
        ordering.OnNoTxWriteCommitted({ 11, 1 });
        UNIT_ASSERT_VALUES_EQUAL(ordering.GetMaxAllowedScanSnapshot(plans), TSnapshot(10, 49));

        plans.QueuedPlans.clear();
        UNIT_ASSERT_VALUES_EQUAL(ordering.GetMaxAllowedScanSnapshot(plans), TSnapshot::MaxForPlanStep(10));
        mediator.Step = 11;
        UNIT_ASSERT_VALUES_EQUAL(ordering.GetMaxAllowedScanSnapshot(plans), TSnapshot::MaxForPlanStep(11));
    }

    Y_UNIT_TEST(EmptyQueueAllowsWholeObservedStep) {
        TTestMediatorTime mediator(std::nullopt);
        TSnapshotOrdering ordering(mediator);
        const TTestPlannedTxs plans;
        ordering.SetLastPlannedSnapshot({ 10, 50 });
        UNIT_ASSERT_VALUES_EQUAL(ordering.GetMaxAllowedScanSnapshot(plans), TSnapshot::MaxForPlanStep(10));
        mediator.Step = 9;
        UNIT_ASSERT_VALUES_EQUAL(ordering.GetMaxAllowedScanSnapshot(plans), TSnapshot::MaxForPlanStep(10));
        mediator.Step = 11;
        UNIT_ASSERT_VALUES_EQUAL(ordering.GetMaxAllowedScanSnapshot(plans), TSnapshot::MaxForPlanStep(11));
    }
}

Y_UNIT_TEST_SUITE(TPlannedTxCompletion) {
    Y_UNIT_TEST(MediatorTimeAloneIsInsufficient) {
        const TTestMediatorTime mediator(10);
        const TSnapshotOrdering ordering(mediator);
        const TTestPlannedTxs plans;
        UNIT_ASSERT(!ordering.IsTxFinished({ 1, 1 }, plans));
    }

    Y_UNIT_TEST(IncludesLastCompletedTx) {
        const TTestMediatorTime mediator(std::nullopt);
        TSnapshotOrdering ordering(mediator);
        const TTestPlannedTxs plans;
        ordering.SetLastPlannedSnapshot({ 10, 50 });
        ordering.SetLastCompletedTx({ 10, 50 });
        UNIT_ASSERT(ordering.IsTxFinished({ 10, 49 }, plans));
        UNIT_ASSERT(ordering.IsTxFinished({ 10, 50 }, plans));
        UNIT_ASSERT(!ordering.IsTxFinished({ 10, 51 }, plans));
    }

    Y_UNIT_TEST(NoTxPackBeforePlannedTxLimitsScansOnly) {
        const TTestMediatorTime mediator(10);
        TSnapshotOrdering ordering(mediator);
        TTestPlannedTxs plans;
        plans.QueuedNoTxWrites.emplace_back(10, 2);
        plans.QueuedPlans = { { 10, 50 } };
        ordering.SetLastPlannedSnapshot(*plans.QueuedPlans.begin());

        UNIT_ASSERT_VALUES_EQUAL(ordering.GetMaxAllowedScanSnapshot(plans), TSnapshot(10, 1));
        UNIT_ASSERT(ordering.IsTxFinished({ 10, 49 }, plans));
        UNIT_ASSERT(!ordering.IsTxFinished({ 10, 50 }, plans));
    }

    Y_UNIT_TEST(ExecutedTxWaitsForComplete) {
        const TTestMediatorTime mediator(std::nullopt);
        TSnapshotOrdering ordering(mediator);
        ordering.SetLastPlannedSnapshot({ 10, 60 });
        TTestPlannedTxs plans;
        plans.AwaitingCompletion = TSnapshot(10, 50);
        plans.QueuedPlans = { { 10, 60 } };
        UNIT_ASSERT(ordering.IsTxFinished({ 10, 49 }, plans));
        UNIT_ASSERT(!ordering.IsTxFinished({ 10, 50 }, plans));
        UNIT_ASSERT(!ordering.IsTxFinished({ 10, 60 }, plans));
        ordering.OnTxCompleted(*plans.AwaitingCompletion);
        plans.AwaitingCompletion.reset();
        UNIT_ASSERT(ordering.IsTxFinished({ 10, 50 }, plans));
        UNIT_ASSERT(!ordering.IsTxFinished({ 10, 60 }, plans));
    }

    Y_UNIT_TEST(EmptyQueueConfirmsEarlierSteps) {
        const TTestMediatorTime mediator(std::nullopt);
        TSnapshotOrdering ordering(mediator);
        const TTestPlannedTxs plans;
        ordering.SetLastPlannedSnapshot({ 10, 50 });
        UNIT_ASSERT(ordering.IsTxFinished({ 9, Max<ui64>() }, plans));
        UNIT_ASSERT(!ordering.IsTxFinished({ 10, 49 }, plans));
        UNIT_ASSERT(!ordering.IsTxFinished({ 10, 50 }, plans));
    }
}

Y_UNIT_TEST_SUITE(TTxProposalStep) {
    Y_UNIT_TEST(AtLeastNowAndAfterObservedStep) {
        const auto previousClock = TAppData::TimeProvider;
        Y_DEFER {
            TAppData::TimeProvider = previousClock;
        };
        TAppData::TimeProvider = CreateDeterministicTimeProvider(1);
        TTestMediatorTime mediator(std::nullopt);
        TSnapshotOrdering ordering(mediator);
        UNIT_ASSERT_VALUES_EQUAL(ordering.GetMinStepForTxProposal(), 1000);
        ordering.SetLastPlannedSnapshot({ 1000, 50 });
        UNIT_ASSERT_VALUES_EQUAL(ordering.GetMinStepForTxProposal(), 1001);
        mediator.Step = 2000;
        UNIT_ASSERT_VALUES_EQUAL(ordering.GetMinStepForTxProposal(), 2001);
    }
}

Y_UNIT_TEST_SUITE(TWriteReadSnapshot) {
    void AddSchemaVersions(NOlap::TVersionedIndex & schemas) {
        const auto cache = std::make_shared<NOlap::TSchemaObjectsCache>();
        NKikimrSchemeOp::TColumnTableSchema proto;
        *proto.AddColumns() = NArrow::NTest::TTestColumn("pk", NScheme::TTypeInfo(NScheme::NTypeIds::Uint64)).CreateColumn(1);
        proto.AddKeyColumnNames("pk");
        const auto addSchema = [&](ui64 version, TSnapshot snapshot) {
            proto.SetVersion(version);
            auto info = NOlap::TIndexInfo::BuildFromProto(1, proto, NOlap::TTestStoragesManager::GetInstance(), cache);
            UNIT_ASSERT(info);
            schemas.AddIndex(snapshot, cache->GetOrInsertIndexInfo(std::move(*info)));
        };
        addSchema(1, { 10, 10 });
        addSchema(2, { 10, 20 });
    }

    Y_UNIT_TEST(ReadIncludesLastNoTxWriteBehindPlannedTx) {
        NOlap::TVersionedIndex schemas;
        AddSchemaVersions(schemas);
        TTestMediatorTime mediator(10);
        TSnapshotOrdering ordering(mediator);
        TTestPlannedTxs plans;
        ordering.SetLastPlannedSnapshot({ 10, 50 });
        plans.QueuedPlans = { { 10, 50 } };
        plans.QueuedNoTxWrites = { { 10, 51 }, { 10, 52 } };

        UNIT_ASSERT_VALUES_EQUAL(ordering.GetReadSnapshotForSnapshotlessWrite(*schemas.GetLastSchema(), schemas, plans), TSnapshot(10, 52));
    }

    Y_UNIT_TEST(SnapshotlessReadAfterRestartIncludesPreviousNoTxCommits) {
        NOlap::TVersionedIndex schemas;
        AddSchemaVersions(schemas);
        const TTestMediatorTime mediator(11);
        TSnapshotOrdering ordering(mediator);
        TTestPlannedTxs plans;
        plans.QueuedPlans = { { 10, 50 } };
        ordering.SetLastPlannedSnapshot({ 10, 50 });
        ordering.OnMediatorTimeReady();

        UNIT_ASSERT_VALUES_EQUAL(
            ordering.GetReadSnapshotForSnapshotlessWrite(*schemas.GetLastSchema(), schemas, plans), TSnapshot::MaxForPlanStep(11));
    }

    Y_UNIT_TEST(ReadIncludesNoTxCommittedAheadOfQueue) {
        NOlap::TVersionedIndex schemas;
        AddSchemaVersions(schemas);
        const TTestMediatorTime mediator(10);
        TSnapshotOrdering ordering(mediator);
        TTestPlannedTxs plans;
        plans.QueuedPlans = { { 10, 50 } };
        plans.QueuedNoTxWrites = { { 10, 51 } };
        ordering.SetLastPlannedSnapshot({ 10, 50 });
        ordering.OnNoTxWriteCommitted({ 10, 52 });

        UNIT_ASSERT_VALUES_EQUAL(ordering.GetReadSnapshotForSnapshotlessWrite(*schemas.GetLastSchema(), schemas, plans), TSnapshot(10, 52));
        UNIT_ASSERT_VALUES_EQUAL(ordering.GetReadSnapshotForSnapshotlessWrite(*schemas.GetSchemaVerified(1), schemas, plans), TSnapshot(10, 19));
    }

    Y_UNIT_TEST(WithinRequestedSchemaVersion) {
        NOlap::TVersionedIndex schemas;
        AddSchemaVersions(schemas);
        TTestMediatorTime mediator(9);
        TSnapshotOrdering ordering(mediator);
        TTestPlannedTxs plans;
        ordering.SetLastPlannedSnapshot({ 10, 30 });
        plans.QueuedPlans = { { 10, 30 } };
        plans.AwaitingCompletion = TSnapshot(10, 20);
        const auto oldSchema = schemas.GetSchemaVerified(1);
        const auto currentSchema = schemas.GetSchemaVerified(2);
        UNIT_ASSERT_VALUES_EQUAL(ordering.GetReadSnapshotForSnapshotlessWrite(*currentSchema, schemas, plans), TSnapshot(10, 20));
        plans.AwaitingCompletion.reset();
        UNIT_ASSERT_VALUES_EQUAL(ordering.GetReadSnapshotForSnapshotlessWrite(*currentSchema, schemas, plans), TSnapshot(10, 29));
        UNIT_ASSERT_VALUES_EQUAL(ordering.GetReadSnapshotForSnapshotlessWrite(*oldSchema, schemas, plans), TSnapshot(10, 19));
        plans.QueuedPlans.clear();
        mediator.Step = 11;
        UNIT_ASSERT_VALUES_EQUAL(ordering.GetReadSnapshotForSnapshotlessWrite(*oldSchema, schemas, plans), TSnapshot(10, 19));
        UNIT_ASSERT_VALUES_EQUAL(ordering.GetReadSnapshotForSnapshotlessWrite(*currentSchema, schemas, plans), TSnapshot::MaxForPlanStep(11));
    }
}

}   // namespace NKikimr::NColumnShard
