#include "defs.h"
#include "snapshot_ordering.h"

#include "engines/scheme/versions/versioned_index.h"
#include "mediator_time/mediator_time.h"
#include "transactions/tx_controller.h"

#include <ydb/core/base/appdata_fwd.h>

#include <library/cpp/time_provider/time_provider.h>

#include <algorithm>

namespace NKikimr::NColumnShard {

namespace {

NOlap::TSnapshot NextValidSnapshot(const NOlap::TSnapshot& snapshot) {
    if (snapshot.GetPlanStep() == 0 || snapshot.GetTxId() == Max<ui64>()) {
        return { snapshot.GetPlanStep() + 1, 1 };
    }
    return { snapshot.GetPlanStep(), snapshot.GetTxId() + 1 };
}

NOlap::TSnapshot PreviousValidSnapshot(const NOlap::TSnapshot& snapshot) {
    if (snapshot.GetTxId() == 1) {
        return NOlap::TSnapshot::MaxForPlanStep(snapshot.GetPlanStep() - 1);
    }
    return snapshot.GetPreviousSnapshot();
}

}   // namespace

ui64 TSnapshotOrdering::GetMaxObservedStep() const {
    const ui64 maxPlannedStep = MaxPlannedSnapshot.GetPlanStep();
    return MediatorTime.Ready() ? Max(maxPlannedStep, MediatorTime.GetStepVerified()) : maxPlannedStep;
}

ui64 TSnapshotOrdering::GetMinStepForTxProposal() const {
    return Max(GetMaxObservedStep() + 1, TAppData::TimeProvider->Now().MilliSeconds());
}

NOlap::TSnapshot TSnapshotOrdering::GetMaxAllowedScanSnapshot(const IPlannedTxs& plannedTxs) const {
    const auto endOfObservedStep = NOlap::TSnapshot::MaxForPlanStep(GetMaxObservedStep());
    const auto firstPendingSnapshot = plannedTxs.GetFirstPendingSnapshot();
    if (!firstPendingSnapshot) {
        return endOfObservedStep;
    }
    return std::min(endOfObservedStep, PreviousValidSnapshot(*firstPendingSnapshot));
}

void TSnapshotOrdering::OnTxCompleted(const NOlap::TSnapshot& snapshot) {
    LastCompletedTx = std::max(LastCompletedTx, snapshot);
}

bool TSnapshotOrdering::IsTxFinished(const NOlap::TSnapshot& snapshot, const IPlannedTxs& plannedTxs) const {
    if (!LastCompletedTx.IsZero() && snapshot <= LastCompletedTx) {
        return true;
    }
    if (const auto firstPlannedSnapshot = plannedTxs.GetFirstPlannedSnapshot()) {
        return snapshot < *firstPlannedSnapshot;
    }
    return snapshot.GetPlanStep() < MaxPlannedSnapshot.GetPlanStep();
}

void TSnapshotOrdering::OnScanAdmitted(const NOlap::TSnapshot& snapshot) {
    MaxAdmittedScanSnapshot = std::max(MaxAdmittedScanSnapshot, snapshot);
}

void TSnapshotOrdering::OnMediatorTimeReady() {
    const auto endOfStep = NOlap::TSnapshot::MaxForPlanStep(GetMaxObservedStep());
    MaxAdmittedScanSnapshot = endOfStep;
    // Catch-up covers even NoTx writes committed one step ahead before restart.
    MaxCommittedNoTxSnapshot = endOfStep;
    MaxInternalCommitSnapshot = NextValidSnapshot(endOfStep);
}

TSnapshotOrdering::TNoTxWritePlan TSnapshotOrdering::GetPlanForNoTxWrite(const IPlannedTxs& plannedTxs) const {
    YDB_LOG_VERIFY(MediatorTime.Ready());
    const ui64 observedStep = GetMaxObservedStep();
    const auto plan =
        plannedTxs.GetFirstPendingSnapshot() ? PlanNoTxWriteWithPendingTxs(plannedTxs, observedStep) : PlanNoTxWriteWithEmptyQueue(observedStep);
    // At an unobserved step a coordinator plan can still arrive. Local writes must sort before it.
    if (plan.Snapshot.GetPlanStep() > observedStep) {
        YDB_LOG_ENSURE(plan.Snapshot.GetPlanStep() == observedStep + 1, {"snapshot", plan.Snapshot}, {"observedStep", observedStep});
        YDB_LOG_ENSURE(plan.Snapshot.GetTxId() < FirstDistributedTxId, {"snapshot", plan.Snapshot});
    }
    return plan;
}

TSnapshotOrdering::TNoTxWritePlan TSnapshotOrdering::PlanNoTxWriteWithEmptyQueue(ui64 observedStep) const {
    const auto maxUsedSnapshot = std::max({ MaxPlannedSnapshot, MaxAdmittedScanSnapshot, MaxCommittedNoTxSnapshot, MaxInternalCommitSnapshot });
    if (maxUsedSnapshot.GetPlanStep() < observedStep) {
        return { NOlap::TSnapshot(observedStep, 1), /*MustQueue=*/false };
    }

    const auto next = NextValidSnapshot(maxUsedSnapshot);
    // A fresh scan after the write reply must be able to see the write.
    const bool mustQueue = next.GetPlanStep() > observedStep;
    return { next, mustQueue };
}

TSnapshotOrdering::TNoTxWritePlan TSnapshotOrdering::PlanNoTxWriteWithPendingTxs(const IPlannedTxs& plannedTxs, ui64 observedStep) const {
    const auto& plans = plannedTxs.GetQueuedPlannedTxs();
    // The first queued plan may already have voted, and new writes must not prolong its wait.
    const auto planToFollow = plans.empty() ? MaxPlannedSnapshot : *plans.begin();
    const auto lastPendingNoTx = plannedTxs.GetLastPendingNoTxSnapshot().value_or(NOlap::TSnapshot::Zero());
    auto candidate = NextValidSnapshot(
        std::max({ planToFollow, lastPendingNoTx, MaxAdmittedScanSnapshot, MaxCommittedNoTxSnapshot, MaxInternalCommitSnapshot }));

    if (plans.empty()) {
        // Move new writes to the observed step so continuous NoTx traffic cannot keep scans waiting forever.
        if (candidate.GetPlanStep() < observedStep) {
            candidate = NOlap::TSnapshot(observedStep, 1);
        }
    } else {
        // Later plans may already own the candidate and consecutive snapshots. The write can use the first gap.
        for (auto it = plans.lower_bound(candidate); it != plans.end() && *it == candidate; ++it) {
            candidate = NextValidSnapshot(candidate);
        }
    }
    return { candidate, /*MustQueue=*/true };
}

void TSnapshotOrdering::OnNoTxWriteCommitted(const NOlap::TSnapshot& snapshot) {
    MaxCommittedNoTxSnapshot = std::max(MaxCommittedNoTxSnapshot, snapshot);
}

NOlap::TSnapshot TSnapshotOrdering::AssignSnapshotForInternalModification(const IPlannedTxs& plannedTxs) {
    const auto snapshot = GetSnapshotForInternalModification(plannedTxs);
    MaxInternalCommitSnapshot = std::max(MaxInternalCommitSnapshot, snapshot);
    return snapshot;
}

NOlap::TSnapshot TSnapshotOrdering::GetSnapshotForInternalModification(const IPlannedTxs& plannedTxs) const {
    YDB_LOG_VERIFY(MediatorTime.Ready());
    if (const auto next = plannedTxs.GetNextTxToExecute()) {
        // Compaction may include a NoTx write that committed ahead of the queue.
        return std::max(next->Snapshot, NextValidSnapshot(MaxCommittedNoTxSnapshot));
    }

    // Internal commits may share a snapshot, but removing a written portion at its commit snapshot makes it look aborted.
    const auto lowerBound = std::max({ MaxPlannedSnapshot, MaxAdmittedScanSnapshot, MaxCommittedNoTxSnapshot });
    const ui64 mediatorStep = MediatorTime.GetStepVerified();
    const auto candidate = mediatorStep > lowerBound.GetPlanStep() ? NOlap::TSnapshot(mediatorStep, 1) : NextValidSnapshot(lowerBound);
    return std::max(candidate, MaxInternalCommitSnapshot);
}

NOlap::TSnapshot TSnapshotOrdering::GetSnapshotForWriteAbort(const IPlannedTxs& plannedTxs) const {
    if (MediatorTime.Ready()) {
        return GetSnapshotForInternalModification(plannedTxs);
    }
    // A locking scan at the readable limit may already hold the uncommitted portion.
    return NextValidSnapshot(GetMaxAllowedScanSnapshot(plannedTxs));
}

NOlap::TSnapshot TSnapshotOrdering::GetReadSnapshotForSnapshotlessWrite(
    const NOlap::ISnapshotSchema& schema, const NOlap::TVersionedIndex& versionedIndex, const IPlannedTxs& plannedTxs) const {
    // Choose the read snapshot once so later writes cannot keep the internal scan waiting.
    const auto lastPendingNoTx = plannedTxs.GetLastPendingNoTxSnapshot().value_or(NOlap::TSnapshot::Zero());
    // SchemeShard publishes the new schema as soon as it receives the schema transaction's plan step.
    // KQP can use it for a write before ColumnShard even executes the transaction. Its snapshot becomes readable after Complete().
    const auto readSnapshot =
        std::max({ GetMaxAllowedScanSnapshot(plannedTxs), lastPendingNoTx, MaxCommittedNoTxSnapshot, schema.GetSnapshot() });
    const auto nextSchema = versionedIndex.GetNextSchemaSnapshot(schema.GetVersion());
    return nextSchema ? std::min(readSnapshot, nextSchema->GetPreviousSnapshot()) : readSnapshot;
}

}   // namespace NKikimr::NColumnShard
