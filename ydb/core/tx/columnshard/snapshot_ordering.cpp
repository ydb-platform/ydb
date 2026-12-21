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
    auto limit = NOlap::TSnapshot::MaxForPlanStep(GetMaxObservedStep());
    if (const auto plan = plannedTxs.GetFirstPlannedSnapshot()) {
        // A resumed scan must see the same portions even if compaction runs before the plan.
        const auto reservedForCompaction = PreviousValidSnapshot(*plan);
        limit = std::min(limit, PreviousValidSnapshot(reservedForCompaction));
    }
    if (const auto noTx = plannedTxs.GetFirstPendingNoTxSnapshot()) {
        limit = std::min(limit, PreviousValidSnapshot(*noTx));
    }
    return limit;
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
    MaxAdmittedScanSnapshot = NOlap::TSnapshot::MaxForPlanStep(GetMaxObservedStep());
}

NOlap::TSnapshot TSnapshotOrdering::GetSnapshotForNoTxWrite(const IPlannedTxs& plannedTxs) const {
    YDB_LOG_VERIFY(MediatorTime.Ready());
    const ui64 observedStep = GetMaxObservedStep();
    const auto snapshot =
        plannedTxs.HasPendingTx() ? GetNoTxSnapshotWithPendingTxs(plannedTxs, observedStep) : GetNoTxSnapshotWithEmptyQueue(observedStep);
    // At an unobserved step a coordinator plan can still arrive. Local writes must sort before it.
    if (snapshot.GetPlanStep() > observedStep) {
        YDB_LOG_ENSURE(snapshot.GetPlanStep() == observedStep + 1, {"snapshot", snapshot}, {"observedStep", observedStep});
        YDB_LOG_ENSURE(snapshot.GetTxId() < FirstDistributedTxId, {"snapshot", snapshot});
    }
    return snapshot;
}

NOlap::TSnapshot TSnapshotOrdering::GetNoTxSnapshotWithEmptyQueue(ui64 observedStep) const {
    const auto maxUsedSnapshot = std::max({ MaxPlannedSnapshot, MaxAdmittedScanSnapshot, MaxCommittedNoTxSnapshot, MaxInternalCommitSnapshot });
    if (maxUsedSnapshot.GetPlanStep() < observedStep) {
        return { observedStep, 1 };
    }

    return NextValidSnapshot(maxUsedSnapshot);
}

NOlap::TSnapshot TSnapshotOrdering::GetNoTxSnapshotWithPendingTxs(const IPlannedTxs& plannedTxs, ui64 observedStep) const {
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
    return candidate;
}

bool TSnapshotOrdering::AdvanceNoTxCommitSnapshot(const NOlap::TSnapshot& snapshot) {
    if (snapshot <= MaxCommittedNoTxSnapshot) {
        return false;
    }
    MaxCommittedNoTxSnapshot = snapshot;
    return true;
}

NOlap::TSnapshot TSnapshotOrdering::GetSnapshotForInternalModification(const IPlannedTxs& plannedTxs) const {
    YDB_LOG_VERIFY(MediatorTime.Ready());
    if (const auto next = plannedTxs.GetNextTxToExecute()) {
        // A plan may change the schema. A queued NoTx write can share its snapshot with compaction.
        const auto candidate = next->Kind == IPlannedTxs::EQueueEntryKind::PlannedTx ? PreviousValidSnapshot(next->Snapshot) : next->Snapshot;
        // A NoTx write can commit ahead of a regular plan, but never ahead of a pending schema change.
        return std::max(candidate, MaxCommittedNoTxSnapshot);
    }

    const auto afterPlansAndScans = NextValidSnapshot(std::max(MaxPlannedSnapshot, MaxAdmittedScanSnapshot));
    const NOlap::TSnapshot startOfObservedStep(GetMaxObservedStep(), 1);
    return std::max({ afterPlansAndScans, startOfObservedStep, MaxCommittedNoTxSnapshot, MaxInternalCommitSnapshot });
}

bool TSnapshotOrdering::AdvanceInternalCommitSnapshot(const NOlap::TSnapshot& snapshot) {
    if (snapshot <= MaxInternalCommitSnapshot) {
        return false;
    }
    MaxInternalCommitSnapshot = snapshot;
    return true;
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
    const auto readSnapshot = std::max({ GetMaxAllowedScanSnapshot(plannedTxs), LastCompletedTx,
        // Queued NoTx writes reply only after commit, so they do not raise the read snapshot while pending.
        MaxCommittedNoTxSnapshot,   // SchemeShard publishes the new schema as soon as it receives the schema transaction's plan step.
        // KQP can use it for a write before ColumnShard even executes the transaction. Its snapshot becomes readable after Complete().
        schema.GetSnapshot() });
    const auto nextSchema = versionedIndex.GetNextSchemaSnapshot(schema.GetVersion());
    return nextSchema ? std::min(readSnapshot, PreviousValidSnapshot(*nextSchema)) : readSnapshot;
}

}   // namespace NKikimr::NColumnShard
