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
    const ui64 lastPlannedStep = LastPlannedSnapshot.GetPlanStep();
    return MediatorTime.Ready() ? Max(lastPlannedStep, MediatorTime.GetStepVerified()) : lastPlannedStep;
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
    return snapshot.GetPlanStep() < LastPlannedSnapshot.GetPlanStep();
}

void TSnapshotOrdering::OnScanAdmitted(const NOlap::TSnapshot& snapshot) {
    MaxAdmittedScanSnapshot = std::max(MaxAdmittedScanSnapshot, snapshot);
}

void TSnapshotOrdering::OnMediatorTimeReady() {
    const auto endOfStep = NOlap::TSnapshot::MaxForPlanStep(GetMaxObservedStep());
    MaxAdmittedScanSnapshot = endOfStep;
    // The previous generation could already have published an internal operation at (observed step + 1, 1).
    LastInternalCommitSnapshot = NextValidSnapshot(endOfStep);
}

TSnapshotOrdering::TNoTxWritePlan TSnapshotOrdering::GetPlanForNoTxWrite(const IPlannedTxs& plannedTxs) const {
    YDB_LOG_VERIFY(MediatorTime.Ready());
    const ui64 observedStep = GetMaxObservedStep();
    const auto lowerBound = std::max({ LastPlannedSnapshot, MaxAdmittedScanSnapshot, LastCommittedNoTxSnapshot, LastInternalCommitSnapshot });
    const bool noPendingTx = !plannedTxs.GetFirstPendingSnapshot();
    if (noPendingTx) {
        if (lowerBound.GetPlanStep() < observedStep) {
            return { NOlap::TSnapshot(observedStep, 1), /*MustQueue=*/false };
        } else {
            const auto next = NextValidSnapshot(lowerBound);
            // providing read-after-write guarantee here
            // if we commit notx right away, a scan may come from the same client
            // and we let it read only up to observedStep, so it won't see its previous write.
            const bool mustQueue = next.GetPlanStep() > observedStep;
            return { next, mustQueue };
        }
    } else {
        const auto lastPendingNoTx = plannedTxs.GetLastPendingNoTxSnapshot().value_or(NOlap::TSnapshot::Zero());
        const auto next = NextValidSnapshot(std::max(lowerBound, lastPendingNoTx));
        return { std::max(NOlap::TSnapshot(observedStep, 1), next), /*MustQueue=*/true };
    }
}

void TSnapshotOrdering::OnNoTxWriteCommitted(const NOlap::TSnapshot& snapshot) {
    YDB_LOG_VERIFY(LastCommittedNoTxSnapshot < snapshot);
    LastCommittedNoTxSnapshot = snapshot;
}

NOlap::TSnapshot TSnapshotOrdering::AssignSnapshotForInternalModification(const IPlannedTxs& plannedTxs) {
    const auto snapshot = GetSnapshotForInternalModification(plannedTxs);
    LastInternalCommitSnapshot = std::max(LastInternalCommitSnapshot, snapshot);
    return snapshot;
}

NOlap::TSnapshot TSnapshotOrdering::GetSnapshotForInternalModification(const IPlannedTxs& plannedTxs) const {
    YDB_LOG_VERIFY(MediatorTime.Ready());
    if (const auto nextToExecute = plannedTxs.GetNextTxToExecute()) {
        if (nextToExecute->Kind == IPlannedTxs::EQueueEntryKind::PlannedTx) {
            return nextToExecute->Snapshot;
        }

        const ui64 observedStep = GetMaxObservedStep();
        if (nextToExecute->Snapshot.GetPlanStep() <= observedStep) {
            return nextToExecute->Snapshot;
        } else {
            // If we publish at the queued write's (step + 1, 2), compaction after a restart could remove that portion at (step + 1, 1).
            return { observedStep + 1, 1 };
        }
    }

    // Internal commits may share a snapshot, but removing a written portion at its commit snapshot makes it look aborted.
    const auto lowerBound = std::max({ LastPlannedSnapshot, MaxAdmittedScanSnapshot, LastCommittedNoTxSnapshot });
    const ui64 mediatorStep = MediatorTime.GetStepVerified();
    const auto candidate = mediatorStep > lowerBound.GetPlanStep() ? NOlap::TSnapshot(mediatorStep, 1) : NextValidSnapshot(lowerBound);
    return std::max(candidate, LastInternalCommitSnapshot);
}

NOlap::TSnapshot TSnapshotOrdering::GetSnapshotForWriteAbort(const IPlannedTxs& plannedTxs) const {
    if (MediatorTime.Ready()) {
        return GetSnapshotForInternalModification(plannedTxs);
    }
    // A locking scan at the readable limit may already hold the uncommitted portion.
    return NextValidSnapshot(GetMaxAllowedScanSnapshot(plannedTxs));
}

NOlap::TSnapshot TSnapshotOrdering::GetReadSnapshotForSchema(
    const NOlap::ISnapshotSchema& schema, const NOlap::TVersionedIndex& versionedIndex, const IPlannedTxs& plannedTxs) const {
    // SchemeShard publishes the new schema as soon as it receives the schema transaction's plan step.
    // KQP can use it for a write before ColumnShard even executes the transaction. Its snapshot becomes readable after Complete().
    const auto readSnapshot = std::max(GetMaxAllowedScanSnapshot(plannedTxs), schema.GetSnapshot());
    const auto nextSchema = versionedIndex.GetNextSchemaSnapshot(schema.GetVersion());
    return nextSchema ? std::min(readSnapshot, nextSchema->GetPreviousSnapshot()) : readSnapshot;
}

}   // namespace NKikimr::NColumnShard
