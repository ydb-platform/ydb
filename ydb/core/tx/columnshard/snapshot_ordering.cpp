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

}   // namespace

ui64 TSnapshotOrdering::GetMaxObservedStep() const {
    const ui64 lastPlannedStep = LastPlannedSnapshot.GetPlanStep();
    return MediatorTime.Ready() ? Max(lastPlannedStep, MediatorTime.GetStepVerified()) : lastPlannedStep;
}

ui64 TSnapshotOrdering::GetMinStepForTxProposal() const {
    return Max(GetMaxObservedStep() + 1, TAppData::TimeProvider->Now().MilliSeconds());
}

NOlap::TSnapshot TSnapshotOrdering::GetMaxAllowedScanSnapshot(const IPlannedTxs& plannedTxs) const {
    if (const auto first = plannedTxs.GetFirstPlannedTx()) {
        return first->GetPreviousSnapshot();
    }
    return NOlap::TSnapshot::MaxForPlanStep(GetMaxObservedStep());
}

void TSnapshotOrdering::OnTxCompleted(const NOlap::TSnapshot& snapshot) {
    LastCompletedTx = std::max(LastCompletedTx, snapshot);
}

bool TSnapshotOrdering::IsTxFinished(const NOlap::TSnapshot& snapshot, const IPlannedTxs& plannedTxs) const {
    if (!LastCompletedTx.IsZero() && snapshot <= LastCompletedTx) {
        return true;
    }
    if (const auto firstPlannedTx = plannedTxs.GetFirstPlannedTx()) {
        return snapshot < *firstPlannedTx;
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

std::optional<NOlap::TSnapshot> TSnapshotOrdering::TryGetSnapshotForNoTxWrite(const IPlannedTxs& plannedTxs) const {
    return TryGetSnapshotForNoTxWrite(plannedTxs, GetMaxObservedStep());
}

std::optional<NOlap::TSnapshot> TSnapshotOrdering::TryGetSnapshotForNoTxWrite(const IPlannedTxs& plannedTxs, ui64 observedStep) const {
    YDB_LOG_VERIFY(MediatorTime.Ready());
    const auto endOfStep = NOlap::TSnapshot::MaxForPlanStep(observedStep);
    const auto lowerBound = std::max({ LastPlannedSnapshot, MaxAdmittedScanSnapshot, LastNoTxWriteSnapshot, LastInternalCommitSnapshot });
    if (!observedStep || plannedTxs.GetFirstPlannedTx() || lowerBound >= endOfStep) {
        return std::nullopt;
    }
    return lowerBound.GetPlanStep() < observedStep ? NOlap::TSnapshot(observedStep, 1) : NextValidSnapshot(lowerBound);
}

NOlap::TSnapshot TSnapshotOrdering::AssignSnapshotForNoTxWrite(const IPlannedTxs& plannedTxs) {
    const ui64 observedStep = GetMaxObservedStep();
    // Until finished packs can be queued, keep the old end-of-step snapshot for those that must wait.
    LastNoTxWriteSnapshot = TryGetSnapshotForNoTxWrite(plannedTxs, observedStep).value_or(NOlap::TSnapshot::MaxForPlanStep(observedStep));
    return LastNoTxWriteSnapshot;
}

NOlap::TSnapshot TSnapshotOrdering::AssignSnapshotForInternalModification(const IPlannedTxs& plannedTxs) {
    const auto snapshot = GetSnapshotForInternalModification(plannedTxs);
    LastInternalCommitSnapshot = std::max(LastInternalCommitSnapshot, snapshot);
    return snapshot;
}

NOlap::TSnapshot TSnapshotOrdering::GetSnapshotForInternalModification(const IPlannedTxs& plannedTxs) const {
    YDB_LOG_VERIFY(MediatorTime.Ready());
    if (const auto next = plannedTxs.GetNextTxToExecute()) {
        return *next;
    }

    // Internal commits may share a snapshot, but removing a written portion at its commit snapshot makes it look aborted.
    const auto lowerBound = std::max({ LastPlannedSnapshot, MaxAdmittedScanSnapshot, LastNoTxWriteSnapshot });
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
