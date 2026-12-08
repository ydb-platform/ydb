#include "snapshot_ordering.h"

#include "engines/scheme/versions/versioned_index.h"
#include "mediator_time/mediator_time.h"
#include "transactions/tx_controller.h"

#include <ydb/core/base/appdata_fwd.h>

#include <library/cpp/time_provider/time_provider.h>

#include <algorithm>

namespace NKikimr::NColumnShard {

ui64 TSnapshotOrdering::GetMaxObservedStep() const {
    const ui64 lastPlannedStep = LastPlannedSnapshot.GetPlanStep();
    return MediatorTime.Ready() ? Max(lastPlannedStep, MediatorTime.GetStepVerified()) : lastPlannedStep;
}

ui64 TSnapshotOrdering::GetMinStepForTxProposal() const {
    return Max(GetMaxObservedStep() + 1, TAppData::TimeProvider->Now().MilliSeconds());
}

NOlap::TSnapshot TSnapshotOrdering::GetMaxAllowedScanSnapshot(const TTxController& txController) const {
    if (const auto first = txController.GetFirstPlannedTx()) {
        // why not just the previous?
        return NOlap::TSnapshot::MaxForPlanStep(first->Step - 1);
    }
    return NOlap::TSnapshot::MaxForPlanStep(GetMaxObservedStep());
}

void TSnapshotOrdering::OnTxCompleted(const NOlap::TSnapshot& snapshot) {
    LastCompletedTx = std::max(LastCompletedTx, snapshot);
}

void TSnapshotOrdering::OnScanAdmitted(const NOlap::TSnapshot& snapshot) {
    MaxAdmittedScanSnapshot = std::max(MaxAdmittedScanSnapshot, snapshot);
}

void TSnapshotOrdering::OnMediatorTimeReady() {
    MaxAdmittedScanSnapshot = std::max(MaxAdmittedScanSnapshot, NOlap::TSnapshot::MaxForPlanStep(GetMaxObservedStep()));
}

NOlap::TSnapshot TSnapshotOrdering::GetSnapshotForNoTxWrites() const {
    return NOlap::TSnapshot::MaxForPlanStep(GetMaxObservedStep());
}

NOlap::TSnapshot TSnapshotOrdering::GetSnapshotForInternalModification() const {
    return NOlap::TSnapshot::MaxForPlanStep(GetMaxObservedStep() + 1);
}

NOlap::TSnapshot TSnapshotOrdering::GetDefaultReadSnapshot(const TTxController& txController) const {
    return std::max(GetMaxAllowedScanSnapshot(txController), LastCompletedTx);
}

NOlap::TSnapshot TSnapshotOrdering::GetReadSnapshotForSchema(
    const NOlap::ISnapshotSchema& schema, const NOlap::TVersionedIndex& versionedIndex, const TTxController& txController) const {
    // SchemeShard publishes the new schema as soon as it receives the schema transaction's plan step.
    // KQP can use it for a write before ColumnShard even executes the transaction. LastCompletedTx advances only in Complete().
    const auto readSnapshot = std::max(GetDefaultReadSnapshot(txController), schema.GetSnapshot());
    const auto nextSchema = versionedIndex.GetNextSchemaSnapshot(schema.GetVersion());
    return nextSchema ? std::min(readSnapshot, nextSchema->GetPreviousSnapshot()) : readSnapshot;
}

}   // namespace NKikimr::NColumnShard
