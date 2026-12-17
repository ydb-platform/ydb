#pragma once

#include "common/snapshot.h"

#include <optional>

namespace NKikimr::NOlap {
class ISnapshotSchema;
class TVersionedIndex;
}   // namespace NKikimr::NOlap

namespace NKikimr::NColumnShard {

class IMediatorTime;
class IPlannedTxs;

class TSnapshotOrdering {
    const IMediatorTime& MediatorTime;
    NOlap::TSnapshot MaxPlannedSnapshot = NOlap::TSnapshot::Zero();
    NOlap::TSnapshot LastCompletedTx = NOlap::TSnapshot::Zero();
    NOlap::TSnapshot MaxAdmittedScanSnapshot = NOlap::TSnapshot::Zero();
    NOlap::TSnapshot MaxCommittedNoTxSnapshot = NOlap::TSnapshot::Zero();
    NOlap::TSnapshot MaxInternalCommitSnapshot = NOlap::TSnapshot::Zero();

public:
    struct TNoTxWritePlan {
        NOlap::TSnapshot Snapshot;
        bool MustQueue;
    };

    explicit TSnapshotOrdering(const IMediatorTime& mediatorTime)
        : MediatorTime(mediatorTime)
    {
    }

    NOlap::TSnapshot GetLastPlannedSnapshot() const {
        return MaxPlannedSnapshot;
    }

    void SetLastPlannedSnapshot(const NOlap::TSnapshot& snapshot) {
        MaxPlannedSnapshot = snapshot;
    }

    NOlap::TSnapshot GetLastCompletedTx() const {
        return LastCompletedTx;
    }

    void SetLastCompletedTx(const NOlap::TSnapshot& snapshot) {
        LastCompletedTx = snapshot;
    }

    void OnTxCompleted(const NOlap::TSnapshot& snapshot);
    bool IsTxFinished(const NOlap::TSnapshot& snapshot, const IPlannedTxs& plannedTxs) const;

    ui64 GetMaxObservedStep() const;
    ui64 GetMinStepForTxProposal() const;
    NOlap::TSnapshot GetMaxAllowedScanSnapshot(const IPlannedTxs& plannedTxs) const;
    NOlap::TSnapshot GetReadSnapshotForSnapshotlessWrite(
        const NOlap::ISnapshotSchema& schema, const NOlap::TVersionedIndex& versionedIndex, const IPlannedTxs& plannedTxs) const;
    TNoTxWritePlan GetPlanForNoTxWrite(const IPlannedTxs& plannedTxs) const;
    void OnNoTxWriteCommitted(const NOlap::TSnapshot& snapshot);
    NOlap::TSnapshot AssignSnapshotForInternalModification(const IPlannedTxs& plannedTxs);
    NOlap::TSnapshot GetSnapshotForInternalModification(const IPlannedTxs& plannedTxs) const;
    NOlap::TSnapshot GetSnapshotForWriteAbort(const IPlannedTxs& plannedTxs) const;

    void OnScanAdmitted(const NOlap::TSnapshot& snapshot);
    void OnMediatorTimeReady();

private:
    TNoTxWritePlan PlanNoTxWriteWithEmptyQueue(ui64 observedStep) const;
    TNoTxWritePlan PlanNoTxWriteWithPendingTxs(const IPlannedTxs& plannedTxs, ui64 observedStep) const;
};

}   // namespace NKikimr::NColumnShard
