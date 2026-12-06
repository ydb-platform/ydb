#pragma once

#include "common/snapshot.h"

namespace NKikimr::NOlap {
class ISnapshotSchema;
class TVersionedIndex;
}   // namespace NKikimr::NOlap

namespace NKikimr::NColumnShard {

class TMediatorTime;
class TTxController;

class TSnapshotOrdering {
    const TMediatorTime& MediatorTime;
    NOlap::TSnapshot LastPlannedSnapshot = NOlap::TSnapshot::Zero();
    NOlap::TSnapshot LastCompletedTx = NOlap::TSnapshot::Zero();
    NOlap::TSnapshot MaxAdmittedScanSnapshot = NOlap::TSnapshot::Zero();

public:
    explicit TSnapshotOrdering(const TMediatorTime& mediatorTime)
        : MediatorTime(mediatorTime)
    {
    }

    NOlap::TSnapshot GetLastPlannedSnapshot() const {
        return LastPlannedSnapshot;
    }

    void SetLastPlannedSnapshot(const NOlap::TSnapshot& snapshot) {
        LastPlannedSnapshot = snapshot;
    }

    NOlap::TSnapshot GetLastCompletedTx() const {
        return LastCompletedTx;
    }

    void SetLastCompletedTx(const NOlap::TSnapshot& snapshot) {
        LastCompletedTx = snapshot;
    }

    void OnTxCompleted(const NOlap::TSnapshot& snapshot);

    ui64 GetMaxObservedStep() const;
    ui64 GetMinStepForTxProposal() const;
    NOlap::TSnapshot GetMaxAllowedScanSnapshot(const TTxController& txController) const;
    NOlap::TSnapshot GetDefaultReadSnapshot(const TTxController& txController) const;
    NOlap::TSnapshot GetReadSnapshotForSchema(
        const NOlap::ISnapshotSchema& schema, const NOlap::TVersionedIndex& versionedIndex, const TTxController& txController) const;
    NOlap::TSnapshot GetSnapshotForNoTxWrites() const;
    NOlap::TSnapshot GetSnapshotForInternalModification() const;

    void OnScanAdmitted(const NOlap::TSnapshot& snapshot);
    void OnMediatorTimeReady();
};

}   // namespace NKikimr::NColumnShard
