#include "replication_aggregate.h"
#include "replication_status_legacy.h"

#include <util/system/yassert.h>

#include <utility>

namespace NKikimr::NReplication::NController {

TReplicationAggregate::TReplicationAggregate(TReplication::TPtr data)
    : Data(std::move(data))
{
}

void TReplicationAggregate::RestoreStatus(TReplicationStatus status) {
    Status = std::move(status);
    ApplyStatusToData();
}

void TReplicationAggregate::RequestState(TReplication::EState desiredState) {
    AbsorbDataFailure();
    switch (desiredState) {
    case TReplication::EState::Ready:
        Status.Resume();
        break;
    case TReplication::EState::Paused:
        Status.Pause();
        break;
    case TReplication::EState::Done:
        Status.Finish();
        break;
    case TReplication::EState::Removing:
    case TReplication::EState::Error:
        Y_ABORT("Unexpected desired state");
    }
    ApplyStatusToData();
}

void TReplicationAggregate::Remove() {
    AbsorbDataFailure();
    Status.Remove();
    ApplyStatusToData();
}

void TReplicationAggregate::RegisterUnfinishedWork() {
    AbsorbDataFailure();
    Status.RegisterUnfinishedWork();
    ApplyStatusToData();
}

void TReplicationAggregate::RegisterWorkFinished() {
    AbsorbDataFailure();
    Status.RegisterWorkFinished();
    ApplyStatusToData();
}

void TReplicationAggregate::RegisterFailure(TString issue) {
    AbsorbDataFailure();
    Status.RegisterFailure(std::move(issue));
    ApplyStatusToData();
}

bool TReplicationAggregate::CompleteTransition() {
    AbsorbDataFailure();
    if (!Data->CheckAlterDone()) {
        return false;
    }
    Status.CompleteTransition();
    ApplyStatusToData();
    return true;
}

void TReplicationAggregate::RecoverFromFailure() {
    AbsorbDataFailure();
    Status.RecoverFromFailure();
    ApplyStatusToData();
}

void TReplicationAggregate::RecoverPausedFromFailure() {
    AbsorbDataFailure();
    Status.RecoverPausedFromFailure();
    ApplyStatusToData();
}

const TReplicationStatus& TReplicationAggregate::GetStatus() {
    AbsorbDataFailure();
    return Status;
}

std::optional<EReplicationStatus> TReplicationAggregate::ExtractStatusChange() {
    AbsorbDataFailure();
    return Status.ExtractChange();
}

bool TReplicationAggregate::HasUnfinishedWork() const {
    return Status.HasUnfinishedWork();
}

void TReplicationAggregate::AbsorbDataFailure() {
    if (Data->GetState() == TReplication::EState::Error) {
        return Status.RegisterFailure(Data->GetIssue());
    }
    Y_DEBUG_ABORT_UNLESS(Data->GetState() == MakeLegacyState(Status).State);
    Y_DEBUG_ABORT_UNLESS(Data->GetDesiredState() == MakeLegacyState(Status).DesiredState);
}

void TReplicationAggregate::ApplyStatusToData() {
    const auto legacy = MakeLegacyState(Status);
    Data->SetState(legacy.State, Status.GetIssue());
    Data->SetDesiredState(legacy.DesiredState);
}

}
