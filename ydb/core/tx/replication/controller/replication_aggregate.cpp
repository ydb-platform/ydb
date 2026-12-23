#include "replication_aggregate.h"

#include <util/system/yassert.h>

#include <utility>

namespace NKikimr::NReplication::NController {

TReplicationAggregate::TReplicationAggregate(TReplication::TPtr data)
    : Data(std::move(data))
{
}

void TReplicationAggregate::Restore(bool hasUnfinishedWork, std::optional<EReplicationStatus> savedStatus) {
    UnfinishedWork = hasUnfinishedWork;
    UpdateStatus();
    SavedStatus = savedStatus.value_or(Status);
}

void TReplicationAggregate::Pause() {
    ChangeDesiredState(TReplication::EState::Paused);
}

void TReplicationAggregate::Resume() {
    ChangeDesiredState(TReplication::EState::Ready);
}

void TReplicationAggregate::Finish() {
    ChangeDesiredState(TReplication::EState::Done);
}

void TReplicationAggregate::Remove() {
    Data->SetState(TReplication::EState::Removing);
    UpdateStatus();
}

void TReplicationAggregate::RegisterUnfinishedWork() {
    UnfinishedWork = true;
    UpdateStatus();
}

void TReplicationAggregate::RegisterWorkFinished() {
    UnfinishedWork = false;
    UpdateStatus();
}

void TReplicationAggregate::RegisterFailure(const TString& issue) {
    Data->SetState(TReplication::EState::Error, issue);
    UpdateStatus();
}

bool TReplicationAggregate::CompleteTransition() {
    if (!Data->CheckAlterDone()) {
        return false;
    }
    Data->SetState(Data->GetDesiredState());
    UpdateStatus();
    return true;
}

void TReplicationAggregate::RecoverFromFailure() {
    if (Data->GetState() == TReplication::EState::Error) {
        Data->SetState(TReplication::EState::Ready);
        UpdateStatus();
    }
}

void TReplicationAggregate::RecoverPausedFromFailure() {
    if (Data->GetState() == TReplication::EState::Error) {
        Data->SetState(TReplication::EState::Paused);
        UpdateStatus();
    }
}

EReplicationStatus TReplicationAggregate::GetStatus() {
    if (Data->GetState() == TReplication::EState::Error) {
        Status = EReplicationStatus::Error;
    }
    return Status;
}

bool TReplicationAggregate::HasUnfinishedWork() const {
    return UnfinishedWork;
}

bool TReplicationAggregate::MarkStatusSaved() {
    const auto status = GetStatus();
    return std::exchange(SavedStatus, status) != status;
}

void TReplicationAggregate::ChangeDesiredState(TReplication::EState desiredState) {
    if (GetStatus() != EReplicationStatus::Done) {
        Data->SetDesiredState(desiredState);
        UpdateStatus();
    }
}

void TReplicationAggregate::UpdateStatus() {
    switch (Data->GetState()) {
    case TReplication::EState::Done:
        Status = EReplicationStatus::Done;
        UnfinishedWork = false;
        return;
    case TReplication::EState::Removing:
        Status = EReplicationStatus::Removing;
        UnfinishedWork = false;
        return;
    case TReplication::EState::Error:
        Status = EReplicationStatus::Error;
        return;
    case TReplication::EState::Ready:
    case TReplication::EState::Paused:
        break;
    }

    const bool paused = Data->GetState() == TReplication::EState::Paused;
    switch (Data->GetDesiredState()) {
    case TReplication::EState::Done:
        Status = UnfinishedWork ? EReplicationStatus::DoneInitiated : EReplicationStatus::Finishing;
        return;
    case TReplication::EState::Paused:
        Status = paused ? EReplicationStatus::Paused : EReplicationStatus::PauseInitiated;
        return;
    case TReplication::EState::Ready:
    case TReplication::EState::Removing:
    case TReplication::EState::Error:
        Status = paused && UnfinishedWork ? EReplicationStatus::Paused : EReplicationStatus::Running;
        return;
    }
}

TStringBuf GetStatusEventName(EReplicationStatus status) {
    switch (status) {
    case EReplicationStatus::Running:
        return "replication_started";
    case EReplicationStatus::PauseInitiated:
        return "replication_pause_initiated";
    case EReplicationStatus::Paused:
        return "replication_paused";
    case EReplicationStatus::DoneInitiated:
        return "replication_done_initiated";
    case EReplicationStatus::Finishing:
        return "replication_finish_started";
    case EReplicationStatus::Done:
        return "replication_completed";
    case EReplicationStatus::Removing:
        return "replication_removal_initiated";
    case EReplicationStatus::Error:
        return "replication_error_occurred";
    }
    Y_ABORT("Unexpected replication status");
}

}
