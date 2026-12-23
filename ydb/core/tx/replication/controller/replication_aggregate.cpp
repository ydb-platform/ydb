#include "replication_aggregate.h"

#include <util/system/yassert.h>

#include <utility>

namespace NKikimr::NReplication::NController {

namespace {

bool CanWaitFor(EReplicationStatus status, EReplicationWaitReason reason, bool resumeRequested) {
    const bool hasUnfinishedWork = reason == EReplicationWaitReason::UnfinishedWork;
    switch (status) {
    case EReplicationStatus::Running:
        return !resumeRequested && reason != EReplicationWaitReason::WorkersStop;
    case EReplicationStatus::PauseInitiated:
        return reason != EReplicationWaitReason::None && (!resumeRequested || hasUnfinishedWork);
    case EReplicationStatus::Paused:
        return reason != EReplicationWaitReason::WorkersStop && (!resumeRequested || hasUnfinishedWork);
    case EReplicationStatus::DoneInitiated:
        return !resumeRequested && hasUnfinishedWork;
    case EReplicationStatus::Finishing:
    case EReplicationStatus::Done:
        return !resumeRequested && reason == EReplicationWaitReason::None;
    case EReplicationStatus::Removing:
    case EReplicationStatus::Error:
        return false;
    }
    return false;
}

}

TReplicationAggregate::TReplicationAggregate(TReplication::TPtr data)
    : Data(std::move(data))
{
}

void TReplicationAggregate::Restore(
        const TReplicationStateRow& state,
        const TString& issue,
        const std::optional<TReplicationStatusRow>& status)
{
    const bool valid = status && IsValid(*status);
    if (valid) {
        ReadStatusRow(*status);
    }
    if (!valid || GetStateRow() != state) {
        DeriveStatus(state);
    }
    ReportedStatus = Status;
    WriteStateToData(state.State == TReplication::EState::Error ? issue : TString());
}

void TReplicationAggregate::Pause() {
    AbsorbDataFailure();
    ChangeGoal(EReplicationGoal::Pause, HasUnfinishedWork());
}

void TReplicationAggregate::Resume() {
    AbsorbDataFailure();
    ChangeGoal(EReplicationGoal::Run, HasUnfinishedWork());
}

void TReplicationAggregate::Finish() {
    AbsorbDataFailure();
    ChangeGoal(EReplicationGoal::Finish, HasUnfinishedWork());
}

void TReplicationAggregate::Remove() {
    AbsorbDataFailure();
    if (Status == EReplicationStatus::Removing) {
        return;
    }
    const auto goal = GetGoal();
    EnterStatus(goal, false, false);
    Origin = std::exchange(Status, EReplicationStatus::Removing);
    WaitReason = EReplicationWaitReason::None;
    WriteStateToData();
}

void TReplicationAggregate::RegisterUnfinishedWork() {
    AbsorbDataFailure();
    ChangeGoal(GetGoal(), true);
}

void TReplicationAggregate::RegisterWorkFinished() {
    AbsorbDataFailure();
    ChangeGoal(GetGoal(), false);
}

void TReplicationAggregate::RegisterFailure(const TString& issue) {
    if (!IsInterrupted()) {
        Origin = Status;
    } else if (Status == EReplicationStatus::Removing && Origin == EReplicationStatus::PauseInitiated) {
        WaitReason = EReplicationWaitReason::WorkersStop;
    }
    Status = EReplicationStatus::Error;
    WriteStateToData(issue);
}

bool TReplicationAggregate::CompleteTransition() {
    AbsorbDataFailure();
    if (!Data->CheckAlterDone()) {
        return false;
    }

    const auto goal = GetGoal();
    if (goal == EReplicationGoal::Finish) {
        Status = EReplicationStatus::Done;
        Origin = EReplicationStatus::Done;
        WaitReason = EReplicationWaitReason::None;
    } else {
        EnterStatus(goal, HasUnfinishedWork(), goal == EReplicationGoal::Pause);
    }
    WriteStateToData();
    return true;
}

void TReplicationAggregate::RecoverFromFailure() {
    AbsorbDataFailure();
    if (Status == EReplicationStatus::Error) {
        const auto goal = GetGoal();
        Status = Origin;
        EnterStatus(goal, HasUnfinishedWork(), false);
        WriteStateToData();
    }
}

void TReplicationAggregate::RecoverPausedFromFailure() {
    AbsorbDataFailure();
    if (Status == EReplicationStatus::Error) {
        EnterStatus(EReplicationGoal::Pause, HasUnfinishedWork(), true);
        WriteStateToData();
    }
}

EReplicationStatus TReplicationAggregate::GetStatus() {
    AbsorbDataFailure();
    return Status;
}

bool TReplicationAggregate::HasUnfinishedWork() const {
    return WaitReason == EReplicationWaitReason::UnfinishedWork;
}

TReplicationStatusRow TReplicationAggregate::GetStatusRow() const {
    return {
        .Status = static_cast<ui8>(Status),
        .OriginStatus = static_cast<ui8>(Origin),
        .WaitReason = static_cast<ui8>(WaitReason),
        .ResumeRequested = ResumeRequested,
    };
}

TReplicationStateRow TReplicationAggregate::GetStateRow() const {
    TReplicationStateRow row;
    row.DeferredAlter = HasUnfinishedWork();

    switch (GetGoal()) {
    case EReplicationGoal::Run:
        row.DesiredState = TReplication::EState::Ready;
        break;
    case EReplicationGoal::Pause:
        row.DesiredState = TReplication::EState::Paused;
        break;
    case EReplicationGoal::Finish:
        row.DesiredState = TReplication::EState::Done;
        break;
    }

    switch (Status) {
    case EReplicationStatus::Done:
        row.State = TReplication::EState::Done;
        break;
    case EReplicationStatus::Removing:
        row.State = TReplication::EState::Removing;
        break;
    case EReplicationStatus::Error:
        row.State = TReplication::EState::Error;
        break;
    case EReplicationStatus::Running:
    case EReplicationStatus::PauseInitiated:
    case EReplicationStatus::Paused:
    case EReplicationStatus::DoneInitiated:
    case EReplicationStatus::Finishing:
        row.State = IsPaused() ? TReplication::EState::Paused : TReplication::EState::Ready;
        break;
    }
    return row;
}

std::optional<EReplicationStatus> TReplicationAggregate::ExtractStatusChange() {
    if (std::exchange(ReportedStatus, Status) == Status) {
        return std::nullopt;
    }
    return Status;
}

EReplicationGoal TReplicationAggregate::GetStatusGoal(EReplicationStatus status) {
    switch (status) {
    case EReplicationStatus::Running:
        return EReplicationGoal::Run;
    case EReplicationStatus::PauseInitiated:
    case EReplicationStatus::Paused:
        return EReplicationGoal::Pause;
    case EReplicationStatus::DoneInitiated:
    case EReplicationStatus::Finishing:
    case EReplicationStatus::Done:
        return EReplicationGoal::Finish;
    case EReplicationStatus::Removing:
    case EReplicationStatus::Error:
        break;
    }
    Y_ABORT("A removed or failed replication has no goal of its own");
}

bool TReplicationAggregate::IsValid(const TReplicationStatusRow& row) {
    if (row.Status > static_cast<ui8>(EReplicationStatus::Error)
        || row.OriginStatus > static_cast<ui8>(EReplicationStatus::Error)
        || row.WaitReason > static_cast<ui8>(EReplicationWaitReason::WorkersStop))
    {
        return false;
    }

    const auto status = static_cast<EReplicationStatus>(row.Status);
    const auto origin = static_cast<EReplicationStatus>(row.OriginStatus);
    const auto reason = static_cast<EReplicationWaitReason>(row.WaitReason);
    switch (status) {
    case EReplicationStatus::PauseInitiated:
        return origin == EReplicationStatus::Running && CanWaitFor(status, reason, row.ResumeRequested);
    case EReplicationStatus::Paused:
    case EReplicationStatus::Done:
        return origin == status && CanWaitFor(status, reason, row.ResumeRequested);
    case EReplicationStatus::Running:
    case EReplicationStatus::DoneInitiated:
    case EReplicationStatus::Finishing:
        return (origin == EReplicationStatus::Running || origin == EReplicationStatus::Paused)
            && CanWaitFor(status, reason, row.ResumeRequested);
    case EReplicationStatus::Removing:
        return origin != EReplicationStatus::Removing && origin != EReplicationStatus::Error
            && reason == EReplicationWaitReason::None && !row.ResumeRequested;
    case EReplicationStatus::Error:
        return CanWaitFor(origin, reason, row.ResumeRequested);
    }
    return false;
}

bool TReplicationAggregate::IsInterrupted() const {
    return Status == EReplicationStatus::Error || Status == EReplicationStatus::Removing;
}

bool TReplicationAggregate::IsPaused() const {
    return !IsInterrupted() && Origin == EReplicationStatus::Paused;
}

EReplicationGoal TReplicationAggregate::GetGoal() const {
    return ResumeRequested ? EReplicationGoal::Run : GetStatusGoal(IsInterrupted() ? Origin : Status);
}

void TReplicationAggregate::ChangeGoal(EReplicationGoal goal, bool hasUnfinishedWork) {
    if (Status == EReplicationStatus::Done) {
        return;
    }
    if (!IsInterrupted()) {
        EnterStatus(goal, hasUnfinishedWork, IsPaused());
        return WriteStateToData();
    }

    const TString issue = Data->GetIssue();
    const auto interruption = std::exchange(Status, Origin);
    EnterStatus(goal, hasUnfinishedWork, false);
    Origin = std::exchange(Status, interruption);
    if (Status == EReplicationStatus::Removing) {
        WaitReason = EReplicationWaitReason::None;
        ResumeRequested = false;
    }
    WriteStateToData(issue);
}

void TReplicationAggregate::EnterStatus(EReplicationGoal goal, bool hasUnfinishedWork, bool paused) {
    Origin = paused ? EReplicationStatus::Paused : EReplicationStatus::Running;
    WaitReason = hasUnfinishedWork ? EReplicationWaitReason::UnfinishedWork : EReplicationWaitReason::None;
    ResumeRequested = false;

    switch (goal) {
    case EReplicationGoal::Run:
        ResumeRequested = hasUnfinishedWork && (paused || Status == EReplicationStatus::PauseInitiated);
        if (!ResumeRequested) {
            Status = EReplicationStatus::Running;
        } else if (paused) {
            Status = EReplicationStatus::Paused;
        }
        break;
    case EReplicationGoal::Pause:
        Status = paused ? EReplicationStatus::Paused : EReplicationStatus::PauseInitiated;
        if (!paused && !hasUnfinishedWork) {
            WaitReason = EReplicationWaitReason::WorkersStop;
        }
        break;
    case EReplicationGoal::Finish:
        Status = hasUnfinishedWork ? EReplicationStatus::DoneInitiated : EReplicationStatus::Finishing;
        break;
    }
}

void TReplicationAggregate::ReadStatusRow(const TReplicationStatusRow& row) {
    Status = static_cast<EReplicationStatus>(row.Status);
    Origin = static_cast<EReplicationStatus>(row.OriginStatus);
    WaitReason = static_cast<EReplicationWaitReason>(row.WaitReason);
    ResumeRequested = row.ResumeRequested;
}

void TReplicationAggregate::DeriveStatus(const TReplicationStateRow& state) {
    if (state.State == TReplication::EState::Done) {
        return ReadStatusRow({
            .Status = static_cast<ui8>(EReplicationStatus::Done),
            .OriginStatus = static_cast<ui8>(EReplicationStatus::Done),
        });
    }

    auto goal = EReplicationGoal::Run;
    if (state.DesiredState == TReplication::EState::Paused) {
        goal = EReplicationGoal::Pause;
    } else if (state.DesiredState == TReplication::EState::Done) {
        goal = EReplicationGoal::Finish;
    }

    const bool removing = state.State == TReplication::EState::Removing;
    Status = EReplicationStatus::Running;
    EnterStatus(goal, state.DeferredAlter && !removing, state.State == TReplication::EState::Paused);
    if (removing) {
        Origin = std::exchange(Status, EReplicationStatus::Removing);
        WaitReason = EReplicationWaitReason::None;
    } else if (state.State == TReplication::EState::Error) {
        Origin = std::exchange(Status, EReplicationStatus::Error);
    }
}

void TReplicationAggregate::AbsorbDataFailure() {
    if (Data->GetState() == TReplication::EState::Error) {
        RegisterFailure(TString(Data->GetIssue()));
    }
}

void TReplicationAggregate::WriteStateToData(const TString& issue) {
    const auto row = GetStateRow();
    Data->SetState(row.State, issue);
    Data->SetDesiredState(row.DesiredState);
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
