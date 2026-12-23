#include "replication_status.h"

#include <util/system/yassert.h>

#include <utility>

namespace NKikimr::NReplication::NController {

namespace {

EReplicationGoal GetStatusGoal(EReplicationStatus status) {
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

TReplicationStatus::TReplicationStatus(EReplicationStatus value)
    : TReplicationStatus(TRecord{.Status = static_cast<ui8>(value), .Origin = static_cast<ui8>(value)}, {})
{
}

TReplicationStatus::TReplicationStatus(const TRecord& record, TString issue)
    : Position{
        .Value = static_cast<EReplicationStatus>(record.Status),
        .Origin = static_cast<EReplicationStatus>(record.Origin),
        .WaitReason = static_cast<EReplicationWaitReason>(record.WaitReason),
        .ResumeRequested = record.ResumeRequested,
    }
    , Issue(std::move(issue))
    , ReportedValue(Position.Value)
{
    Y_ABORT_UNLESS(IsValid(record));
}

bool TReplicationStatus::IsValid(const TRecord& record) {
    if (record.Status > static_cast<ui8>(EReplicationStatus::Error)
        || record.Origin > static_cast<ui8>(EReplicationStatus::Error)
        || record.WaitReason > static_cast<ui8>(EReplicationWaitReason::WorkersStop))
    {
        return false;
    }

    const auto status = static_cast<EReplicationStatus>(record.Status);
    const auto origin = static_cast<EReplicationStatus>(record.Origin);
    const auto reason = static_cast<EReplicationWaitReason>(record.WaitReason);
    switch (status) {
    case EReplicationStatus::PauseInitiated:
        return origin == EReplicationStatus::Running && CanWaitFor(status, reason, record.ResumeRequested);
    case EReplicationStatus::Paused:
    case EReplicationStatus::Done:
        return origin == status && CanWaitFor(status, reason, record.ResumeRequested);
    case EReplicationStatus::Running:
    case EReplicationStatus::DoneInitiated:
    case EReplicationStatus::Finishing:
        return (origin == EReplicationStatus::Running || origin == EReplicationStatus::Paused)
            && CanWaitFor(status, reason, record.ResumeRequested);
    case EReplicationStatus::Removing:
        return origin != EReplicationStatus::Removing && origin != EReplicationStatus::Error
            && reason == EReplicationWaitReason::None && !record.ResumeRequested;
    case EReplicationStatus::Error:
        return CanWaitFor(origin, reason, record.ResumeRequested);
    }
    return false;
}

TReplicationStatus::TPosition TReplicationStatus::MakePosition(
        EReplicationStatus current,
        EReplicationGoal goal,
        bool hasUnfinishedWork,
        bool paused)
{
    const auto origin = paused ? EReplicationStatus::Paused : EReplicationStatus::Running;
    const auto reason = hasUnfinishedWork ? EReplicationWaitReason::UnfinishedWork : EReplicationWaitReason::None;
    switch (goal) {
    case EReplicationGoal::Run: {
        if (hasUnfinishedWork && (paused || current == EReplicationStatus::PauseInitiated)) {
            const auto value = paused ? EReplicationStatus::Paused : current;
            return {.Value = value, .Origin = origin, .WaitReason = reason, .ResumeRequested = true};
        }
        return {.Value = EReplicationStatus::Running, .Origin = origin, .WaitReason = reason};
    }
    case EReplicationGoal::Pause:
        if (paused) {
            return {.Value = EReplicationStatus::Paused, .Origin = origin, .WaitReason = reason};
        }
        return {
            .Value = EReplicationStatus::PauseInitiated,
            .Origin = origin,
            .WaitReason = hasUnfinishedWork ? reason : EReplicationWaitReason::WorkersStop,
        };
    case EReplicationGoal::Finish:
        return {
            .Value = hasUnfinishedWork ? EReplicationStatus::DoneInitiated : EReplicationStatus::Finishing,
            .Origin = origin,
            .WaitReason = reason,
        };
    }
    Y_ABORT("Unexpected replication goal");
}

void TReplicationStatus::Pause() {
    ChangeGoal(EReplicationGoal::Pause, HasUnfinishedWork());
}

void TReplicationStatus::Resume() {
    ChangeGoal(EReplicationGoal::Run, HasUnfinishedWork());
}

void TReplicationStatus::Finish() {
    ChangeGoal(EReplicationGoal::Finish, HasUnfinishedWork());
}

void TReplicationStatus::Remove() {
    if (Position.Value != EReplicationStatus::Removing) {
        MoveTo({
            .Value = EReplicationStatus::Removing,
            .Origin = MakePosition(GetActiveStatus(), GetGoal(), false, false).Value,
        });
    }
}

void TReplicationStatus::RegisterUnfinishedWork() {
    ChangeGoal(GetGoal(), true);
}

void TReplicationStatus::RegisterWorkFinished() {
    ChangeGoal(GetGoal(), false);
}

void TReplicationStatus::RegisterFailure(TString issue) {
    if (Position.Value != EReplicationStatus::Error) {
        auto position = Position;
        position.Origin = GetActiveStatus();
        position.Value = EReplicationStatus::Error;
        if (position.Origin == EReplicationStatus::PauseInitiated && !HasUnfinishedWork()) {
            position.WaitReason = EReplicationWaitReason::WorkersStop;
        }
        MoveTo(position);
    }
    Issue = std::move(issue);
}

void TReplicationStatus::CompleteTransition() {
    if (Position.Value == EReplicationStatus::Done || IsInterrupted()) {
        return;
    }

    const auto goal = GetGoal();
    if (goal == EReplicationGoal::Finish) {
        MoveTo({.Value = EReplicationStatus::Done, .Origin = EReplicationStatus::Done});
    } else {
        MoveTo(MakePosition(Position.Value, goal, HasUnfinishedWork(), goal == EReplicationGoal::Pause));
    }
}

void TReplicationStatus::RecoverFromFailure() {
    if (Position.Value == EReplicationStatus::Error) {
        MoveTo(MakePosition(Position.Origin, GetGoal(), HasUnfinishedWork(), false));
    }
}

void TReplicationStatus::RecoverPausedFromFailure() {
    if (Position.Value == EReplicationStatus::Error) {
        MoveTo(MakePosition(Position.Origin, EReplicationGoal::Pause, HasUnfinishedWork(), true));
    }
}

EReplicationStatus TReplicationStatus::GetValue() const {
    return Position.Value;
}

EReplicationGoal TReplicationStatus::GetGoal() const {
    return Position.ResumeRequested ? EReplicationGoal::Run : GetStatusGoal(GetActiveStatus());
}

const TString& TReplicationStatus::GetIssue() const {
    return Issue;
}

TReplicationStatus::TRecord TReplicationStatus::GetRecord() const {
    return {
        .Status = static_cast<ui8>(Position.Value),
        .Origin = static_cast<ui8>(Position.Origin),
        .WaitReason = static_cast<ui8>(Position.WaitReason),
        .ResumeRequested = Position.ResumeRequested,
    };
}

bool TReplicationStatus::IsPaused() const {
    return !IsInterrupted() && Position.Origin == EReplicationStatus::Paused;
}

bool TReplicationStatus::HasUnfinishedWork() const {
    return Position.WaitReason == EReplicationWaitReason::UnfinishedWork;
}

std::optional<EReplicationStatus> TReplicationStatus::ExtractChange() {
    if (std::exchange(ReportedValue, Position.Value) == Position.Value) {
        return std::nullopt;
    }
    return Position.Value;
}

bool TReplicationStatus::IsInterrupted() const {
    return Position.Value == EReplicationStatus::Error || Position.Value == EReplicationStatus::Removing;
}

EReplicationStatus TReplicationStatus::GetActiveStatus() const {
    return IsInterrupted() ? Position.Origin : Position.Value;
}

void TReplicationStatus::ChangeGoal(EReplicationGoal goal, bool hasUnfinishedWork) {
    if (Position.Value == EReplicationStatus::Done) {
        return;
    }

    const auto position = MakePosition(GetActiveStatus(), goal, hasUnfinishedWork, IsPaused());
    if (!IsInterrupted()) {
        return MoveTo(position);
    }
    Position.Origin = position.Value;
    if (Position.Value == EReplicationStatus::Error) {
        Position.WaitReason = position.WaitReason;
        Position.ResumeRequested = position.ResumeRequested;
    }
}

void TReplicationStatus::MoveTo(const TPosition& position) {
    Position = position;
    Issue.clear();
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
