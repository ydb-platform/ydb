#include "replication.h"

#include <util/string/builder.h>

namespace NKikimr::NReplication::NController {

namespace {

TString MakeStatusError(TReplication::EStatus from, TReplication::EStatus to) {
    return TStringBuilder() << "Cannot change replication status from " << from << " to " << to;
}

}

TReplication::EStatus DetermineStatus(TReplication::EState state, TReplication::EState desiredState) {
    switch (state) {
    case TReplication::EState::Done:
        return TReplication::EStatus::Done;
    case TReplication::EState::Removing:
        return TReplication::EStatus::Removing;
    case TReplication::EState::Error:
        return TReplication::EStatus::Error;
    case TReplication::EState::Ready:
    case TReplication::EState::Paused:
        break;
    }

    if (desiredState == TReplication::EState::Done) {
        return TReplication::EStatus::DoneInitiated;
    }
    if (desiredState == TReplication::EState::Paused) {
        return state == desiredState ? TReplication::EStatus::Paused : TReplication::EStatus::PauseInitiated;
    }
    return TReplication::EStatus::Running;
}

TReplication::EStatus TReplication::GetStatus() const {
    return Status;
}

std::optional<TString> TReplication::RegisterCreated() {
    if (Status != EStatus::Creating) {
        return std::nullopt;
    }
    if (HasTargetsToCreate()) {
        return "Replication targets are still being created";
    }
    EnterNextStatus();
    return std::nullopt;
}

std::optional<TString> TReplication::RegisterPauseRequest() {
    LeaveError();
    SetDesiredState(EState::Paused);

    switch (Status) {
    case EStatus::Running:
        Status = EStatus::PauseInitiated;
        return std::nullopt;
    case EStatus::Creating:
        NextStatus = EStatus::PauseInitiated;
        return std::nullopt;
    case EStatus::PauseInitiated:
    case EStatus::Paused:
        NextStatus.reset();
        return std::nullopt;
    default:
        return MakeStatusError(Status, EStatus::PauseInitiated);
    }
}

std::optional<TString> TReplication::RegisterStandByRequest() {
    LeaveError();
    SetDesiredState(EState::Ready);

    switch (Status) {
    case EStatus::Running:
    case EStatus::Paused:
        Status = EStatus::Running;
        return std::nullopt;
    case EStatus::Creating:
    case EStatus::PauseInitiated:
        NextStatus = EStatus::Running;
        return std::nullopt;
    default:
        return MakeStatusError(Status, EStatus::Running);
    }
}

std::optional<TString> TReplication::RegisterDoneRequest() {
    LeaveError();
    SetDesiredState(EState::Done);

    switch (Status) {
    case EStatus::Running:
    case EStatus::Paused:
        Status = EStatus::DoneInitiated;
        return std::nullopt;
    case EStatus::Creating:
    case EStatus::PauseInitiated:
        NextStatus = EStatus::DoneInitiated;
        return std::nullopt;
    case EStatus::DoneInitiated:
    case EStatus::Done:
        return std::nullopt;
    default:
        return MakeStatusError(Status, EStatus::DoneInitiated);
    }
}

std::optional<TString> TReplication::RegisterRetryRequest() {
    switch (GetDesiredState()) {
    case EState::Paused:
        LeaveError();
        SetState(EState::Paused);
        if (Status == EStatus::Running) {
            Status = EStatus::Paused;
        }
        if (Status != EStatus::Creating && Status != EStatus::Paused) {
            return MakeStatusError(Status, EStatus::Paused);
        }
        return std::nullopt;
    case EState::Done:
        return RegisterDoneRequest();
    default:
        return RegisterStandByRequest();
    }
}

std::optional<TString> TReplication::RegisterAltered() {
    if (!CheckAlterDone()) {
        return "Replication targets are still being altered";
    }
    SetState(GetDesiredState());

    if (Status == EStatus::Creating || Status == EStatus::PauseInitiated) {
        EnterNextStatus();
    }
    if (Status == EStatus::DoneInitiated) {
        Status = EStatus::Done;
    }
    return std::nullopt;
}

std::optional<TString> TReplication::RegisterDropRequest() {
    SetState(EState::Removing);
    Status = EStatus::Removing;
    NextStatus.reset();
    return std::nullopt;
}

std::optional<TString> TReplication::RegisterError(const TString& issue) {
    SetState(EState::Error, issue);
    if (Status == EStatus::Done || Status == EStatus::Removing) {
        return MakeStatusError(Status, EStatus::Error);
    }
    Status = EStatus::Error;
    NextStatus.reset();
    return std::nullopt;
}

void TReplication::LeaveError() {
    if (GetState() == EState::Error) {
        SetState(EState::Ready);
    }
    if (Status == EStatus::Error) {
        Status = HasTargetsToCreate() ? EStatus::Creating : EStatus::Running;
    }
}

void TReplication::EnterNextStatus() {
    const bool paused = GetState() == EState::Paused;
    Status = NextStatus.value_or(paused ? EStatus::Paused : EStatus::Running);
    NextStatus.reset();
    if (paused && Status == EStatus::PauseInitiated) {
        Status = EStatus::Paused;
    }
}

}
