#include "replication.h"

#include <util/string/builder.h>

#include <utility>

namespace NKikimr::NReplication::NController {

namespace {

TString MakeStatusError(TReplication::EStatus from, TReplication::EStatus to) {
    return TStringBuilder() << "Cannot change replication status from " << from << " to " << to;
}

}

TReplication::EStatus TReplication::DetermineStatus(const TSavedState& state) {
    switch (state.State) {
    case EState::Done:
        return EStatus::Done;
    case EState::Removing:
        return EStatus::Removing;
    case EState::Error:
        return EStatus::Error;
    case EState::Ready:
    case EState::Paused:
        break;
    }

    switch (state.DesiredState) {
    case EState::Done:
        return EStatus::DoneInitiated;
    case EState::Paused:
        return state.State == EState::Paused ? EStatus::Paused : EStatus::PauseInitiated;
    case EState::Ready:
    case EState::Removing:
    case EState::Error:
        break;
    }
    return EStatus::Running;
}

std::optional<TString> TReplication::RegisterPauseRequest() {
    return RegisterRequest(EState::Paused, EStatus::PauseInitiated);
}

std::optional<TString> TReplication::RegisterStandByRequest() {
    return RegisterRequest(EState::Ready, EStatus::Running);
}

std::optional<TString> TReplication::RegisterDoneRequest() {
    return RegisterRequest(EState::Done, EStatus::DoneInitiated);
}

std::optional<TString> TReplication::RegisterRequest(EState desiredState, EStatus status) {
    if (GetState() == EState::Error) {
        SetState(EState::Ready);
    }
    SetDesiredState(desiredState);

    switch (Status) {
    case EStatus::Running:
    case EStatus::Error:
        Status = status;
        return std::nullopt;
    case EStatus::PauseInitiated:
        StatusAfterPause.reset();
        if (status != EStatus::PauseInitiated) {
            StatusAfterPause = status;
        }
        return std::nullopt;
    case EStatus::Paused:
        if (status != EStatus::PauseInitiated) {
            Status = status;
        }
        return std::nullopt;
    case EStatus::DoneInitiated:
    case EStatus::Done:
        if (status == EStatus::DoneInitiated) {
            return std::nullopt;
        }
        break;
    case EStatus::Removing:
        break;
    }
    return MakeStatusError(Status, status);
}

std::optional<TString> TReplication::RegisterDropRequest() {
    SetState(EState::Removing);
    Status = EStatus::Removing;
    StatusAfterPause.reset();
    return std::nullopt;
}

std::optional<TString> TReplication::RegisterRetryRequest() {
    SetState(EState::Paused);
    if (Status != EStatus::Error && Status != EStatus::Paused) {
        return MakeStatusError(Status, EStatus::Paused);
    }
    Status = EStatus::Paused;
    return std::nullopt;
}

std::optional<TString> TReplication::RegisterError(const TString& issue) {
    SetState(EState::Error, issue);
    if (Status == EStatus::Done || Status == EStatus::Removing) {
        return MakeStatusError(Status, EStatus::Error);
    }
    Status = EStatus::Error;
    StatusAfterPause.reset();
    return std::nullopt;
}

std::optional<TString> TReplication::RegisterTargetsAltered() {
    if (!CheckAlterDone()) {
        return "Replication targets are still being altered";
    }
    SetState(GetDesiredState());

    if (Status == EStatus::PauseInitiated) {
        Status = std::exchange(StatusAfterPause, std::nullopt).value_or(EStatus::Paused);
    }
    if (Status == EStatus::DoneInitiated) {
        Status = EStatus::Done;
    }
    return std::nullopt;
}

TReplication::EStatus TReplication::GetStatus() const {
    return Status;
}

}
