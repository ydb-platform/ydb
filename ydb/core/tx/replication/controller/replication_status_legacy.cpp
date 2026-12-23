#include "replication_status_legacy.h"

#include <util/system/yassert.h>

namespace NKikimr::NReplication::NController {

namespace {

TReplication::EState MakeLegacyCurrentState(const TReplicationStatus& status) {
    switch (status.GetValue()) {
    case EReplicationStatus::Done:
        return TReplication::EState::Done;
    case EReplicationStatus::Removing:
        return TReplication::EState::Removing;
    case EReplicationStatus::Error:
        return TReplication::EState::Error;
    case EReplicationStatus::Running:
    case EReplicationStatus::PauseInitiated:
    case EReplicationStatus::Paused:
    case EReplicationStatus::DoneInitiated:
    case EReplicationStatus::Finishing:
        return status.IsPaused() ? TReplication::EState::Paused : TReplication::EState::Ready;
    }
    Y_ABORT("Unexpected replication status");
}

TReplication::EState MakeLegacyDesiredState(EReplicationGoal goal) {
    switch (goal) {
    case EReplicationGoal::Run:
        return TReplication::EState::Ready;
    case EReplicationGoal::Pause:
        return TReplication::EState::Paused;
    case EReplicationGoal::Finish:
        return TReplication::EState::Done;
    }
    Y_ABORT("Unexpected replication goal");
}

TReplicationStatus MakeStatus(const TLegacyReplicationState& legacy, const TString& issue) {
    if (legacy.State == TReplication::EState::Done) {
        return TReplicationStatus(EReplicationStatus::Done);
    }

    TReplicationStatus status(legacy.State == TReplication::EState::Paused
        ? EReplicationStatus::Paused
        : EReplicationStatus::Running);
    switch (legacy.DesiredState) {
    case TReplication::EState::Paused:
        status.Pause();
        break;
    case TReplication::EState::Done:
        status.Finish();
        break;
    case TReplication::EState::Ready:
    case TReplication::EState::Removing:
    case TReplication::EState::Error:
        status.Resume();
        break;
    }
    if (legacy.DeferredAlter) {
        status.RegisterUnfinishedWork();
    }

    if (legacy.State == TReplication::EState::Removing) {
        status.Remove();
    } else if (legacy.State == TReplication::EState::Error) {
        status.RegisterFailure(issue);
    }
    status.ExtractChange();
    return status;
}

}

TLegacyReplicationState MakeLegacyState(const TReplicationStatus& status) {
    return {
        .State = MakeLegacyCurrentState(status),
        .DesiredState = MakeLegacyDesiredState(status.GetGoal()),
        .DeferredAlter = status.HasUnfinishedWork(),
    };
}

TReplicationStatus RestoreStatus(
        const TLegacyReplicationState& legacy,
        const TString& issue,
        const std::optional<TReplicationStatus::TRecord>& saved)
{
    if (saved && TReplicationStatus::IsValid(*saved)) {
        TReplicationStatus status(*saved, issue);
        if (MakeLegacyState(status) == legacy) {
            return status;
        }
    }
    return MakeStatus(legacy, issue);
}

}
