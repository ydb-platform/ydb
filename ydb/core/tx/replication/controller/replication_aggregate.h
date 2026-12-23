#pragma once

#include "replication.h"

#include <util/generic/strbuf.h>
#include <util/generic/string.h>
#include <util/system/types.h>

#include <optional>

namespace NKikimr::NReplication::NController {

enum class EReplicationStatus: ui8 {
    Running = 0,
    PauseInitiated = 1,
    Paused = 2,
    DoneInitiated = 3,
    Finishing = 4,
    Done = 5,
    Removing = 6,
    Error = 7,
};

class TReplicationAggregate {
public:
    explicit TReplicationAggregate(TReplication::TPtr data);

    void Restore(bool hasUnfinishedWork, std::optional<EReplicationStatus> savedStatus);

    void Pause();
    void Resume();
    void Finish();
    void Remove();

    void RegisterUnfinishedWork();
    void RegisterWorkFinished();
    void RegisterFailure(const TString& issue);

    bool CompleteTransition();
    void RecoverFromFailure();
    void RecoverPausedFromFailure();

    EReplicationStatus GetStatus();
    bool HasUnfinishedWork() const;
    bool MarkStatusSaved();

private:
    void ChangeDesiredState(TReplication::EState desiredState);
    void UpdateStatus();

    TReplication::TPtr Data;
    EReplicationStatus Status = EReplicationStatus::Running;
    EReplicationStatus SavedStatus = EReplicationStatus::Running;
    bool UnfinishedWork = false;
};

TStringBuf GetStatusEventName(EReplicationStatus status);

}
