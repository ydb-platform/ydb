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

enum class EReplicationWaitReason: ui8 {
    None = 0,
    UnfinishedWork = 1,
    WorkersStop = 2,
};

enum class EReplicationGoal: ui8 {
    Run = 0,
    Pause = 1,
    Finish = 2,
};

struct TReplicationStatusRow {
    ui8 Status = 0;
    ui8 OriginStatus = 0;
    ui8 WaitReason = 0;
    bool ResumeRequested = false;

    bool operator==(const TReplicationStatusRow&) const = default;
};

struct TReplicationStateRow {
    TReplication::EState State = TReplication::EState::Ready;
    TReplication::EState DesiredState = TReplication::EState::Ready;
    bool DeferredAlter = false;

    bool operator==(const TReplicationStateRow&) const = default;
};

class TReplicationAggregate {
public:
    explicit TReplicationAggregate(TReplication::TPtr data);

    void Restore(const TReplicationStateRow& state, const TString& issue, const std::optional<TReplicationStatusRow>& status);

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
    TReplicationStatusRow GetStatusRow() const;
    TReplicationStateRow GetStateRow() const;
    std::optional<EReplicationStatus> ExtractStatusChange();

private:
    static EReplicationGoal GetStatusGoal(EReplicationStatus status);
    static bool IsValid(const TReplicationStatusRow& row);

    bool IsInterrupted() const;
    bool IsPaused() const;
    EReplicationGoal GetGoal() const;

    void ChangeGoal(EReplicationGoal goal, bool hasUnfinishedWork);
    void EnterStatus(EReplicationGoal goal, bool hasUnfinishedWork, bool paused);
    void ReadStatusRow(const TReplicationStatusRow& row);
    void DeriveStatus(const TReplicationStateRow& state);
    void AbsorbDataFailure();
    void WriteStateToData(const TString& issue = {});

    TReplication::TPtr Data;
    EReplicationStatus Status = EReplicationStatus::Running;
    EReplicationStatus Origin = EReplicationStatus::Running;
    EReplicationWaitReason WaitReason = EReplicationWaitReason::None;
    bool ResumeRequested = false;
    EReplicationStatus ReportedStatus = EReplicationStatus::Running;
};

TStringBuf GetStatusEventName(EReplicationStatus status);

}
