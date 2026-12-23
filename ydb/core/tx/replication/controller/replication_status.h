#pragma once

#include <util/generic/string.h>
#include <util/generic/strbuf.h>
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
    Run,
    Pause,
    Finish,
};

class TReplicationStatus {
public:
    struct TRecord {
        ui8 Status = 0;
        ui8 Origin = 0;
        ui8 WaitReason = 0;
        bool ResumeRequested = false;
    };

    explicit TReplicationStatus(EReplicationStatus value = EReplicationStatus::Running);
    TReplicationStatus(const TRecord& record, TString issue);

    static bool IsValid(const TRecord& record);

    void Pause();
    void Resume();
    void Finish();
    void Remove();

    void RegisterUnfinishedWork();
    void RegisterWorkFinished();
    void RegisterFailure(TString issue);

    void CompleteTransition();
    void RecoverFromFailure();
    void RecoverPausedFromFailure();

    EReplicationStatus GetValue() const;
    EReplicationGoal GetGoal() const;
    const TString& GetIssue() const;
    TRecord GetRecord() const;
    bool IsPaused() const;
    bool HasUnfinishedWork() const;

    std::optional<EReplicationStatus> ExtractChange();

private:
    struct TPosition {
        EReplicationStatus Value = EReplicationStatus::Running;
        EReplicationStatus Origin = EReplicationStatus::Running;
        EReplicationWaitReason WaitReason = EReplicationWaitReason::None;
        bool ResumeRequested = false;
    };

    static TPosition MakePosition(
        EReplicationStatus current,
        EReplicationGoal goal,
        bool hasUnfinishedWork,
        bool paused);

    bool IsInterrupted() const;
    EReplicationStatus GetActiveStatus() const;
    void ChangeGoal(EReplicationGoal goal, bool hasUnfinishedWork);
    void MoveTo(const TPosition& position);

    TPosition Position;
    TString Issue;
    EReplicationStatus ReportedValue;
};

TStringBuf GetStatusEventName(EReplicationStatus status);

}
