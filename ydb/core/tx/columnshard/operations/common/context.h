#pragma once
#include <ydb/core/tx/columnshard/blobs_action/abstract/storages_manager.h>
#include <ydb/core/tx/columnshard/counters/columnshard.h>
#include <ydb/core/tx/columnshard/counters/splitter.h>
#include <ydb/core/tx/columnshard/engines/defs.h>
#include <ydb/core/tx/columnshard/engines/scheme/versions/abstract_scheme.h>
#include <ydb/core/tx/conveyor_composite/usage/common.h>

namespace NKikimr::NOlap {

class TActivityChecker {
private:
    TAtomicCounter ActiveFlag;
    TString ErrorMessage;
    TMutex Mutex;

public:
    TActivityChecker()
        : ActiveFlag(1)
    {
    }

    void StopWriting(const TString& errorMessage) {
        {
            TGuard<TMutex> guard(Mutex);
            ErrorMessage = errorMessage;
        }
        ActiveFlag = 0;
    }

    const TString GetErrorMessage() const {
        TGuard<TMutex> guard(Mutex);
        return ErrorMessage;
    }

    bool IsActive() const {
        return ActiveFlag.Val();
    }
};

class TWritingContext {
private:
    YDB_READONLY(ui64, TabletId, 0);
    YDB_READONLY(NActors::TActorId, BufferizationPortionsActorId, NActors::TActorId());
    YDB_READONLY(NActors::TActorId, TabletActorId, NActors::TActorId());
    YDB_READONLY_DEF(std::shared_ptr<ISnapshotSchema>, ActualSchema);
    YDB_READONLY_DEF(std::shared_ptr<IStoragesManager>, StoragesManager);
    YDB_READONLY_DEF(std::shared_ptr<NColumnShard::TSplitterCounters>, SplitterCounters);
    YDB_READONLY_DEF(std::shared_ptr<NColumnShard::TWriteCounters>, WritingCounters);
    YDB_READONLY(TSnapshot, ApplyToSnapshot, TSnapshot::Zero());
    YDB_READONLY_DEF(ui64, LockId);
    YDB_READONLY_DEF(std::optional<NKikimrDataEvents::ELockMode>, LockMode);
    const std::shared_ptr<TActivityChecker> ActivityChecker;
    YDB_READONLY(bool, NoTxWrite, false);
    YDB_READONLY(bool, IsBulk, false);
    YDB_READONLY(bool, PassWriteGate, false);
    YDB_READONLY_DEF(std::optional<NKqp::NScheduler::NHdrf::TFullPoolId>, SchedulerPool);
    std::optional<NConveyorComposite::TProcessGuard> ProcessGuard;

    TString GetScopeId() const;
    NConveyorComposite::TCPULimitsConfig GetCpuLimit() const;
    void CreateProcessGuard(const TOperationWriteId writeId);

public:
    void SendTaskToExecute(const std::shared_ptr<NConveyor::ITask>& task) const;

    void MergeFrom(const TWritingContext& newContext) {
        YDB_LOG_ENSURE(SchedulerPool == newContext.SchedulerPool);
        YDB_LOG_VERIFY(TabletId == newContext.TabletId);
        YDB_LOG_VERIFY(TabletActorId == newContext.TabletActorId);
        YDB_LOG_VERIFY(ActualSchema->GetVersion() == newContext.ActualSchema->GetVersion());
        if (ApplyToSnapshot < newContext.ApplyToSnapshot) {
            ApplyToSnapshot = newContext.ApplyToSnapshot;
        }
    }

    bool IsActive() const {
        return ActivityChecker->IsActive();
    }

    bool IsSnapshotIsolated() const {
        return !NoTxWrite && LockMode == NKikimrDataEvents::OPTIMISTIC_SNAPSHOT_ISOLATION;
    }

    TString GetErrorMessage() const {
        return ActivityChecker->GetErrorMessage();
    }

    TWritingContext(const ui64 tabletId, const NActors::TActorId& tabletActorId, const std::shared_ptr<ISnapshotSchema>& actualSchema,
        const std::shared_ptr<IStoragesManager>& operators, const std::shared_ptr<NColumnShard::TSplitterCounters>& splitterCounters,
        const std::shared_ptr<NColumnShard::TWriteCounters>& writingCounters, const TSnapshot& applyToSnapshot, const ui64 lockId,
        const std::optional<NKikimrDataEvents::ELockMode>& lockMode, const std::shared_ptr<TActivityChecker>& activityChecker,
        const bool noTxWrite, const NActors::TActorId& bufferizationPortionsActorId, const bool isBulk, const bool passWriteGate,
        const TOperationWriteId writeId, const std::optional<NKqp::NScheduler::NHdrf::TFullPoolId>& schedulerPool = std::nullopt)
        : TabletId(tabletId)
        , BufferizationPortionsActorId(bufferizationPortionsActorId)
        , TabletActorId(tabletActorId)
        , ActualSchema(actualSchema)
        , StoragesManager(operators)
        , SplitterCounters(splitterCounters)
        , WritingCounters(writingCounters)
        , ApplyToSnapshot(applyToSnapshot)
        , LockId(lockId)
        , LockMode(lockMode)
        , ActivityChecker(activityChecker)
        , NoTxWrite(noTxWrite)
        , IsBulk(isBulk)
        , PassWriteGate(passWriteGate)
        , SchedulerPool(schedulerPool)
    {
        YDB_LOG_VERIFY(ActivityChecker);
        if (SchedulerPool) {
            CreateProcessGuard(writeId);
        }
    }
};
}   // namespace NKikimr::NOlap
