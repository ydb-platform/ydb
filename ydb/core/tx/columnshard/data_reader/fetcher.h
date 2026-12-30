#pragma once
#include "compaction_cpu.h"
#include "contexts.h"
#include "fetching_executor.h"

#include <ydb/core/base/appdata.h>
#include <ydb/core/tx/columnshard/blobs_reader/task.h>
#include <ydb/core/tx/columnshard/engines/portions/data_accessor.h>
#include <ydb/core/tx/columnshard/engines/reader/common_reader/common/columns_set.h>
#include <ydb/core/tx/conveyor_composite/usage/common.h>
#include <ydb/core/tx/conveyor_composite/usage/service.h>
#include <ydb/core/tx/limiter/grouped_memory/usage/abstract.h>
#include <ydb/core/tx/limiter/grouped_memory/usage/service.h>

#include <ydb/library/accessor/accessor.h>
#include <ydb/library/actors/struct_log/log_stack.h>
#include <ydb/library/signals/states.h>

namespace NKikimr::NOlap::NDataFetcher {

class TClassCounters {
private:
    std::shared_ptr<NCounters::TStateSignalsOperator<EFetchingStage>> StateSignals;

public:
    TClassCounters(NColumnShard::TCommonCountersOwner& owner) {
        StateSignals = std::make_shared<NCounters::TStateSignalsOperator<EFetchingStage>>(owner, "fetching_stage");
    }

    NCounters::TStateSignalsOperator<EFetchingStage>::TGuard GetGuard(const std::optional<EFetchingStage> start) {
        return StateSignals->BuildGuard(start);
    }
};

class TCounters: public NColumnShard::TCommonCountersOwner {
private:
    using TBase = NColumnShard::TCommonCountersOwner;
    TMutex Mutex;
    THashMap<TString, std::shared_ptr<TClassCounters>> ClassCounters;

public:
    TCounters()
        : TBase("data_fetcher")
    {
    }

    std::shared_ptr<TClassCounters> GetClassCounters(const TString& className) {
        TGuard<TMutex> g(Mutex);
        auto it = ClassCounters.find(className);
        if (it == ClassCounters.end()) {
            it = ClassCounters.emplace(className, std::make_shared<TClassCounters>(*this)).first;
        }
        return it->second;
    }
};

class TPortionsDataFetcher: TNonCopyable {
private:
    TRequestInput Input;
    const std::shared_ptr<IFetchCallback> Callback;
    std::shared_ptr<TClassCounters> ClassCounters;
    NCounters::TStateSignalsOperator<EFetchingStage>::TGuard Guard;
    TScriptExecution Script;
    TCurrentContext CurrentContext;
    std::shared_ptr<TEnvironment> Environment;
    const NConveyorComposite::ESpecialTaskCategory ConveyorCategory;
    std::shared_ptr<TCompactionCpu> CompactionCpu;
    bool IsFinishedFlag = false;

public:
    void AskMemoryAllocation(const std::shared_ptr<NGroupedMemoryManager::IAllocation>& task) {
        NGroupedMemoryManager::TCompMemoryLimiterOperator::SendToAllocation(
            CurrentContext.GetMemoryProcessId(), CurrentContext.GetMemoryScopeId(), CurrentContext.GetMemoryGroupId(), { task }, 0);
    }

    ui64 GetNecessaryDataMemory(const std::shared_ptr<NReader::NCommon::TColumnsSetIds>& columnIds,
        const std::vector<std::shared_ptr<TPortionDataAccessor>>& acc) const {
        return Callback->GetNecessaryDataMemory(columnIds, acc);
    }

    TPortionsDataFetcher(TRequestInput&& input, std::shared_ptr<IFetchCallback>&& callback, const std::shared_ptr<TEnvironment>& environment,
        const std::shared_ptr<TScript>& script, const NConveyorComposite::ESpecialTaskCategory conveyorCategory)
        : Input(std::move(input))
        , Callback(std::move(callback))
        , ClassCounters(Singleton<TCounters>()->GetClassCounters(Callback->GetClassName()))
        , Guard(ClassCounters->GetGuard(EFetchingStage::Created))
        , Script(script)
        , CurrentContext(Input.GetMemoryProcessGuardOptional())
        , Environment(environment)
        , ConveyorCategory(conveyorCategory)
    {
        YDB_LOG_VERIFY(Environment);
        YDB_LOG_VERIFY(Callback);
    }

    ~TPortionsDataFetcher() {
        if (NActors::TActorSystem::IsStopped() || Callback->IsAborted()) {
            CurrentContext.Abort();
        }
        YDB_LOG_VERIFY(NActors::TActorSystem::IsStopped() || IsFinishedFlag || Guard.GetStage() == EFetchingStage::Created
            || Callback->IsAborted(),
            {"stage", Guard.GetStage()},
            {"className", Callback->GetClassName()});
    }

    static void StartAccessorPortionsFetching(TRequestInput&& input, std::shared_ptr<IFetchCallback>&& callback,
        const std::shared_ptr<TEnvironment>& environment, const NConveyorComposite::ESpecialTaskCategory conveyorCategory,
        std::shared_ptr<TCompactionCpu> compactionCpu = {});

    static void StartFullPortionsFetching(TRequestInput&& input, std::shared_ptr<IFetchCallback>&& callback,
        const std::shared_ptr<TEnvironment>& environment, const NConveyorComposite::ESpecialTaskCategory conveyorCategory,
        std::shared_ptr<TCompactionCpu> compactionCpu = {});

    static void StartColumnsFetching(TRequestInput&& input, const std::shared_ptr<NReader::NCommon::TColumnsSetIds>& entityIds,
        std::shared_ptr<IFetchCallback>&& callback, const std::shared_ptr<TEnvironment>& environment,
        const NConveyorComposite::ESpecialTaskCategory conveyorCategory);

    static void StartAssembledColumnsFetching(TRequestInput&& input, const std::shared_ptr<NReader::NCommon::TColumnsSetIds>& entityIds,
        std::shared_ptr<IFetchCallback>&& callback, const std::shared_ptr<TEnvironment>& environment,
        const NConveyorComposite::ESpecialTaskCategory conveyorCategory);

    static void StartAssembledColumnsFetchingNoAllocation(TRequestInput&& input,
        const std::shared_ptr<NReader::NCommon::TColumnsSetIds>& entityIds, std::shared_ptr<IFetchCallback>&& callback,
        const std::shared_ptr<TEnvironment>& environment, const NConveyorComposite::ESpecialTaskCategory conveyorCategory);

    TScriptExecution& MutableScript() {
        return Script;
    }

    const TRequestInput& GetInput() const {
        return Input;
    }

    const TEnvironment& GetEnvironment() const {
        return *Environment;
    }

    TCurrentContext& MutableCurrentContext() {
        return CurrentContext;
    }

    const TCurrentContext& GetCurrentContext() const {
        return CurrentContext;
    }

    const std::shared_ptr<TCompactionCpu>& GetCompactionCpu() const {
        return CompactionCpu;
    }

    void SetStage(const EFetchingStage stage) {
        Callback->OnStageStarting(stage);
        Guard.SetState(stage);
    }

    void OnError(const TString& errMessage) {
        YDB_LOG_CREATE_CONTEXT(
            {"event", "on_error"},
            {"consumer", Input.GetConsumer()},
            {"taskId", Input.GetExternalTaskId()},
            {"script", Script.GetScriptClassName()});
        YDB_LOG_VERIFY(!IsFinishedFlag);
        IsFinishedFlag = true;
        SetStage(EFetchingStage::Error);
        Callback->OnError(errMessage);
        CompactionCpu.reset();
    }

    void OnFinished() {
        YDB_LOG_CREATE_CONTEXT(
            {"event", "on_finished"},
            {"consumer", Input.GetConsumer()},
            {"taskId", Input.GetExternalTaskId()},
            {"script", Script.GetScriptClassName()});
        YDB_LOG_VERIFY(!IsFinishedFlag);
        IsFinishedFlag = true;
        SetStage(EFetchingStage::Finished);
        Callback->OnFinished(std::move(CurrentContext));
        CompactionCpu.reset();
    }

    bool IsAborted() const {
        return Callback->IsAborted();
    }

    bool Resume(std::shared_ptr<TPortionsDataFetcher>& selfPtr) {
        if (IsFinishedFlag) {
            return false;
        }
        const bool useBatchPool = ConveyorCategory == NConveyorComposite::ESpecialTaskCategory::Compaction && HasAppData() &&
                                  AppDataVerified().ColumnShardConfig.HasCompactionDefaultPool() &&
                                  AppDataVerified().ColumnShardConfig.GetCompactionDefaultPool() == "Batch";
        NConveyorComposite::TServiceOperator::SendTaskToExecute(std::make_shared<TFetchingExecutor>(selfPtr), ConveyorCategory, 0, useBatchPool);
        return true;
    }
};

}   // namespace NKikimr::NOlap::NDataFetcher
