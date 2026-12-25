#pragma once
#include "common.h"
#include "counters.h"
#include "process.h"
#include "scope.h"
#include "worker.h"

#include <ydb/library/accessor/positive_integer.h>

#include <util/generic/hash_set.h>
#include <util/generic/yexception.h>

#include <map>
#include <memory>
#include <optional>
#include <utility>
#include <vector>

namespace NKikimr::NConveyorComposite {

class TWeightedProcess: public TNonCopyable {
private:
    // Equal weights follow the global bucket order, including swaps across queries.
    using TQueueKey = std::pair<TDuration, size_t>;
    struct TProcessGroup {
        THashMap<ui64, std::optional<size_t>> Positions;
        std::map<TQueueKey, std::weak_ptr<TProcess>> Queued;
        std::optional<size_t> ActiveIndex;
    };

    THashMap<TSchedulerQueryIdentity, TProcessGroup> ProcessesByIdentity;
    std::map<TDuration, std::vector<std::weak_ptr<TProcess>>> ByUsage;
    std::vector<TSchedulerQueryIdentity> ActiveQueries;
    std::shared_ptr<const TProcessScope> CommonManagedScope;

    TProcessGroup& GetRegisteredGroup(const TProcess& process);
    void RemoveActiveQuery(const TSchedulerQueryIdentity& identity, TProcessGroup& group);

public:
    void Register(ui64 processId, const TSchedulerQueryIdentity& identity);
    void Unregister(const TProcess& process);
    ui64 MoveProcessesToService(const TSchedulerQueryIdentity& identity,
        THashMap<ui64, std::shared_ptr<TProcess>>& processes);
    bool HasProcesses(const TSchedulerQueryIdentity& identity) const {
        return ProcessesByIdentity.contains(identity);
    }

    bool Empty() const {
        return ByUsage.empty();
    }

    bool HasManagedTasks() const {
        return !ActiveQueries.empty() && (!CommonManagedScope || CommonManagedScope->CheckToRun());
    }

    const auto& GetActiveQueries() const {
        return ActiveQueries;
    }

    TDuration GetMinUsage() const {
        Y_ENSURE(!Empty(), "empty process queue has no minimum usage");
        return ByUsage.begin()->first;
    }

    void Add(const std::shared_ptr<TProcess>& process);
    void Remove(const TProcess& process);
    std::optional<TDuration> GetMinUsage(const TSchedulerQueryIdentity& identity, ui64 workerIdx,
        const std::vector<NConfig::THeavyLimit>& heavyLimits) const;
    std::shared_ptr<TProcess> FindRunnable(const TSchedulerQueryIdentity& identity, ui64 workerIdx,
        const std::vector<NConfig::THeavyLimit>& heavyLimits) const;
};

class TProcessCategory: public TNonCopyable {
private:
    const ESpecialTaskCategory Category;
    std::shared_ptr<TCPUUsage> CPUUsage = std::make_shared<TCPUUsage>(nullptr);
    std::shared_ptr<TPositiveControlInteger> WaitingTasksCount = std::make_shared<TPositiveControlInteger>();
    YDB_READONLY_DEF(std::shared_ptr<TCategorySignals>, Counters);
    THashMap<TString, std::shared_ptr<TProcessScope>> Scopes;
    THashMap<ui64, std::shared_ptr<TProcess>> Processes;
    TWeightedProcess Queue;

public:
    ui64 GetWaitingQueueSize() const {
        return WaitingTasksCount->Val();
    }

    TProcessCategory(const NConfig::TCategory& config, TCounters& counters);
    ~TProcessCategory();

    void RegisterTask(const ui64 internalProcessId, std::shared_ptr<ITask>&& task) {
        auto it = Processes.find(internalProcessId);
        YDB_LOG_VERIFY(it != Processes.end(),
            {"processId", internalProcessId});
        const auto& process = it->second;
        if (!process->GetTasksCount()) {
            if (!process->GetInProgressTasksCount() && !Queue.Empty()) {
                process->SetBaseWeight(Queue.GetMinUsage());
            }
            Queue.Add(process);
        }
        process->RegisterTask(std::move(task), Category);
    }

    void PutTaskResult(TWorkerTaskResult&& result, THashSet<TString>& scopeIds);

    void RegisterProcess(const ui64 internalProcessId, std::shared_ptr<TProcessScope>&& scope,
        const TSchedulerQueryIdentity& schedulerQueryIdentity);
    TSchedulerQueryIdentity UnregisterProcess(ui64 processId);
    ui64 MoveProcessesToService(const TSchedulerQueryIdentity& identity);

    ESpecialTaskCategory GetCategory() const {
        return Category;
    }

    bool HasTasks() const;
    bool HasManagedTasks() const {
        return Queue.HasManagedTasks();
    }

    const auto& GetActiveQueries() const {
        return Queue.GetActiveQueries();
    }

    bool HasTasks(const TSchedulerQueryIdentity& identity, ui64 workerIdx = 0,
        const std::vector<NConfig::THeavyLimit>& heavyLimits = {}) const;
    bool HasProcesses(const TSchedulerQueryIdentity& identity) const;
    std::optional<TDuration> GetMinProcessUsage(const TSchedulerQueryIdentity& identity, ui64 workerIdx = 0,
        const std::vector<NConfig::THeavyLimit>& heavyLimits = {}) const;
    void ApplyConfig(const NConfig::TCategory& config);
    std::optional<TWorkerTask> ExtractTaskWithPrediction(const std::shared_ptr<TWPCategorySignals>& counters,
        THashSet<TString>& scopeIds, const TSchedulerQueryIdentity& identity,
        ui64 workerIdx, const std::vector<NConfig::THeavyLimit>& heavyLimits);
    TProcessScope& MutableProcessScope(const TString& scopeName);
    TProcessScope* MutableProcessScopeOptional(const TString& scopeName);
    std::shared_ptr<TProcessScope> GetProcessScopePtrVerified(const TString& scopeName) const;
    std::shared_ptr<TProcessScope> RegisterScope(const TString& scopeId, const TCPULimitsConfig& processCpuLimits);
    std::shared_ptr<TProcessScope> UpsertScope(const TString& scopeId, const TCPULimitsConfig& processCpuLimits);

    std::shared_ptr<TProcessScope> UpdateScope(const TString& scopeId, const TCPULimitsConfig& processCpuLimits);
    void UnregisterScope(const TString& name);
};

}   // namespace NKikimr::NConveyorComposite
