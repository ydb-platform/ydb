#include "category.h"

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::TX_CONVEYOR

namespace NKikimr::NConveyorComposite {

TWeightedProcess::TProcessGroups::value_type& TWeightedProcess::GetRegisteredGroup(const TProcess& process) {
    auto it = ProcessesByIdentity.find(process.GetSchedulerQueryIdentity());
    Y_ENSURE(it != ProcessesByIdentity.end(), "unknown process group for " << process.GetProcessId());
    Y_ENSURE(it->second.Positions.contains(process.GetProcessId()), "unregistered process " << process.GetProcessId());
    return *it;
}

void TWeightedProcess::Register(const ui64 processId, const TSchedulerQueryIdentity& identity, TQueryRegistry::TEntry* query) {
    auto& group = ProcessesByIdentity[identity];
    Y_ENSURE(group.Positions.emplace(processId, std::nullopt).second,
        "process already registered: " << processId);
    if (!identity.IsServiceQuery) {
        group.Query = query;
    }
}

void TWeightedProcess::Unregister(const TProcess& process) {
    auto it = ProcessesByIdentity.find(process.GetSchedulerQueryIdentity());
    Y_ENSURE(it != ProcessesByIdentity.end(), "unknown process group for " << process.GetProcessId());
    Remove(process);
    Y_ENSURE(it->second.Positions.erase(process.GetProcessId()) == 1, "unregistered process " << process.GetProcessId());
    if (it->second.Positions.empty()) {
        Y_ENSURE(it->second.Queued.empty(), "empty process group still has queued processes");
        ProcessesByIdentity.erase(it);
    }
}

ui64 TWeightedProcess::MoveProcessesToService(const TSchedulerQueryIdentity& identity,
    THashMap<ui64, std::shared_ptr<TProcess>>& processes) {
    Y_ENSURE(!identity.IsServiceQuery, "cannot migrate the service query to itself");
    auto it = ProcessesByIdentity.find(identity);
    if (it == ProcessesByIdentity.end()) {
        return 0;
    }
    RemoveActiveQuery(identity, it->second);
    auto group = std::move(it->second);
    ProcessesByIdentity.erase(it);
    auto& service = ProcessesByIdentity[kServiceQueryIdentity];
    for (const auto& [id, position] : group.Positions) {
        Y_ENSURE(processes.contains(id), "missing process during migration: " << id);
        processes[id]->MoveToServiceQuery();
        Y_ENSURE(service.Positions.emplace(id, position).second, "duplicate service process " << id);
    }
    service.Queued.merge(group.Queued);
    Y_ENSURE(group.Queued.empty(), "duplicate queue key during migration to service");
    return group.Positions.size();
}

void TWeightedProcess::Add(const std::shared_ptr<TProcess>& process) {
    auto& entry = GetRegisteredGroup(*process);
    auto& group = entry.second;
    auto& position = group.Positions[process->GetProcessId()];
    Y_ENSURE(!position, "process already queued: " << process->GetProcessId());
    const auto usage = process->GetWeightedUsage();
    auto& bucket = ByUsage[usage];
    position = bucket.size();
    bucket.emplace_back(process);
    Y_ENSURE(group.Queued.emplace(TQueueKey{usage, *position}, process).second,
        "duplicate queue key for process " << process->GetProcessId());
    const auto& identity = process->GetSchedulerQueryIdentity();
    if (!identity.IsServiceQuery) {
        if (ActiveQueries.empty()) {
            CommonManagedScope = process->GetScope();
        } else if (CommonManagedScope != process->GetScope()) {
            CommonManagedScope.reset();
        }
        if (!group.ActiveIndex) {
            group.ActiveIndex = ActiveQueries.size();
            ActiveQueries.push_back(&entry);
        }
    }
}

void TWeightedProcess::RemoveActiveQuery(const TSchedulerQueryIdentity& identity, TProcessGroup& group) {
    if (!group.ActiveIndex) {
        return;
    }
    const size_t index = *group.ActiveIndex;
    Y_ENSURE(index < ActiveQueries.size() && ActiveQueries[index]->first == identity, "invalid active query index");
    if (index != ActiveQueries.size() - 1) {
        ActiveQueries[index] = ActiveQueries.back();
        ActiveQueries[index]->second.ActiveIndex = index;
    }
    ActiveQueries.pop_back();
    group.ActiveIndex.reset();
    if (ActiveQueries.empty()) {
        CommonManagedScope.reset();
    }
}

void TWeightedProcess::Remove(const TProcess& process) {
    if (!process.GetTasksCount()) {
        return;
    }
    auto& group = GetRegisteredGroup(process).second;
    auto& position = group.Positions[process.GetProcessId()];
    const auto usage = process.GetWeightedUsage();
    auto it = ByUsage.find(usage);
    Y_ENSURE(it != ByUsage.end(), "missing usage bucket for process " << process.GetProcessId());
    auto& bucket = it->second;
    Y_ENSURE(position && *position < bucket.size(), "invalid queue position for process " << process.GetProcessId());
    Y_ENSURE(group.Queued.erase(TQueueKey{usage, *position}) == 1, "process not queued: " << process.GetProcessId());
    if (group.Queued.empty()) {
        RemoveActiveQuery(process.GetSchedulerQueryIdentity(), group);
    }

    if (*position != bucket.size() - 1) {
        auto last = bucket.back().lock();
        Y_ENSURE(last, "expired process in usage bucket");
        auto& other = GetRegisteredGroup(*last).second;
        auto node = other.Queued.extract(TQueueKey{usage, bucket.size() - 1});
        Y_ENSURE(!node.empty(), "missing queue entry for process " << last->GetProcessId());
        node.key().second = *position;
        Y_ENSURE(other.Queued.insert(std::move(node)).inserted, "duplicate queue key for process " << last->GetProcessId());
        other.Positions[last->GetProcessId()] = *position;
        bucket[*position] = std::move(bucket.back());
    }
    position.reset();
    bucket.pop_back();
    if (bucket.empty()) {
        ByUsage.erase(it);
    }
}

std::optional<TDuration> TWeightedProcess::GetMinUsage(const TSchedulerQueryIdentity& identity, const ui64 workerIdx,
    const std::vector<NConfig::THeavyLimit>& heavyLimits) const {
    if (!identity.IsServiceQuery) {
        if (!HasManagedTasks()) {
            return std::nullopt;
        }
        if (CommonManagedScope && heavyLimits.empty()) {
            const auto it = ProcessesByIdentity.find(identity);
            if (it == ProcessesByIdentity.end() || it->second.Queued.empty()) {
                return std::nullopt;
            }
            const auto& [usage, position] = it->second.Queued.begin()->first;
            return usage;
        }
    }
    if (const auto process = FindRunnable(identity, workerIdx, heavyLimits)) {
        return process->GetWeightedUsage();
    }
    return std::nullopt;
}

std::shared_ptr<TProcess> TWeightedProcess::FindRunnable(const TSchedulerQueryIdentity& identity, const ui64 workerIdx,
    const std::vector<NConfig::THeavyLimit>& heavyLimits) const {
    const auto it = ProcessesByIdentity.find(identity);
    if (it == ProcessesByIdentity.end()) {
        return nullptr;
    }
    for (const auto& [_, weak] : it->second.Queued) {
        auto process = weak.lock();
        Y_ENSURE(process, "expired process in query queue");
        if (process->CanRunOnWorker(workerIdx, heavyLimits) && process->GetScope()->CheckToRun()) {
            return process;
        }
    }
    return nullptr;
}

TProcessCategory::TProcessCategory(const NConfig::TCategory& config, TCounters& counters)
    : Category(config.GetCategory()) {
    Counters = counters.GetCategorySignals(Category);
    RegisterProcess(0, RegisterScope("DEFAULT", TCPULimitsConfig(1000, 1000)), kServiceQueryIdentity);
    Counters->WaitingQueueSizeLimit->Set(config.GetQueueSizeLimit());
}

TProcessCategory::~TProcessCategory() {
    Y_UNUSED(UnregisterProcess(0));
}

void TProcessCategory::RegisterProcess(const ui64 internalProcessId, std::shared_ptr<TProcessScope>&& scope,
    const TSchedulerQueryIdentity& schedulerQueryIdentity, TQueryRegistry::TEntry* query) {
    scope->IncProcesses();
    YDB_LOG_VERIFY(Processes.emplace(internalProcessId,
        std::make_shared<TProcess>(internalProcessId, std::move(scope), WaitingTasksCount, schedulerQueryIdentity)).second);
    Queue.Register(internalProcessId, schedulerQueryIdentity, query);
}

TSchedulerQueryIdentity TProcessCategory::UnregisterProcess(const ui64 processId) {
    auto it = Processes.find(processId);
    YDB_LOG_VERIFY(it != Processes.end());
    if (const auto tasksCount = it->second->GetTasksCount()) {
        YDB_LOG_WARN("",
            {"event", "unregister_process_with_queued_tasks"},
            {"processId", processId},
            {"category", ::ToString(Category)},
            {"tasksCount", tasksCount});
    }
    const auto identity = it->second->GetSchedulerQueryIdentity();
    Queue.Unregister(*it->second);
    if (it->second->GetScope()->DecProcesses()) {
        YDB_LOG_VERIFY(Scopes.erase(it->second->GetScope()->GetScopeId()));
    }
    Processes.erase(it);
    return identity;
}

bool TProcessCategory::HasTasks() const {
    return !Queue.Empty();
}

ui64 TProcessCategory::MoveProcessesToService(const TSchedulerQueryIdentity& identity) {
    return Queue.MoveProcessesToService(identity, Processes);
}

bool TProcessCategory::HasTasks(const TSchedulerQueryIdentity& identity, const ui64 workerIdx,
    const std::vector<NConfig::THeavyLimit>& heavyLimits) const {
    return GetMinProcessUsage(identity, workerIdx, heavyLimits).has_value();
}

bool TProcessCategory::HasProcesses(const TSchedulerQueryIdentity& identity) const {
    return Queue.HasProcesses(identity);
}

std::optional<TDuration> TProcessCategory::GetMinProcessUsage(const TSchedulerQueryIdentity& identity, const ui64 workerIdx,
    const std::vector<NConfig::THeavyLimit>& heavyLimits) const {
    return Queue.GetMinUsage(identity, workerIdx, heavyLimits);
}

void TProcessCategory::ApplyConfig(const NConfig::TCategory& config) {
    Y_ENSURE(config.GetCategory() == Category, "category config type mismatch");
    Counters->WaitingQueueSizeLimit->Set(config.GetQueueSizeLimit());
}

std::optional<TWorkerTask> TProcessCategory::ExtractTaskWithPrediction(const std::shared_ptr<TWPCategorySignals>& counters,
    THashSet<TString>& scopeIds, const TSchedulerQueryIdentity& identity,
    const ui64 workerIdx, const std::vector<NConfig::THeavyLimit>& heavyLimits) {
    auto pMin = Queue.FindRunnable(identity, workerIdx, heavyLimits);
    if (!pMin) {
        return std::nullopt;
    }
    Queue.Remove(*pMin);
    auto result = pMin->ExtractTaskWithPrediction(counters);
    if (pMin->GetTasksCount()) {
        Queue.Add(pMin);
    }
    if (scopeIds.emplace(pMin->GetScope()->GetScopeId()).second) {
        pMin->GetScope()->IncInFlight();
    }
    Counters->WaitingQueueSize->Set(WaitingTasksCount->Val());
    return result;
}

TProcessScope& TProcessCategory::MutableProcessScope(const TString& scopeName) {
    auto it = Scopes.find(scopeName);
    YDB_LOG_VERIFY(it != Scopes.end(),
        {"cat", GetCategory()},
        {"scope", scopeName});
    return *it->second;
}

std::shared_ptr<TProcessScope> TProcessCategory::GetProcessScopePtrVerified(const TString& scopeName) const {
    auto it = Scopes.find(scopeName);
    YDB_LOG_VERIFY(it != Scopes.end());
    return it->second;
}

TProcessScope* TProcessCategory::MutableProcessScopeOptional(const TString& scopeName) {
    auto it = Scopes.find(scopeName);
    if (it != Scopes.end()) {
        return it->second.get();
    } else {
        return nullptr;
    }
}

std::shared_ptr<TProcessScope> TProcessCategory::RegisterScope(const TString& scopeId, const TCPULimitsConfig& processCpuLimits) {
    TCPUGroup::TPtr cpuGroup = std::make_shared<TCPUGroup>(processCpuLimits.GetCPUGroupThreadsLimitDef(256));
    auto info = Scopes.emplace(scopeId, std::make_shared<TProcessScope>(scopeId, std::move(cpuGroup), CPUUsage));
    YDB_LOG_VERIFY(info.second);
    return info.first->second;
}

std::shared_ptr<TProcessScope> TProcessCategory::UpdateScope(const TString& scopeId, const TCPULimitsConfig& processCpuLimits) {
    auto scope = GetProcessScopePtrVerified(scopeId);
    scope->UpdateLimits(processCpuLimits);
    return scope;
}

std::shared_ptr<TProcessScope> TProcessCategory::UpsertScope(const TString& scopeId, const TCPULimitsConfig& processCpuLimits) {
    if (Scopes.contains(scopeId)) {
        return UpdateScope(scopeId, processCpuLimits);
    } else {
        return RegisterScope(scopeId, processCpuLimits);
    }
}

void TProcessCategory::UnregisterScope(const TString& name) {
    auto it = Scopes.find(name);
    YDB_LOG_VERIFY(it != Scopes.end());
    Scopes.erase(it);
}

void TProcessCategory::PutTaskResult(TWorkerTaskResult&& result, THashSet<TString>& scopeIds) {
    const ui64 internalProcessId = result.GetProcessId();
    auto it = Processes.find(internalProcessId);
    if (scopeIds.emplace(result.GetScope()->GetScopeId()).second) {
        result.GetScope()->DecInFlight();
    }
    if (it == Processes.end()) {
        return;
    }
    Queue.Remove(*it->second);
    it->second->PutTaskResult(std::move(result));
    if (it->second->GetTasksCount()) {
        Queue.Add(it->second);
    }
}

}   // namespace NKikimr::NConveyorComposite
