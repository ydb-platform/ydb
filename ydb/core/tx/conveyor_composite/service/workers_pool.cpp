#include "workers_pool.h"

#include <ydb/core/kqp/predictor/kqp_predictor.h>

#include <algorithm>
#include <cmath>
#include <iterator>
#include <numeric>
#include <tuple>
#include <util/generic/hash.h>
#include <util/generic/scope.h>
#include <util/generic/ylimits.h>

namespace NKikimr::NConveyorComposite {

void TWeightedCategory::SetWeight(const double weight) {
    Y_ENSURE(std::isfinite(weight) && weight > 0, "invalid worker pool category weight: " << weight);
    Weight = weight;
    Counters->ValueWeight->Set(weight);
}

void TWorkersPool::TWorkerInfo::OnStartTask() {
    Y_ENSURE(!RunningTask, "worker already has a running task");
    Y_ENSURE(!StopPrepare, "cannot assign a task to a worker prepared for removal");
    RunningTask = true;
}

void TWorkersPool::TWorkerInfo::OnStopTask() {
    Y_ENSURE(RunningTask, "worker has no running task to stop");
    RunningTask = false;
}

TWorkersPool::TWorkersPool(const TString& poolName, const ui64 workersPoolId, const NActors::TActorId& distributorId, const NConfig::TWorkersPool& config,
    const std::shared_ptr<TWorkersPoolCounters>& counters, const std::vector<std::shared_ptr<TProcessCategory>>& categories,
    TQueryRegistry* queryRegistry)
    : WorkersCount(config.GetWorkersCountInfo().GetThreadsCount(NKqp::TStagePredictor::GetPossibleMaxLimitThreads()))
    , MaxWorkerThreads(config.GetWorkersCountInfo().GetCPUUsageDouble(NKqp::TStagePredictor::GetPossibleMaxLimitThreads()))
    , Counters(counters)
    , MaxBatchSize(config.GetMaxBatchSize())
    , HeavyLimits(config.GetHeavyLimits())
    , SchedulingMode(config.GetSchedulingMode())
    , PoolName(poolName)
    , DistributorId(distributorId)
    , WorkersPoolId(workersPoolId)
    , QueryRegistry(queryRegistry) {
    Y_ENSURE(QueryRegistry, "query registry is not initialized");
    Workers.reserve(WorkersCount);
    for (auto&& i : config.GetLinks()) {
        Y_ENSURE((ui64)i.GetCategory() < categories.size(), "worker pool category index is out of range: " << (ui64)i.GetCategory());
        CategoryLinks.emplace_back(i.GetWeight(), categories[(ui64)i.GetCategory()], Counters->GetCategorySignals(i.GetCategory()));
    }
    for (ui64 i = 0; i < WorkersCount; ++i) {
        const double cpuLimit = config.GetWorkerCPUUsage(i, NKqp::TStagePredictor::GetPossibleMaxLimitThreads());
        Workers.emplace_back(
            std::make_unique<TWorker>(poolName, cpuLimit, distributorId, i, workersPoolId), cpuLimit);
        ActiveWorkersIdx.emplace_back(i);
    }
    Y_ENSURE(WorkersCount, "worker pool has no workers: " << poolName);
    Counters->AmountCPULimit->Set(0);
    Counters->AvailableWorkersCount->Set(0);
    Counters->WorkersCountLimit->Set(WorkersCount);
}

void TWorkersPool::RemoveFreeWorker(const ui64 workerIdx) {
    const auto it = std::find(ActiveWorkersIdx.begin(), ActiveWorkersIdx.end(), workerIdx);
    Y_ENSURE(it != ActiveWorkersIdx.end(), "free worker is missing: " << workerIdx);
    ActiveWorkersIdx.erase(it);
    Counters->AvailableWorkersCount->Set(ActiveWorkersIdx.size());
}

void TWorkersPool::UpdateWorkerCPULimit(const ui64 workerIdx, const double newLimit) {
    Y_ENSURE(workerIdx < Workers.size(), "worker CPU limit update index is out of range: " << workerIdx);
    auto& worker = Workers[workerIdx];
    if (std::abs(worker.GetCPULimit() - newLimit) < Eps) {
        return;
    }
    worker.SetCPULimit(newLimit);
}

void TWorkersPool::IncreaseWorkers(const std::vector<double>& desiredCPULimits) {
    const ui64 oldWorkersCount = Workers.size();
    Y_ENSURE(oldWorkersCount < desiredCPULimits.size(), "workers increase has no additional workers");

    for (ui64 workerIdx = oldWorkersCount; workerIdx < desiredCPULimits.size(); ++workerIdx) {
        Workers.emplace_back(
            std::make_unique<TWorker>(PoolName, desiredCPULimits[workerIdx], DistributorId, workerIdx, WorkersPoolId), desiredCPULimits[workerIdx]);
        ActiveWorkersIdx.emplace_back(workerIdx);
    }
    Counters->AvailableWorkersCount->Set(ActiveWorkersIdx.size());
}

void TWorkersPool::DecreaseWorkers(const std::vector<double>& desiredCPULimits) {
    const ui64 oldWorkersCount = Workers.size();
    Y_ENSURE(desiredCPULimits.size() < oldWorkersCount, "workers decrease has no removed workers");

    for (ui64 workerIdx = desiredCPULimits.size(); workerIdx < oldWorkersCount; ++workerIdx) {
        const auto& worker = Workers[workerIdx];
        Y_ENSURE(worker.GetStopPrepare() && !worker.GetRunningTask(),
            "worker is not prepared for removal: " << workerIdx);
        TActivationContext::Send(worker.GetWorkerId(), std::make_unique<NActors::TEvents::TEvPoisonPill>());
    }
    while (Workers.size() > desiredCPULimits.size()) {
        Workers.pop_back();
    }
}

void TWorkersPool::ApplyWorkersUpdate(const std::vector<double>& desiredCPULimits) {
    Y_ENSURE(IsReadyForUpdate(), "pool is not prepared for config update");

    if (Workers.size() < desiredCPULimits.size()) {
        IncreaseWorkers(desiredCPULimits);
    } else if (desiredCPULimits.size() < Workers.size()) {
        DecreaseWorkers(desiredCPULimits);
    }
    for (ui64 workerIdx = 0; workerIdx < Workers.size(); ++workerIdx) {
        Y_ENSURE(!Workers[workerIdx].GetStopPrepare(), "retained worker is prepared for removal");
        UpdateWorkerCPULimit(workerIdx, desiredCPULimits[workerIdx]);
    }

    WorkersCount = Workers.size();
    MaxWorkerThreads = std::accumulate(Workers.begin(), Workers.end(), 0.0,
        [](const double sum, const TWorkerInfo& worker) {
            return sum + worker.GetCPULimit();
        });
    Counters->WorkersCountLimit->Set(WorkersCount);
    Counters->AvailableWorkersCount->Set(ActiveWorkersIdx.size());
}

void TWorkersPool::PrepareConfigUpdate(const NConfig::TWorkersPool* target) {
    for (auto& link : CategoryLinks) {
        const bool retained = target && std::any_of(target->GetLinks().begin(), target->GetLinks().end(),
            [&](const auto& desiredLink) {
                return desiredLink.GetCategory() == link.GetCategory()->GetCategory();
            });
        link.SetStopPrepare(!retained);
    }

    const ui64 desiredWorkersCount = target ? target->GetWorkersCount(NKqp::TStagePredictor::GetPossibleMaxLimitThreads()) : 0;
    for (ui64 workerIdx = 0; workerIdx < Workers.size(); ++workerIdx) {
        auto& worker = Workers[workerIdx];
        const bool stopPrepare = workerIdx >= desiredWorkersCount;
        if (worker.GetStopPrepare() == stopPrepare) {
            continue;
        }
        worker.SetStopPrepare(stopPrepare);
        if (!worker.GetRunningTask()) {
            if (stopPrepare) {
                RemoveFreeWorker(workerIdx);
            } else {
                ActiveWorkersIdx.emplace_back(workerIdx);
            }
        }
    }
    Counters->AvailableWorkersCount->Set(ActiveWorkersIdx.size());
}

bool TWorkersPool::IsReadyForUpdate() const {
    for (const auto& link : CategoryLinks) {
        if (link.GetStopPrepare() && link.GetInFlightTasks()) {
            return false;
        }
    }
    for (const auto& worker : Workers) {
        if (worker.GetStopPrepare() && worker.GetRunningTask()) {
            return false;
        }
    }
    return true;
}

bool TWorkersPool::HasFreeWorker() const {
    return !ActiveWorkersIdx.empty();
}

void TWorkersPool::RunTask(std::vector<TWorkerTask>&& tasksBatch, TSchedulerLease&& schedulerLease,
    const TSchedulerQueryIdentity& identity, const ui64 workerIdx) {
    Y_ENSURE(tasksBatch.size(), "cannot run an empty task batch");
    const auto it = std::find(ActiveWorkersIdx.begin(), ActiveWorkersIdx.end(), workerIdx);
    Y_ENSURE(it != ActiveWorkersIdx.end(), "cannot run a task on an inactive worker: " << workerIdx);
    *it = ActiveWorkersIdx.back();
    ActiveWorkersIdx.pop_back();
    Counters->AvailableWorkersCount->Set(ActiveWorkersIdx.size());

    Y_ENSURE(workerIdx < Workers.size(), "worker index is out of range: " << workerIdx);
    auto& worker = Workers[workerIdx];
    Y_ENSURE(schedulerLease, "cannot assign a task without a scheduler lease");
    worker.OnStartTask();
    for (const auto& task : tasksBatch) {
        auto& link = FindCategoryLink(task.GetCategory());
        Y_ENSURE(!link.GetStopPrepare(), "cannot assign a task to a link prepared for removal");
        link.OnTaskStarted();
    }
    TActivationContext::Send(
        worker.GetWorkerId(), std::make_unique<TEvInternal::TEvNewTask>(
            std::move(tasksBatch), std::move(schedulerLease), worker.GetCPULimit(), identity));
}

void TWorkersPool::ReleaseWorker(const ui64 workerIdx) {
    Y_ENSURE(workerIdx < Workers.size(), "released worker index is out of range: " << workerIdx);
    auto& worker = Workers[workerIdx];
    worker.OnStopTask();
    if (!worker.GetStopPrepare()) {
        ActiveWorkersIdx.emplace_back(workerIdx);
    }
    Counters->AvailableWorkersCount->Set(ActiveWorkersIdx.size());
}

std::vector<TWorkersPool::TQueryCandidate> TWorkersPool::BuildQueryCandidates(TDrainContext& context) const {
    std::vector<TQueryCandidate> candidates;
    std::optional<TDuration> serviceUsage;
    std::vector<const TProcessCategory*> managedCategories;
    for (const auto& link : CategoryLinks) {
        const auto& category = *link.GetCategory();
        if (link.GetStopPrepare() || !category.HasTasks()) {
            continue;
        }
        if (AcceptsIdentity(kServiceQueryIdentity)) {
            const auto usage = category.GetMinProcessUsage(kServiceQueryIdentity, 0, HeavyLimits);
            if (usage && (!serviceUsage || *usage < *serviceUsage)) {
                serviceUsage = usage;
            }
        }
        if (SchedulingMode != NConfig::TProtoWorkerPool::NonSchedulable && category.HasManagedTasks()) {
            managedCategories.push_back(&category);
        }
    }
    if (managedCategories.empty()) {
        if (serviceUsage) {
            candidates.push_back({kServiceQueryIdentity, context.Now, *serviceUsage});
        }
        return candidates;
    }

    const auto& queries = *QueryRegistry;
    // All pools in this drain use the same deadline snapshot, taken before the first managed attempt.
    if (!context.AverageWakeUpDeadline) {
        context.AverageWakeUpDeadline = queries.GetAverageWakeUpDeadline(context.Now);
    }
    if (serviceUsage) {
        candidates.push_back({kServiceQueryIdentity, *context.AverageWakeUpDeadline, *serviceUsage});
    }
    THashMap<TSchedulerQueryIdentity, size_t> candidateIndexes;
    for (const auto* category : managedCategories) {
        for (const auto& identity : category->GetActiveQueries()) {
            const auto& state = queries.GetStateVerified(identity);
            if (!state.IsReady()) {
                continue;
            }
            const auto usage = category->GetMinProcessUsage(identity, 0, HeavyLimits);
            if (!usage) {
                continue;
            }
            if (managedCategories.size() > 1) {
                auto [it, inserted] = candidateIndexes.try_emplace(identity, candidates.size());
                if (!inserted) {
                    auto& minimum = candidates[it->second].MinProcessUsage;
                    minimum = std::min(minimum, *usage);
                    continue;
                }
            }
            candidates.push_back({identity, state.GetWakeUpDeadline().value_or(*context.AverageWakeUpDeadline), *usage});
        }
    }
    if (HeavyLimits.empty() && ActiveWorkersIdx.size() == 1 && !candidates.empty()) {
        std::iter_swap(candidates.begin(), std::min_element(candidates.begin(), candidates.end()));
    } else {
        std::sort(candidates.begin(), candidates.end());
    }
    return candidates;
}

std::vector<TWorkerTask> TWorkersPool::BuildTasksBatch(const TSchedulerQueryIdentity& identity, const ui64 workerIdx) {
    const auto predHeap = [&](const TWeightedCategory* l, const TWeightedCategory* r) {
        const bool hasL = l->GetCategory()->HasTasks(identity);
        const bool hasR = r->GetCategory()->HasTasks(identity);
        if (!hasL && !hasR) {
            return false;
        } else if (!hasL && hasR) {
            return true;
        } else if (hasL && !hasR) {
            return false;
        }
        return r->GetCPUUsage()->CalcWeight(r->GetWeight()) < l->GetCPUUsage()->CalcWeight(l->GetWeight());
    };
    std::vector<const TWeightedCategory*> procLocal;
    procLocal.reserve(CategoryLinks.size());
    for (const auto& link : CategoryLinks) {
        if (!link.GetStopPrepare() && link.GetCategory()->HasTasks(identity)) {
            procLocal.push_back(&link);
        }
    }
    std::make_heap(procLocal.begin(), procLocal.end(), predHeap);

    TDuration predicted = TDuration::Zero();
    std::vector<TWorkerTask> tasks;
    THashSet<TString> scopes;
    while (procLocal.size() && (tasks.empty() || (predicted < DeliveringDuration.GetValue() * 10 && tasks.size() < MaxBatchSize)) &&
           (procLocal.size() == 1 || procLocal.front()->GetCategory()->HasTasks(identity))) {
        std::pop_heap(procLocal.begin(), procLocal.end(), predHeap);
        auto task = procLocal.back()->GetCategory()->ExtractTaskWithPrediction(
            procLocal.back()->GetCounters(), scopes, identity, workerIdx, HeavyLimits);
        if (!task) {
            procLocal.pop_back();
            continue;
        }
        tasks.emplace_back(std::move(*task));
        procLocal.back()->GetCPUUsage()->AddPredicted(tasks.back().GetPredictedDuration());
        predicted += tasks.back().GetPredictedDuration();
        std::push_heap(procLocal.begin(), procLocal.end(), predHeap);
    }
    return tasks;
}

bool TWorkersPool::DrainOnWorkers(const std::vector<ui64>& workerIdxs, std::vector<TQueryCandidate>& candidates, TDrainContext& context) {
    bool newTask = false;
    size_t nextWorker = 0;
    for (size_t i = 0; i < candidates.size(); ++i) {
        if (nextWorker == workerIdxs.size()) {
            break;
        }
        if (i == 1 && HeavyLimits.empty() && workerIdxs.size() == 1) {
            std::sort(candidates.begin() + 1, candidates.end());
        }
        const auto& identity = candidates[i].Identity;
        if (candidates[i].Throttled) {
            continue;
        }
        auto& query = QueryRegistry->GetStateVerified(identity);
        while (nextWorker < workerIdxs.size()) {
            const ui64 workerIdx = workerIdxs[nextWorker];
            // Until the first dispatch, the candidate snapshot is valid for unrestricted workers.
            if ((newTask || !HeavyLimits.empty()) && !std::ranges::any_of(CategoryLinks, [&](const auto& link) {
                return !link.GetStopPrepare() && link.GetCategory()->HasTasks(identity, workerIdx, HeavyLimits);
            })) {
                break;
            }
            auto startResult = query.TryStart(context.Now);
            if (std::holds_alternative<std::monostate>(startResult)) {
                break;
            }
            if (std::holds_alternative<TMonotonic>(startResult)) {
                candidates[i].Throttled = true;
                context.RetryQueries.push_back(&query);
                break;
            }
            auto schedulerLease = std::get<TSchedulerLease>(std::move(startResult));
            auto tasks = BuildTasksBatch(identity, workerIdx);
            if (tasks.empty()) {
                break;
            }
            RunTask(std::move(tasks), std::move(schedulerLease), identity, workerIdx);
            ++nextWorker;
            newTask = true;
        }
    }
    return newTask;
}

bool TWorkersPool::DrainTasks(TDrainContext& context) {
    if (ActiveWorkersIdx.empty() || CategoryLinks.empty()) {
        return false;
    }

    Y_DEFER {
        for (auto&& link : CategoryLinks) {
            if (!link.GetCategory()->HasTasks()) {
                link.GetCounters()->NoTasks->Add(1);
            }
        }
    };

    auto candidates = BuildQueryCandidates(context);
    if (candidates.empty()) {
        return false;
    }
    bool newTask = false;
    if (HeavyLimits.empty()) {
        const std::vector<ui64> workers(ActiveWorkersIdx.rbegin(), ActiveWorkersIdx.rend());
        newTask = DrainOnWorkers(workers, candidates, context);
    } else {
        // Use higher worker bands first, leaving lower indices available to heavy processes.
        ui64 prevLower = Max<ui64>();
        for (const auto& limit : HeavyLimits) {
            std::vector<ui64> band;
            for (const ui64 idx : ActiveWorkersIdx) {
                if (idx >= limit.GetThreadLimit() && idx < prevLower) {
                    band.emplace_back(idx);
                }
            }
            newTask = DrainOnWorkers(band, candidates, context) || newTask;
            prevLower = limit.GetThreadLimit();
        }
        std::vector<ui64> band;
        for (const ui64 idx : ActiveWorkersIdx) {
            if (idx < prevLower) {
                band.emplace_back(idx);
            }
        }
        newTask = DrainOnWorkers(band, candidates, context) || newTask;
    }
    return newTask;
}

bool TWorkersPool::AcceptsIdentity(const TSchedulerQueryIdentity& identity) const {
    return SchedulingMode == NConfig::TProtoWorkerPool::All
        || (identity.IsServiceQuery ? SchedulingMode == NConfig::TProtoWorkerPool::NonSchedulable : SchedulingMode == NConfig::TProtoWorkerPool::Schedulable);
}

bool TWorkersPool::HasProcesses(const TSchedulerQueryIdentity& identity) const {
    if (!AcceptsIdentity(identity)) {
        return false;
    }
    return std::any_of(CategoryLinks.begin(), CategoryLinks.end(), [&](const auto& link) {
        return link.GetCategory()->HasProcesses(identity);
    });
}

void TWorkersPool::PutTaskResults(std::vector<TWorkerTaskResult>&& result, const ui64 workersPoolId, const ui64 workerIdx) {
    Y_ENSURE(workerIdx < Workers.size(),
        "task result worker index is out of range: pool=" << workersPoolId << ", worker=" << workerIdx);
    const auto& worker = Workers[workerIdx];
    Y_ENSURE(worker.GetRunningTask(), "task result received from an idle worker: " << workerIdx);

    THashSet<TString> scopeIds;
    for (auto&& t : result) {
        auto& link = FindCategoryLink(t.GetCategory());
        link.GetCounters()->WaitingHistogram.Collect((t.GetStart() - t.GetCreateInstant()).MicroSeconds());
        link.GetCounters()->TaskExecuteHistogram.Collect((t.GetFinish() - t.GetStart()).MicroSeconds());
        link.GetCounters()->ExecuteDuration->Add((t.GetFinish() - t.GetStart()).MicroSeconds());
        link.GetCPUUsage()->Exchange(t.GetPredictedDuration(), t.GetStart(), t.GetFinish());
        link.GetCategory()->PutTaskResult(std::move(t), scopeIds);
        link.OnTaskFinished();
    }
}

TWeightedCategory& TWorkersPool::FindCategoryLink(const ESpecialTaskCategory category) {
    const auto it = std::find_if(CategoryLinks.begin(), CategoryLinks.end(), [&](const auto& link) {
        return link.GetCategory()->GetCategory() == category;
    });
    Y_ENSURE(it != CategoryLinks.end(), "worker pool link is missing for category " << category);
    return *it;
}

void TWorkersPool::ApplyTopologyUpdate(
    const NConfig::TWorkersPool& config, const std::vector<std::shared_ptr<TProcessCategory>>& categories) {
    std::vector<TWeightedCategory> oldProcesses = std::move(CategoryLinks);
    std::vector<TWeightedCategory> newProcesses;
    newProcesses.reserve(config.GetLinks().size());

    for (const auto& linkConfig : config.GetLinks()) {
        const auto category = linkConfig.GetCategory();
        auto oldIt = std::find_if(oldProcesses.begin(), oldProcesses.end(), [&](const TWeightedCategory& process) {
            return process.GetCategory()->GetCategory() == category;
        });
        if (oldIt != oldProcesses.end()) {
            Y_ENSURE(!oldIt->GetStopPrepare(), "retained link is prepared for removal");
            oldIt->SetWeight(linkConfig.GetWeight());
            newProcesses.emplace_back(std::move(*oldIt));
            oldProcesses.erase(oldIt);
        } else {
            Y_ENSURE((ui64)category < categories.size(), "worker pool category index is out of range: " << (ui64)category);
            newProcesses.emplace_back(
                linkConfig.GetWeight(), categories[(ui64)category], Counters->GetCategorySignals(category));
        }
    }
    for (auto& process : oldProcesses) {
        Y_ENSURE(process.GetStopPrepare() && !process.GetInFlightTasks(), "link is not prepared for removal");
        process.GetCounters()->ValueWeight->Set(0);
    }
    CategoryLinks = std::move(newProcesses);
    HeavyLimits = config.GetHeavyLimits();
    SchedulingMode = config.GetSchedulingMode();
}

void TWorkersPool::ClearTopology() {
    for (auto& process : CategoryLinks) {
        Y_ENSURE(process.GetStopPrepare() && !process.GetInFlightTasks(), "link is not prepared for removal");
        process.GetCounters()->ValueWeight->Set(0);
    }
    CategoryLinks.clear();
    HeavyLimits.clear();
}

}   // namespace NKikimr::NConveyorComposite
