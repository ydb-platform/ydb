#include "resource_broker_impl.h"

#include <ydb/core/base/localdb.h>
#include <ydb/core/tx/columnshard/common/limits.h>

#include <library/cpp/monlib/service/pages/templates.h>

#include <util/generic/hash.h>
#include <util/generic/vector.h>
#include <util/string/join.h>

#include <atomic>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::RESOURCE_BROKER

namespace NKikimr {
namespace NResourceBroker {

using namespace NKikimrResourceBroker;

struct TResourceReservation::TState {
    enum class EOutcome { Cancelled, Successful, Rejected };

    TState(TActorSystem& actorSystem, const TActorId& client, const TActorId& broker, ui64 taskId)
        : Sender(actorSystem.GetSafeSender())
        , Client(client)
        , Broker(broker)
        , TaskId(taskId)
    {}

    ~TState() {
        const auto outcome = Outcome.load(std::memory_order_relaxed);
        if (outcome == EOutcome::Rejected) {
            return;
        }
        Sender->Send(std::make_unique<IEventHandle>(Broker, Client,
            new TEvResourceBroker::TEvReleaseReservation(TaskId, outcome != EOutcome::Successful, OwnerLease)));
    }

    const std::shared_ptr<const TActorSystem::TSafeSender> Sender;
    const TActorId Client;
    const TActorId Broker;
    const ui64 TaskId;
    std::weak_ptr<void> OwnerLease;
    std::atomic<EOutcome> Outcome = EOutcome::Cancelled;
};

void TResourceReservation::MarkSuccessful() noexcept {
    if (State) {
        State->Outcome.store(TState::EOutcome::Successful, std::memory_order_relaxed);
    }
}

void TResourceReservation::Disarm() noexcept {
    if (State) {
        State->Outcome.store(TState::EOutcome::Rejected, std::memory_order_relaxed);
    }
}

TResourceReservation TEvResourceBroker::TEvSubmitTask::MakeReservation(TActorSystem& actorSystem, const TActorId& client) {
    return MakeReservation(actorSystem, client, MakeResourceBrokerID());
}

TResourceReservation TEvResourceBroker::TEvSubmitTask::MakeReservation(
    TActorSystem& actorSystem, const TActorId& client, const TActorId& broker)
{
    Y_ENSURE(Task.TaskId && !Task.OwnerLease && !Task.Cookie && broker);
    TResourceReservation reservation;
    reservation.State = std::make_shared<TResourceReservation::TState>(actorSystem, client, broker, Task.TaskId);
    // Erase the type while the state is still alive. Converting an expired
    // weak_ptr<TState> can lose its control block in the bundled libc++.
    reservation.State->OwnerLease = reservation.State;
    Task.KeepOnClientDeath = true;
    Task.ManagedReservation = true;
    Task.OwnerLease = reservation.State->OwnerLease;
    return reservation;
}

TResourceLimit::TResourceLimit(const NKikimrResourceBroker::TResources &limit)
{
    Limit.fill(Max<ui64>());
    for (size_t i = 0; i < Limit.size() && i < limit.ResourceSize(); ++i) {
        Limit[i] = limit.GetResource(i);
    }

    if (limit.HasCpu()) {
        Limit[NKikimrResourceBroker::CPU] = limit.GetCpu();
    }

    if (limit.HasMemory()) {
        Limit[NKikimrResourceBroker::MEMORY] = limit.GetMemory();
    }

    Used.fill(0);
}

bool TResourceLimit::HasResources(const TResourceValues &values) const
{
    for (size_t i = 0; i < values.size(); ++i)
        if (Used[i] > Limit[i] || values[i] > Limit[i] - Used[i])
            return false;
    return true;
}

void TResourceLimit::HoldResources(const TResourceValues &values)
{
    for (size_t i = 0; i < values.size(); ++i)
        Used[i] += values[i];
}

void TResourceLimit::ReleaseResources(const TResourceValues &values)
{
    for (size_t i = 0; i < values.size(); ++i)
        Used[i] -= values[i];
}

TTask::TTask(const TEvResourceBroker::TTask &task,
             const TActorId &client,
             TInstant timestamp,
             TTaskCountersPtr counters)
    : TEvResourceBroker::TTask(task)
    , Client(client)
    , InFly(false)
    , SubmitTime(timestamp)
    , Counters(counters)
{
    IdString = Sprintf("%s (%" PRIu64 " by %s)", Name.data(), TaskId, ToString(Client).data());
}

TString TTask::GetIdString() const
{
    return IdString;
}

void TTask::OutputState(IOutputStream &os, const TString &prefix) const
{
    os << prefix << "Task " << Name << Endl
       << prefix << "  ID: " << TaskId << Endl
       << prefix << "  Client: " << Client.ToString() << Endl;
    if (TabletId)
        os << prefix << "  Tablet: " << TabletId << "." << FollowerId << Endl;
    os
       << prefix << "  Type: " << ToString(Type) << Endl
       << prefix << "  Required resources: {" << JoinSeq(", ", RequiredResources) << "}" << Endl
       << prefix << "  Priority: " << Priority << Endl
       << prefix << "  InFly: " << InFly << Endl
       << prefix << "  Queue: " << Queue->Name << Endl
       << prefix << "  SubmitTime: " << SubmitTime.ToStringLocalUpToSeconds() << Endl;
    if (InFly)
        os << prefix << "  StartTime: " << StartTime.ToStringLocalUpToSeconds() << Endl
           << prefix << "  FinishTime: " << FinishTime.ToStringLocalUpToSeconds() << Endl;
}

TBaseCounters::TBaseCounters(const ::NMonitoring::TDynamicCounterPtr &counters)
{
    Consumption[CPU] = counters->GetCounter("CPUConsumption");
    Consumption[MEMORY] = counters->GetCounter("MemoryConsumption");
    FinishedTasks = counters->GetCounter("FinishedTasks", true);
    EnqueuedTasks = counters->GetCounter("EnqueuedTasks");
    InFlyTasks = counters->GetCounter("InFlyTasks");
}

void TBaseCounters::HoldResources(const TResourceValues &values)
{
    for (size_t i = 0; i < Min(values.size(), Consumption.size()); ++i)
        *Consumption[i] += values[i];
}

void TBaseCounters::ReleaseResources(const TResourceValues &values)
{
    for (size_t i = 0; i < Min(values.size(), Consumption.size()); ++i)
        *Consumption[i] -= values[i];
}

TQueueCounters::TQueueCounters(const ::NMonitoring::TDynamicCounterPtr &counters)
    : TBaseCounters(counters)
{
}

TTaskCounters::TTaskCounters(const ::NMonitoring::TDynamicCounterPtr &counters)
    : TBaseCounters(counters)
{
}

TDurationStat::TDurationStat(TDuration def,
                             size_t history)
    : Current(0)
{
    Y_ABORT_UNLESS(history > 0);
    Values.resize(history, def);
    Total = def * history;
}

void TDurationStat::Add(TDuration duration)
{
    Total -= Values[Current];
    Values[Current] = duration;
    Total += duration;

    ++Current;
    if (Current == Values.size())
        Current = 0;
}

TDuration TDurationStat::GetAverage() const
{
    return Total / Max<size_t>(1, Values.size());
}

bool TTaskQueue::TTaskEarlier::operator()(const TTaskPtr &l,
                                          const TTaskPtr &r) const
{
    if (l->Priority != r->Priority)
        return l->Priority < r->Priority;

    if (l->SubmitTime != r->SubmitTime)
        return l->SubmitTime < r->SubmitTime;

    if (l->TaskId != r->TaskId)
        return l->TaskId < r->TaskId;

    return l->Client < r->Client;
}

TTaskQueue::TTaskQueue(const NKikimrResourceBroker::TQueueConfig &config,
                       const ::NMonitoring::TDynamicCounterPtr &counters,
                       TResourceLimitPtr totalLimit,
                       TQueueCountersPtr totalCounters)
    : Name(config.GetName())
    , Weight(config.GetWeight())
    , StrictMemoryLimit(config.GetStrictMemoryLimit())
    , QueueLimit(config.GetLimit())
    , TotalLimit(totalLimit)
    , RealResourceUsage(0)
    , PlannedResourceUsage(0)
    , UsageTimestamp(TInstant::MicroSeconds(0))
    , QueueCounters(counters->GetSubgroup("queue", Name))
    , TotalCounters(totalCounters)
{
}

bool TTaskQueue::Empty() const
{
    return Tasks.empty();
}

void TTaskQueue::InsertTask(TTaskPtr task, TInstant now)
{
    Y_ABORT_UNLESS(!task->Queue, "TTaskQueue::InsertTask: task is already in resource queue");

    if (task->InFly) {
        // Update resource consumption.
        HoldResources(task);
        UpdatePlannedResourceUsage(task, now, false);
        UpdateRealResourceUsage(now);

        // Update queue/task counters
        QueueCounters.InFlyTasks->Inc();
        TotalCounters->InFlyTasks->Inc();
        task->Counters->InFlyTasks->Inc();
    } else {
        Tasks.insert(task);
        if (!task->RequiredResources[NKikimrResourceBroker::MEMORY]) {
            MemorylessTasks.insert(task);
        }

        // Update queue/task counters
        QueueCounters.EnqueuedTasks->Inc();
        TotalCounters->EnqueuedTasks->Inc();
        task->Counters->EnqueuedTasks->Inc();
    }

    UpdateTabletUsage(task, true);
    task->Queue = this;
}

void TTaskQueue::EraseTask(TTaskPtr task, bool finished, TInstant now)
{
    Y_ABORT_UNLESS(task->Queue.Get() == this);
    Y_ABORT_UNLESS(task->InFly || !finished);

    if (task->InFly) {
        // Update resources consumption.
        UpdateRealResourceUsage(now);
        UpdatePlannedResourceUsage(task, now, true);
        ReleaseResources(task);

        // Update queue/task counters
        QueueCounters.InFlyTasks->Dec();
        TotalCounters->InFlyTasks->Dec();
        task->Counters->InFlyTasks->Dec();

        if (finished) {
            QueueCounters.FinishedTasks->Inc();
            TotalCounters->FinishedTasks->Inc();
            task->Counters->FinishedTasks->Inc();
        }
    } else {
        MemorylessTasks.erase(task);
        // Removing the first element is the most common case.
        if (*Tasks.begin() == task) {
            Tasks.erase(Tasks.begin());
        } else {
            Tasks.erase(task);
        }

        // Update queue/task counters
        QueueCounters.EnqueuedTasks->Dec();
        TotalCounters->EnqueuedTasks->Dec();
        task->Counters->EnqueuedTasks->Dec();
    }

    UpdateTabletUsage(task, false);
    task->Queue = nullptr;
}

void TTaskQueue::UpdateTabletUsage(const TTaskPtr &task, bool insert)
{
    if (!task->TabletId)
        return;

    const ui64 value = task->RequiredResources[NKikimrResourceBroker::CPU];
    const auto key = std::make_pair(task->TabletId, task->FollowerId);
    auto &usage = TabletUsage[key];
    ui64 &counter = task->InFly ? usage.Running : usage.Waiting;
    if (insert) {
        counter += value;
    } else {
        Y_DEBUG_ABORT_UNLESS(counter >= value);
        counter -= Min(counter, value);
    }
    if (usage.Waiting == 0 && usage.Running == 0)
        TabletUsage.erase(key);
}

TEvResourceBroker::TQueueUsage TTaskQueue::GetUsage() const
{
    TEvResourceBroker::TQueueUsage result;
    result.Name = Name;
    result.Limit = QueueLimit.Limit[NKikimrResourceBroker::CPU];
    result.Tablets.reserve(TabletUsage.size());
    for (const auto &[key, usage] : TabletUsage) {
        auto &tablet = result.Tablets.emplace_back();
        tablet.TabletId = key.first;
        tablet.FollowerId = key.second;
        tablet.Waiting = usage.Waiting;
        tablet.Running = usage.Running;
    }
    return result;
}

TTaskPtr TTaskQueue::FrontTask()
{
    Y_ABORT_UNLESS(!Tasks.empty());
    return *Tasks.begin();
}

TTaskPtr TTaskQueue::FrontMemorylessTask()
{
    if (MemorylessTasks.empty()) {
        return {};
    }
    return *MemorylessTasks.begin();
}

void TTaskQueue::PopTask(TTaskPtr task)
{
    Y_ABORT_UNLESS(!Tasks.empty());
    EraseTask(task, false, TInstant());
}

void TTaskQueue::HoldResources(TTaskPtr task)
{
    const TResourceValues &values = task->RequiredResources;

    QueueLimit.HoldResources(values);
    TotalLimit->HoldResources(values);

    QueueCounters.HoldResources(values);
    TotalCounters->HoldResources(values);
    task->Counters->HoldResources(values);
}

void TTaskQueue::ReleaseResources(TTaskPtr task)
{
    const TResourceValues &values = task->RequiredResources;

    QueueLimit.ReleaseResources(values);
    TotalLimit->ReleaseResources(values);

    QueueCounters.ReleaseResources(values);
    TotalCounters->ReleaseResources(values);
    task->Counters->ReleaseResources(values);
}

void TTaskQueue::UpdateRealResourceUsage(TInstant now)
{
    auto duration = now - UsageTimestamp;
    if (!duration)
        return;

    // Find dominant resource consumption and update usage
    auto dom = GetDominantResourceComponentNormalized(QueueLimit.Used);
    auto usage = RealResourceUsage + dom * duration.MilliSeconds() / Max<ui32>(1, Weight);
    RealResourceUsage = usage;

    UsageTimestamp = now;
}

void TTaskQueue::UpdatePlannedResourceUsage(TTaskPtr task,
                                            TInstant now,
                                            bool decrease)
{
    auto duration = task->FinishTime - now;
    if (!duration)
        return;

    if (decrease)
        // Round up to ms when decreasing to match real and planned usage.
        // Otherwise 1ms goes to planned and doesn't go to real usage.
        duration += TDuration::MicroSeconds(999);

    auto dom = GetDominantResourceComponentNormalized(task->RequiredResources);
    if (decrease) {
        PlannedResourceUsage -= dom * duration.MilliSeconds() / Max<ui32>(1, Weight);
        PlannedResourceUsage = Max(PlannedResourceUsage, RealResourceUsage);
    } else {
        PlannedResourceUsage = Max(PlannedResourceUsage, RealResourceUsage);
        PlannedResourceUsage += dom * duration.MilliSeconds() / Max<ui32>(1, Weight);
    }
}

double TTaskQueue::GetDominantResourceComponentNormalized(const TResourceValues &values)
{
    std::array<double, RESOURCE_COUNT> norm;
    for (size_t i = 0; i < norm.size(); ++i)
        norm[i] = (double)QueueLimit.Used[i] / Max<double>(1, TotalLimit->Limit[i]);
    size_t i = MaxElement(norm.begin(), norm.end()) - norm.begin();
    return (double)values[i] / Max<double>(1, TotalLimit->Limit[i]);
}

void TTaskQueue::OutputState(IOutputStream &os, const TString &prefix) const
{
    os << prefix << "Queue " << Name << Endl
       << prefix << "  Weight: " << Weight << Endl
       << prefix << "  QueueLimit: {" << JoinSeq(", ", QueueLimit.Limit) << "}" << Endl
       << prefix << "  QueueConsumption: {" << JoinSeq(", ", QueueLimit.Used) << "}" << Endl
       << prefix << "  Real resource usage: " << RealResourceUsage << " (updated "
       << UsageTimestamp.ToStringLocalUpToSeconds() << ")" << Endl
       << prefix << "  Planned resource usage: " << PlannedResourceUsage << Endl;

    if (!TabletUsage.empty()) {
        os << prefix << "  Tablet usage (waiting/running):" << Endl;
        for (const auto &[key, usage] : TabletUsage)
            os << prefix << "    " << key.first << "." << key.second << ": "
               << usage.Waiting << "/" << usage.Running << Endl;
    }

    os << prefix << "  Enqueued tasks:" << Endl;

    for (auto it = Tasks.begin(); it != Tasks.end(); ++it)
        (*it)->OutputState(os, prefix + "    ");
}

bool TScheduler::TTaskQueueLess::operator()(const TTaskQueuePtr &l,
                                            const TTaskQueuePtr &r) const
{
    auto lu = Max(l->RealResourceUsage, l->PlannedResourceUsage);
    auto ru = Max(r->RealResourceUsage, r->PlannedResourceUsage);

    if (lu != ru)
        return lu < ru;

    if (l->Weight != r->Weight)
        return l->Weight > r->Weight;

    return l.Get() < r.Get();
};

TScheduler::TTaskConfig::TTaskConfig(const TString &name,
                                     TDuration defaultDuration,
                                     TTaskCountersPtr counters)
    : Name(name)
    , ExecTime(defaultDuration, 20)
    , Counters(counters)
{
}

TScheduler::TScheduler(const ::NMonitoring::TDynamicCounterPtr &counters)
    : Counters(counters)
    , TotalCounters(new TQueueCounters(counters->GetSubgroup("queue", "total")))
    , MissingTaskTypeCounter(counters->GetCounter("MissingTaskType", true))
    , NextTaskId(1)
{
}

TScheduler::~TScheduler()
{
    for (auto &entry : Tasks)
        entry.second->Queue->EraseTask(entry.second, false, Now);
}

const TTask* TScheduler::FindTask(ui64 taskId, const TActorId &client) const {
    auto it = Tasks.find(std::make_pair(client, taskId));
    return it != Tasks.end() ? it->second.Get() : nullptr;
}

bool TScheduler::SubmitTask(const TEvResourceBroker::TTask &task,
                            const TActorId &client,
                            const TActorSystem &as)
{
    auto &config = TaskConfig(task.Type);
    TTaskPtr newTask = new TTask(task, client, Now, config.Counters);

    YDB_LOG_DEBUG_CTX(as, "Submitted new task",
        {"configName", config.Name.data()},
        {"taskId", newTask->GetIdString().data()},
        {"priority", task.Priority},
        {"requiredResources", JoinSeq(", ", task.RequiredResources).data()});

    auto id = std::make_pair(client, task.TaskId);
    if (!task.TaskId) {
        do {
            id = std::make_pair(client, NextTaskId++);
        } while (Tasks.contains(id));
        newTask->TaskId = id.second;

        YDB_LOG_DEBUG_CTX(as, "Assigned generated task id",
            {"generatedTaskId", id.second});
    } else if (Tasks.contains(id)) {
        YDB_LOG_DEBUG_CTX(as, "SubmitTask failed: task with the same id was already submitted",
            {"submittedTaskId", task.TaskId},
            {"client", ToString(client)});
        return false;
    }

    if (!TaskConfigs.contains(newTask->Type))
        MissingTaskTypeCounter->Inc();

    Tasks.emplace(id, newTask);
    const bool inserted = TasksByClient[client].insert(newTask->TaskId).second;
    Y_DEBUG_ABORT_UNLESS(inserted);
    AssignTask(newTask, as);

    return true;
}

bool TScheduler::UpdateTask(ui64 taskId,
                            const TActorId &client,
                            const TResourceValues &requiredResources,
                            ui64 priority,
                            const TString &type,
                            bool resubmit,
                            const TActorSystem &as)
{
    auto it = Tasks.find(std::make_pair(client, taskId));
    if (it == Tasks.end()) {
        YDB_LOG_DEBUG_CTX(as, "UpdateTask failed: cannot update unknown task",
            {"taskId", taskId},
            {"client", ToString(client)});
        return false;
    }

    auto task = it->second;
    YDB_LOG_DEBUG_CTX(as, "Updated task resources",
        {"taskId", task->GetIdString().data()},
        {"priority", priority},
        {"type", type.data()},
        {"requiredResources", JoinSeq(", ", requiredResources).data()},
        {"resubmit", (ui32)resubmit});

    auto queue = task->Queue;
    queue->EraseTask(task, false, Now);

    task->RequiredResources = requiredResources;
    task->Priority = priority;
    task->Type = type;
    if (resubmit && task->InFly)
        task->InFly = false;

    AssignTask(task, as);

    return true;
}

bool TScheduler::UpdateTaskCookie(ui64 taskId,
                                  const TActorId &client,
                                  TIntrusivePtr<TThrRefBase> cookie,
                                  const TActorSystem &as)
{
    auto it = Tasks.find(std::make_pair(client, taskId));
    if (it == Tasks.end()) {
        YDB_LOG_DEBUG_CTX(as, "UpdateTaskCookie failed: cannot update unknown task's cookie",
            {"taskId", taskId},
            {"client", ToString(client)});
        return false;
    }

    auto task = it->second;
    YDB_LOG_DEBUG_CTX(as, "Updated task cookie",
        {"taskId", task->GetIdString().data()});

    task->Cookie = cookie;
    return true;
}

TScheduler::TTerminateTaskResult TScheduler::RemoveQueuedTask(ui64 taskId,
                                                              const TActorId &client,
                                                              const TActorSystem &as)
{
    auto it = Tasks.find(std::make_pair(client, taskId));
    if (it == Tasks.end()) {
        YDB_LOG_DEBUG_CTX(as, "RemoveQueuedTask failed: cannot remove unknown task",
            {"taskId", taskId},
            {"client", ToString(client)});
        return TTerminateTaskResult(false, nullptr);
    }

    auto task = it->second;
    if (task->InFly) {
        YDB_LOG_DEBUG_CTX(as, "RemoveQueuedTask failed: cannot remove in-flight task",
            {"taskId", taskId},
            {"client", ToString(client)});
        return TTerminateTaskResult(false, task);
    }

    YDB_LOG_DEBUG_CTX(as, "Removing queued task",
        {"taskId", task->GetIdString().data()});

    EraseTask(task, false, as);

    return TTerminateTaskResult(true, task);
}

TScheduler::TTerminateTaskResult TScheduler::FinishTask(ui64 taskId,
                                                        const TActorId &client,
                                                        bool cancel,
                                                        const TActorSystem &as,
                                                        const std::optional<std::weak_ptr<void>>& ownerLease)
{
    auto it = Tasks.find(std::make_pair(client, taskId));
    if (it == Tasks.end()) {
        YDB_LOG_DEBUG_CTX(as, "FinishTask failed: cannot finish unknown task",
            {"taskId", taskId},
            {"client", ToString(client)});
        return TTerminateTaskResult(false, nullptr);
    }

    auto task = it->second;
    if (ownerLease && (!task->OwnerLease || ownerLease->owner_before(*task->OwnerLease) ||
        task->OwnerLease->owner_before(*ownerLease)))
    {
        return TTerminateTaskResult(false, nullptr);
    }
    if (!task->InFly && (ownerLease || (cancel && task->KeepOnClientDeath))) {
        EraseTask(task, false, as);
        return TTerminateTaskResult(true, task);
    }
    if (!task->InFly) {
        YDB_LOG_DEBUG_CTX(as, "FinishTask failed for task: cannot finish queued task",
            {"taskId", taskId},
            {"client", ToString(client)});
        return TTerminateTaskResult(false, task);
    }

    YDB_LOG_DEBUG_CTX(as, "Finished task and released resources",
        {"taskId", task->GetIdString().data()},
        {"requiredResources", JoinSeq(", ", task->RequiredResources).data()});

    // Add execution time to statistics but cancelled tasks
    // don't affect average execution time.
    auto &config = TaskConfig(task->Type);
    auto execTime = Now - task->StartTime;
    if (!cancel)
        config.ExecTime.Add(execTime);

    EraseTask(task, true, as);

    return TTerminateTaskResult(true, task);
}

bool TScheduler::RemoveTasks(const TActorId &client, const TActorSystem &as)
{
    auto clientIt = TasksByClient.find(client);
    if (clientIt == TasksByClient.end()) {
        return false;
    }

    // EraseTask updates the index and removes the client entry after its last task.
    const TVector<ui64> taskIds(clientIt->second.begin(), clientIt->second.end());
    for (ui64 taskId : taskIds) {
        const auto* task = FindTask(taskId, client);
        Y_DEBUG_ABORT_UNLESS(task);
        if (task->InFly && task->KeepOnClientDeath) {
            continue;
        }
        auto result = task->InFly
            ? FinishTask(taskId, client, true, as)
            : RemoveQueuedTask(taskId, client, as);
        Y_DEBUG_ABORT_UNLESS(result.Success);
    }

    return true;
}

void TScheduler::EraseTask(TTaskPtr task, bool finished, const TActorSystem &as)
{
    auto queue = task->Queue;
    auto oldp = queue->PlannedResourceUsage;
    auto oldr = queue->RealResourceUsage;

    queue->EraseTask(task, finished, Now);

    if (oldp != queue->PlannedResourceUsage)
        YDB_LOG_DEBUG_CTX(as, "Updated planned resource usage after removing task",
            {"queueName", queue->Name.data()},
            {"previousPlannedResourceUsage", oldp},
            {"plannedResourceUsage", queue->PlannedResourceUsage},
            {"taskId", task->GetIdString().data()});

    if (oldr != queue->RealResourceUsage)
        YDB_LOG_DEBUG_CTX(as, "Updated real resource usage after removing task",
            {"queueName", queue->Name.data()},
            {"previousRealResourceUsage", oldr},
            {"realResourceUsage", queue->RealResourceUsage});

    EraseTaskFromIndexes(*task);
}

void TScheduler::EraseTaskFromIndexes(const TTask &task)
{
    Tasks.erase(std::make_pair(task.Client, task.TaskId));
    auto clientIt = TasksByClient.find(task.Client);
    Y_DEBUG_ABORT_UNLESS(clientIt != TasksByClient.end());
    const auto erased = clientIt->second.erase(task.TaskId);
    Y_DEBUG_ABORT_UNLESS(erased == 1);
    if (clientIt->second.empty()) {
        TasksByClient.erase(clientIt);
    }
}

void TScheduler::ScheduleTasks(const TActorSystem &as,
                               std::function<void(const TTask &task)> &&onTaskSchedule)
{
    UpdateResourceUsage(as);

    TSet<TTaskQueuePtr, TTaskQueueLess> pending;
    for (auto &entry : Queues) {
        auto &queue = entry.second;
        if (!queue->Empty())
            pending.insert(queue);
    }

    constexpr ui64 MemoryMask = ui64(1) << NKikimrResourceBroker::MEMORY;
    ui64 blockedResources = 0;
    THashSet<TTaskPtr> leasedMemoryBlockers;
    THashSet<TTaskQueuePtr> memoryBlockedQueues;
    const auto requeue = [&](const TTaskQueuePtr& queue) {
        if (!queue->Empty()) {
            pending.insert(queue);
        }
    };
    const auto eraseExpiredTask = [&](const TTaskPtr& task) {
        auto queue = task->Queue;
        EraseTask(task, false, as);
        if (queue->Empty()) {
            pending.erase(queue);
        } else {
            pending.insert(queue);
        }
    };

    for (;;) {
        // A grant can expire a strict head in a queue already removed from pending.
        for (auto it = leasedMemoryBlockers.begin(); it != leasedMemoryBlockers.end();) {
            if ((*it)->OwnerLease->expired()) {
                eraseExpiredTask(*it);
                leasedMemoryBlockers.erase(it++);
            } else {
                ++it;
            }
        }
        if (leasedMemoryBlockers.empty() && !memoryBlockedQueues.empty()) {
            if (!(blockedResources & MemoryMask)) {
                for (const auto& queue : memoryBlockedQueues) {
                    requeue(queue);
                }
            }
            memoryBlockedQueues.clear();
        }
        if (pending.empty()) {
            break;
        }

        auto queue = *pending.begin();
        pending.erase(pending.begin());

        auto task = queue->FrontTask();
        std::shared_ptr<void> owner;
        const auto pinOwner = [&](const TTaskPtr& candidate) {
            if (!candidate->OwnerLease) {
                owner.reset();
                return true;
            }
            owner = candidate->OwnerLease->lock();
            if (owner.use_count()) {
                return true;
            }
            leasedMemoryBlockers.erase(candidate);
            eraseExpiredTask(candidate);
            return false;
        };
        if (!pinOwner(task)) {
            continue;
        }
        const ui64 requiredMemory = task->RequiredResources[NKikimrResourceBroker::MEMORY];
        const bool blockedByLeasedMemory = requiredMemory && !leasedMemoryBlockers.empty();
        if (blockedByLeasedMemory && !(blockedResources & MemoryMask)) {
            memoryBlockedQueues.insert(queue);
        }
        bool blocked = blockedByLeasedMemory || (task->GetRequiredResourcesMask() & blockedResources);
        if ((task->ManagedReservation || queue->StrictMemoryLimit) && requiredMemory) {
            const TResourceValues memory{{0, requiredMemory}};
            if (!queue->QueueLimit.HasResources(memory)) {
                blocked = true;
            } else if (!ResourceLimit->HasResources(memory)) {
                // Let global memory accumulate for this reservation before later queues use it.
                if (task->OwnerLease) {
                    leasedMemoryBlockers.insert(task);
                } else {
                    blockedResources |= MemoryMask;
                }
                blocked = true;
            }
            if (blocked) {
                // Legacy scans declare no memory. Keep their own priority
                // ordering without letting a vector task monopolize the queue.
                task = queue->FrontMemorylessTask();
                if (!task || !pinOwner(task)) {
                    continue;
                }
                blocked = task->GetRequiredResourcesMask() & blockedResources;
            }
        }
        if (blocked) {
            YDB_LOG_DEBUG_CTX(as, "Skipping queue blocked by an earlier queue",
                {"queueName", queue->Name});
            continue;
        }

        // If task is out of total limits then we have to wait until
        // resources are released.
        // Allow resource over-usage if no tasks are running.
        if (!ResourceLimit->HasResources(task->RequiredResources)
            && *TotalCounters->InFlyTasks) {
            YDB_LOG_DEBUG_CTX(as, "Not enough resources to start task",
                {"taskId", task->GetIdString().data()});
            blockedResources |= task->GetRequiredResourcesMask();
            continue;
        }

        // If task is out of queue limits then skip it.
        // Allow resource over-usage if no tasks are running in this queue.
        if (!queue->QueueLimit.HasResources(task->RequiredResources)
            && *queue->QueueCounters.InFlyTasks) {
            YDB_LOG_DEBUG_CTX(as, "Skipping queue due to exceeded limits",
                {"queueName", queue->Name.data()});
            continue;
        }

        YDB_LOG_DEBUG_CTX(as, "Allocated resources for task",
            {"requiredResources", JoinSeq(", ", task->RequiredResources).data()},
            {"taskId", task->GetIdString().data()},
            {"queueName", queue->Name.data()});

        queue->PopTask(task);
        task->InFly = true;
        task->StartTime = Now;
        task->FinishTime = Now + EstimateTaskExecutionTime(task);
        AssignTask(task, as);

        onTaskSchedule(*task);

        requeue(queue);
    }
}

void TScheduler::UpdateResourceUsage(const TActorSystem &as)
{
    for (auto &entry : Queues) {
        auto &queue = entry.second;
        auto old = queue->RealResourceUsage;
        queue->UpdateRealResourceUsage(Now);

        if (old != queue->RealResourceUsage)
            YDB_LOG_DEBUG_CTX(as, "Updated real resource usage for in-flight consumption",
                {"queueName", queue->Name.data()},
                {"previousRealResourceUsage", old},
                {"realResourceUsage", queue->RealResourceUsage},
                {"queueLimitUsed", JoinSeq(", ", queue->QueueLimit.Used).data()});
    }
}

void TScheduler::AssignTask(TTaskPtr &task, const TActorSystem &as)
{
    TString state = task->InFly ? "in-fly" : "waiting";
    TTaskQueuePtr queue = TaskConfig(task->Type).Queue;

    if (!TaskConfigs.contains(task->Type)) {
        YDB_LOG_ERROR_CTX(as, "Assigning task of unknown type to default queue",
            {"state", state.data()},
            {"taskId", task->GetIdString().data()},
            {"taskType", task->Type.data()});
    } else {
        YDB_LOG_DEBUG_CTX(as, "Assigning task to queue",
            {"state", state.data()},
            {"taskId", task->GetIdString().data()},
            {"queueName", queue->Name.data()});
    }

    auto oldp = queue->PlannedResourceUsage;
    auto oldr = queue->RealResourceUsage;
    double usage = Max<double>();
    bool forceUsage = false;

    // If queue is empty then we might need to update its resource
    // usage. Otherwise unused for a long time queue may get too
    // much priority.
    if (!task->InFly && queue->Empty()) {
        for (auto &entry : Queues) {
            if (!entry.second->Empty()) {
                usage = Min(usage, entry.second->RealResourceUsage);
                forceUsage = true;
            }
        }
    }

    if (forceUsage)
        queue->RealResourceUsage = Max(queue->RealResourceUsage, usage);
    queue->InsertTask(task, Now);

    if (oldr != queue->RealResourceUsage)
        YDB_LOG_DEBUG_CTX(as, "Updated real resource usage after inserting task",
            {"queueName", queue->Name.data()},
            {"previousRealResourceUsage", oldr},
            {"realResourceUsage", queue->RealResourceUsage});

    if (oldp != queue->PlannedResourceUsage)
        YDB_LOG_DEBUG_CTX(as, "Updated planned resource usage after inserting task",
            {"queueName", queue->Name.data()},
            {"previousPlannedResourceUsage", oldp},
            {"plannedResourceUsage", queue->PlannedResourceUsage},
            {"taskId", task->GetIdString().data()});
}

const TScheduler::TTaskConfig &TScheduler::TaskConfig(const TString &type) const
{
    if (TaskConfigs.contains(type))
        return TaskConfigs.at(type);
    return TaskConfigs.at(NLocalDb::UnknownTaskName);
}

TScheduler::TTaskConfig &TScheduler::TaskConfig(const TString &type)
{
    if (TaskConfigs.contains(type))
        return TaskConfigs.at(type);
    return TaskConfigs.at(NLocalDb::UnknownTaskName);
}

TDuration TScheduler::EstimateTaskExecutionTime(TTaskPtr task)
{
    return TaskConfig(task->Type).ExecTime.GetAverage();
}

TVector<TTaskPtr> TScheduler::Configure(const TResourceBrokerConfig &config, const TActorSystem &as)
{
    // Remove all tasks from queues.
    for (auto &entry : Tasks)
        entry.second->Queue->EraseTask(entry.second, false, Now);
    // Remove old queues.
    Queues.clear();

    // Replace limit with new one.
    ResourceLimit = new TResourceLimit(config.GetResourceLimit());

    // Create new queues.
    for (const auto &queueConfig : config.GetQueues()) {
        TTaskQueuePtr queue = new TTaskQueue(queueConfig, Counters,
                                             ResourceLimit, TotalCounters);
        Queues.emplace(queue->Name, queue);
    }
    Y_ABORT_UNLESS(Queues.contains(NLocalDb::DefaultQueueName), "default queue '%s' wasn't found in config", NLocalDb::DefaultQueueName.data());

    // Read new tasks config.
    TaskConfigs.clear();
    for (auto &task : config.GetTasks()) {
        TTaskCountersPtr counters = new TTaskCounters(Counters->GetSubgroup("task", task.GetName()));
        TTaskConfig taskConfig(task.GetName(),
                               TDuration::MicroSeconds(task.GetDefaultDuration()),
                               counters);
        Y_ABORT_UNLESS(Queues.contains(task.GetQueueName()), " queue '%s' wasn't found in config", task.GetQueueName().data());
        taskConfig.Queue = Queues.at(task.GetQueueName());

        TaskConfigs.emplace(taskConfig.Name, taskConfig);
    }
    Y_ABORT_UNLESS(TaskConfigs.contains(NLocalDb::UnknownTaskName), "task '%s' wasn't found in config", NLocalDb::UnknownTaskName.data());

    TVector<TTaskPtr> rejected;
    for (auto &[_, task] : Tasks) {
        if (!task->InFly && !FitsMemoryLimit(task->Type, task->RequiredResources, task->ManagedReservation)) {
            rejected.push_back(task);
        } else {
            AssignTask(task, as);
        }
    }
    for (const auto &task : rejected) {
        EraseTaskFromIndexes(*task);
    }
    return rejected;
}

TVector<TEvResourceBroker::TQueueUsage> TScheduler::GetQueueUsage() const
{
    TVector<TEvResourceBroker::TQueueUsage> result;
    result.reserve(Queues.size());
    for (const auto &[_, queue] : Queues)
        result.emplace_back(queue->GetUsage());
    return result;
}

void TScheduler::UpdateTime(TInstant now)
{
    Now = now;
}

void TScheduler::OutputState(IOutputStream &os) const
{
    os << "Resource broker counters:" << Endl;
    for (auto &entry : Queues) {
        os << "  queue=" << entry.first << ":" << Endl;
        Counters->GetSubgroup("queue", entry.first)->OutputPlainText(os, "    ");
    }
    os << "  queue=total:" << Endl;
    Counters->GetSubgroup("queue", "total")->OutputPlainText(os, "    ");
    for (auto &entry : TaskConfigs) {
        os << "  task=" << entry.first << ":" << Endl;
        Counters->GetSubgroup("task", entry.first)->OutputPlainText(os, "    ");
    }
    os << "  MissingTaskType: " << Counters->GetCounter("MissingTaskType", true)->Val() << Endl;
    os << "Scheduler resource limit: {" << JoinSeq(", ", ResourceLimit->Limit) << "}" << Endl
       << "Total resource consumption: {" << JoinSeq(", ", ResourceLimit->Used) << "}" << Endl;

    os << Endl << "Queues state:" << Endl;
    for (auto &entry : Queues)
        entry.second->OutputState(os, "  ");

    os << Endl << "In-Fly tasks:" << Endl;
    for (auto &entry : Tasks)
        if (entry.second->InFly)
            entry.second->OutputState(os, "  ");
}

TResourceBroker::TResourceBroker(const TResourceBrokerConfig &config,
                                 const ::NMonitoring::TDynamicCounterPtr &counters,
                                 TActorSystem *actorSystem)
    : Config(config)
    , Scheduler(counters)
    , ActorSystem(actorSystem)
{
    with_lock(Lock) {
        Scheduler.Configure(Config, *ActorSystem);
    }
}

NKikimrResourceBroker::TResourceBrokerConfig TResourceBroker::GetConfig() const
{
    with_lock(Lock) {
        return Config;
    }
}

TVector<TEvResourceBroker::TQueueUsage> TResourceBroker::GetQueueUsage() const
{
    with_lock(Lock) {
        return Scheduler.GetQueueUsage();
    }
}

static TResourceBroker::TOpError MakeInvalidCookieError(ui64 taskId) {
    auto error = MakeHolder<TEvResourceBroker::TEvTaskOperationError>();
    error->TaskId = taskId;
    error->Status.Code = TEvResourceBroker::TStatus::INVALID_COOKIE;
    error->Status.Message = "managed reservations do not support broker-owned cookies";
    return error;
}

static TResourceBroker::TOpError MakeMemoryLimitError(ui64 taskId, const TIntrusivePtr<TThrRefBase>& cookie, ui64 limit)
{
    auto error = MakeHolder<TEvResourceBroker::TEvTaskOperationError>();
    error->TaskId = taskId;
    error->Cookie = cookie;
    error->Status.Code = TEvResourceBroker::TStatus::MEMORY_LIMIT_EXCEEDED;
    error->Status.Message = "scan memory reservation exceeds the current broker limit";
    error->Status.MemoryLimit = limit;
    return error;
}

void TResourceBroker::Configure(const TResourceBrokerConfig &config)
{
    with_lock(Lock) {
        Config = config;

        Scheduler.UpdateTime(ActorSystem->Timestamp());
        for (const auto &task : Scheduler.Configure(Config, *ActorSystem)) {
            auto error = MakeMemoryLimitError(task->TaskId, task->Cookie, Scheduler.GetMemoryLimit(task->Type));
            ActorSystem->Send(task->Client, error.Release());
        }
        Scheduler.ScheduleTasks(*ActorSystem, [this](const TTask &task) {
            ActorSystem->Send(task.Client, new TEvResourceBroker::TEvResourceAllocated(task.TaskId, task.Cookie, task.ManagedReservation));
        });
    }
}

TResourceBroker::TOpError TResourceBroker::SubmitTask(const TEvResourceBroker::TEvSubmitTask &ev,
                                                      const TActorId &sender)
{
    with_lock(Lock) {
        Scheduler.UpdateTime(ActorSystem->Timestamp());
        if (ev.Task.OwnerLease && ev.Task.ManagedReservation && ev.Task.Cookie) {
            return MakeInvalidCookieError(ev.Task.TaskId);
        }
        if (ev.Task.OwnerLease && ev.Task.OwnerLease->expired()) {
            auto error = MakeHolder<TEvResourceBroker::TEvTaskOperationError>();
            error->TaskId = ev.Task.TaskId;
            error->Status.Code = TEvResourceBroker::TStatus::UNKNOWN_TASK;
            error->Status.Message = "scan reservation owner was cancelled before submission";
            error->Cookie = ev.Task.Cookie;
            return error;
        }
        if (!Scheduler.FitsMemoryLimit(ev.Task.Type, ev.Task.RequiredResources, ev.Task.ManagedReservation)) {
            return MakeMemoryLimitError(ev.Task.TaskId, ev.Task.Cookie, Scheduler.GetMemoryLimit(ev.Task.Type));
        }
        if (Scheduler.SubmitTask(ev.Task, sender, *ActorSystem)) {
            Scheduler.ScheduleTasks(*ActorSystem, [this](const TTask &task) {
                ActorSystem->Send(task.Client, new TEvResourceBroker::TEvResourceAllocated(task.TaskId, task.Cookie, task.ManagedReservation));
            });
            return {};
        }
    }

    auto error = MakeHolder<TEvResourceBroker::TEvTaskOperationError>();
    error->TaskId = ev.Task.TaskId;
    error->Status.Code = TEvResourceBroker::TStatus::ALREADY_EXISTS;
    error->Status.Message = "task with the same ID has been already submitted";
    error->Cookie = ev.Task.Cookie;
    return error;
}

bool TResourceBroker::SubmitTaskInstant(const TEvResourceBroker::TEvSubmitTask& ev, const TActorId& sender)
{
    with_lock(Lock) {
        if (ev.Task.OwnerLease && (ev.Task.OwnerLease->expired() || (ev.Task.ManagedReservation && ev.Task.Cookie))) {
            return false;
        }
        bool success = false;

        Scheduler.UpdateTime(ActorSystem->Timestamp());
        if (!Scheduler.FitsMemoryLimit(ev.Task.Type, ev.Task.RequiredResources, ev.Task.ManagedReservation)) {
            return false;
        }
        if (Scheduler.SubmitTask(ev.Task, sender, *ActorSystem)) {
            Scheduler.ScheduleTasks(*ActorSystem, [this, taskId = ev.Task.TaskId, &sender, &success](const TTask &task) {
                if (task.Client == sender && task.TaskId == taskId) {
                    success = true;
                } else {
                    ActorSystem->Send(task.Client, new TEvResourceBroker::TEvResourceAllocated(task.TaskId, task.Cookie, task.ManagedReservation));
                }
            });

            if (!success && Scheduler.FindTask(ev.Task.TaskId, sender)) {
                auto removed = Scheduler.RemoveQueuedTask(ev.Task.TaskId, sender, *ActorSystem);
                Y_DEBUG_ABORT_UNLESS(removed.Success);
            }
        }

        return success;
    }
}

TResourceBroker::TOpError TResourceBroker::UpdateTask(const TEvResourceBroker::TEvUpdateTask& ev,
                                                      const TActorId& sender)
{
    with_lock(Lock) {
        Scheduler.UpdateTime(ActorSystem->Timestamp());
        const auto* task = Scheduler.FindTask(ev.TaskId, sender);
        // Validate new admissions, including readmission after a zero-resource
        // wait. Running tasks must still charge payloads they already own.
        if (task && (ev.Resubmit || !task->InFly) && !Scheduler.FitsMemoryLimit(ev.Type, ev.RequiredResources, task->ManagedReservation)) {
            return MakeMemoryLimitError(ev.TaskId, task->Cookie, Scheduler.GetMemoryLimit(ev.Type));
        }
        if (Scheduler.UpdateTask(ev.TaskId, sender, ev.RequiredResources, ev.Priority, ev.Type, ev.Resubmit, *ActorSystem)) {
            Scheduler.ScheduleTasks(*ActorSystem, [this](const TTask &task) {
                ActorSystem->Send(task.Client, new TEvResourceBroker::TEvResourceAllocated(task.TaskId, task.Cookie, task.ManagedReservation));
            });
            return {};
        }
    }

    auto error = MakeHolder<TEvResourceBroker::TEvTaskOperationError>();
    error->TaskId = ev.TaskId;
    error->Status.Code = TEvResourceBroker::TStatus::UNKNOWN_TASK;
    error->Status.Message = "cannot update unknown task";
    error->Cookie = nullptr;
    return error;
}

bool TResourceBroker::MergeTasksInstant(ui64 recipientTaskId, ui64 donorTaskId, const TActorId &sender) {
    with_lock(Lock) {
        auto recipientTask = Scheduler.FindTask(recipientTaskId, sender);
        if (!recipientTask || !recipientTask->InFly) {
            return false;
        }

        auto donorTask = Scheduler.FindTask(donorTaskId, sender);
        if (!donorTask || !donorTask->InFly) {
            return false;
        }

        if (recipientTask->Type != donorTask->Type) {
            return false;
        }

        TResourceValues mergedResources;
        for (ui64 i = 0; i < recipientTask->RequiredResources.size(); ++i) {
            mergedResources[i] = recipientTask->RequiredResources[i] + donorTask->RequiredResources[i];
        }

        Scheduler.UpdateTime(ActorSystem->Timestamp());

        bool updated = Scheduler.UpdateTask(recipientTaskId, sender, mergedResources, recipientTask->Priority,
            recipientTask->Type, /* resubmit */ false, *ActorSystem);
        Y_DEBUG_ABORT_UNLESS(updated);

        auto finished = Scheduler.FinishTask(donorTaskId, sender, /* cancel */ false, *ActorSystem);
        Y_DEBUG_ABORT_UNLESS(finished.Success);

        Scheduler.ScheduleTasks(*ActorSystem, [this, recipientTaskId](const TTask &task) {
            Y_DEBUG_ABORT_UNLESS(task.TaskId != recipientTaskId);
            ActorSystem->Send(task.Client, new TEvResourceBroker::TEvResourceAllocated(task.TaskId, task.Cookie, task.ManagedReservation));
        });

        return true;
    }
}

bool TResourceBroker::ReduceTaskResourcesInstant(ui64 taskId, const TResourceValues& reduceBy, const TActorId& sender)
{
    with_lock(Lock) {
        auto task = Scheduler.FindTask(taskId, sender);
        if (!task) {
            return false;
        }

        auto resources = task->RequiredResources;
        for (ui32 i = 0; i < resources.size(); ++i) {
            if (i < reduceBy.size()) {
                resources[i] = resources[i] > reduceBy[i] ? resources[i] - reduceBy[i] : 0;
            }
        }

        Scheduler.UpdateTime(ActorSystem->Timestamp());

        if (Scheduler.UpdateTask(taskId, sender, resources, task->Priority, task->Type, false, *ActorSystem)) {
            Scheduler.ScheduleTasks(*ActorSystem, [this, taskId](const TTask &task) {
                if (task.TaskId != taskId) {
                    ActorSystem->Send(task.Client, new TEvResourceBroker::TEvResourceAllocated(task.TaskId, task.Cookie, task.ManagedReservation));
                }
            });
            return true;
        }

        YDB_LOG_ERROR_CTX(*ActorSystem, "ReduceTaskResourcesInstant failed for task",
            {"taskId", taskId});
        return false;
    }
}

TResourceBroker::TOpError TResourceBroker::UpdateTaskCookie(const TEvResourceBroker::TEvUpdateTaskCookie &ev,
                                                            const TActorId &sender)
{
    with_lock(Lock) {
        Scheduler.UpdateTime(ActorSystem->Timestamp());
        if (const auto* task = Scheduler.FindTask(ev.TaskId, sender);
            ev.Cookie && task && task->OwnerLease && task->ManagedReservation)
        {
            return MakeInvalidCookieError(ev.TaskId);
        }
        if (Scheduler.UpdateTaskCookie(ev.TaskId, sender, ev.Cookie, *ActorSystem)) {
            return {};
        }
    }

    auto error = MakeHolder<TEvResourceBroker::TEvTaskOperationError>();
    error->TaskId = ev.TaskId;
    error->Status.Code = TEvResourceBroker::TStatus::UNKNOWN_TASK;
    error->Status.Message = "cannot update unknown task's cookie";
    error->Cookie = nullptr;
    return error;
}

TResourceBroker::TOpError TResourceBroker::RemoveTask(const TEvResourceBroker::TEvRemoveTask &ev,
                                                      const TActorId &sender)
{
    with_lock(Lock) {
        Scheduler.UpdateTime(ActorSystem->Timestamp());

        auto result = Scheduler.RemoveQueuedTask(ev.TaskId, sender, *ActorSystem);

        if (result.Success) {
            if (ev.ReplyOnSuccess) {
                auto resp = MakeHolder<TEvResourceBroker::TEvTaskRemoved>();
                resp->TaskId = result.Task->TaskId;
                resp->Cookie = result.Task->Cookie;

                ActorSystem->Send(sender, resp.Release());
            }

            Scheduler.ScheduleTasks(*ActorSystem, [this](const TTask &task) {
                ActorSystem->Send(task.Client, new TEvResourceBroker::TEvResourceAllocated(task.TaskId, task.Cookie, task.ManagedReservation));
            });

            return {};
        }

        auto error = MakeHolder<TEvResourceBroker::TEvTaskOperationError>();
        error->TaskId = ev.TaskId;

        if (result.Task) {
            error->Status.Code = TEvResourceBroker::TStatus::TASK_IN_FLY;
            error->Status.Message = "cannot remove in-fly task";
            error->Cookie = result.Task->Cookie;
        } else {
            error->Status.Code = TEvResourceBroker::TStatus::UNKNOWN_TASK;
            error->Status.Message = "cannot remove unknown task";
            error->Cookie = nullptr;
        }

        return error;
    }
}

TResourceBroker::TOpError TResourceBroker::FinishTask(ui64 taskId, bool cancel, const TActorId &sender,
                                                      const std::optional<std::weak_ptr<void>>& ownerLease)
{
    with_lock(Lock) {
        Scheduler.UpdateTime(ActorSystem->Timestamp());

        auto result = Scheduler.FinishTask(taskId, sender, cancel, *ActorSystem, ownerLease);

        if (result.Success) {
            Scheduler.ScheduleTasks(*ActorSystem, [this](const TTask &task) {
                ActorSystem->Send(task.Client, new TEvResourceBroker::TEvResourceAllocated(task.TaskId, task.Cookie, task.ManagedReservation));
            });

            return {};
        }

        if (ownerLease && !result.Task) {
            return {};
        }
        auto error = MakeHolder<TEvResourceBroker::TEvTaskOperationError>();
        error->TaskId = taskId;

        if (result.Task) {
            error->Status.Code = TEvResourceBroker::TStatus::TASK_IN_QUEUE;
            error->Status.Message = "cannot finish queued task";
            error->Cookie = result.Task->Cookie;
        } else {
            error->Status.Code = TEvResourceBroker::TStatus::UNKNOWN_TASK;
            error->Status.Message = "cannot finish unknown task";
            error->Cookie = nullptr;
        }

        return error;
    }
}

bool TResourceBroker::FinishTaskInstant(const TEvResourceBroker::TEvFinishTask &ev,
                                        const TActorId &sender)
{
    with_lock(Lock) {
        Scheduler.UpdateTime(ActorSystem->Timestamp());

        auto result = Scheduler.FinishTask(ev.TaskId, sender, ev.Cancel, *ActorSystem);

        if (result.Success) {
            Scheduler.ScheduleTasks(*ActorSystem, [this](const TTask &task) {
                ActorSystem->Send(task.Client, new TEvResourceBroker::TEvResourceAllocated(task.TaskId, task.Cookie, task.ManagedReservation));
            });
        } else {
            TString error = result.Task ? "cannot finish queued task" : "cannot finish unknown task";
            YDB_LOG_ERROR_CTX(*ActorSystem, "FinishTaskInstant failed for task: " + error,
                {"taskId", ev.TaskId});
        }

        return result.Success;
    }
}

void TResourceBroker::NotifyActorDied(const TEvResourceBroker::TEvNotifyActorDied &, const TActorId &sender)
{
    with_lock(Lock) {
        Scheduler.UpdateTime(ActorSystem->Timestamp());
        if (Scheduler.RemoveTasks(sender, *ActorSystem)) {
            Scheduler.ScheduleTasks(*ActorSystem, [this](const TTask &task) {
                ActorSystem->Send(task.Client, new TEvResourceBroker::TEvResourceAllocated(task.TaskId, task.Cookie, task.ManagedReservation));
            });
        }
    }
}

void TResourceBroker::OutputState(TStringStream& str)
{
    with_lock(Lock) {
        Scheduler.OutputState(str);
    }
}

TResourceBrokerActor::TResourceBrokerActor(const TResourceBrokerConfig &config,
                                           const ::NMonitoring::TDynamicCounterPtr &counters)
    : BootstrapConfig(config)
    , BootstrapCounters(counters)
{
}

void TResourceBrokerActor::Bootstrap(const TActorContext &ctx)
{
    YDB_LOG_DEBUG_CTX(ctx, "TResourceBrokerActor bootstrap");

    NActors::TMon* mon = AppData(ctx)->Mon;
    if (mon) {
        NMonitoring::TIndexMonPage *actorsMonPage = mon->RegisterIndexPage("actors", "Actors");
        mon->RegisterActorPage(actorsMonPage, "rb", "Resource broker",
                               false, ctx.ActorSystem(), ctx.SelfID);
    }

    ResourceBroker = MakeIntrusive<TResourceBroker>(std::move(BootstrapConfig), std::move(BootstrapCounters), ctx.ActorSystem());
    Become(&TThis::StateWork);
}

void TResourceBrokerActor::Handle(TEvResourceBroker::TEvSubmitTask::TPtr &ev,
                                  const TActorContext &ctx)
{
    auto error = ResourceBroker->SubmitTask(*ev->Get(), ev->Sender);

    if (error) {
        ctx.Send(ev->Sender, error.Release());
    }
}

void TResourceBrokerActor::Handle(TEvResourceBroker::TEvUpdateTask::TPtr &ev,
                                  const TActorContext &ctx)
{
    auto error = ResourceBroker->UpdateTask(*ev->Get(), ev->Sender);

    if (error) {
        ctx.Send(ev->Sender, error.Release());
    }
}

void TResourceBrokerActor::Handle(TEvResourceBroker::TEvUpdateTaskCookie::TPtr &ev,
                                  const TActorContext &ctx)
{
    auto error = ResourceBroker->UpdateTaskCookie(*ev->Get(), ev->Sender);

    if (error) {
        ctx.Send(ev->Sender, error.Release());
    }
}

void TResourceBrokerActor::Handle(TEvResourceBroker::TEvRemoveTask::TPtr &ev,
                                  const TActorContext &ctx)
{
    auto error = ResourceBroker->RemoveTask(*ev->Get(), ev->Sender);

    if (error) {
        ctx.Send(ev->Sender, error.Release());
    }
}

void TResourceBrokerActor::Handle(TEvResourceBroker::TEvFinishTask::TPtr &ev,
                                  const TActorContext &ctx)
{
    auto error = ResourceBroker->FinishTask(ev->Get()->TaskId, ev->Get()->Cancel, ev->Sender);

    if (error) {
        ctx.Send(ev->Sender, error.Release());
    }
}

void TResourceBrokerActor::Handle(TEvResourceBroker::TEvReleaseReservation::TPtr &ev, const TActorContext &) {
    const auto& release = *ev->Get();
    ResourceBroker->FinishTask(release.TaskId, release.Cancel, ev->Sender, release.OwnerLease);
}

void TResourceBrokerActor::Handle(TEvResourceBroker::TEvNotifyActorDied::TPtr &ev,
                                  const TActorContext &)
{
    ResourceBroker->NotifyActorDied(*ev->Get(), ev->Sender);
}

void TResourceBrokerActor::Handle(TEvResourceBroker::TEvConfigure::TPtr &ev,
                                  const TActorContext &ctx)
{
    auto &config = ev->Get()->Record;
    if (ev->Get()->Merge) {
        YDB_LOG_INFO_CTX(ctx, "TEvConfigure: applying config merge",
            {"configDiff", config.ShortDebugString()});
        auto current = ResourceBroker->GetConfig();
        MergeConfigUpdates(current, config);
        config.Swap(&current);
    }

    YDB_LOG_INFO_CTX(ctx, "TEvConfigure: applying new config",
        {"config", config.ShortDebugString()});

    TSet<TString> queues;
    TSet<TString> tasks;
    bool success = true;
    TString error;
    for (auto &queue : config.GetQueues())
        queues.insert(queue.GetName());
    for (auto &task : config.GetTasks()) {
        if (!queues.contains(task.GetQueueName())) {
            error = Sprintf("task '%s' uses unknown queue '%s'", task.GetName().data(), task.GetQueueName().data());
            success = false;
            break;
        }
        tasks.insert(task.GetName());
    }
    if (success && !queues.contains(NLocalDb::DefaultQueueName)) {
        error = Sprintf("queue '%s' is required", NLocalDb::DefaultQueueName.c_str());
        success = false;
    }
    if (success && !tasks.contains(NLocalDb::UnknownTaskName)) {
        error = Sprintf("task '%s' is required", NLocalDb::UnknownTaskName.c_str());
        success = false;
    }

    TAutoPtr<TEvResourceBroker::TEvConfigureResult> response = new TEvResourceBroker::TEvConfigureResult;

    if (!success) {
        response->Record.SetSuccess(false);
        response->Record.SetMessage(error);
    } else if (!queues.contains(NLocalDb::DefaultQueueName)) {
        response->Record.SetSuccess(false);
        response->Record.SetMessage("no default queue in config");
    } else if (!tasks.contains(NLocalDb::UnknownTaskName)) {
        response->Record.SetSuccess(false);
        response->Record.SetMessage("no unknown task in config");
    } else {
        response->Record.SetSuccess(true);

        ResourceBroker->Configure(std::move(config));
    }

    YDB_LOG_CTX(ctx, success ? NActors::NLog::PRI_INFO : NActors::NLog::PRI_ERROR, "TResourceBrokerActor::Handle TEvConfigure: configuration result",
        {"result", response->Record.ShortDebugString()});

    auto newConfig = ResourceBroker->GetConfig();
    for (auto& queue : newConfig.GetQueues()) {
        auto it = QueueSubscribers.find(queue.GetName());
        if (it == QueueSubscribers.end())
            continue;

        for(const TActorId& subscriber: it->second) {
            auto resp = MakeHolder<TEvResourceBroker::TEvConfigResponse>();
            resp->QueueConfig = queue;
            ctx.Send(subscriber, resp.Release());
        }
    }

    ctx.Send(ev->Sender, response.Release(), 0, ev->Cookie);
}

void TResourceBrokerActor::Handle(TEvResourceBroker::TEvConfigRequest::TPtr& ev, const TActorContext&)
{
    if (ev->Get()->Subscribe) {
        auto [it, _] = QueueSubscribers.emplace(ev->Get()->Queue, THashSet<TActorId>());
        it->second.emplace(ev->Sender);
    }

    auto config = ResourceBroker->GetConfig();
    auto resp = MakeHolder<TEvResourceBroker::TEvConfigResponse>();
    for (auto& queue : config.GetQueues()) {
        if (queue.GetName() == ev->Get()->Queue) {
            resp->QueueConfig = queue;
            break;
        }
    }
    Send(ev->Sender, resp.Release());
}

void TResourceBrokerActor::Handle(TEvResourceBroker::TEvResourceBrokerRequest::TPtr &ev, const TActorContext &ctx)
{
    auto resp = MakeHolder<TEvResourceBroker::TEvResourceBrokerResponse>();
    resp->ResourceBroker = ResourceBroker;

    ctx.Send(ev->Sender, resp.Release());
}

void TResourceBrokerActor::Handle(TEvResourceBroker::TEvQueueUsageRequest::TPtr &ev, const TActorContext &ctx)
{
    auto resp = MakeHolder<TEvResourceBroker::TEvQueueUsageResponse>();
    resp->Queues = ResourceBroker->GetQueueUsage();

    ctx.Send(ev->Sender, resp.Release(), 0, ev->Cookie);
}

void TResourceBrokerActor::Handle(NMon::TEvHttpInfo::TPtr &ev, const TActorContext &ctx)
{
    auto config = ResourceBroker->GetConfig();

    TStringStream str;
    HTML(str) {
        PRE() {
            str << "Current config:" << Endl
                << config.DebugString() << Endl;
            ResourceBroker->OutputState(str);
        }
    }
    ctx.Send(ev->Sender, new NMon::TEvHttpInfoRes(str.Str()));
}

NKikimrResourceBroker::TResourceBrokerConfig MakeDefaultConfig()
{
    NKikimrResourceBroker::TResourceBrokerConfig config;

    const ui64 DefaultQueueCPU = 2;
    const ui64 KqpRmQueueCPU = 4;
    const ui64 TotalCPU = 256; // means unlimited

    // Note: these memory limits will be overwritten by MemoryController
    const ui64 KqpRmQueueMemory = 10_GB;
    const ui64 TotalMemory = 16_GB;
    static_assert(KqpRmQueueMemory < TotalMemory);

    const ui64 CSTTLCompactionMemoryLimit = NOlap::TGlobalLimits::TTLCompactionMemoryLimit;
    const ui64 CSInsertCompactionMemoryLimit = NOlap::TGlobalLimits::InsertCompactionMemoryLimit;
    const ui64 CSGeneralCompactionMemoryLimit = NOlap::TGlobalLimits::GeneralCompactionMemoryLimit;
    const ui64 CSScanMemoryLimit = NOlap::TGlobalLimits::ScanMemoryLimit;

    auto queue = config.AddQueues();
    queue->SetName(NLocalDb::DefaultQueueName);
    queue->SetWeight(30);
    queue->MutableLimit()->SetCpu(DefaultQueueCPU);

    queue = config.AddQueues();
    queue->SetName("queue_compaction_gen0");
    queue->SetWeight(100);
    queue->MutableLimit()->SetCpu(10);

    queue = config.AddQueues();
    queue->SetName("queue_compaction_gen1");
    queue->SetWeight(100);
    queue->MutableLimit()->SetCpu(6);

    queue = config.AddQueues();
    queue->SetName("queue_compaction_gen2");
    queue->SetWeight(100);
    queue->MutableLimit()->SetCpu(3);

    queue = config.AddQueues();
    queue->SetName("queue_compaction_gen3");
    queue->SetWeight(100);
    queue->MutableLimit()->SetCpu(3);

    queue = config.AddQueues();
    queue->SetName("queue_compaction_borrowed");
    queue->SetWeight(100);
    queue->MutableLimit()->SetCpu(3);

    queue = config.AddQueues();
    queue->SetName(NLocalDb::ColumnShardCompactionIndexationQueue);
    queue->SetWeight(100);
    queue->MutableLimit()->SetCpu(3);
    queue->MutableLimit()->SetMemory(CSInsertCompactionMemoryLimit);

    queue = config.AddQueues();
    queue->SetName(NLocalDb::ColumnShardCompactionTtlQueue);
    queue->SetWeight(100);
    queue->MutableLimit()->SetCpu(3);
    queue->MutableLimit()->SetMemory(CSTTLCompactionMemoryLimit);

    queue = config.AddQueues();
    queue->SetName(NLocalDb::ColumnShardCompactionGeneralQueue);
    queue->SetWeight(100);
    queue->MutableLimit()->SetCpu(3);
    queue->MutableLimit()->SetMemory(CSGeneralCompactionMemoryLimit);

    queue = config.AddQueues();
    queue->SetName("queue_cs_scan_read");
    queue->SetWeight(100);
    queue->MutableLimit()->SetCpu(3);
    queue->MutableLimit()->SetMemory(CSScanMemoryLimit);

    queue = config.AddQueues();
    queue->SetName(NLocalDb::ColumnShardCompactionNormalizerQueue);
    queue->SetWeight(100);
    queue->MutableLimit()->SetCpu(3);
    queue->MutableLimit()->SetMemory(CSScanMemoryLimit);

    queue = config.AddQueues();
    queue->SetName("queue_transaction");
    queue->SetWeight(100);
    queue->MutableLimit()->SetCpu(4);

    queue = config.AddQueues();
    queue->SetName("queue_background_compaction");
    queue->SetWeight(10);
    queue->MutableLimit()->SetCpu(1);

    queue = config.AddQueues();
    queue->SetName("queue_scan");
    queue->SetWeight(100);
    queue->MutableLimit()->SetCpu(10);

    queue = config.AddQueues();
    queue->SetName("queue_backup");
    queue->SetWeight(100);
    queue->MutableLimit()->SetCpu(2);

    queue = config.AddQueues();
    queue->SetName("queue_restore");
    queue->SetWeight(100);
    queue->MutableLimit()->SetCpu(10);

    queue = config.AddQueues();
    queue->SetName(NLocalDb::KqpResourceManagerQueue);
    queue->SetWeight(30);
    queue->MutableLimit()->SetCpu(KqpRmQueueCPU);
    queue->MutableLimit()->SetMemory(KqpRmQueueMemory);

    queue = config.AddQueues();
    queue->SetName("queue_build_index");
    queue->SetWeight(100);
    queue->SetStrictMemoryLimit(true);
    queue->MutableLimit()->SetCpu(10);
    queue->MutableLimit()->SetMemory(448_MB);

    queue = config.AddQueues();
    queue->SetName("queue_ttl");
    queue->SetWeight(100);
    queue->MutableLimit()->SetCpu(2);

    queue = config.AddQueues();
    queue->SetName("queue_datashard_build_stats");
    queue->SetWeight(100);
    queue->MutableLimit()->SetCpu(1);

    queue = config.AddQueues();
    queue->SetName("queue_cdc_initial_scan");
    queue->SetWeight(100);
    queue->MutableLimit()->SetCpu(2);

    queue = config.AddQueues();
    queue->SetName("queue_statistics_scan");
    queue->SetWeight(100);
    queue->MutableLimit()->SetCpu(1);

    queue = config.AddQueues();
    queue->SetName("queue_system_tablet_backup");
    queue->SetWeight(100);
    queue->MutableLimit()->SetCpu(1);

    auto task = config.AddTasks();
    task->SetName(NLocalDb::UnknownTaskName);
    task->SetQueueName(NLocalDb::DefaultQueueName);
    task->SetDefaultDuration(TDuration::Minutes(1).GetValue());

    task = config.AddTasks();
    task->SetName(NLocalDb::LegacyQueueIdToTaskName(0));
    task->SetQueueName("queue_compaction_gen0");
    task->SetDefaultDuration(TDuration::Seconds(10).GetValue());

    task = config.AddTasks();
    task->SetName(NLocalDb::LegacyQueueIdToTaskName(1));
    task->SetQueueName("queue_compaction_gen1");
    task->SetDefaultDuration(TDuration::Seconds(30).GetValue());

    task = config.AddTasks();
    task->SetName(NLocalDb::LegacyQueueIdToTaskName(2));
    task->SetQueueName("queue_compaction_gen2");
    task->SetDefaultDuration(TDuration::Minutes(2).GetValue());

    task = config.AddTasks();
    task->SetName(NLocalDb::LegacyQueueIdToTaskName(3));
    task->SetQueueName("queue_compaction_gen3");
    task->SetDefaultDuration(TDuration::Minutes(10).GetValue());

    task = config.AddTasks();
    task->SetName("compaction_borrowed");
    task->SetQueueName("queue_compaction_borrowed");
    task->SetDefaultDuration(TDuration::Minutes(10).GetValue());

    task = config.AddTasks();
    task->SetName("CS::TTL");
    task->SetQueueName(NLocalDb::ColumnShardCompactionTtlQueue);
    task->SetDefaultDuration(TDuration::Minutes(10).GetValue());

    task = config.AddTasks();
    task->SetName("CS::INDEXATION");
    task->SetQueueName(NLocalDb::ColumnShardCompactionIndexationQueue);
    task->SetDefaultDuration(TDuration::Minutes(10).GetValue());

    task = config.AddTasks();
    task->SetName("CS::GENERAL");
    task->SetQueueName(NLocalDb::ColumnShardCompactionGeneralQueue);
    task->SetDefaultDuration(TDuration::Minutes(10).GetValue());

    task = config.AddTasks();
    task->SetName("CS::SCAN_READ");
    task->SetQueueName("queue_cs_scan_read");
    task->SetDefaultDuration(TDuration::Minutes(10).GetValue());

    task = config.AddTasks();
    task->SetName("CS::NORMALIZER");
    task->SetQueueName(NLocalDb::ColumnShardCompactionNormalizerQueue);
    task->SetDefaultDuration(TDuration::Minutes(10).GetValue());

    task = config.AddTasks();
    task->SetName(NLocalDb::TransactionTaskName);
    task->SetQueueName("queue_transaction");
    task->SetDefaultDuration(TDuration::Minutes(10).GetValue());

    task = config.AddTasks();
    task->SetName("background_compaction");
    task->SetQueueName("queue_background_compaction");
    task->SetDefaultDuration(TDuration::Minutes(1).GetValue());

    task = config.AddTasks();
    task->SetName("background_compaction_gen0");
    task->SetQueueName("queue_background_compaction");
    task->SetDefaultDuration(TDuration::Seconds(10).GetValue());

    task = config.AddTasks();
    task->SetName("background_compaction_gen1");
    task->SetQueueName("queue_background_compaction");
    task->SetDefaultDuration(TDuration::Seconds(20).GetValue());

    task = config.AddTasks();
    task->SetName("background_compaction_gen2");
    task->SetQueueName("queue_background_compaction");
    task->SetDefaultDuration(TDuration::Minutes(1).GetValue());

    task = config.AddTasks();
    task->SetName("background_compaction_gen3");
    task->SetQueueName("queue_background_compaction");
    task->SetDefaultDuration(TDuration::Minutes(5).GetValue());

    task = config.AddTasks();
    task->SetName(NLocalDb::ScanTaskName);
    task->SetQueueName("queue_scan");
    task->SetDefaultDuration(TDuration::Minutes(5).GetValue());

    task = config.AddTasks();
    task->SetName("backup");
    task->SetQueueName("queue_backup");
    task->SetDefaultDuration(TDuration::Minutes(5).GetValue());

    task = config.AddTasks();
    task->SetName("restore");
    task->SetQueueName("queue_restore");
    task->SetDefaultDuration(TDuration::Minutes(5).GetValue());

    task = config.AddTasks();
    task->SetName(NLocalDb::KqpResourceManagerTaskName);
    task->SetQueueName(NLocalDb::KqpResourceManagerQueue);
    task->SetDefaultDuration(TDuration::Minutes(10).GetValue());

    task = config.AddTasks();
    task->SetName("build_index");
    task->SetQueueName("queue_build_index");
    task->SetDefaultDuration(TDuration::Minutes(10).GetValue());

    task = config.AddTasks();
    task->SetName("ttl");
    task->SetQueueName("queue_ttl");
    task->SetDefaultDuration(TDuration::Minutes(5).GetValue());

    task = config.AddTasks();
    task->SetName("datashard_build_stats");
    task->SetQueueName("queue_datashard_build_stats");
    task->SetDefaultDuration(TDuration::Seconds(5).GetValue());

    task = config.AddTasks();
    task->SetName("cdc_initial_scan");
    task->SetQueueName("queue_cdc_initial_scan");
    task->SetDefaultDuration(TDuration::Minutes(10).GetValue());

    task = config.AddTasks();
    task->SetName("statistics_scan");
    task->SetQueueName("queue_statistics_scan");
    task->SetDefaultDuration(TDuration::Minutes(10).GetValue());

    task = config.AddTasks();
    task->SetName("system_tablet_backup");
    task->SetQueueName("queue_system_tablet_backup");
    task->SetDefaultDuration(TDuration::Minutes(1).GetValue());

    config.MutableResourceLimit()->SetCpu(TotalCPU);
    config.MutableResourceLimit()->SetMemory(TotalMemory);

    return config;
}

void MergeConfigResources(
        NKikimrResourceBroker::TResources &dst,
        const NKikimrResourceBroker::TResources &src)
{
    // Check if src contains old-style settings
    for (size_t index = 0; index < src.ResourceSize(); ++index) {
        auto value = src.GetResource(index);
        switch (index) {
            case NKikimrResourceBroker::CPU:
                dst.SetCpu(value);
                break;
            case NKikimrResourceBroker::MEMORY:
                dst.SetMemory(value);
                break;
        }
        if (index < dst.ResourceSize()) {
            // Make sure legacy settings are also updated (if they already exist)
            dst.SetResource(index, value);
        }
    }

    // Apply new style cpu settings
    if (src.HasCpu()) {
        dst.SetCpu(src.GetCpu());
        if (dst.ResourceSize() > NKikimrResourceBroker::CPU) {
            // Make sure legacy settings are also updated (if they already exist)
            dst.SetResource(NKikimrResourceBroker::CPU, src.GetCpu());
        }
    }

    // Apply new style memory settings
    if (src.HasMemory()) {
        dst.SetMemory(src.GetMemory());
        if (dst.ResourceSize() > NKikimrResourceBroker::MEMORY) {
            // Make sure legacy settings are also updated (if they already exist)
            dst.SetResource(NKikimrResourceBroker::MEMORY, src.GetMemory());
        }
    }
}

void MergeConfigUpdates(
        NKikimrResourceBroker::TResourceBrokerConfig &config,
        const NKikimrResourceBroker::TResourceBrokerConfig &updates)
{
    THashMap<TString, size_t> queueToIndex;
    for (size_t index = 0; index < config.QueuesSize(); ++index) {
        queueToIndex.emplace(config.GetQueues(index).GetName(), index);
    }
    auto getQueue = [&](const TString &name) -> NKikimrResourceBroker::TQueueConfig& {
        auto it = queueToIndex.find(name);
        if (it != queueToIndex.end()) {
            return *config.MutableQueues(it->second);
        }
        size_t index = config.QueuesSize();
        auto &queue = *config.AddQueues();
        queue.SetName(name);
        queueToIndex.emplace(name, index);
        return queue;
    };

    for (const auto &src : updates.GetQueues()) {
        auto &dst = getQueue(src.GetName());

        if (src.HasWeight()) {
            dst.SetWeight(src.GetWeight());
        }
        if (src.HasStrictMemoryLimit()) {
            dst.SetStrictMemoryLimit(src.GetStrictMemoryLimit());
        }

        if (src.HasLimit()) {
            MergeConfigResources(*dst.MutableLimit(), src.GetLimit());
        }
    }

    THashMap<TString, size_t> taskToIndex;
    for (size_t index = 0; index < config.TasksSize(); ++index) {
        taskToIndex.emplace(config.GetTasks(index).GetName(), index);
    }
    auto getTask = [&](const TString &name) -> NKikimrResourceBroker::TTaskConfig& {
        auto it = taskToIndex.find(name);
        if (it != taskToIndex.end()) {
            return *config.MutableTasks(it->second);
        }
        size_t index = config.TasksSize();
        auto &task = *config.AddTasks();
        task.SetName(name);
        taskToIndex.emplace(name, index);
        return task;
    };

    for (const auto &src : updates.GetTasks()) {
        auto &dst = getTask(src.GetName());

        if (src.HasQueueName()) {
            dst.SetQueueName(src.GetQueueName());
        }

        if (src.HasDefaultDuration()) {
            dst.SetDefaultDuration(src.GetDefaultDuration());
        }
    }

    if (updates.HasResourceLimit()) {
        MergeConfigResources(*config.MutableResourceLimit(), updates.GetResourceLimit());
    }
}


IActor* CreateResourceBrokerActor(const NKikimrResourceBroker::TResourceBrokerConfig &config,
                                  const ::NMonitoring::TDynamicCounterPtr &counters)
{
    return new TResourceBrokerActor(config, counters);
}


} // NResourceBroker
} // NKikimr

Y_DECLARE_OUT_SPEC(, NKikimr::NResourceBroker::TEvResourceBroker::TStatus::ECode, stream, value) {
    switch (value) {
    case NKikimr::NResourceBroker::TEvResourceBroker::TStatus::ALREADY_EXISTS:
        stream << "ALREADY_EXISTS";
        break;
    case NKikimr::NResourceBroker::TEvResourceBroker::TStatus::UNKNOWN_TASK:
        stream << "UNKNOWN_TASK";
        break;
    case NKikimr::NResourceBroker::TEvResourceBroker::TStatus::TASK_IN_FLY:
        stream << "TASK_IN_FLY";
        break;
    case NKikimr::NResourceBroker::TEvResourceBroker::TStatus::TASK_IN_QUEUE:
        stream << "TASK_IN_QUEUE";
        break;
    case NKikimr::NResourceBroker::TEvResourceBroker::TStatus::MEMORY_LIMIT_EXCEEDED:
        stream << "MEMORY_LIMIT_EXCEEDED";
        break;
    default:
        stream << "<UNKNOWN_CODE>";
    }
}
