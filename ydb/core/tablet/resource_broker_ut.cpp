#include "resource_broker_impl.h"

#include <ydb/core/testlib/actors/block_events.h>
#include <ydb/core/testlib/tablet_helpers.h>
#include <ydb/library/testlib/helpers.h>

#include <library/cpp/testing/unittest/registar.h>

#ifndef NDEBUG
const bool ENABLE_DETAILED_RESOURCE_BROKER_LOG = true;
#else
const bool ENABLE_DETAILED_RESOURCE_BROKER_LOG = false;
#endif

namespace NKikimr {

using namespace NKikimrResourceBroker;
using namespace NResourceBroker;

static void SetupLogging(TTestActorRuntime& runtime)
{
    NActors::NLog::EPriority priority = ENABLE_DETAILED_RESOURCE_BROKER_LOG ? NLog::PRI_DEBUG : NLog::PRI_ERROR;
    runtime.SetLogPriority(NKikimrServices::RESOURCE_BROKER, priority);
}

static NKikimrResourceBroker::TResourceBrokerConfig MakeTestConfig()
{
    NKikimrResourceBroker::TResourceBrokerConfig config;

    auto queue = config.AddQueues();
    queue->SetName("queue_default");
    queue->SetWeight(5);
    queue->MutableLimit()->AddResource(400);

    queue = config.AddQueues();
    queue->SetName("queue_compaction0");
    queue->SetWeight(10);
    queue->MutableLimit()->AddResource(400);

    queue = config.AddQueues();
    queue->SetName("queue_compaction1");
    queue->SetWeight(20);
    queue->MutableLimit()->AddResource(400);

    queue = config.AddQueues();
    queue->SetName("queue_scan");
    queue->SetWeight(20);
    queue->MutableLimit()->AddResource(400);

    auto task = config.AddTasks();
    task->SetName("unknown");
    task->SetQueueName("queue_default");
    task->SetDefaultDuration(TDuration::Seconds(5).GetValue());

    task = config.AddTasks();
    task->SetName("compaction0");
    task->SetQueueName("queue_compaction0");
    task->SetDefaultDuration(TDuration::Seconds(10).GetValue());

    task = config.AddTasks();
    task->SetName("compaction1");
    task->SetQueueName("queue_compaction1");
    task->SetDefaultDuration(TDuration::Seconds(20).GetValue());

    task = config.AddTasks();
    task->SetName("scan");
    task->SetQueueName("queue_scan");
    task->SetDefaultDuration(TDuration::Seconds(20).GetValue());

    config.MutableResourceLimit()->AddResource(500);
    config.MutableResourceLimit()->AddResource(500);

    return config;
}

static void WaitForBootstrap(TTestActorRuntime &runtime)
{
    TDispatchOptions options;
    options.FinalEvents.emplace_back(TEvents::TSystem::Bootstrap, 1);
    UNIT_ASSERT(runtime.DispatchEvents(options));
}

static void SubmitTask(TTestActorRuntime &runtime, TActorId broker, TActorId sender,
           ui64 id, ui64 cpu, ui64 memory, const TString &type,
           ui32 priority, TIntrusivePtr<TThrRefBase> cookie = nullptr)
{
    TAutoPtr<TEvResourceBroker::TEvSubmitTask> event
        = new TEvResourceBroker::TEvSubmitTask(id,
                                               "task-" + ToString(id),
                                               {{cpu, memory}},
                                               type,
                                               priority,
                                               cookie);
    runtime.Send(new IEventHandle(broker, sender, event.Release()));
}

static void UpdateTask(TTestActorRuntime &runtime, TActorId broker, TActorId sender,
           ui64 id, ui64 cpu, ui64 memory, ui32 priority, const TString &type,
           bool resubmit = false)
{
    TAutoPtr<TEvResourceBroker::TEvUpdateTask> event
        = new TEvResourceBroker::TEvUpdateTask(id,
                                               {{cpu, memory}},
                                               type, priority, resubmit);

    runtime.Send(new IEventHandle(broker, sender, event.Release()));
}

static void UpdateTaskCookie(TTestActorRuntime &runtime, TActorId broker, TActorId sender,
                 ui64 id, TIntrusivePtr<TThrRefBase> cookie)
{
    TAutoPtr<TEvResourceBroker::TEvUpdateTaskCookie> event
        = new TEvResourceBroker::TEvUpdateTaskCookie(id, cookie);

    runtime.Send(new IEventHandle(broker, sender, event.Release()));
}

static void RemoveTask(TTestActorRuntime &runtime, TActorId broker, TActorId sender, ui64 id)
{
    TAutoPtr<TEvResourceBroker::TEvRemoveTask> event
        = new TEvResourceBroker::TEvRemoveTask(id);

    runtime.Send(new IEventHandle(broker, sender, event.Release()));
}

static void FinishTask(TTestActorRuntime &runtime, TActorId broker, TActorId sender, ui64 id)
{
    TAutoPtr<TEvResourceBroker::TEvFinishTask> event
        = new TEvResourceBroker::TEvFinishTask(id);

    runtime.Send(new IEventHandle(broker, sender, event.Release()));
}

static ui64
WaitForResourceAllocation(TTestActorRuntime &runtime, ui64 id,
                          TIntrusivePtr<TThrRefBase> cookie = nullptr)
{
    TAutoPtr<IEventHandle> handle;
    auto reply = runtime.GrabEdgeEventRethrow<TEvResourceBroker::TEvResourceAllocated>(handle);
    if (id)
        UNIT_ASSERT_VALUES_EQUAL(reply->TaskId, id);
    UNIT_ASSERT_VALUES_EQUAL(reply->Cookie, cookie);
    return reply->TaskId;
}

static void WaitForError(TTestActorRuntime &runtime, ui64 id, TEvResourceBroker::TStatus::ECode code,
             TIntrusivePtr<TThrRefBase> cookie = nullptr)
{
    TAutoPtr<IEventHandle> handle;
    auto reply = runtime.GrabEdgeEventRethrow<TEvResourceBroker::TEvTaskOperationError>(handle);
    UNIT_ASSERT_VALUES_EQUAL(reply->TaskId, id);
    UNIT_ASSERT_VALUES_EQUAL(reply->Status.Code, code);
    UNIT_ASSERT_VALUES_EQUAL(reply->Cookie, cookie);
}

static void CheckCounters(::NMonitoring::TDynamicCounterPtr counters, const TString &group, const TString &name,
              ui64 cpu, ui64 memory, ui64 finished, ui64 enqueued, ui64 infly)
{
    auto g = counters->GetSubgroup(group, name);
    UNIT_ASSERT_VALUES_EQUAL(g->GetCounter("CPUConsumption")->Val(), cpu);
    UNIT_ASSERT_VALUES_EQUAL(g->GetCounter("MemoryConsumption")->Val(), memory);
    UNIT_ASSERT_VALUES_EQUAL(g->GetCounter("FinishedTasks")->Val(), finished);
    UNIT_ASSERT_VALUES_EQUAL(g->GetCounter("EnqueuedTasks")->Val(), enqueued);
    UNIT_ASSERT_VALUES_EQUAL(g->GetCounter("InFlyTasks")->Val(), infly);
}

static void CheckConfigure(TTestActorRuntime &runtime, TActorId broker, TActorId sender,
                           const NKikimrResourceBroker::TResourceBrokerConfig &config,
                           bool success)
{
    TAutoPtr<TEvResourceBroker::TEvConfigure> event = new TEvResourceBroker::TEvConfigure;
    event->Record.CopyFrom(config);
    runtime.Send(new IEventHandle(broker, sender, event.Release()));

    TAutoPtr<IEventHandle> handle;
    auto reply = runtime.GrabEdgeEventRethrow<TEvResourceBroker::TEvConfigureResult>(handle);
    auto &rec = reply->Record;

    UNIT_ASSERT_VALUES_EQUAL((int)rec.GetSuccess(), (int)success);
}

static void SubmitOwnedTask(TTestActorRuntime &runtime, TActorId broker, TActorId sender,
           ui64 id, ui64 cpu, const TString &type, ui64 tabletId, ui32 followerId = 0)
{
    auto event = MakeHolder<TEvResourceBroker::TEvSubmitTask>(id,
                                                              "task-" + ToString(id),
                                                              TResourceValues{{cpu, 0}},
                                                              type,
                                                              5,
                                                              nullptr);
    event->SetOwner(tabletId, followerId);
    runtime.Send(new IEventHandle(broker, sender, event.Release()));
}

static THashMap<TString, TEvResourceBroker::TQueueUsage> GetQueueUsage(TTestActorRuntime &runtime, TActorId broker, TActorId sender)
{
    runtime.Send(new IEventHandle(broker, sender, new TEvResourceBroker::TEvQueueUsageRequest));
    auto answer = runtime.GrabEdgeEvent<TEvResourceBroker::TEvQueueUsageResponse>(sender);
    THashMap<TString, TEvResourceBroker::TQueueUsage> result;
    for (auto &queue : answer->Get()->Queues) {
        result[queue.Name] = queue;
    }
    return result;
}

// Formats usage as sorted "tablet.follower:waiting/running" entries.
static TString FormatTabletUsage(const TEvResourceBroker::TQueueUsage &usage)
{
    TMap<std::pair<ui64, ui32>, std::pair<ui64, ui64>> sorted;
    for (const auto &tablet : usage.Tablets) {
        sorted[{tablet.TabletId, tablet.FollowerId}] = {tablet.Waiting, tablet.Running};
    }
    TStringBuilder result;
    for (const auto &[key, value] : sorted) {
        if (!result.empty())
            result << " ";
        result << key.first << "." << key.second << ":" << value.first << "/" << value.second;
    }
    return result;
}

static TIntrusivePtr<IResourceBroker> GetInstantResourceBroker(TTestActorRuntime &runtime, TActorId broker, TActorId sender,
                                                               bool viaActorSystem = false) {
    runtime.Send(new IEventHandle(broker, sender, new TEvResourceBroker::TEvResourceBrokerRequest), 0, viaActorSystem);
    auto answer = runtime.GrabEdgeEvent<TEvResourceBroker::TEvResourceBrokerResponse>(sender);
    return answer->Get()->ResourceBroker;
}

Y_UNIT_TEST_SUITE(TResourceBroker) {

    Y_UNIT_TEST(StrictMemoryRejectsOversizeAndWaitsForAvailableMemory) {
        TTestBasicRuntime runtime;
        SetupTabletServices(runtime);
        auto sender = runtime.AllocateEdgeActor();
        auto config = MakeTestConfig();
        auto* queue = config.MutableQueues(3);
        queue->SetStrictMemoryLimit(true);
        queue->MutableLimit()->SetMemory(100);
        auto counters = MakeIntrusive<::NMonitoring::TDynamicCounters>();
        auto broker = runtime.Register(CreateResourceBrokerActor(config, counters));
        WaitForBootstrap(runtime);
        SubmitTask(runtime, broker, sender, 1, 1, 101, "scan", 5);
        WaitForError(runtime, 1, TEvResourceBroker::TStatus::MEMORY_LIMIT_EXCEEDED);
        SubmitTask(runtime, broker, sender, 2, 1, 60, "scan", 5);
        WaitForResourceAllocation(runtime, 2);
        SubmitTask(runtime, broker, sender, 3, 1, 60, "scan", 5);
        // This round trip ensures task 3 was processed without granting it.
        GetInstantResourceBroker(runtime, broker, sender);
        CheckCounters(counters, "queue", "queue_scan", 1, 60, 0, 1, 1);
        FinishTask(runtime, broker, sender, 2);
        WaitForResourceAllocation(runtime, 3);
        FinishTask(runtime, broker, sender, 3);
        GetInstantResourceBroker(runtime, broker, sender);
        CheckCounters(counters, "queue", "queue_scan", 0, 0, 2, 0, 0);
        queue->MutableLimit()->SetMemory(1000);
        CheckConfigure(runtime, broker, sender, config, true);
        SubmitTask(runtime, broker, sender, 4, 1, 501, "scan", 5);
        WaitForError(runtime, 4, TEvResourceBroker::TStatus::MEMORY_LIMIT_EXCEEDED);
        SubmitTask(runtime, broker, sender, 5, 1, 400, "unknown", 5);
        WaitForResourceAllocation(runtime, 5);
        SubmitTask(runtime, broker, sender, 6, 1, 200, "scan", 5);
        GetInstantResourceBroker(runtime, broker, sender);
        CheckCounters(counters, "queue", "queue_scan", 0, 0, 2, 1, 0);
        FinishTask(runtime, broker, sender, 5);
        WaitForResourceAllocation(runtime, 6);
        FinishTask(runtime, broker, sender, 6);
    }

    Y_UNIT_TEST(StrictMemoryUpdateRejectsOversizeWithoutChangingTask) {
        for (const bool resubmit : {false, true}) {
            TTestBasicRuntime runtime;
            SetupTabletServices(runtime);
            const auto sender = runtime.AllocateEdgeActor();
            auto config = MakeTestConfig();
            auto* queue = config.MutableQueues(3);
            queue->SetStrictMemoryLimit(true);
            queue->MutableLimit()->SetMemory(100);
            auto counters = MakeIntrusive<::NMonitoring::TDynamicCounters>();
            const auto broker = runtime.Register(CreateResourceBrokerActor(config, counters));
            WaitForBootstrap(runtime);
            auto cookie = MakeIntrusive<TThrRefBase>();
            if (!resubmit) {
                SubmitTask(runtime, broker, sender, 2, 1, 100, "scan", 5);
                WaitForResourceAllocation(runtime, 2);
            }
            SubmitTask(runtime, broker, sender, 1, 1, 40, "scan", 5, cookie);
            if (resubmit) {
                WaitForResourceAllocation(runtime, 1, cookie);
                UpdateTask(runtime, broker, sender, 1, 0, 0, 5, "scan");
            }
            GetInstantResourceBroker(runtime, broker, sender);
            queue->MutableLimit()->SetMemory(40);
            CheckConfigure(runtime, broker, sender, config, true);
            UpdateTask(runtime, broker, sender, 1, 1, 80, 5, "scan", resubmit);
            TAutoPtr<IEventHandle> handle;
            const auto* rejected = runtime.GrabEdgeEventRethrow<TEvResourceBroker::TEvTaskOperationError>(handle);
            UNIT_ASSERT_VALUES_EQUAL(rejected->TaskId, 1);
            UNIT_ASSERT_VALUES_EQUAL(rejected->Status.Code, TEvResourceBroker::TStatus::MEMORY_LIMIT_EXCEEDED);
            UNIT_ASSERT_VALUES_EQUAL(rejected->Cookie, cookie);
            UNIT_ASSERT(rejected->Status.MemoryLimit);
            UNIT_ASSERT_VALUES_EQUAL(*rejected->Status.MemoryLimit, 40);
            CheckCounters(counters, "queue", "queue_scan", resubmit ? 0 : 1, resubmit ? 0 : 100, 0, resubmit ? 0 : 1, 1);
            if (resubmit) {
                // An existing payload must remain accounted even above the new limit.
                UpdateTask(runtime, broker, sender, 1, 0, 60, 5, "scan");
                GetInstantResourceBroker(runtime, broker, sender);
                CheckCounters(counters, "queue", "queue_scan", 0, 60, 0, 0, 1);
            }
            // Rejection preserves the original task and cookie for a smaller retry.
            UpdateTask(runtime, broker, sender, 1, 1, 20, 5, "scan", resubmit);
            if (!resubmit) {
                FinishTask(runtime, broker, sender, 2);
            }
            WaitForResourceAllocation(runtime, 1, cookie);
            FinishTask(runtime, broker, sender, 1);
            GetInstantResourceBroker(runtime, broker, sender);
            CheckCounters(counters, "queue", "queue_scan", 0, 0, resubmit ? 1 : 2, 0, 0);
        }
    }

    Y_UNIT_TEST(StrictMemoryWaitPreservesFairnessAcrossQueues) {
        TTestBasicRuntime runtime;
        SetupTabletServices(runtime);
        auto sender = runtime.AllocateEdgeActor();
        auto config = MakeTestConfig();
        auto* queue = config.MutableQueues(3);
        queue->SetStrictMemoryLimit(true);
        queue->SetWeight(100);
        queue->MutableLimit()->SetMemory(500);
        auto counters = MakeIntrusive<::NMonitoring::TDynamicCounters>();
        auto broker = runtime.Register(CreateResourceBrokerActor(config, counters));
        WaitForBootstrap(runtime);
        SubmitTask(runtime, broker, sender, 1, 1, 400, "unknown", 5);
        WaitForResourceAllocation(runtime, 1);
        SubmitTask(runtime, broker, sender, 2, 1, 200, "scan", 5);
        SubmitTask(runtime, broker, sender, 3, 1, 50, "compaction0", 5);
        // A task that needs only CPU can still run while memory accumulates.
        SubmitTask(runtime, broker, sender, 4, 1, 0, "compaction1", 5);
        WaitForResourceAllocation(runtime, 4);
        GetInstantResourceBroker(runtime, broker, sender);
        CheckCounters(counters, "queue", "queue_scan", 0, 0, 0, 1, 0);
        CheckCounters(counters, "queue", "queue_compaction0", 0, 0, 0, 1, 0);
        FinishTask(runtime, broker, sender, 1);
        WaitForResourceAllocation(runtime, 2);
        WaitForResourceAllocation(runtime, 3);
        for (ui64 id : {2, 3, 4}) {
            FinishTask(runtime, broker, sender, id);
        }
    }

    Y_UNIT_TEST(StrictQueueLimitReductionRejectsOversizedTaskAndUnblocksNextTask) {
        TTestBasicRuntime runtime;
        SetupTabletServices(runtime);
        const auto sender = runtime.AllocateEdgeActor();
        auto config = MakeTestConfig();
        auto* queue = config.MutableQueues(3);
        queue->SetStrictMemoryLimit(true);
        queue->MutableLimit()->SetMemory(100);
        auto counters = MakeIntrusive<::NMonitoring::TDynamicCounters>();
        const auto broker = runtime.Register(CreateResourceBrokerActor(config, counters));
        WaitForBootstrap(runtime);

        SubmitTask(runtime, broker, sender, 1, 1, 100, "scan", 5);
        WaitForResourceAllocation(runtime, 1);
        const auto cookie = MakeIntrusive<TThrRefBase>();
        SubmitTask(runtime, broker, sender, 2, 1, 80, "scan", 5, cookie);
        SubmitTask(runtime, broker, sender, 3, 1, 40, "scan", 10);
        GetInstantResourceBroker(runtime, broker, sender);
        CheckCounters(counters, "queue", "queue_scan", 1, 100, 0, 2, 1);

        queue->MutableLimit()->SetMemory(40);
        CheckConfigure(runtime, broker, sender, config, true);
        TAutoPtr<IEventHandle> handle;
        const auto* rejected = runtime.GrabEdgeEventRethrow<TEvResourceBroker::TEvTaskOperationError>(handle);
        UNIT_ASSERT_VALUES_EQUAL(rejected->TaskId, 2);
        UNIT_ASSERT_VALUES_EQUAL(rejected->Cookie, cookie);
        UNIT_ASSERT_VALUES_EQUAL(rejected->Status.Code, TEvResourceBroker::TStatus::MEMORY_LIMIT_EXCEEDED);
        UNIT_ASSERT(rejected->Status.MemoryLimit);
        UNIT_ASSERT_VALUES_EQUAL(*rejected->Status.MemoryLimit, 40);
        CheckCounters(counters, "queue", "queue_scan", 1, 100, 0, 1, 1);

        FinishTask(runtime, broker, sender, 1);
        WaitForResourceAllocation(runtime, 3);
        FinishTask(runtime, broker, sender, 3);
        SubmitTask(runtime, broker, sender, 2, 1, 40, "scan", 5, cookie);
        WaitForResourceAllocation(runtime, 2, cookie);
        FinishTask(runtime, broker, sender, 2);
        GetInstantResourceBroker(runtime, broker, sender);
        CheckCounters(counters, "queue", "queue_scan", 0, 0, 3, 0, 0);
    }

    Y_UNIT_TEST(StrictTaskAboveReducedGlobalCapacityDoesNotBlockOtherQueues) {
        TTestBasicRuntime runtime;
        SetupTabletServices(runtime);
        auto sender = runtime.AllocateEdgeActor();
        auto config = MakeTestConfig();
        auto* queue = config.MutableQueues(3);
        queue->SetStrictMemoryLimit(true);
        queue->SetWeight(100);
        queue->MutableLimit()->SetMemory(500);
        auto counters = MakeIntrusive<::NMonitoring::TDynamicCounters>();
        auto broker = runtime.Register(CreateResourceBrokerActor(config, counters));
        WaitForBootstrap(runtime);
        SubmitTask(runtime, broker, sender, 1, 1, 400, "unknown", 5);
        WaitForResourceAllocation(runtime, 1);
        SubmitTask(runtime, broker, sender, 2, 1, 200, "scan", 5);
        config.MutableResourceLimit()->SetMemory(100);
        CheckConfigure(runtime, broker, sender, config, true);
        WaitForError(runtime, 2, TEvResourceBroker::TStatus::MEMORY_LIMIT_EXCEEDED);
        SubmitTask(runtime, broker, sender, 3, 1, 50, "compaction0", 5);
        FinishTask(runtime, broker, sender, 1);
        WaitForResourceAllocation(runtime, 3);
        GetInstantResourceBroker(runtime, broker, sender);
        CheckCounters(counters, "queue", "queue_scan", 0, 0, 0, 0, 0);
        FinishTask(runtime, broker, sender, 3);
    }

    Y_UNIT_TEST(LegacyScansBypassMemoryBlockedTaskInStrictQueue) {
        TTestBasicRuntime runtime;
        SetupTabletServices(runtime);
        auto sender = runtime.AllocateEdgeActor();
        auto config = MakeTestConfig();
        auto* queue = config.MutableQueues(3);
        queue->SetStrictMemoryLimit(true);
        queue->MutableLimit()->SetMemory(100);
        queue->MutableLimit()->SetCpu(4);
        auto counters = MakeIntrusive<::NMonitoring::TDynamicCounters>();
        auto broker = runtime.Register(CreateResourceBrokerActor(config, counters));
        WaitForBootstrap(runtime);
        SubmitTask(runtime, broker, sender, 1, 1, 60, "scan", 5);
        WaitForResourceAllocation(runtime, 1);
        SubmitTask(runtime, broker, sender, 2, 1, 60, "scan", 5);
        SubmitTask(runtime, broker, sender, 3, 1, 0, "scan", 10);
        SubmitTask(runtime, broker, sender, 4, 1, 0, "scan", 11);
        GetInstantResourceBroker(runtime, broker, sender);
        CheckCounters(counters, "queue", "queue_scan", 3, 60, 0, 1, 3);
        WaitForResourceAllocation(runtime, 3);
        WaitForResourceAllocation(runtime, 4);
        FinishTask(runtime, broker, sender, 1);
        WaitForResourceAllocation(runtime, 2);
        for (ui64 id : {2, 3, 4}) {
            FinishTask(runtime, broker, sender, id);
        }
    }

    Y_UNIT_TEST(CancelledManagedSubmissionDoesNotAllocateResources) {
        TTestBasicRuntime runtime;
        SetupTabletServices(runtime);
        auto sender = runtime.AllocateEdgeActor();
        auto counters = MakeIntrusive<::NMonitoring::TDynamicCounters>();
        auto broker = runtime.Register(CreateResourceBrokerActor(MakeTestConfig(), counters));
        WaitForBootstrap(runtime);
        auto owner = std::make_shared<int>(0);
        auto event = MakeHolder<TEvResourceBroker::TEvSubmitTask>(1, "cancelled", TResourceValues{{1, 100}}, "scan", 5, nullptr);
        event->Task.KeepOnClientDeath = true;
        event->Task.OwnerLease = owner;
        owner.reset();
        runtime.Send(new IEventHandle(broker, sender, event.Release()));
        WaitForError(runtime, 1, TEvResourceBroker::TStatus::UNKNOWN_TASK);
        CheckCounters(counters, "queue", "queue_scan", 0, 0, 0, 0, 0);
    }

    Y_UNIT_TEST(ExpiredStrictHeadInAnotherQueueCannotDelayGrantPastRelease) {
        TTestBasicRuntime runtime;
        SetupTabletServices(runtime);
        const auto client = runtime.AllocateEdgeActor();
        auto config = MakeTestConfig();
        config.MutableResourceLimit()->SetCpu(100);
        config.MutableResourceLimit()->SetMemory(100);
        auto* scan = config.MutableQueues(3);
        scan->SetWeight(40);
        scan->SetStrictMemoryLimit(true);
        scan->MutableLimit()->SetMemory(100);
        auto* holdingQueue = config.AddQueues();
        holdingQueue->SetName("holding");
        holdingQueue->SetWeight(1);
        auto* holdingTask = config.AddTasks();
        holdingTask->SetName("holding");
        holdingTask->SetQueueName("holding");
        holdingTask->SetDefaultDuration(TDuration::Seconds(10).GetValue());
        const auto counters = MakeIntrusive<::NMonitoring::TDynamicCounters>();
        const auto broker = runtime.Register(CreateResourceBrokerActor(config, counters));
        WaitForBootstrap(runtime);

        SubmitTask(runtime, broker, client, 1, 100, 60, "holding", 0);
        WaitForResourceAllocation(runtime, 1);
        auto submit = MakeHolder<TEvResourceBroker::TEvSubmitTask>(2, "strict", TResourceValues{{1, 80}}, "scan", 0, nullptr);
        auto reservation = submit->MakeReservation(*runtime.GetActorSystem(0), client, broker);
        const auto lease = *submit->Task.OwnerLease;
        runtime.Send(new IEventHandle(broker, client, submit.Release()));
        SubmitTask(runtime, broker, client, 3, 1, 0, "compaction1", 0);
        SubmitTask(runtime, broker, client, 4, 99, 20, "compaction0", 0);
        SubmitTask(runtime, broker, client, 5, 99, 0, "unknown", 0);
        const auto instant = GetInstantResourceBroker(runtime, broker, client);
        CheckCounters(counters, "queue", "total", 100, 60, 0, 4, 1);

        TVector<ui64> granted;
        size_t releases = 0;
        auto filter = runtime.SetEventFilter([&](auto&, auto& event) {
            if (event->GetTypeRewrite() == TEvResourceBroker::TEvResourceAllocated::EventType) {
                auto id = event->template Get<TEvResourceBroker::TEvResourceAllocated>()->TaskId;
                granted.push_back(id);
                if (id == 3) {
                    reservation = {};
                }
            } else if (event->GetTypeRewrite() == TEvResourceBroker::TEvReleaseReservation::EventType) {
                if (event->template Get<TEvResourceBroker::TEvReleaseReservation>()->TaskId == 2) {
                    ++releases;
                }
            }
            return false;
        });
        UNIT_ASSERT(instant->ReduceTaskResourcesInstant(1, {100, 0}, client));
        UNIT_ASSERT(lease.expired());
        UNIT_ASSERT_VALUES_EQUAL(releases, 1);
        GetInstantResourceBroker(runtime, broker, client, true);
        runtime.SetEventFilter(std::move(filter));
        CheckCounters(counters, "queue", "queue_scan", 0, 0, 0, 0, 0);
        UNIT_ASSERT_VALUES_EQUAL(granted, (TVector<ui64>{3, 4}));
        CheckCounters(counters, "queue", "queue_compaction0", 99, 20, 0, 0, 1);
        CheckCounters(counters, "queue", "queue_default", 0, 0, 0, 1, 0);
    }

    Y_UNIT_TEST(QueuedManagedReservationCancelsBeforeAllocation) {
        TTestBasicRuntime runtime;
        SetupTabletServices(runtime);
        const auto sender = runtime.AllocateEdgeActor();
        auto counters = MakeIntrusive<::NMonitoring::TDynamicCounters>();
        const auto broker = runtime.Register(CreateResourceBrokerActor(MakeTestConfig(), counters));
        runtime.RegisterService(MakeResourceBrokerID(), broker);
        WaitForBootstrap(runtime);
        size_t finishes = 0, queuedGrants = 0;
        auto finish = runtime.AddObserver<TEvResourceBroker::TEvReleaseReservation>([&](const auto& event) {
            if (event->Sender == sender && event->Get()->TaskId == 2) {
                UNIT_ASSERT(event->Get()->Cancel);
                ++finishes;
            }
        });
        auto allocated = runtime.AddObserver<TEvResourceBroker::TEvResourceAllocated>([&](const auto& event) {
            if (event->GetRecipientRewrite() == sender && event->Get()->TaskId == 2) ++queuedGrants;
        });
        SubmitTask(runtime, broker, sender, 1, 400, 100, "scan", 5);
        WaitForResourceAllocation(runtime, 1);
        auto event = MakeHolder<TEvResourceBroker::TEvSubmitTask>(2, "queued-managed", TResourceValues{{400, 100}}, "scan", 5, nullptr);
        auto reservation = event->MakeReservation(*runtime.GetActorSystem(0), sender);
        const auto lease = *event->Task.OwnerLease;
        runtime.Send(new IEventHandle(broker, sender, event.Release()));
        GetInstantResourceBroker(runtime, broker, sender);
        CheckCounters(counters, "queue", "queue_scan", 400, 100, 0, 1, 1);
        UNIT_ASSERT(!lease.expired());
        UNIT_ASSERT_VALUES_EQUAL(finishes, 0u);
        reservation = {};
        runtime.WaitFor("accepted queued task cancelled", [&] { return finishes == 1; }, TDuration::Seconds(10));
        GetInstantResourceBroker(runtime, broker, sender);
        UNIT_ASSERT(lease.expired());
        CheckCounters(counters, "queue", "queue_scan", 400, 100, 0, 0, 1);
        FinishTask(runtime, broker, sender, 1);
        SubmitTask(runtime, broker, sender, 3, 400, 100, "scan", 5);
        WaitForResourceAllocation(runtime, 3);
        UNIT_ASSERT_VALUES_EQUAL(queuedGrants, 0u);
        UNIT_ASSERT_VALUES_EQUAL(finishes, 1u);
        FinishTask(runtime, broker, sender, 3);
        GetInstantResourceBroker(runtime, broker, sender);
        CheckCounters(counters, "queue", "queue_scan", 0, 0, 2, 0, 0);
    }

    Y_UNIT_TEST(ExpiredQueuedReservationDoesNotGetGrantedBeforeFinishArrives) {
        TTestBasicRuntime runtime;
        SetupTabletServices(runtime);
        const auto client = runtime.AllocateEdgeActor();
        const auto counters = MakeIntrusive<::NMonitoring::TDynamicCounters>();
        const auto broker = runtime.Register(CreateResourceBrokerActor(MakeTestConfig(), counters));
        WaitForBootstrap(runtime);

        TBlockEvents<TEvResourceBroker::TEvReleaseReservation> release(runtime, [](const auto& event) {
            return event->Get()->TaskId == 2;
        });
        size_t grants = 0;
        auto observeGrants = runtime.AddObserver<TEvResourceBroker::TEvResourceAllocated>([&](const auto& event) {
            if (event->Get()->TaskId == 2) {
                ++grants;
            }
        });
        SubmitTask(runtime, broker, client, 1, 400, 100, "scan", 0);
        WaitForResourceAllocation(runtime, 1);
        auto submit = MakeHolder<TEvResourceBroker::TEvSubmitTask>(2, "queued", TResourceValues{{400, 100}}, "scan", 0, nullptr);
        auto reservation = submit->MakeReservation(*runtime.GetActorSystem(0), client, broker);
        runtime.Send(new IEventHandle(broker, client, submit.Release()));
        SubmitTask(runtime, broker, client, 3, 400, 100, "scan", 1);
        GetInstantResourceBroker(runtime, broker, client);
        CheckCounters(counters, "queue", "queue_scan", 400, 100, 0, 2, 1);

        reservation = {};
        runtime.WaitFor("reservation finish held", [&] { return !release.empty(); }, TDuration::Seconds(10));
        FinishTask(runtime, broker, client, 1);
        GetInstantResourceBroker(runtime, broker, client);
        UNIT_ASSERT_VALUES_EQUAL(grants, 0u);
        WaitForResourceAllocation(runtime, 3);
        release.Stop().Unblock();
        GetInstantResourceBroker(runtime, broker, client, true);
        CheckCounters(counters, "queue", "queue_scan", 400, 100, 1, 0, 1);
    }

    Y_UNIT_TEST(DuplicateAndStaleReservationsCannotFinishAnotherSubmission) {
        TTestBasicRuntime runtime;
        SetupTabletServices(runtime);
        const auto client = runtime.AllocateEdgeActor();
        const auto counters = MakeIntrusive<::NMonitoring::TDynamicCounters>();
        const auto broker = runtime.Register(CreateResourceBrokerActor(MakeTestConfig(), counters));
        WaitForBootstrap(runtime);
        TBlockEvents<TEvResourceBroker::TEvReleaseReservation> releases(runtime);
        const auto submit = [&] {
            auto event = MakeHolder<TEvResourceBroker::TEvSubmitTask>(1, "managed", TResourceValues{{400, 100}}, "scan", 0, nullptr);
            auto reservation = event->MakeReservation(*runtime.GetActorSystem(0), client, broker);
            runtime.Send(new IEventHandle(broker, client, event.Release()));
            return reservation;
        };
        auto first = submit();
        WaitForResourceAllocation(runtime, 1);
        auto duplicate = submit();
        WaitForError(runtime, 1, TEvResourceBroker::TStatus::ALREADY_EXISTS);
        duplicate = {};
        runtime.WaitFor("duplicate finish held", [&] { return !releases.empty(); }, TDuration::Seconds(10));
        releases.Unblock();
        GetInstantResourceBroker(runtime, broker, client, true);
        CheckCounters(counters, "queue", "queue_scan", 400, 100, 0, 0, 1);

        FinishTask(runtime, broker, client, 1);
        auto replacement = submit();
        WaitForResourceAllocation(runtime, 1);
        first = {};
        runtime.WaitFor("stale finish held", [&] { return !releases.empty(); }, TDuration::Seconds(10));
        releases.Unblock();
        GetInstantResourceBroker(runtime, broker, client, true);
        CheckCounters(counters, "queue", "queue_scan", 400, 100, 1, 0, 1);

        replacement = {};
        runtime.WaitFor("replacement finish held", [&] { return !releases.empty(); }, TDuration::Seconds(10));
        releases.Unblock();
        GetInstantResourceBroker(runtime, broker, client, true);
        CheckCounters(counters, "queue", "queue_scan", 0, 0, 2, 0, 0);

        auto replacedByLegacy = submit();
        WaitForResourceAllocation(runtime, 1);
        replacedByLegacy = {};
        runtime.WaitFor("finish held before legacy replacement", [&] { return !releases.empty(); }, TDuration::Seconds(10));
        FinishTask(runtime, broker, client, 1);
        SubmitTask(runtime, broker, client, 1, 400, 100, "scan", 0);
        WaitForResourceAllocation(runtime, 1);
        releases.Stop().Unblock();
        GetInstantResourceBroker(runtime, broker, client, true);
        CheckCounters(counters, "queue", "queue_scan", 400, 100, 3, 0, 1);
    }

    Y_UNIT_TEST(SuccessfulReservationFinishesAtTheOriginalBroker) {
        TTestBasicRuntime runtime;
        SetupTabletServices(runtime);
        const auto client = runtime.AllocateEdgeActor();
        const auto otherCounters = MakeIntrusive<::NMonitoring::TDynamicCounters>();
        const auto ordinaryBroker = runtime.Register(CreateResourceBrokerActor(MakeTestConfig(), otherCounters));
        runtime.RegisterService(MakeResourceBrokerID(), ordinaryBroker);
        WaitForBootstrap(runtime);
        const auto counters = MakeIntrusive<::NMonitoring::TDynamicCounters>();
        const auto broker = runtime.Register(CreateResourceBrokerActor(MakeTestConfig(), counters));
        WaitForBootstrap(runtime);
        TBlockEvents<TEvResourceBroker::TEvReleaseReservation> finish(runtime, [](const auto& event) {
            return event->Get()->TaskId == 1;
        });

        SubmitTask(runtime, ordinaryBroker, client, 1, 400, 100, "scan", 0);
        WaitForResourceAllocation(runtime, 1);
        auto submit = MakeHolder<TEvResourceBroker::TEvSubmitTask>(1, "managed", TResourceValues{{400, 100}}, "scan", 0, nullptr);
        auto reservation = submit->MakeReservation(*runtime.GetActorSystem(0), client, broker);
        const auto lease = *submit->Task.OwnerLease;
        runtime.Send(new IEventHandle(broker, client, submit.Release()));
        WaitForResourceAllocation(runtime, 1);
        auto payload = reservation;
        reservation.MarkSuccessful();
        reservation = {};
        GetInstantResourceBroker(runtime, broker, client);
        UNIT_ASSERT(finish.empty());
        CheckCounters(counters, "queue", "queue_scan", 400, 100, 0, 0, 1);

        payload = {};
        runtime.WaitFor("successful reservation finish", [&] { return !finish.empty(); }, TDuration::Seconds(10));
        UNIT_ASSERT_VALUES_EQUAL(finish.front()->GetRecipientRewrite(), broker);
        UNIT_ASSERT(!finish.front()->Get()->Cancel);
        UNIT_ASSERT(lease.expired());
        UNIT_ASSERT(!lease.owner_before(finish.front()->Get()->OwnerLease));
        UNIT_ASSERT(!finish.front()->Get()->OwnerLease.owner_before(lease));
        finish.Stop().Unblock();
        runtime.WaitFor("original broker released the reservation", [&] {
            return counters->GetSubgroup("queue", "queue_scan")->GetCounter("InFlyTasks")->Val() == 0;
        }, TDuration::Seconds(10));
        CheckCounters(counters, "queue", "queue_scan", 0, 0, 1, 0, 0);
        CheckCounters(otherCounters, "queue", "queue_scan", 400, 100, 0, 0, 1);
    }

    Y_UNIT_TEST(ReservationCanOutliveActorSystem) {
        TResourceReservation reservation;
        std::shared_ptr<const TActorSystem::TSafeSender> sender;
        TActorId client;
        {
            TTestBasicRuntime runtime;
            SetupTabletServices(runtime);
            client = runtime.AllocateEdgeActor();
            auto& system = *runtime.GetActorSystem(0);
            sender = system.GetSafeSender();
            auto submit = MakeHolder<TEvResourceBroker::TEvSubmitTask>(1, "managed", TResourceValues{{1, 100}}, "scan", 0, nullptr);
            reservation = submit->MakeReservation(system, client);
        }
        UNIT_ASSERT(!sender->Send(std::make_unique<IEventHandle>(MakeResourceBrokerID(), client,
            new TEvResourceBroker::TEvFinishTask(1, true))));
        reservation = {};
    }

    Y_UNIT_TEST(ManagedSubmissionRejectsCookiesBeforeAdmission) {
        struct TCookie : public TThrRefBase {
            TResourceReservation Reservation;
        };

        TTestBasicRuntime runtime;
        SetupTabletServices(runtime);
        const auto client = runtime.AllocateEdgeActor();
        const auto counters = MakeIntrusive<::NMonitoring::TDynamicCounters>();
        const auto broker = runtime.Register(CreateResourceBrokerActor(MakeTestConfig(), counters));
        WaitForBootstrap(runtime);
        auto& system = *runtime.GetActorSystem(0);
        const auto instant = GetInstantResourceBroker(runtime, broker, client);

        auto cookie = MakeIntrusive<TCookie>();
        auto submit = MakeHolder<TEvResourceBroker::TEvSubmitTask>(1, "managed", TResourceValues{{1, 100}}, "scan", 0, cookie);
        UNIT_ASSERT_EXCEPTION(submit->MakeReservation(system, client, broker), yexception);

        submit->Task.Cookie.Reset();
        auto reservation = submit->MakeReservation(system, client, broker);
        cookie->Reservation = reservation;
        submit->Task.Cookie = cookie;
        UNIT_ASSERT(!instant->SubmitTaskInstant(*submit, client));
        CheckCounters(counters, "queue", "queue_scan", 0, 0, 0, 0, 0);

        runtime.Send(new IEventHandle(broker, client, submit.Release()));
        WaitForError(runtime, 1, TEvResourceBroker::TStatus::INVALID_COOKIE);
        CheckCounters(counters, "queue", "queue_scan", 0, 0, 0, 0, 0);
        reservation.Disarm();
    }

    Y_UNIT_TEST(ManagedReservationRejectsOwningCookies) {
        struct TCookie : public TThrRefBase {
            TResourceReservation Reservation;
        };

        TTestBasicRuntime runtime;
        SetupTabletServices(runtime);
        const auto client = runtime.AllocateEdgeActor();
        const auto counters = MakeIntrusive<::NMonitoring::TDynamicCounters>();
        const auto broker = runtime.Register(CreateResourceBrokerActor(MakeTestConfig(), counters));
        WaitForBootstrap(runtime);
        auto submit = MakeHolder<TEvResourceBroker::TEvSubmitTask>(1, "managed", TResourceValues{{1, 100}}, "scan", 0, nullptr);
        auto reservation = submit->MakeReservation(*runtime.GetActorSystem(0), client, broker);
        runtime.Send(new IEventHandle(broker, client, submit.Release()));
        WaitForResourceAllocation(runtime, 1);
        auto cookie = MakeIntrusive<TCookie>();
        cookie->Reservation = reservation;
        UpdateTaskCookie(runtime, broker, client, 1, cookie);
        WaitForError(runtime, 1, TEvResourceBroker::TStatus::INVALID_COOKIE);
        reservation = {};
        cookie.Reset();
        runtime.WaitFor("cookie could not keep the task alive", [&] {
            return counters->GetSubgroup("queue", "queue_scan")->GetCounter("InFlyTasks")->Val() == 0;
        }, TDuration::Seconds(10));
        CheckCounters(counters, "queue", "queue_scan", 0, 0, 1, 0, 0);
    }

    Y_UNIT_TEST(ManagedReservationSurvivesClientDeathAndQueuedCancel) {
        TTestBasicRuntime runtime;
        SetupTabletServices(runtime);
        auto sender = runtime.AllocateEdgeActor();
        auto counters = MakeIntrusive<::NMonitoring::TDynamicCounters>();
        auto broker = runtime.Register(CreateResourceBrokerActor(MakeTestConfig(), counters));
        runtime.RegisterService(MakeResourceBrokerID(), broker);
        WaitForBootstrap(runtime);
        auto submit = [&](ui64 id) {
            auto event = MakeHolder<TEvResourceBroker::TEvSubmitTask>(id, "managed", TResourceValues{{400, 100}}, "scan", 5, nullptr);
            auto reservation = event->MakeReservation(*runtime.GetActorSystem(0), sender);
            runtime.Send(new IEventHandle(broker, sender, event.Release()));
            return reservation;
        };
        auto running = submit(1);
        WaitForResourceAllocation(runtime, 1);
        auto queued = submit(2);
        runtime.Send(new IEventHandle(broker, sender, new TEvResourceBroker::TEvNotifyActorDied));
        auto inFlight = running;
        running = {};
        GetInstantResourceBroker(runtime, broker, sender);
        queued = {};
        GetInstantResourceBroker(runtime, broker, sender);
        CheckCounters(counters, "queue", "queue_scan", 400, 100, 0, 0, 1);

        inFlight = {};
        const auto runningTasks = counters->GetSubgroup("queue", "queue_scan")->GetCounter("InFlyTasks");
        runtime.WaitFor("last reservation released", [&] { return runningTasks->Val() == 0; }, TDuration::Seconds(10));
        CheckCounters(counters, "queue", "queue_scan", 0, 0, 1, 0, 0);
    }

    Y_UNIT_TEST(CancellationErrorsPreserveTaskOwnership) {
        TTestBasicRuntime runtime;
        SetupTabletServices(runtime);
        const auto sender = runtime.AllocateEdgeActor();
        const auto other = runtime.AllocateEdgeActor();
        auto counters = MakeIntrusive<::NMonitoring::TDynamicCounters>();
        const auto broker = runtime.Register(CreateResourceBrokerActor(MakeTestConfig(), counters));
        WaitForBootstrap(runtime);
        SubmitTask(runtime, broker, sender, 1, 1, 100, "scan", 5);
        WaitForResourceAllocation(runtime, 1);
        runtime.Send(new IEventHandle(broker, other, new TEvResourceBroker::TEvFinishTask(1, true)));
        WaitForError(runtime, 1, TEvResourceBroker::TStatus::UNKNOWN_TASK);
        auto rb = GetInstantResourceBroker(runtime, broker, sender);
        UNIT_ASSERT(!rb->FinishTaskInstant({1, true}, other));
        CheckCounters(counters, "queue", "queue_scan", 1, 100, 0, 0, 1);
        runtime.Send(new IEventHandle(broker, sender, new TEvResourceBroker::TEvFinishTask(1, true)));
        GetInstantResourceBroker(runtime, broker, sender);
        CheckCounters(counters, "queue", "queue_scan", 0, 0, 1, 0, 0);
        runtime.Send(new IEventHandle(broker, sender, new TEvResourceBroker::TEvFinishTask(1, true)));
        WaitForError(runtime, 1, TEvResourceBroker::TStatus::UNKNOWN_TASK);
        UNIT_ASSERT(!rb->FinishTaskInstant({1, true}, sender));
        FinishTask(runtime, broker, sender, 1);
        WaitForError(runtime, 1, TEvResourceBroker::TStatus::UNKNOWN_TASK);
        UNIT_ASSERT(!rb->FinishTaskInstant({1, false}, sender));
        CheckCounters(counters, "queue", "queue_scan", 0, 0, 1, 0, 0);
        SubmitTask(runtime, broker, sender, 2, 400, 100, "scan", 5);
        WaitForResourceAllocation(runtime, 2);
        SubmitTask(runtime, broker, sender, 3, 1, 100, "scan", 5);
        runtime.Send(new IEventHandle(broker, sender, new TEvResourceBroker::TEvFinishTask(3, true)));
        WaitForError(runtime, 3, TEvResourceBroker::TStatus::TASK_IN_QUEUE);
        UNIT_ASSERT(!rb->FinishTaskInstant({3, true}, sender));
        CheckCounters(counters, "queue", "queue_scan", 400, 100, 1, 1, 1);
        FinishTask(runtime, broker, sender, 2);
        WaitForResourceAllocation(runtime, 3);
        FinishTask(runtime, broker, sender, 3);
        GetInstantResourceBroker(runtime, broker, sender);
        CheckCounters(counters, "queue", "queue_scan", 0, 0, 3, 0, 0);
    }

    Y_UNIT_TEST(TestErrors) {
        TTestBasicRuntime runtime;
        SetupTabletServices(runtime);
        SetupLogging(runtime);

        auto now = Now();
        runtime.UpdateCurrentTime(now);
        TActorId sender1 = runtime.AllocateEdgeActor();
        TActorId sender2 = runtime.AllocateEdgeActor();

        ::NMonitoring::TDynamicCounterPtr counters = MakeIntrusive<::NMonitoring::TDynamicCounters>();
        auto config = MakeTestConfig();
        auto broker = CreateResourceBrokerActor(config, counters);
        auto brokerId = runtime.Register(broker);
        WaitForBootstrap(runtime);

        auto cookie1 = MakeIntrusive<TThrRefBase>();
        auto cookie2 = MakeIntrusive<TThrRefBase>();

        // Submit task-1.
        SubmitTask(runtime, brokerId, sender1, 1, 400, 400, "unknown", 5, cookie1);
        // Resources are allocated for task-1.
        WaitForResourceAllocation(runtime, 1, cookie1);
        // Submit task-2.
        SubmitTask(runtime, brokerId, sender1, 2, 500, 500, "compaction0", 5, cookie2);
        // Submit task-3.
        SubmitTask(runtime, brokerId, sender1, 3, 500, 500, "compaction0", 5, cookie2);
        // Submit task-4.
        SubmitTask(runtime, brokerId, sender1, 4, 500, 500, "compaction0", 5, nullptr);

        // Submit task-2 one more time and get ALREADY_EXISTS.
        SubmitTask(runtime, brokerId, sender1, 2, 500, 500, "compaction0", 5, cookie1);
        WaitForError(runtime, 2, TEvResourceBroker::TStatus::ALREADY_EXISTS, cookie1);

        // Try to remove task-1 and get TASK_IN_FLY.
        RemoveTask(runtime, brokerId, sender1, 1);
        WaitForError(runtime, 1, TEvResourceBroker::TStatus::TASK_IN_FLY, cookie1);
        // Try to remove task-5 and get UNKNOWN_TASK.
        RemoveTask(runtime, brokerId, sender1, 5);
        WaitForError(runtime, 5, TEvResourceBroker::TStatus::UNKNOWN_TASK, nullptr);
        // Try to remove task-2 by another client and get UNKNOWN_TASK.
        RemoveTask(runtime, brokerId, sender2, 2);
        WaitForError(runtime, 2, TEvResourceBroker::TStatus::UNKNOWN_TASK, nullptr);
        // Remove task-2.
        RemoveTask(runtime, brokerId, sender1, 2);

        // Try to update task-2 and get UNKNOWN_TASK.
        UpdateTask(runtime, brokerId, sender1, 2, 500, 500, 4, "unknown");
        WaitForError(runtime, 2, TEvResourceBroker::TStatus::UNKNOWN_TASK, nullptr);
        // Try to update task-4 by another client and get UNKNOWN_TASK.
        UpdateTask(runtime, brokerId, sender2, 4, 500, 500, 4, "unknown");
        WaitForError(runtime, 4, TEvResourceBroker::TStatus::UNKNOWN_TASK, nullptr);
        // Update resources and priority of task-4.
        UpdateTask(runtime, brokerId, sender1, 4, 250, 250, 4, "compaction0");
        // Update resources and priority of task-3.
        UpdateTask(runtime, brokerId, sender1, 3, 250, 250, 6, "compaction0");

        // Try to finish task-5 and get UNKNOWN_TASK.
        FinishTask(runtime, brokerId, sender1, 5);
        WaitForError(runtime, 5, TEvResourceBroker::TStatus::UNKNOWN_TASK, nullptr);
        // Try to finish task-2 by another client and get UNKNOWN_TASK.
        FinishTask(runtime, brokerId, sender2, 2);
        WaitForError(runtime, 2, TEvResourceBroker::TStatus::UNKNOWN_TASK, nullptr);
        // Try to finish task-3 and get TASK_IN_QUEUE.
        FinishTask(runtime, brokerId, sender1, 3);
        WaitForError(runtime, 3, TEvResourceBroker::TStatus::TASK_IN_QUEUE, cookie2);
        // Finish task-1.
        now += TDuration::Seconds(10);
        runtime.UpdateCurrentTime(now);
        FinishTask(runtime, brokerId, sender1, 1);

        // Resources are allocated for task-4.
        WaitForResourceAllocation(runtime, 4, nullptr);
        // Finish task-4.
        now += TDuration::Seconds(10);
        runtime.UpdateCurrentTime(now);
        FinishTask(runtime, brokerId, sender1, 4);
        // Resources are allocated for task-3.
        WaitForResourceAllocation(runtime, 3,  cookie2);
    };

    Y_UNIT_TEST(TestOverusage) {
        TTestBasicRuntime runtime;
        SetupTabletServices(runtime);
        SetupLogging(runtime);

        auto now = Now();
        runtime.UpdateCurrentTime(now);
        TActorId sender = runtime.AllocateEdgeActor();

        ::NMonitoring::TDynamicCounterPtr counters = MakeIntrusive<::NMonitoring::TDynamicCounters>();
        auto config = MakeTestConfig();
        auto broker = CreateResourceBrokerActor(config, counters);
        auto brokerId = runtime.Register(broker);
        WaitForBootstrap(runtime);

        // Submit task-1.
        SubmitTask(runtime, brokerId, sender, 1, 50, 50, "compaction0", 5);
        // Submit task-2.
        SubmitTask(runtime, brokerId, sender, 2, 410, 410, "compaction0", 5);
        // Submit task-3.
        SubmitTask(runtime, brokerId, sender, 3, 550, 550, "compaction1", 5);

        // Resources are allocated for task-1.
        WaitForResourceAllocation(runtime, 1);
        // Finish task-1.
        now += TDuration::Seconds(10);
        runtime.UpdateCurrentTime(now);
        FinishTask(runtime, brokerId, sender, 1);
        // Resources are allocated for task-3.
        WaitForResourceAllocation(runtime, 3);
        // Finish task-3.
        now += TDuration::Seconds(10);
        runtime.UpdateCurrentTime(now);
        FinishTask(runtime, brokerId, sender, 3);
        // Resources are allocated for task-2.
        WaitForResourceAllocation(runtime, 2);
    }

    Y_UNIT_TEST(TestExecutionStat) {
        TTestBasicRuntime runtime;
        SetupTabletServices(runtime);
        SetupLogging(runtime);

        auto now = Now();
        runtime.UpdateCurrentTime(now);
        TActorId sender = runtime.AllocateEdgeActor();

        ::NMonitoring::TDynamicCounterPtr counters = MakeIntrusive<::NMonitoring::TDynamicCounters>();
        auto config = MakeTestConfig();
        auto broker = CreateResourceBrokerActor(config, counters);
        auto brokerId = runtime.Register(broker);
        WaitForBootstrap(runtime);

        // Submit task-1 to block queues.
        SubmitTask(runtime, brokerId, sender, 1, 500, 500, "unknown", 5);
        // Submit task-2.
        SubmitTask(runtime, brokerId, sender, 2, 50, 50, "compaction1", 5);
        // Submit task-3.
        SubmitTask(runtime, brokerId, sender, 3, 50, 50, "compaction0", 5);
        // Submit task-4.
        SubmitTask(runtime, brokerId, sender, 4, 50, 50, "compaction1", 5);
        // Submit task-5.
        SubmitTask(runtime, brokerId, sender, 5, 50, 50, "compaction0", 5);
        // Submit task-6.
        SubmitTask(runtime, brokerId, sender, 6, 50, 50, "compaction1", 5);
        // Submit task-7.
        SubmitTask(runtime, brokerId, sender, 7, 50, 50, "compaction0", 5);

        // Finish task-1.
        WaitForResourceAllocation(runtime, 1);
        FinishTask(runtime, brokerId, sender, 1);
        // Now expect resource allocation in submission order (GEN1 task has
        // 2x more estimated execution time but its queue has 2x weight).
        WaitForResourceAllocation(runtime, 2);
        WaitForResourceAllocation(runtime, 3);
        WaitForResourceAllocation(runtime, 4);
        WaitForResourceAllocation(runtime, 5);
        WaitForResourceAllocation(runtime, 6);
        WaitForResourceAllocation(runtime, 7);
        // Finish all tasks keeping old execution stat.
        now += TDuration::Seconds(10);
        runtime.UpdateCurrentTime(now);
        FinishTask(runtime, brokerId, sender, 3);
        FinishTask(runtime, brokerId, sender, 5);
        FinishTask(runtime, brokerId, sender, 7);
        now += TDuration::Seconds(10);
        runtime.UpdateCurrentTime(now);
        FinishTask(runtime, brokerId, sender, 2);
        FinishTask(runtime, brokerId, sender, 4);
        FinishTask(runtime, brokerId, sender, 6);

        // Now submit and finish tasks to change statistics for GEN1.
        for (int i = 0; i < 20; ++i) {
            SubmitTask(runtime, brokerId, sender, 1, 50, 50, "compaction1", 5);
            WaitForResourceAllocation(runtime, 1);
            now += TDuration::Seconds(10);
            runtime.UpdateCurrentTime(now);
            FinishTask(runtime, brokerId, sender, 1);
        }

        // Submit task-1 to block queues.
        SubmitTask(runtime, brokerId, sender, 1, 500, 500, "unknown", 5);
        // Submit task-2.
        SubmitTask(runtime, brokerId, sender, 2, 50, 50, "compaction1", 5);
        // Submit task-3.
        SubmitTask(runtime, brokerId, sender, 3, 50, 50, "compaction0", 5);
        // Submit task-4.
        SubmitTask(runtime, brokerId, sender, 4, 50, 50, "compaction1", 5);
        // Submit task-5.
        SubmitTask(runtime, brokerId, sender, 5, 50, 50, "compaction0", 5);
        // Submit task-6.
        SubmitTask(runtime, brokerId, sender, 6, 50, 50, "compaction1", 5);
        // Submit task-7.
        SubmitTask(runtime, brokerId, sender, 7, 50, 50, "compaction0", 5);

        // Finish task-1.
        WaitForResourceAllocation(runtime, 1);
        FinishTask(runtime, brokerId, sender, 1);
        // Now expect resource allocation in modified order because GEN1
        // task became 2x cheaper.
        WaitForResourceAllocation(runtime, 2);
        WaitForResourceAllocation(runtime, 3);
        WaitForResourceAllocation(runtime, 4);
        WaitForResourceAllocation(runtime, 6);
        WaitForResourceAllocation(runtime, 5);
        WaitForResourceAllocation(runtime, 7);
    }

    Y_UNIT_TEST(TestRealUsage) {
        TTestBasicRuntime runtime;
        SetupTabletServices(runtime);
        SetupLogging(runtime);

        auto now = Now();
        runtime.UpdateCurrentTime(now);
        TActorId sender = runtime.AllocateEdgeActor();

        ::NMonitoring::TDynamicCounterPtr counters = MakeIntrusive<::NMonitoring::TDynamicCounters>();
        auto config = MakeTestConfig();
        auto broker = CreateResourceBrokerActor(config, counters);
        auto brokerId = runtime.Register(broker);
        WaitForBootstrap(runtime);

        // Submit task-1.
        SubmitTask(runtime, brokerId, sender, 1, 400, 400, "compaction0", 5);
        // Submit task-2.
        SubmitTask(runtime, brokerId, sender, 2, 400, 400, "compaction1", 5);
        // Submit task-3.
        SubmitTask(runtime, brokerId, sender, 3, 400, 400, "compaction0", 5);
        // Submit task-4.
        SubmitTask(runtime, brokerId, sender, 4, 400, 400, "compaction1", 5);
        // Submit task-5.
        SubmitTask(runtime, brokerId, sender, 5, 400, 400, "compaction0", 5);
        // Submit task-6.
        SubmitTask(runtime, brokerId, sender, 6, 400, 400, "compaction1", 5);

        // Finish task-1 after 10 seconds.
        WaitForResourceAllocation(runtime, 1);
        now += TDuration::Seconds(10);
        runtime.UpdateCurrentTime(now);
        FinishTask(runtime, brokerId, sender, 1);

        // Now finish GEN1 tasks in 7 seconds and all GEN0 should wait due to real
        // resources usage.
        WaitForResourceAllocation(runtime, 2);
        now += TDuration::Seconds(7);
        runtime.UpdateCurrentTime(now);
        FinishTask(runtime, brokerId, sender, 2);

        WaitForResourceAllocation(runtime, 4);
        now += TDuration::Seconds(7);
        runtime.UpdateCurrentTime(now);
        FinishTask(runtime, brokerId, sender, 4);

        WaitForResourceAllocation(runtime, 6);
    }

    Y_UNIT_TEST(TestCounters) {
        TTestBasicRuntime runtime;
        SetupTabletServices(runtime);
        SetupLogging(runtime);

        auto now = Now();
        runtime.UpdateCurrentTime(now);
        TActorId sender = runtime.AllocateEdgeActor();

        ::NMonitoring::TDynamicCounterPtr counters = MakeIntrusive<::NMonitoring::TDynamicCounters>();
        auto config = MakeTestConfig();
        auto broker = CreateResourceBrokerActor(config, counters);
        auto brokerId = runtime.Register(broker);
        WaitForBootstrap(runtime);

        // Submit task-1.
        SubmitTask(runtime, brokerId, sender, 1, 200, 200, "compaction0", 5);
        // Submit task-2.
        SubmitTask(runtime, brokerId, sender, 2, 100, 100, "compaction1", 5);
        // Submit task-3.
        SubmitTask(runtime, brokerId, sender, 3, 100, 100, "compaction1", 5);
        // Submit task-4.
        SubmitTask(runtime, brokerId, sender, 4, 100, 100, "compaction1", 5);
        // Submit task-5.
        SubmitTask(runtime, brokerId, sender, 5, 250, 250, "compaction0", 5);
        // Submit task-6.
        SubmitTask(runtime, brokerId, sender, 6, 250, 250, "compaction1", 5);
        // Submit task-7.
        SubmitTask(runtime, brokerId, sender, 7, 150, 150, "compaction1", 5);

        WaitForResourceAllocation(runtime, 1);
        WaitForResourceAllocation(runtime, 2);
        WaitForResourceAllocation(runtime, 3);
        WaitForResourceAllocation(runtime, 4);

        CheckCounters(counters, "queue", "total", 500, 500, 0, 3, 4);
        CheckCounters(counters, "queue", "queue_compaction0", 200, 200, 0, 1, 1);
        CheckCounters(counters, "queue", "queue_compaction1", 300, 300, 0, 2, 3);
        CheckCounters(counters, "task", "compaction0", 200, 200, 0, 1, 1);
        CheckCounters(counters, "task", "compaction1", 300, 300, 0, 2, 3);

        FinishTask(runtime, brokerId, sender, 1);
        FinishTask(runtime, brokerId, sender, 2);

        WaitForResourceAllocation(runtime, 5);

        CheckCounters(counters, "queue", "total", 450, 450, 2, 2, 3);
        CheckCounters(counters, "queue", "queue_compaction0", 250, 250, 1, 0, 1);
        CheckCounters(counters, "queue", "queue_compaction1", 200, 200, 1, 2, 2);
        CheckCounters(counters, "task", "compaction0", 250, 250, 1, 0, 1);
        CheckCounters(counters, "task", "compaction1", 200, 200, 1, 2, 2);

        FinishTask(runtime, brokerId, sender, 3);
        FinishTask(runtime, brokerId, sender, 4);

        WaitForResourceAllocation(runtime, 6);

        CheckCounters(counters, "queue", "total", 500, 500, 4, 1, 2);
        CheckCounters(counters, "queue", "queue_compaction0", 250, 250, 1, 0, 1);
        CheckCounters(counters, "queue", "queue_compaction1", 250, 250, 3, 1, 1);
        CheckCounters(counters, "task", "compaction0", 250, 250, 1, 0, 1);
        CheckCounters(counters, "task", "compaction1", 250, 250, 3, 1, 1);

        FinishTask(runtime, brokerId, sender, 5);
        FinishTask(runtime, brokerId, sender, 6);

        WaitForResourceAllocation(runtime, 7);

        CheckCounters(counters, "queue", "total", 150, 150, 6, 0, 1);
        CheckCounters(counters, "queue", "queue_compaction0", 0, 0, 2, 0, 0);
        CheckCounters(counters, "queue", "queue_compaction1", 150, 150, 4, 0, 1);
        CheckCounters(counters, "task", "compaction0", 0, 0, 2, 0, 0);
        CheckCounters(counters, "task", "compaction1", 150, 150, 4, 0, 1);

        FinishTask(runtime, brokerId, sender, 7);
        SubmitTask(runtime, brokerId, sender, 1000, 500, 500, "compaction0", 5);
        WaitForResourceAllocation(runtime, 1000);

        for (ui64 i = 1; i <= 10; ++i)
            SubmitTask(runtime, brokerId, sender, i, 1, 1, "unknown", 5);

        now += TDuration::Seconds(15);
        runtime.UpdateCurrentTime(now);

        FinishTask(runtime, brokerId, sender, 1000);
        for (ui64 i = 1; i <= 10; ++i)
            WaitForResourceAllocation(runtime, i);

        now += TDuration::Seconds(5);
        runtime.UpdateCurrentTime(now);

        for (ui64 i = 1; i <= 10; ++i)
            FinishTask(runtime, brokerId, sender, i);
    }

    Y_UNIT_TEST(TestQueueWithConfigure) {
        TTestBasicRuntime runtime;
        SetupTabletServices(runtime);
        SetupLogging(runtime);

        auto now = Now();
        runtime.UpdateCurrentTime(now);
        TActorId sender = runtime.AllocateEdgeActor();

        ::NMonitoring::TDynamicCounterPtr counters = MakeIntrusive<::NMonitoring::TDynamicCounters>();
        auto config = MakeTestConfig();
        auto broker = CreateResourceBrokerActor(config, counters);
        auto brokerId = runtime.Register(broker);
        WaitForBootstrap(runtime);

        config.MutableTasks(2)->SetQueueName("default");

        SubmitTask(runtime, brokerId, sender, 1, 500, 500, "unknown", 5);
        SubmitTask(runtime, brokerId, sender, 2, 200, 200, "compaction0", 5);
        SubmitTask(runtime, brokerId, sender, 3, 200, 200, "compaction1", 5);

        WaitForResourceAllocation(runtime, 1);

        config = MakeTestConfig();
        config.MutableResourceLimit()->Clear();
        config.MutableResourceLimit()->AddResource(1000);
        config.MutableResourceLimit()->AddResource(1000);
        config.MutableQueues(1)->SetWeight(50);
        TAutoPtr<TEvResourceBroker::TEvConfigure> event1 = new TEvResourceBroker::TEvConfigure;
        event1->Record.CopyFrom(config);
        runtime.Send(new IEventHandle(brokerId, sender, event1.Release()));

        WaitForResourceAllocation(runtime, 2);
        WaitForResourceAllocation(runtime, 3);

        TAutoPtr<IEventHandle> handle;
        auto reply = runtime.GrabEdgeEventRethrow<TEvResourceBroker::TEvConfigureResult>(handle);
        UNIT_ASSERT(reply->Record.GetSuccess());

        // Try unknown queue.
        config.MutableTasks(2)->SetQueueName("queue_default1");
        CheckConfigure(runtime, brokerId, sender, config, false);

        // Try no unknown task.
        config.MutableTasks(2)->SetQueueName("queue_default");
        config.MutableTasks(0)->SetName("unknown1");
        CheckConfigure(runtime, brokerId, sender, config, false);

        // Try no default queue.
        config.MutableQueues(0)->SetName("queue_default1");
        config.MutableTasks(0)->SetName("unknown");
        CheckConfigure(runtime, brokerId, sender, config, false);

        // Correct config.
        config.MutableQueues(0)->SetName("queue_default");
        CheckConfigure(runtime, brokerId, sender, config, true);
    }

    Y_UNIT_TEST(TestRandomQueue) {
        TTestBasicRuntime runtime;
        SetupTabletServices(runtime);
        SetupLogging(runtime);

        auto now = Now();
        runtime.UpdateCurrentTime(now);
        TActorId sender = runtime.AllocateEdgeActor();

        ::NMonitoring::TDynamicCounterPtr counters = MakeIntrusive<::NMonitoring::TDynamicCounters>();
        auto config = MakeTestConfig();
        auto broker = CreateResourceBrokerActor(config, counters);
        auto brokerId = runtime.Register(broker);
        WaitForBootstrap(runtime);

        TSet<ui64> ids;
        const char *names[] = { "unknown", "compaction0", "compaction1", "wrong" };
        for (ui64 i = 1; i <= 1000; ++i) {
            SubmitTask(runtime, brokerId, sender, i, RandomNumber<ui32>(500), RandomNumber<ui32>(500),
                       names[RandomNumber<ui32>(4)], RandomNumber<ui32>(5));
            ids.insert(i);
        }

        while (!ids.empty()) {
            TAutoPtr<IEventHandle> handle;
            auto reply = runtime.GrabEdgeEventRethrow<TEvResourceBroker::TEvResourceAllocated>(handle);
            UNIT_ASSERT(ids.contains(reply->TaskId));
            ids.erase(reply->TaskId);
            now += TDuration::MilliSeconds(RandomNumber<ui32>(20000));
            runtime.UpdateCurrentTime(now);
            FinishTask(runtime, brokerId, sender, reply->TaskId);
        }

        CheckCounters(counters, "queue", "total", 0, 0, 1000, 0, 0);
    }

    Y_UNIT_TEST(TestNotifyActorDied) {
        TTestBasicRuntime runtime;
        SetupTabletServices(runtime);
        SetupLogging(runtime);

        auto now = Now();
        runtime.UpdateCurrentTime(now);
        TActorId sender1 = runtime.AllocateEdgeActor();
        TActorId sender2 = runtime.AllocateEdgeActor();

        ::NMonitoring::TDynamicCounterPtr counters = MakeIntrusive<::NMonitoring::TDynamicCounters>();
        auto config = MakeTestConfig();
        auto broker = CreateResourceBrokerActor(config, counters);
        auto brokerId = runtime.Register(broker);
        WaitForBootstrap(runtime);

        // Submit task-1.
        SubmitTask(runtime, brokerId, sender1, 1, 500, 500, "compaction0", 5);
        // Submit task-2.
        SubmitTask(runtime, brokerId, sender1, 2, 200, 200, "compaction1", 5);
        // Submit task-3.
        SubmitTask(runtime, brokerId, sender2, 3, 200, 200, "compaction0", 5);
        // Submit task-4.
        SubmitTask(runtime, brokerId, sender2, 4, 200, 200, "compaction1", 5);

        // Get resources for task-1.
        WaitForResourceAllocation(runtime, 1);

        // Remove task-1 and task-2.
        now += TDuration::Seconds(1);
        runtime.UpdateCurrentTime(now);
        runtime.Send(new IEventHandle(brokerId, sender1, new TEvResourceBroker::TEvNotifyActorDied));

        // Get resources for task-4.
        WaitForResourceAllocation(runtime, 4);
        // Get resources for task-3.
        WaitForResourceAllocation(runtime, 3);
    }

    Y_UNIT_TEST(TestQueueUsage) {
        TTestBasicRuntime runtime;
        SetupTabletServices(runtime);
        SetupLogging(runtime);

        auto now = Now();
        runtime.UpdateCurrentTime(now);
        TActorId sender1 = runtime.AllocateEdgeActor();
        TActorId sender2 = runtime.AllocateEdgeActor();
        TActorId sender3 = runtime.AllocateEdgeActor();

        ::NMonitoring::TDynamicCounterPtr counters = MakeIntrusive<::NMonitoring::TDynamicCounters>();
        auto config = MakeTestConfig();
        for (auto &queue : *config.MutableQueues()) {
            if (queue.GetName() == "queue_scan") {
                queue.MutableLimit()->SetResource(0, 2);
            }
        }
        auto broker = CreateResourceBrokerActor(config, counters);
        auto brokerId = runtime.Register(broker);
        WaitForBootstrap(runtime);

        {
            auto usage = GetQueueUsage(runtime, brokerId, sender3);
            UNIT_ASSERT_VALUES_EQUAL(usage.size(), 4);
            UNIT_ASSERT_VALUES_EQUAL(usage["queue_scan"].Limit, 2);
            UNIT_ASSERT_VALUES_EQUAL(usage["queue_default"].Limit, 400);
            UNIT_ASSERT(usage["queue_scan"].Tablets.empty());
        }

        // Tablet 100 submits 3 scans, follower 1 of tablet 200 submits one more,
        // and one task has no owner. Only 2 scans can run at a time.
        SubmitOwnedTask(runtime, brokerId, sender1, 1, 1, "scan", 100);
        SubmitOwnedTask(runtime, brokerId, sender1, 2, 1, "scan", 100);
        SubmitOwnedTask(runtime, brokerId, sender1, 3, 1, "scan", 100);
        SubmitOwnedTask(runtime, brokerId, sender2, 4, 1, "scan", 200, 1);
        SubmitTask(runtime, brokerId, sender2, 5, 1, 0, "scan", 5);
        // Owned task in another queue.
        SubmitOwnedTask(runtime, brokerId, sender2, 6, 10, "compaction0", 200, 1);

        {
            auto usage = GetQueueUsage(runtime, brokerId, sender3);
            UNIT_ASSERT_VALUES_EQUAL(FormatTabletUsage(usage["queue_scan"]), "100.0:1/2 200.1:1/0");
            UNIT_ASSERT_VALUES_EQUAL(FormatTabletUsage(usage["queue_compaction0"]), "200.1:0/10");
        }

        // Finishing task-1 lets task-3 run.
        now += TDuration::Seconds(1);
        runtime.UpdateCurrentTime(now);
        FinishTask(runtime, brokerId, sender1, 1);

        {
            auto usage = GetQueueUsage(runtime, brokerId, sender3);
            UNIT_ASSERT_VALUES_EQUAL(FormatTabletUsage(usage["queue_scan"]), "100.0:0/2 200.1:1/0");
        }

        // Resubmitting an in-fly task makes it wait again.
        UpdateTask(runtime, brokerId, sender2, 6, 10, 0, 5, "compaction0", true);
        {
            auto usage = GetQueueUsage(runtime, brokerId, sender3);
            // Queue has nothing else running, so the task is started again immediately.
            UNIT_ASSERT_VALUES_EQUAL(FormatTabletUsage(usage["queue_compaction0"]), "200.1:0/10");
        }

        // Tablet 100 dies: its tasks are removed, task-4 and task-5 start.
        now += TDuration::Seconds(1);
        runtime.UpdateCurrentTime(now);
        runtime.Send(new IEventHandle(brokerId, sender1, new TEvResourceBroker::TEvNotifyActorDied));

        {
            auto usage = GetQueueUsage(runtime, brokerId, sender3);
            UNIT_ASSERT_VALUES_EQUAL(FormatTabletUsage(usage["queue_scan"]), "200.1:0/1");
        }

        // Reconfiguration keeps usage consistent.
        CheckConfigure(runtime, brokerId, sender3, config, true);
        {
            auto usage = GetQueueUsage(runtime, brokerId, sender3);
            UNIT_ASSERT_VALUES_EQUAL(FormatTabletUsage(usage["queue_scan"]), "200.1:0/1");
        }

        now += TDuration::Seconds(1);
        runtime.UpdateCurrentTime(now);
        FinishTask(runtime, brokerId, sender2, 4);
        FinishTask(runtime, brokerId, sender2, 6);
        {
            auto usage = GetQueueUsage(runtime, brokerId, sender3);
            UNIT_ASSERT(usage["queue_scan"].Tablets.empty());
            UNIT_ASSERT(usage["queue_compaction0"].Tablets.empty());
        }
    }

    Y_UNIT_TEST(TestAutoTaskId) {
        TTestBasicRuntime runtime;
        SetupTabletServices(runtime);
        SetupLogging(runtime);

        auto now = Now();
        runtime.UpdateCurrentTime(now);
        TActorId sender = runtime.AllocateEdgeActor();

        ::NMonitoring::TDynamicCounterPtr counters = MakeIntrusive<::NMonitoring::TDynamicCounters>();
        auto config = MakeTestConfig();
        auto broker = CreateResourceBrokerActor(config, counters);
        auto brokerId = runtime.Register(broker);
        WaitForBootstrap(runtime);

        // Submit tasks task-1 .. task-100
        for (ui64 i = 1; i <= 100; ++i)
            SubmitTask(runtime, brokerId, sender, i, 400, 400, "compaction0", 5);

        // Get resources for task-1.
        WaitForResourceAllocation(runtime, 1);

        // Submit task with auto id and get resources for it
        SubmitTask(runtime, brokerId, sender, 0, 100, 100, "compaction1", 5);
        auto id = WaitForResourceAllocation(runtime, 0);
        UNIT_ASSERT(id);

        // Submit task to check auto task is finished correctly.
        SubmitTask(runtime, brokerId, sender, id + 1, 100, 100, "compaction1", 5);

        // Remove auto task and wait the next one in queue.
        now += TDuration::Seconds(1);
        runtime.UpdateCurrentTime(now);
        FinishTask(runtime, brokerId, sender, id);
        WaitForResourceAllocation(runtime, id + 1);
    }

    Y_UNIT_TEST(TestChangeTaskType) {
        TTestBasicRuntime runtime;
        SetupTabletServices(runtime);
        SetupLogging(runtime);

        auto now = Now();
        runtime.UpdateCurrentTime(now);
        TActorId sender = runtime.AllocateEdgeActor();

        ::NMonitoring::TDynamicCounterPtr counters = MakeIntrusive<::NMonitoring::TDynamicCounters>();
        auto config = MakeTestConfig();
        auto broker = CreateResourceBrokerActor(config, counters);
        auto brokerId = runtime.Register(broker);
        WaitForBootstrap(runtime);

        // Submit tasks task-1.
        SubmitTask(runtime, brokerId, sender, 1, 400, 400, "compaction0", 5);
        // Submit tasks task-2.
        SubmitTask(runtime, brokerId, sender, 2, 400, 400, "compaction0", 5);
        // Submit tasks task-3.
        SubmitTask(runtime, brokerId, sender, 3, 400, 400, "compaction0", 5);

        // Get resources for task-1.
        WaitForResourceAllocation(runtime, 1);

        // Move task-3 to another queue.
        UpdateTask(runtime, brokerId, sender, 3, 400, 400, 5, "compaction1");

        // Finish task-1.
        now += TDuration::Seconds(1);
        runtime.UpdateCurrentTime(now);
        FinishTask(runtime, brokerId, sender, 1);

        // Get resources for task-3.
        WaitForResourceAllocation(runtime, 3);
    }

    Y_UNIT_TEST(TestResubmitTask) {
        TTestBasicRuntime runtime;
        SetupTabletServices(runtime);
        SetupLogging(runtime);

        auto now = Now();
        runtime.UpdateCurrentTime(now);
        TActorId sender = runtime.AllocateEdgeActor();

        ::NMonitoring::TDynamicCounterPtr counters = MakeIntrusive<::NMonitoring::TDynamicCounters>();
        auto config = MakeTestConfig();
        auto broker = CreateResourceBrokerActor(config, counters);
        auto brokerId = runtime.Register(broker);
        WaitForBootstrap(runtime);

        // Submit tasks task-1.
        SubmitTask(runtime, brokerId, sender, 1, 200, 200, "compaction0", 5);
        // Submit tasks task-2.
        SubmitTask(runtime, brokerId, sender, 2, 200, 200, "compaction0", 5);
        // Submit tasks task-3.
        SubmitTask(runtime, brokerId, sender, 3, 200, 200, "compaction0", 5);

        // Get resources for task-1.
        WaitForResourceAllocation(runtime, 1);
        WaitForResourceAllocation(runtime, 2);

        // Increase resource requirement for task-2 and return it to queue.
        UpdateTask(runtime, brokerId, sender, 2, 400, 400, 5, "compaction0", true);

        // Finish task-1.
        now += TDuration::Seconds(1);
        runtime.UpdateCurrentTime(now);
        FinishTask(runtime, brokerId, sender, 1);

        // Get resources for task-2.
        WaitForResourceAllocation(runtime, 2);

        // Decrease resource requirement for task-2 and return it to queue.
        UpdateTask(runtime, brokerId, sender, 2, 200, 200, 5, "compaction0", true);

        // Get resources for task-2.
        WaitForResourceAllocation(runtime, 2);
        // Get resources for task-3.
        WaitForResourceAllocation(runtime, 3);
    }

    Y_UNIT_TEST(TestUpdateCookie) {
        TTestBasicRuntime runtime;
        SetupTabletServices(runtime);
        SetupLogging(runtime);

        auto now = Now();
        runtime.UpdateCurrentTime(now);
        TActorId sender = runtime.AllocateEdgeActor();

        ::NMonitoring::TDynamicCounterPtr counters = MakeIntrusive<::NMonitoring::TDynamicCounters>();
        auto config = MakeTestConfig();
        auto broker = CreateResourceBrokerActor(config, counters);
        auto brokerId = runtime.Register(broker);
        WaitForBootstrap(runtime);

        TIntrusivePtr<TThrRefBase> cookie1 = new TThrRefBase;
        TIntrusivePtr<TThrRefBase> cookie2 = new TThrRefBase;

        // Submit task task-1.
        SubmitTask(runtime, brokerId, sender, 1, 400, 400, "compaction0", 5);
        WaitForResourceAllocation(runtime, 1);
        // Submit task task-2.
        SubmitTask(runtime, brokerId, sender, 2, 200, 200, "compaction0", 5, cookie1);
        // Update cookie for task-2.
        UpdateTaskCookie(runtime, brokerId, sender, 2, cookie2);
        // Finish task-1.
        FinishTask(runtime, brokerId, sender, 1);
        // Get resources for task-2.
        WaitForResourceAllocation(runtime, 2, cookie2);
        // Submit task task-3.
        SubmitTask(runtime, brokerId, sender, 3, 200, 200, "compaction0", 5);
        // Get resources for task-3.
        WaitForResourceAllocation(runtime, 3);
        // Update cookie for task-2.
        UpdateTaskCookie(runtime, brokerId, sender, 2, cookie1);
        // Finish task-3.
        FinishTask(runtime, brokerId, sender, 3);
        // Increase resource requirement for task-2 and return it to queue.
        UpdateTask(runtime, brokerId, sender, 2, 400, 400, 5, "compaction0", true);
        // Get resources for task-2.
        WaitForResourceAllocation(runtime, 2, cookie1);
    }

    Y_UNIT_TEST(TestOverusageDifferentResources) {
        TTestBasicRuntime runtime;
        SetupTabletServices(runtime);
        SetupLogging(runtime);

        auto now = Now();
        runtime.UpdateCurrentTime(now);
        TActorId sender = runtime.AllocateEdgeActor();

        ::NMonitoring::TDynamicCounterPtr counters = MakeIntrusive<::NMonitoring::TDynamicCounters>();
        auto config = MakeTestConfig();
        auto broker = CreateResourceBrokerActor(config, counters);
        auto brokerId = runtime.Register(broker);
        WaitForBootstrap(runtime);

        // Submit task-1.
        SubmitTask(runtime, brokerId, sender, 1, 500, 0, "compaction0", 5);
        // Submit task-2.
        SubmitTask(runtime, brokerId, sender, 2, 500, 0, "compaction1", 5);

        // Resources are allocated for task-1.
        WaitForResourceAllocation(runtime, 1);
        // Finish task-1.
        now += TDuration::Seconds(10);
        runtime.UpdateCurrentTime(now);
        FinishTask(runtime, brokerId, sender, 1);

        // Resources are allocated for task-2.
        WaitForResourceAllocation(runtime, 2);
        // Finish task-2.
        now += TDuration::Seconds(10);
        runtime.UpdateCurrentTime(now);
        FinishTask(runtime, brokerId, sender, 2);

        // Submit task-3.
        SubmitTask(runtime, brokerId, sender, 3, 250, 0, "compaction1", 5);
        WaitForResourceAllocation(runtime, 3);
        now += TDuration::Seconds(10);
        runtime.UpdateCurrentTime(now);

        // Submit task-4.
        SubmitTask(runtime, brokerId, sender, 4, 0, 800, "scan", 5);
        now += TDuration::Seconds(10);
        runtime.UpdateCurrentTime(now);

        // Submit task-5, then above task-4 must not block this allocation.
        SubmitTask(runtime, brokerId, sender, 5, 250, 0, "compaction0", 5);
        WaitForResourceAllocation(runtime, 5);
    }
};

Y_UNIT_TEST_SUITE(TResourceBrokerScheduler) {

    Y_UNIT_TEST(ExpiredMemorylessReservationIsSkippedBehindBlockedTask) {
        TTestBasicRuntime runtime;
        SetupTabletServices(runtime);
        const auto& system = *runtime.GetActorSystem(0);
        const auto client = runtime.AllocateEdgeActor();
        const auto counters = MakeIntrusive<::NMonitoring::TDynamicCounters>();
        TScheduler scheduler(counters);
        scheduler.UpdateTime(Now());
        auto config = MakeTestConfig();
        auto* queue = config.MutableQueues(3);
        queue->SetStrictMemoryLimit(true);
        queue->MutableLimit()->SetMemory(100);
        scheduler.Configure(config, system);

        UNIT_ASSERT(scheduler.SubmitTask({1, "running", {1, 60}, "scan", 0, nullptr}, client, system));
        scheduler.ScheduleTasks(system, [](const TTask&) {});
        UNIT_ASSERT(scheduler.SubmitTask({2, "blocked", {1, 60}, "scan", 0, nullptr}, client, system));
        auto owner = std::make_shared<int>(0);
        TEvResourceBroker::TTask expired{3, "expired", {1, 0}, "scan", 1, nullptr};
        expired.OwnerLease = owner;
        UNIT_ASSERT(scheduler.SubmitTask(expired, client, system));
        UNIT_ASSERT(scheduler.SubmitTask({4, "live", {1, 0}, "scan", 2, nullptr}, client, system));
        owner.reset();

        TVector<ui64> granted;
        scheduler.ScheduleTasks(system, [&](const TTask& task) { granted.push_back(task.TaskId); });
        UNIT_ASSERT_VALUES_EQUAL(granted, (TVector<ui64>{4}));
        UNIT_ASSERT(!scheduler.FindTask(3, client));
        CheckCounters(counters, "queue", "queue_scan", 2, 60, 0, 1, 2);
    }

    Y_UNIT_TEST(ExpiredStrictHeadReleasesItsGlobalMemoryClaim) {
        auto setup = MakeHolder<TActorSystemSetup>();
        setup->NodeId = 1;
        const TActorSystem system(setup);
        const TActorId client(1, 0, 1, 0);
        const auto counters = MakeIntrusive<::NMonitoring::TDynamicCounters>();
        TScheduler scheduler(counters);
        scheduler.UpdateTime(TInstant::Seconds(1));
        auto config = MakeTestConfig();
        config.MutableResourceLimit()->SetMemory(100);
        // Give compaction priority once the memoryless task adds usage to scan.
        config.MutableTasks(1)->SetDefaultDuration(TDuration::MilliSeconds(1).GetValue());
        auto* scan = config.MutableQueues(3);
        scan->SetStrictMemoryLimit(true);
        scan->MutableLimit()->SetMemory(100);
        scheduler.Configure(config, system);

        UNIT_ASSERT(scheduler.SubmitTask({1, "running", {1, 60}, "compaction0", 0, nullptr}, client, system));
        scheduler.ScheduleTasks(system, [](const TTask&) {});
        auto owner = std::make_shared<int>(0);
        TEvResourceBroker::TTask head{2, "strict head", {1, 80}, "scan", 0, nullptr};
        head.OwnerLease = owner;
        UNIT_ASSERT(scheduler.SubmitTask(head, client, system));
        UNIT_ASSERT(scheduler.SubmitTask({3, "memoryless", {1, 0}, "scan", 1, nullptr}, client, system));
        UNIT_ASSERT(scheduler.SubmitTask({4, "smaller", {1, 20}, "compaction0", 0, nullptr}, client, system));

        TVector<ui64> granted;
        scheduler.ScheduleTasks(system, [&](const TTask& task) {
            granted.push_back(task.TaskId);
            if (task.TaskId == 3) {
                owner.reset();
            }
        });

        UNIT_ASSERT_VALUES_EQUAL(granted, (TVector<ui64>{3, 4}));
        UNIT_ASSERT(!scheduler.FindTask(2, client));
        CheckCounters(counters, "queue", "queue_scan", 1, 0, 0, 0, 1);
        CheckCounters(counters, "queue", "queue_compaction0", 2, 80, 0, 0, 2);
        CheckCounters(counters, "queue", "total", 3, 80, 0, 0, 3);
    }

    Y_UNIT_TEST(ExpiredStrictHeadRequeuesWaitersAfterLastPendingGrant) {
        auto setup = MakeHolder<TActorSystemSetup>();
        setup->NodeId = 1;
        const TActorSystem system(setup);
        const TActorId client(1, 0, 1, 0);
        const auto counters = MakeIntrusive<::NMonitoring::TDynamicCounters>();
        TScheduler scheduler(counters);
        scheduler.UpdateTime(TInstant::Seconds(1));
        auto config = MakeTestConfig();
        config.MutableResourceLimit()->SetMemory(100);
        auto* scan = config.MutableQueues(3);
        scan->SetStrictMemoryLimit(true);
        scan->MutableLimit()->SetMemory(100);
        scheduler.Configure(config, system);

        UNIT_ASSERT(scheduler.SubmitTask({1, "running", {1, 60}, "compaction1", 0, nullptr}, client, system));
        scheduler.ScheduleTasks(system, [](const TTask&) {});
        auto owner = std::make_shared<int>(0);
        TEvResourceBroker::TTask head{2, "strict head", {1, 80}, "scan", 0, nullptr};
        head.OwnerLease = owner;
        UNIT_ASSERT(scheduler.SubmitTask(head, client, system));
        UNIT_ASSERT(scheduler.SubmitTask({3, "strict successor", {1, 10}, "scan", 1, nullptr}, client, system));
        UNIT_ASSERT(scheduler.SubmitTask({4, "smaller", {1, 20}, "compaction0", 0, nullptr}, client, system));
        UNIT_ASSERT(scheduler.SubmitTask({5, "memoryless", {1, 0}, "unknown", 0, nullptr}, client, system));

        // Scan and compaction0 both leave pending before the memoryless grant.
        TVector<ui64> granted;
        scheduler.ScheduleTasks(system, [&](const TTask& task) {
            granted.push_back(task.TaskId);
            if (task.TaskId == 5) {
                owner.reset();
            }
        });

        UNIT_ASSERT_VALUES_EQUAL(granted, (TVector<ui64>{5, 3, 4}));
        UNIT_ASSERT(!scheduler.FindTask(2, client));
        CheckCounters(counters, "queue", "queue_scan", 1, 10, 0, 0, 1);
        CheckCounters(counters, "queue", "total", 4, 90, 0, 0, 4);
    }

    Y_UNIT_TEST(ExpiredStrictHeadPreservesAnotherLiveStrictMemoryClaim) {
        for (bool leaseSecondHead : {false, true}) {
            auto setup = MakeHolder<TActorSystemSetup>();
            setup->NodeId = 1;
            const TActorSystem system(setup);
            const TActorId client(1, 0, 1, 0);
            const auto counters = MakeIntrusive<::NMonitoring::TDynamicCounters>();
            TScheduler scheduler(counters);
            scheduler.UpdateTime(TInstant::Seconds(1));
            auto config = MakeTestConfig();
            config.MutableResourceLimit()->SetMemory(100);
            config.MutableTasks(1)->SetDefaultDuration(TDuration::MilliSeconds(25).GetValue());
            auto* first = config.MutableQueues(3);
            first->SetWeight(40);
            first->SetStrictMemoryLimit(true);
            first->MutableLimit()->SetMemory(100);
            auto* second = config.MutableQueues(2);
            second->SetStrictMemoryLimit(true);
            second->MutableLimit()->SetMemory(100);
            scheduler.Configure(config, system);

            UNIT_ASSERT(scheduler.SubmitTask({1, "running", {1, 60}, "compaction0", 0, nullptr}, client, system));
            scheduler.ScheduleTasks(system, [](const TTask&) {});
            auto owner = std::make_shared<int>(0);
            TEvResourceBroker::TTask head{2, "first strict head", {1, 80}, "scan", 0, nullptr};
            head.OwnerLease = owner;
            UNIT_ASSERT(scheduler.SubmitTask(head, client, system));
            UNIT_ASSERT(scheduler.SubmitTask({3, "memoryless", {1, 0}, "scan", 1, nullptr}, client, system));
            auto secondOwner = std::make_shared<int>(0);
            TEvResourceBroker::TTask secondHead{4, "second strict head", {1, 80}, "compaction1", 0, nullptr};
            if (leaseSecondHead) {
                secondHead.OwnerLease = secondOwner;
            }
            UNIT_ASSERT(scheduler.SubmitTask(secondHead, client, system));
            UNIT_ASSERT(scheduler.SubmitTask({5, "memoryless", {1, 0}, "compaction1", 1, nullptr}, client, system));
            UNIT_ASSERT(scheduler.SubmitTask({6, "smaller", {1, 20}, "compaction0", 0, nullptr}, client, system));
            // Both strict heads establish their claims before the smaller task's queue
            // is selected. Their memoryless grants then put their queues behind it.
            TVector<ui64> granted;
            scheduler.ScheduleTasks(system, [&](const TTask& task) {
                granted.push_back(task.TaskId);
                if (task.TaskId == 5) {
                    owner.reset();
                }
            });
            UNIT_ASSERT(!!scheduler.FindTask(4, client));
            UNIT_ASSERT(!scheduler.FindTask(2, client));
            UNIT_ASSERT_VALUES_EQUAL(granted, (TVector<ui64>{3, 5}));
        }
    }

    Y_UNIT_TEST_TWIN(ReservationOutcomeControlsDurationEstimate, Cancel) {
        TTestBasicRuntime runtime;
        SetupTabletServices(runtime);
        const auto& system = *runtime.GetActorSystem(0);
        const auto client = runtime.AllocateEdgeActor();
        TScheduler scheduler(MakeIntrusive<::NMonitoring::TDynamicCounters>());
        const auto start = Now();
        scheduler.UpdateTime(start);
        scheduler.Configure(MakeTestConfig(), system);
        auto owner = std::make_shared<int>(0);
        TEvResourceBroker::TTask completed{1, "completed", {1, 100}, "scan", 0, nullptr};
        completed.OwnerLease = owner;
        UNIT_ASSERT(scheduler.SubmitTask(completed, client, system));
        TDuration originalEstimate;
        scheduler.ScheduleTasks(system, [&](const TTask& task) { originalEstimate = task.FinishTime - task.StartTime; });
        UNIT_ASSERT_GT(originalEstimate, TDuration::Seconds(2));
        owner.reset();
        scheduler.UpdateTime(start + TDuration::Seconds(2));
        UNIT_ASSERT(scheduler.FinishTask(1, client, Cancel, system, completed.OwnerLease).Success);

        UNIT_ASSERT(scheduler.SubmitTask({2, "next", {1, 100}, "scan", 0, nullptr}, client, system));
        scheduler.ScheduleTasks(system, [](const TTask&) {});
        const auto* nextTask = scheduler.FindTask(2, client);
        UNIT_ASSERT(nextTask && nextTask->InFly);
        const auto nextEstimate = nextTask->FinishTime - nextTask->StartTime;
        if (Cancel) {
            UNIT_ASSERT_VALUES_EQUAL(nextEstimate, originalEstimate);
        } else {
            UNIT_ASSERT_LT(nextEstimate, originalEstimate);
        }
    }

    Y_UNIT_TEST(TestRemoveTasksIsolation) {
        TTestBasicRuntime runtime;
        SetupTabletServices(runtime);
        SetupLogging(runtime);
        const auto& actorSystem = *runtime.GetActorSystem(0);
        auto client1 = runtime.AllocateEdgeActor();
        auto client2 = runtime.AllocateEdgeActor();
        auto unknownClient = runtime.AllocateEdgeActor();

        auto counters = MakeIntrusive<::NMonitoring::TDynamicCounters>();
        TScheduler scheduler(counters);
        scheduler.UpdateTime(Now());
        scheduler.Configure(MakeTestConfig(), actorSystem);

        // Task IDs are local to each client, for both running and queued tasks.
        for (const auto& client : {client1, client2}) {
            UNIT_ASSERT(scheduler.SubmitTask({1, "running", {100, 100}, "compaction0", 0, nullptr}, client, actorSystem));
        }
        scheduler.ScheduleTasks(actorSystem, [](const TTask&) {});
        for (const auto& client : {client1, client2}) {
            UNIT_ASSERT(scheduler.SubmitTask({2, "queued", {500, 500}, "compaction1", 0, nullptr}, client, actorSystem));
        }
        CheckCounters(counters, "queue", "total", 200, 200, 0, 2, 2);

        UNIT_ASSERT(!scheduler.RemoveTasks(unknownClient, actorSystem));
        CheckCounters(counters, "queue", "total", 200, 200, 0, 2, 2);

        UNIT_ASSERT(scheduler.RemoveTasks(client1, actorSystem));
        UNIT_ASSERT(!scheduler.FindTask(1, client1));
        UNIT_ASSERT(!scheduler.FindTask(2, client1));
        UNIT_ASSERT(scheduler.FindTask(1, client2));
        UNIT_ASSERT(scheduler.FindTask(1, client2)->InFly);
        UNIT_ASSERT(scheduler.FindTask(2, client2));
        UNIT_ASSERT(!scheduler.FindTask(2, client2)->InFly);
        CheckCounters(counters, "queue", "total", 100, 100, 1, 1, 1);
        CheckCounters(counters, "task", "compaction0", 100, 100, 1, 0, 1);
        CheckCounters(counters, "task", "compaction1", 0, 0, 0, 1, 0);

        UNIT_ASSERT(!scheduler.RemoveTasks(client1, actorSystem));
        CheckCounters(counters, "queue", "total", 100, 100, 1, 1, 1);
        UNIT_ASSERT(scheduler.RemoveTasks(client2, actorSystem));
        CheckCounters(counters, "queue", "total", 0, 0, 2, 0, 0);
        UNIT_ASSERT(!scheduler.RemoveTasks(client2, actorSystem));
    }

    Y_UNIT_TEST(TestRemoveTasksAfterIdReuse) {
        TTestBasicRuntime runtime;
        SetupTabletServices(runtime);
        SetupLogging(runtime);
        const auto& actorSystem = *runtime.GetActorSystem(0);
        auto client = runtime.AllocateEdgeActor();

        auto counters = MakeIntrusive<::NMonitoring::TDynamicCounters>();
        TScheduler scheduler(counters);
        scheduler.UpdateTime(Now());
        scheduler.Configure(MakeTestConfig(), actorSystem);
        const TEvResourceBroker::TTask task{1, "task", {100, 100}, "compaction0", 0, nullptr};

        // Both normal completion and queued removal must remove the last client entry.
        UNIT_ASSERT(scheduler.SubmitTask(task, client, actorSystem));
        scheduler.ScheduleTasks(actorSystem, [](const TTask&) {});
        UNIT_ASSERT(scheduler.FinishTask(1, client, false, actorSystem).Success);
        UNIT_ASSERT(!scheduler.RemoveTasks(client, actorSystem));
        UNIT_ASSERT(scheduler.SubmitTask(task, client, actorSystem));
        UNIT_ASSERT(scheduler.RemoveQueuedTask(1, client, actorSystem).Success);
        UNIT_ASSERT(!scheduler.RemoveTasks(client, actorSystem));
        CheckCounters(counters, "queue", "total", 0, 0, 1, 0, 0);

        UNIT_ASSERT(scheduler.SubmitTask(task, client, actorSystem));
        UNIT_ASSERT(!scheduler.SubmitTask(task, client, actorSystem));
        UNIT_ASSERT(scheduler.SubmitTask({0, "automatic", {100, 100}, "compaction0", 0, nullptr}, client, actorSystem));
        ui64 generatedId = 0;
        scheduler.ScheduleTasks(actorSystem, [&](const TTask& allocated) {
            if (allocated.TaskId != task.TaskId) {
                generatedId = allocated.TaskId;
            }
        });
        UNIT_ASSERT(generatedId);
        UNIT_ASSERT(scheduler.FindTask(generatedId, client));
        CheckCounters(counters, "queue", "total", 200, 200, 1, 0, 2);

        UNIT_ASSERT(scheduler.RemoveTasks(client, actorSystem));
        UNIT_ASSERT(!scheduler.FindTask(task.TaskId, client));
        UNIT_ASSERT(!scheduler.FindTask(generatedId, client));
        CheckCounters(counters, "queue", "total", 0, 0, 3, 0, 0);
        UNIT_ASSERT(!scheduler.RemoveTasks(client, actorSystem));

        // Reuse the same client and task ID after bulk cleanup, too.
        UNIT_ASSERT(scheduler.SubmitTask(task, client, actorSystem));
        UNIT_ASSERT(scheduler.RemoveTasks(client, actorSystem));
        UNIT_ASSERT(!scheduler.RemoveTasks(client, actorSystem));
        CheckCounters(counters, "queue", "total", 0, 0, 3, 0, 0);
    }

    Y_UNIT_TEST(TestRemoveTasksAfterQueueChanges) {
        TTestBasicRuntime runtime;
        SetupTabletServices(runtime);
        SetupLogging(runtime);
        const auto& actorSystem = *runtime.GetActorSystem(0);
        auto client1 = runtime.AllocateEdgeActor();
        auto client2 = runtime.AllocateEdgeActor();

        auto counters = MakeIntrusive<::NMonitoring::TDynamicCounters>();
        TScheduler scheduler(counters);
        scheduler.UpdateTime(Now());
        auto config = MakeTestConfig();
        scheduler.Configure(config, actorSystem);

        for (const auto& client : {client1, client2}) {
            UNIT_ASSERT(scheduler.SubmitTask({1, "task", {100, 100}, "compaction0", 0, nullptr}, client, actorSystem));
        }
        scheduler.ScheduleTasks(actorSystem, [](const TTask&) {});
        UNIT_ASSERT(scheduler.UpdateTask(1, client1, {200, 200}, 0, "scan", true, actorSystem));
        UNIT_ASSERT(scheduler.UpdateTask(1, client2, {100, 100}, 0, "compaction1", false, actorSystem));

        for (auto& task : *config.MutableTasks()) {
            if (task.GetName() == "scan") {
                task.SetQueueName("queue_compaction1");
            }
        }
        scheduler.Configure(config, actorSystem);
        CheckCounters(counters, "queue", "total", 100, 100, 0, 1, 1);

        UNIT_ASSERT(scheduler.RemoveTasks(client1, actorSystem));
        UNIT_ASSERT(!scheduler.FindTask(1, client1));
        UNIT_ASSERT(scheduler.FindTask(1, client2));
        UNIT_ASSERT(scheduler.FindTask(1, client2)->InFly);
        CheckCounters(counters, "queue", "total", 100, 100, 0, 0, 1);
        UNIT_ASSERT(!scheduler.RemoveTasks(client1, actorSystem));
        UNIT_ASSERT(scheduler.RemoveTasks(client2, actorSystem));
        CheckCounters(counters, "queue", "total", 0, 0, 1, 0, 0);
    }
};

Y_UNIT_TEST_SUITE(TResourceBrokerInstant) {

    Y_UNIT_TEST(TestNotifyActorDiedAfterRollbackAndMerge) {
        TTestBasicRuntime runtime;
        SetupTabletServices(runtime);
        SetupLogging(runtime);
        auto client = runtime.AllocateEdgeActor();
        auto otherClient = runtime.AllocateEdgeActor();
        auto counters = MakeIntrusive<::NMonitoring::TDynamicCounters>();
        NResourceBroker::TResourceBroker broker(MakeTestConfig(), counters, runtime.GetActorSystem(0));

        UNIT_ASSERT(broker.SubmitTaskInstant({1, "other", {100, 100}, "compaction0", 0, nullptr}, otherClient));
        UNIT_ASSERT(broker.SubmitTaskInstant({1, "recipient", {100, 100}, "compaction0", 0, nullptr}, client));
        UNIT_ASSERT(broker.SubmitTaskInstant({2, "donor", {100, 100}, "compaction0", 0, nullptr}, client));

        // A fresh ID reaches queued-task rollback when resources cannot be allocated.
        UNIT_ASSERT(!broker.SubmitTaskInstant({3, "rollback", {500, 500}, "compaction0", 0, nullptr}, client));
        CheckCounters(counters, "queue", "total", 300, 300, 0, 0, 3);
        UNIT_ASSERT(broker.MergeTasksInstant(1, 2, client));
        CheckCounters(counters, "queue", "total", 300, 300, 1, 0, 2);

        broker.NotifyActorDied(TEvResourceBroker::TEvNotifyActorDied(), client);
        CheckCounters(counters, "queue", "total", 100, 100, 2, 0, 1);
        broker.NotifyActorDied(TEvResourceBroker::TEvNotifyActorDied(), client);
        CheckCounters(counters, "queue", "total", 100, 100, 2, 0, 1);

        // Reusing the rolled-back ID must work after the client has been cleaned up.
        UNIT_ASSERT(broker.SubmitTaskInstant({3, "reused", {100, 100}, "compaction0", 0, nullptr}, client));
        UNIT_ASSERT(broker.FinishTaskInstant({3, false}, client));
        broker.NotifyActorDied(TEvResourceBroker::TEvNotifyActorDied(), client);
        CheckCounters(counters, "queue", "total", 100, 100, 3, 0, 1);
        UNIT_ASSERT(broker.FinishTaskInstant({1, false}, otherClient));
        CheckCounters(counters, "queue", "total", 0, 0, 4, 0, 0);
    }

    Y_UNIT_TEST(Test) {
        TTestBasicRuntime runtime;
        SetupTabletServices(runtime);
        SetupLogging(runtime);

        TActorId sender = runtime.AllocateEdgeActor();

        ::NMonitoring::TDynamicCounterPtr counters = MakeIntrusive<::NMonitoring::TDynamicCounters>();
        auto broker = runtime.Register(CreateResourceBrokerActor(MakeTestConfig(), counters));
        WaitForBootstrap(runtime);

        auto rb = GetInstantResourceBroker(runtime, broker, sender);

        bool ok = rb->SubmitTaskInstant({/* taskId */ 1, /* name */ "task-1", /* resources */ {100, 100},
                                         /* type */ "compaction0", /* priority */ 0, /* cookie */ nullptr}, sender);
        UNIT_ASSERT(ok);
        CheckCounters(counters, "queue", "total", 100, 100, 0, 0, 1);

        ok = rb->ReduceTaskResourcesInstant(/* taskId */ 1, /* reduceBy */ {20, 30}, sender);
        UNIT_ASSERT(ok);
        CheckCounters(counters, "queue", "total", 80, 70, 0, 0, 1);

        ok = rb->FinishTaskInstant({/* taskId */ 1, /* cancel */ false}, sender);
        UNIT_ASSERT(ok);
        CheckCounters(counters, "queue", "total", 0, 0, 1, 0, 0);
    }

    Y_UNIT_TEST(TestErrors) {
        TTestBasicRuntime runtime;
        SetupTabletServices(runtime);
        SetupLogging(runtime);

        TActorId sender = runtime.AllocateEdgeActor();

        ::NMonitoring::TDynamicCounterPtr counters = MakeIntrusive<::NMonitoring::TDynamicCounters>();
        auto broker = runtime.Register(CreateResourceBrokerActor(MakeTestConfig(), counters));
        WaitForBootstrap(runtime);

        auto rb = GetInstantResourceBroker(runtime, broker, sender);

        bool ok = rb->SubmitTaskInstant({/* taskId */ 1, /* name */ "task-1", /* resources */ {100, 100},
                                         /* type */ "compaction0", /* priority */ 0, /* cookie */ nullptr}, sender);
        UNIT_ASSERT(ok);
        CheckCounters(counters, "queue", "total", 100, 100, 0, 0, 1);

        ok = rb->SubmitTaskInstant({/* taskId */ 1, /* name */ "task-1", /* resources */ {100500, 100500},
                                    /* type */ "compaction0", /* priority */ 0, /* cookie */ nullptr}, sender);
        UNIT_ASSERT(!ok);
        CheckCounters(counters, "queue", "total", 100, 100, 0, 0, 1);

        ok = rb->ReduceTaskResourcesInstant(/* taskId */ 2, /* reduceBy */ {20, 30}, sender);
        UNIT_ASSERT(!ok);
        CheckCounters(counters, "queue", "total", 100, 100, 0, 0, 1);

        ok = rb->FinishTaskInstant({/* taskId */ 2, /* cancel */ false}, sender);
        UNIT_ASSERT(!ok);
        CheckCounters(counters, "queue", "total", 100, 100, 0, 0, 1);
    }

    Y_UNIT_TEST(TestMerge) {
        TTestBasicRuntime runtime;
        SetupTabletServices(runtime);
        SetupLogging(runtime);

        TActorId sender = runtime.AllocateEdgeActor();

        ::NMonitoring::TDynamicCounterPtr counters = MakeIntrusive<::NMonitoring::TDynamicCounters>();
        auto broker = runtime.Register(CreateResourceBrokerActor(MakeTestConfig(), counters));
        WaitForBootstrap(runtime);

        auto rb = GetInstantResourceBroker(runtime, broker, sender);

        // recipient task
        {
            bool ok = rb->SubmitTaskInstant({/* taskId */ 1, /* name */ "task-1", /* resources */ {100, 200},
                                             /* type */ "compaction0", /* priority */ 0, /* cookie */ nullptr}, sender);
            UNIT_ASSERT(ok);
            CheckCounters(counters, "queue", "total", 100, 200, 0, 0, 1);
        }

        // donor task
        {
            bool ok = rb->SubmitTaskInstant({/* taskId */ 2, /* name */ "task-2", /* resources */ {100, 100},
                                             /* type */ "compaction0", /* priority */ 0, /* cookie */ nullptr}, sender);
            UNIT_ASSERT(ok);
            CheckCounters(counters, "queue", "total", 200, 300, 0, 0, 2);
        }

        // merge tasks
        {
            bool ok = rb->MergeTasksInstant(/* recipientTaskId */ 1, /* donorTaskId */ 2, sender);
            UNIT_ASSERT(ok);

            CheckCounters(counters, "queue", "total", 200, 300, 1, 0, 1);
        }

        // donor task of different type
        {
            bool ok = rb->SubmitTaskInstant({/* taskId */ 3, /* name */ "task-3", /* resources */ {10, 20},
                                             /* type */ "compaction1", /* priority */ 0, /* cookie */ nullptr}, sender);
            UNIT_ASSERT(ok);

            CheckCounters(counters, "queue", "total", 210, 320, 1, 0, 2);
        }

        // merge tasks
        {
            bool ok = rb->MergeTasksInstant(/* recipientTaskId */ 1, /* donorTaskId */ 3, sender);
            UNIT_ASSERT(!ok);

            CheckCounters(counters, "queue", "total", 210, 320, 1, 0, 2);
        }
    }

};

Y_UNIT_TEST_SUITE(TResourceBrokerConfig) {

    Y_UNIT_TEST(UpdateQueues) {
        NKikimrResourceBroker::TResourceBrokerConfig config;
        if (auto* q = config.AddQueues()) {
            q->SetName("queue0");
            q->SetWeight(10);
            q->MutableLimit()->AddResource(1);
            q->MutableLimit()->AddResource(128);
        }

        NKikimrResourceBroker::TResourceBrokerConfig updates;
        if (auto* q = updates.AddQueues()) {
            q->SetName("queue1");
            q->SetWeight(100);
            q->MutableLimit()->SetCpu(10);
            q->MutableLimit()->SetMemory(1024);
        }
        if (auto* q = updates.AddQueues()) {
            q->SetName("queue2");
            q->SetWeight(200);
            q->MutableLimit()->AddResource(20);
            q->MutableLimit()->AddResource(2048);
        }
        NResourceBroker::MergeConfigUpdates(config, updates);

        UNIT_ASSERT_VALUES_EQUAL(config.QueuesSize(), 3);
        UNIT_ASSERT_VALUES_EQUAL(config.GetQueues(0).ShortDebugString(), "Name: \"queue0\" Weight: 10 Limit { Resource: 1 Resource: 128 }");
        UNIT_ASSERT_VALUES_EQUAL(config.GetQueues(1).ShortDebugString(), "Name: \"queue1\" Weight: 100 Limit { Cpu: 10 Memory: 1024 }");
        UNIT_ASSERT_VALUES_EQUAL(config.GetQueues(2).ShortDebugString(), "Name: \"queue2\" Weight: 200 Limit { Cpu: 20 Memory: 2048 }");

        updates.Clear();
        if (auto* q = updates.AddQueues()) {
            q->SetName("queue0");
            q->MutableLimit()->AddResource(2);
        }
        if (auto* q = updates.AddQueues()) {
            q->SetName("queue1");
            q->MutableLimit()->SetCpu(15);
        }
        NResourceBroker::MergeConfigUpdates(config, updates);

        UNIT_ASSERT_VALUES_EQUAL(config.QueuesSize(), 3);
        UNIT_ASSERT_VALUES_EQUAL(config.GetQueues(0).ShortDebugString(), "Name: \"queue0\" Weight: 10 Limit { Resource: 2 Resource: 128 Cpu: 2 }");
        UNIT_ASSERT_VALUES_EQUAL(config.GetQueues(1).ShortDebugString(), "Name: \"queue1\" Weight: 100 Limit { Cpu: 15 Memory: 1024 }");
        UNIT_ASSERT_VALUES_EQUAL(config.GetQueues(2).ShortDebugString(), "Name: \"queue2\" Weight: 200 Limit { Cpu: 20 Memory: 2048 }");

        updates.Clear();
        if (auto* q = updates.AddQueues()) {
            q->SetName("queue0");
            q->MutableLimit()->SetCpu(3);
            q->MutableLimit()->SetMemory(256);
        }
        NResourceBroker::MergeConfigUpdates(config, updates);

        UNIT_ASSERT_VALUES_EQUAL(config.QueuesSize(), 3);
        UNIT_ASSERT_VALUES_EQUAL(config.GetQueues(0).ShortDebugString(), "Name: \"queue0\" Weight: 10 Limit { Resource: 3 Resource: 256 Cpu: 3 Memory: 256 }");
        UNIT_ASSERT_VALUES_EQUAL(config.GetQueues(1).ShortDebugString(), "Name: \"queue1\" Weight: 100 Limit { Cpu: 15 Memory: 1024 }");
        UNIT_ASSERT_VALUES_EQUAL(config.GetQueues(2).ShortDebugString(), "Name: \"queue2\" Weight: 200 Limit { Cpu: 20 Memory: 2048 }");
    }

    Y_UNIT_TEST(UpdateTasks) {
        NKikimrResourceBroker::TResourceBrokerConfig config;
        if (auto* t = config.AddTasks()) {
            t->SetName("task0");
            t->SetQueueName("queue0");
            t->SetDefaultDuration(TDuration::Seconds(1).GetValue());
        }

        NKikimrResourceBroker::TResourceBrokerConfig updates;
        if (auto* t = updates.AddTasks()) {
            t->SetName("task1");
            t->SetQueueName("queue1");
            t->SetDefaultDuration(TDuration::Seconds(2).GetValue());
        }
        if (auto* t = updates.AddTasks()) {
            t->SetName("task2");
            t->SetQueueName("queue2");
            t->SetDefaultDuration(TDuration::Seconds(3).GetValue());
        }
        NResourceBroker::MergeConfigUpdates(config, updates);

        UNIT_ASSERT_VALUES_EQUAL(config.TasksSize(), 3);
        UNIT_ASSERT_VALUES_EQUAL(config.GetTasks(0).ShortDebugString(), "Name: \"task0\" QueueName: \"queue0\" DefaultDuration: 1000000");
        UNIT_ASSERT_VALUES_EQUAL(config.GetTasks(1).ShortDebugString(), "Name: \"task1\" QueueName: \"queue1\" DefaultDuration: 2000000");
        UNIT_ASSERT_VALUES_EQUAL(config.GetTasks(2).ShortDebugString(), "Name: \"task2\" QueueName: \"queue2\" DefaultDuration: 3000000");

        updates.Clear();
        if (auto* t = updates.AddTasks()) {
            t->SetName("task0");
            t->SetQueueName("changed0");
        }
        if (auto* t = updates.AddTasks()) {
            t->SetName("task1");
            t->SetDefaultDuration(TDuration::Seconds(4).GetValue());
        }
        NResourceBroker::MergeConfigUpdates(config, updates);

        UNIT_ASSERT_VALUES_EQUAL(config.TasksSize(), 3);
        UNIT_ASSERT_VALUES_EQUAL(config.GetTasks(0).ShortDebugString(), "Name: \"task0\" QueueName: \"changed0\" DefaultDuration: 1000000");
        UNIT_ASSERT_VALUES_EQUAL(config.GetTasks(1).ShortDebugString(), "Name: \"task1\" QueueName: \"queue1\" DefaultDuration: 4000000");
        UNIT_ASSERT_VALUES_EQUAL(config.GetTasks(2).ShortDebugString(), "Name: \"task2\" QueueName: \"queue2\" DefaultDuration: 3000000");
    }

    Y_UNIT_TEST(UpdateResourceLimit) {
        NKikimrResourceBroker::TResourceBrokerConfig config;
        if (auto* r = config.MutableResourceLimit()) {
            r->SetCpu(10);
            r->SetMemory(1024);
        }

        NKikimrResourceBroker::TResourceBrokerConfig updates;
        if (auto* r = updates.MutableResourceLimit()) {
            r->AddResource(20);
            r->SetMemory(2048);
        }
        NResourceBroker::MergeConfigUpdates(config, updates);

        UNIT_ASSERT_VALUES_EQUAL(config.ShortDebugString(), "ResourceLimit { Cpu: 20 Memory: 2048 }");
    }

    Y_UNIT_TEST(DefaultConfig) {
        auto config = MakeDefaultConfig();

        Cerr << config.DebugString() << Endl;

        ui64 queuesCpu = 0;
        for (const auto& q : config.GetQueues()) {
            queuesCpu += q.GetLimit().GetCpu();
        }
        Cerr << "Total queues cpu: " << queuesCpu;

        // see https://github.com/ydb-platform/ydb/issues/18513
        UNIT_ASSERT_LE(queuesCpu, config.GetResourceLimit().GetCpu());
    }

} // TResourceBrokerConfig

} // NKikimr
