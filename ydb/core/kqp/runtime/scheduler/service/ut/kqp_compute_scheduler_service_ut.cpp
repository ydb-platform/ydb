#include <ydb/core/kqp/runtime/scheduler/service/service.h>
#include <ydb/core/kqp/runtime/scheduler/kqp_compute_scheduler_service.h>
#include <ydb/core/kqp/runtime/scheduler/kqp_schedulable_memory.h>
#include <ydb/core/kqp/runtime/scheduler/kqp_schedulable_task.h>

#include <ydb/services/workload_manager/events.h>
#include <ydb/services/workload_manager/service/service.h>
#include <ydb/services/workload_manager/ut/common/workload_service_ut_common.h>
#include <ydb/core/kqp/counters/kqp_counters.h>
#include <ydb/core/kqp/node_service/kqp_node_service.h>
#include <ydb/core/kqp/node_service/kqp_query_control_plane.h>
#include <ydb/core/kqp/runtime/scheduler/tree/dynamic.h>
#include <ydb/core/testlib/basics/appdata.h>
#include <ydb/library/actors/interconnect/interconnect.h>
#include <ydb/library/actors/core/subsystems/stats.h>

#include <ydb/core/base/memory_controller_iface.h>
#include <ydb/core/cms/console/console.h>
#include <ydb/core/kqp/common/simple/services.h>
#include <ydb/core/kqp/rm_service/kqp_rm_service.h>
#include <ydb/core/testlib/basics/appdata.h>
#include <ydb/core/testlib/basics/runtime.h>
#include <ydb/library/testlib/helpers.h>

#include <util/generic/size_literals.h>

namespace NKikimr::NKqp {

using namespace NWorkloadManager;

namespace {

class TUserPoolStats final : public NActors::TActorSystemStatsSubSystem {
public:
    void GetExecutorPoolState(i16 poolId, NActors::TExecutorPoolState& state) const override {
        UNIT_ASSERT_VALUES_EQUAL(poolId, 0); // UserPoolId in the test runtime
        state.CurrentLimit = 1;
        state.MaxLimit = 16;
        state.PossibleMaxLimit = Potential;
    }
    void GetPoolStats(ui32, NActors::TExecutorPoolStats&, TVector<NActors::TExecutorThreadStats>&) const override {}
    void GetPoolStats(ui32, NActors::TExecutorPoolStats&, TVector<NActors::TExecutorThreadStats>&, TVector<NActors::TExecutorThreadStats>&) const override {}
    void GetExecutorPoolStates(std::vector<NActors::TExecutorPoolState>&) const override {}
    void GetHarmonizerStats(NActors::THarmonizerStats&) const override {}

    float Potential = 8;
};

struct TCpuLimitFixture {
    TTestBasicRuntime Runtime;
    TUserPoolStats* Stats = nullptr;
    NScheduler::TComputeSchedulerPtr Scheduler;
    TActorId Service;
    TActorId Sender;
    TVector<NScheduler::TSchedulableTaskPtr> Tasks;

    TCpuLimitFixture() {
        Runtime.SetupNodeSubSystems = [this](ui32, NActors::TActorSystemSetup* setup) {
            auto stats = std::make_unique<TUserPoolStats>();
            Stats = stats.get();
            setup->RegisterSubSystem<NActors::TActorSystemStatsSubSystem>(std::move(stats));
        };
        Runtime.Initialize(TAppPrepare().Unwrap());
        Scheduler = std::make_shared<NScheduler::TComputeScheduler>(
            MakeIntrusive<NMonitoring::TDynamicCounters>(),
            NScheduler::TOptions{.MemoryEnabled = true});
        Runtime.RegisterService(NWorkloadManager::MakeResourcePoolRegistryId(Runtime.GetNodeId()), Runtime.AllocateEdgeActor());
        Runtime.GetAppData().KqpComputeScheduler = Scheduler;
        const auto memoryController = Runtime.AllocateEdgeActor();
        Runtime.RegisterService(NMemory::MakeMemoryControllerId(), memoryController);
        Service = Runtime.Register(CreateKqpComputeSchedulerService(TDuration::Hours(1)));
        Runtime.GrabEdgeEvent<NMemory::TEvConsumerRegister>(memoryController);
        Sender = Runtime.AllocateEdgeActor();
        UNIT_ASSERT_VALUES_EQUAL(Scheduler->GetTotalCpuLimit(), 8);
    }

    void AddPool(const TString& poolId, double limitPercent, double guaranteePercent) {
        NResourcePool::TPoolSettings settings;
        settings.TotalCpuLimitPercentPerNode = limitPercent;
        settings.TotalCpuGuaranteePercentPerNode = guaranteePercent;
        settings.TotalMemoryLimitPercentPerNode = 30;
        Runtime.Send(IEventHandle::Create(Service, Sender, NActors::NewEvent<NScheduler::TEvAddPool>("db", poolId, settings)));
    }

    void Tick(float cpu) {
        Stats->Potential = cpu;
        Runtime.Send(IEventHandle::Create(Service, Sender, NActors::NewEvent<NActors::TEvents::TEvWakeup>()));
    }

    NScheduler::NHdrf::NDynamic::TQueryPtr AddDemand(const TString& poolId, ui64 queryId, ui64 demand) {
        auto query = Scheduler->AddOrUpdateQuery("db", poolId, queryId);
        for (ui64 i = 0; i < demand; ++i) {
            Tasks.push_back(std::make_shared<NScheduler::TSchedulableTask>(query));
            Tasks.back()->IncreaseThrottle();
        }
        return query;
    }
};

} // namespace

Y_UNIT_TEST_SUITE(KqpComputeSchedulerService) {

    Y_UNIT_TEST(PotentialUserPoolCapacityRescalesLiveSnapshot) {
        TCpuLimitFixture f;
        f.AddPool("a", 50, 50);
        f.AddPool("b", 50, 50);
        f.Runtime.Send(IEventHandle::Create(f.Service, f.Sender, NActors::NewEvent<NMemory::TEvConsumerLimit>(1000_MB)));
        auto a = f.AddDemand("a", 1, 8);
        auto b = f.AddDemand("b", 2, 8);
        for (ui64 cpu : {8, 4, 2, 8}) {
            auto previous = f.Scheduler->GetStaticTree();
            f.Tick(cpu);
            const auto tree = f.Scheduler->GetStaticTree();
            UNIT_ASSERT_VALUES_EQUAL(tree->TotalCpuLimit, cpu);
            UNIT_ASSERT_VALUES_EQUAL(tree == previous, previous->TotalCpuLimit == cpu);
            for (const auto& query : {a, b}) {
                const auto attrs = query->GetParent()->GetConfiguredAttributes();
                UNIT_ASSERT_VALUES_EQUAL(attrs.GetCpuLimit(), cpu / 2);
                UNIT_ASSERT_VALUES_EQUAL(attrs.GetCpuGuarantee(), cpu / 2);
                UNIT_ASSERT_VALUES_EQUAL(attrs.GetReadLimit(), TDuration::MilliSeconds(500));
                UNIT_ASSERT_VALUES_EQUAL(attrs.GetMemoryLimit(), 300_MB);
                UNIT_ASSERT_VALUES_EQUAL(query->GetSnapshot()->CpuFairShare, cpu / 2);
            }
        }
        f.Tick(2.25f);
        UNIT_ASSERT_VALUES_EQUAL(f.Scheduler->GetTotalCpuLimit(), 3);
        f.Tick(0);
        UNIT_ASSERT_VALUES_EQUAL(f.Scheduler->GetTotalCpuLimit(), 1);
    }

    Y_UNIT_TEST(FractionalShareSurvivesUserPoolCapacityDrop) {
        TCpuLimitFixture f;
        f.AddPool("a", -1, 85);
        f.AddPool("b", -1, 15);
        const auto a = f.AddDemand("a", 1, 8);
        const auto b = f.AddDemand("b", 2, 8);
        f.Tick(8);
        UNIT_ASSERT_VALUES_EQUAL(b->GetParent()->GetConfiguredAttributes().GetCpuGuarantee(), 1);
        UNIT_ASSERT_VALUES_EQUAL(b->GetSnapshot()->CpuFairShare, 1);

        // The balance from the 8-CPU snapshot survives the policy update.
        for (ui64 expectedB : {1, 0}) {
            f.Tick(4);
            UNIT_ASSERT_VALUES_EQUAL(a->GetParent()->GetConfiguredAttributes().GetCpuGuarantee(), 3);
            UNIT_ASSERT_VALUES_EQUAL(b->GetParent()->GetConfiguredAttributes().GetCpuGuarantee(), 0);
            UNIT_ASSERT_VALUES_EQUAL(a->GetSnapshot()->CpuFairShare + b->GetSnapshot()->CpuFairShare, 4);
            UNIT_ASSERT_VALUES_EQUAL(b->GetSnapshot()->CpuFairShare, expectedB);
        }
    }

    Y_UNIT_TEST(WakesThrottledTaskWhenCpuFairShareBecomesPositive) {
        using TTask = NScheduler::TSchedulableTask;
        TCpuLimitFixture f;
        f.AddPool("pool", 0, -1);
        const auto a = f.Scheduler->AddOrUpdateQuery("db", "pool", 1);
        const auto b = f.Scheduler->AddOrUpdateQuery("db", "pool", 2);
        const auto workerA = f.Runtime.AllocateEdgeActor();
        const auto workerB = f.Runtime.AllocateEdgeActor();
        const auto taskA = std::make_shared<TTask>(a);
        const auto taskB = std::make_shared<TTask>(b);
        taskA->RegisterForResume(workerA);
        taskB->RegisterForResume(workerB);
        taskA->IncreaseThrottle();
        taskB->IncreaseThrottle();
        UNIT_ASSERT_VALUES_EQUAL(a->ResumeTasks(1), 0); // No actor context on the test thread.

        auto grabWakeup = [&](const TActorId& worker) {
            return f.Runtime.GrabEdgeEvent<TTask::TResumeEventType>(worker, TDuration::MilliSeconds(10));
        };
        auto assertNoWakeups = [&] {
            // Tick delivers the service event synchronously. Inspect the dedicated worker
            // mailboxes without dispatching (waiting for an absent event can throw).
            UNIT_ASSERT(f.Runtime.CaptureMailboxEvents(workerA.Hint(), workerA.NodeId()).empty());
            UNIT_ASSERT(f.Runtime.CaptureMailboxEvents(workerB.Hint(), workerB.NodeId()).empty());
        };
        f.Tick(8);
        UNIT_ASSERT_VALUES_EQUAL(a->GetSnapshot()->CpuFairShare, 0);
        UNIT_ASSERT_VALUES_EQUAL(b->GetSnapshot()->CpuFairShare, 0);
        assertNoWakeups();

        NResourcePool::TPoolSettings settings;
        settings.TotalCpuLimitPercentPerNode = 12.5;
        f.Runtime.Send(IEventHandle::Create(f.Service, f.Sender,
            NActors::NewEvent<NWorkloadManager::TEvUpdatePoolInfo>("db", "pool", settings, std::nullopt)));
        f.Tick(8);
        const auto wakeupA = grabWakeup(workerA);
        const auto wakeupB = grabWakeup(workerB);
        UNIT_ASSERT(wakeupA && TTask::IsResumeEvent(wakeupA));
        UNIT_ASSERT(wakeupB && TTask::IsResumeEvent(wakeupB));
        UNIT_ASSERT_VALUES_EQUAL(a->GetSnapshot()->CpuFairShare, 1);
        UNIT_ASSERT_VALUES_EQUAL(b->GetSnapshot()->CpuFairShare, 1);
        // Both are notified, but only one can use the shared slot.
        UNIT_ASSERT(taskA->TryIncreaseUsage());
        UNIT_ASSERT(!taskB->TryIncreaseUsage());
        taskA->DecreaseUsage(TDuration::Zero(), TTask::CPU_DEFAULT);

        f.Tick(8);
        assertNoWakeups(); // No extra wakeup when the share stays positive.
    }

    Y_UNIT_TEST(WakesQueryWhenPoolFairShareStaysPositive) {
        using TTask = NScheduler::TSchedulableTask;
        TCpuLimitFixture f;
        f.AddPool("pool", 12.5, -1);
        const auto a = f.AddDemand("pool", 1, 1);
        const auto b = f.Scheduler->AddOrUpdateQuery("db", "pool", 2);
        f.Tick(8);
        UNIT_ASSERT_VALUES_EQUAL(a->GetSnapshot()->CpuFairShare, 1);
        UNIT_ASSERT_VALUES_EQUAL(b->GetSnapshot()->CpuFairShare, 0);

        const auto worker = f.Runtime.AllocateEdgeActor();
        const auto task = std::make_shared<TTask>(b);
        task->RegisterForResume(worker);
        task->IncreaseThrottle();

        f.Tick(8);
        const auto wakeup = f.Runtime.GrabEdgeEvent<TTask::TResumeEventType>(worker, TDuration::MilliSeconds(10));
        UNIT_ASSERT(wakeup);
        UNIT_ASSERT(TTask::IsResumeEvent(wakeup));
        UNIT_ASSERT_VALUES_EQUAL(a->GetSnapshot()->CpuFairShare, 1);
        UNIT_ASSERT_VALUES_EQUAL(b->GetSnapshot()->CpuFairShare, 1);
    }

    Y_UNIT_TEST(ResizeRetriesDesiredPercentagesAfterSiblingRemoval) {
        TCpuLimitFixture f;
        f.Tick(2);
        f.AddPool("a", 100, 60);
        f.AddPool("b", 100, 60); // Individually rounded guarantees would fit.
        const auto a = f.Scheduler->GetOrCreateMemoryPool("db", "a");
        UNIT_ASSERT(!a->GetConfiguredAttributes().CpuGuarantee);
        f.Tick(8);
        UNIT_ASSERT(!a->GetConfiguredAttributes().CpuGuarantee);
        UNIT_ASSERT_VALUES_EQUAL(a->GetConfiguredAttributes().GetCpuLimit(), 8);
        f.Runtime.Send(IEventHandle::Create(f.Service, f.Sender, NActors::NewEvent<NMemory::TEvConsumerLimit>(500_MB)));
        UNIT_ASSERT_VALUES_EQUAL(a->GetConfiguredAttributes().GetMemoryLimit(), 150_MB);
        for (int i = 0; i < 2; ++i) {
            f.Runtime.Send(IEventHandle::Create(f.Service, f.Sender,
                NActors::NewEvent<NWorkloadManager::TEvUpdatePoolInfo>("db", "b", std::nullopt, std::nullopt)));
        }
        UNIT_ASSERT_VALUES_EQUAL(a->GetConfiguredAttributes().GetCpuGuarantee(), 4);
        f.Tick(4);
        UNIT_ASSERT(!f.Scheduler->GetStaticTree()->GetDatabase("db")->GetPool("b"));
        UNIT_ASSERT_VALUES_EQUAL(a->GetConfiguredAttributes().GetCpuGuarantee(), 2);
        f.Runtime.Send(IEventHandle::Create(f.Service, f.Sender,
            NActors::NewEvent<NWorkloadManager::TEvUpdatePoolInfo>("db", "a", NResourcePool::TPoolSettings(), std::nullopt)));
        f.Tick(8);
        UNIT_ASSERT(!a->GetConfiguredAttributes().CpuLimit);
        UNIT_ASSERT(!a->GetConfiguredAttributes().CpuGuarantee);
    }

    Y_UNIT_TEST(InvalidPolicyEventsDoNotPoisonLaterUpdates) {
        TTestBasicRuntime runtime;
        runtime.Initialize(TAppPrepare().Unwrap());
        auto scheduler = std::make_shared<NScheduler::TComputeScheduler>(
            MakeIntrusive<NMonitoring::TDynamicCounters>(),
            NScheduler::TOptions{.MemoryEnabled = true});
        runtime.GetAppData().KqpComputeScheduler = scheduler;
        const auto memory = runtime.AllocateEdgeActor();
        runtime.RegisterService(NMemory::MakeMemoryControllerId(), memory);
        runtime.RegisterService(NWorkloadManager::MakeResourcePoolRegistryId(runtime.GetNodeId()), runtime.AllocateEdgeActor());
        const auto service = runtime.Register(CreateKqpComputeSchedulerService(TDuration::Hours(1)));
        runtime.GrabEdgeEvent<NMemory::TEvConsumerRegister>(memory);
        const auto sender = runtime.AllocateEdgeActor();

        const auto initial = scheduler->GetStaticTree();
        auto* badDb = NActors::NewEvent<NScheduler::TEvAddDatabase>("invalid");
        badDb->Weight = -1;
        runtime.Send(IEventHandle::Create(service, sender, badDb));
        auto* badPool = NActors::NewEvent<NScheduler::TEvAddPool>("db", "pool");
        badPool->Weight = 0;
        runtime.Send(IEventHandle::Create(service, sender, badPool));
        UNIT_ASSERT(scheduler->GetStaticTree() == initial);

        NResourcePool::TPoolSettings settings;
        settings.TotalCpuLimitPercentPerNode = 50;
        settings.TotalMemoryLimitPercentPerNode = 30;
        runtime.Send(IEventHandle::Create(service, sender, NActors::NewEvent<NScheduler::TEvAddPool>("db", "pool", settings)));
        const auto accepted = scheduler->GetStaticTree();
        UNIT_ASSERT(!accepted->GetDatabase("invalid"));
        const auto pool = scheduler->GetOrCreateMemoryPool("db", "pool");
        UNIT_ASSERT_VALUES_EQUAL(pool->GetConfiguredAttributes().GetReadLimit(), TDuration::MilliSeconds(500));

        settings.TotalCpuLimitPercentPerNode = 101;
        settings.TotalMemoryLimitPercentPerNode = 75;
        runtime.Send(IEventHandle::Create(service, sender,
            NActors::NewEvent<NWorkloadManager::TEvUpdatePoolInfo>("db", "pool", settings, std::nullopt)));
        UNIT_ASSERT(scheduler->GetStaticTree() == accepted);
        runtime.Send(IEventHandle::Create(service, memory, NActors::NewEvent<NMemory::TEvConsumerLimit>(1000_MB)));
        UNIT_ASSERT_VALUES_EQUAL(pool->GetConfiguredAttributes().GetMemoryLimit(), 300_MB);
        UNIT_ASSERT_VALUES_EQUAL(pool->GetConfiguredAttributes().GetReadLimit(), TDuration::MilliSeconds(500));
    }

    Y_UNIT_TEST(OnlyChangedDatabaseWeightsPublishPolicy) {
        TTestBasicRuntime runtime;
        runtime.Initialize(TAppPrepare().Unwrap());
        auto scheduler = std::make_shared<NScheduler::TComputeScheduler>(
            MakeIntrusive<NMonitoring::TDynamicCounters>(), NScheduler::TOptions{});
        runtime.GetAppData().KqpComputeScheduler = scheduler;
        const auto memory = runtime.AllocateEdgeActor();
        runtime.RegisterService(NMemory::MakeMemoryControllerId(), memory);
        const auto service = runtime.Register(CreateKqpComputeSchedulerService(TDuration::Hours(1)));
        runtime.GrabEdgeEvent<NMemory::TEvConsumerRegister>(memory);
        const auto sender = runtime.AllocateEdgeActor();
        auto add = [&](double weight) {
            auto ev = NActors::MakeEventUnique<NScheduler::TEvAddDatabase>("db");
            ev->Weight = weight;
            runtime.Send(IEventHandle::Create(service, sender, ev.release()));
            return scheduler->GetStaticTree();
        };
        const auto first = add(1);
        UNIT_ASSERT(first->GetDatabase("db"));
        UNIT_ASSERT(add(1) == first);
        const auto changed = add(2);
        UNIT_ASSERT(changed != first);
        UNIT_ASSERT_VALUES_EQUAL(changed->GetDatabase("db")->GetWeight(), 2);
        UNIT_ASSERT(add(2) == changed);
    }

    Y_UNIT_TEST_TWIN(SchemeObservationDuringRemoval, ObservedBeforeConfirmation) {
        TCpuLimitFixture f;
        const auto wm = f.Runtime.GetLocalServiceId(NWorkloadManager::MakeResourcePoolRegistryId(f.Runtime.GetNodeId()));
        auto expectSubscription = [&] {
            auto ev = f.Runtime.GrabEdgeEvent<NWorkloadManager::TEvSubscribeOnPoolChanges>(wm, TDuration::Seconds(1));
            UNIT_ASSERT(ev);
            UNIT_ASSERT_VALUES_EQUAL(ev->Get()->PoolId, "pool");
        };
        auto remove = [&] {
            f.Runtime.Send(new IEventHandle(f.Service, wm, new TEvUpdatePoolInfo("db", "pool", std::nullopt, std::nullopt)));
        };
        auto pool = [&] { return f.Scheduler->GetStaticTree()->GetDatabase("db")->GetPool("pool"); };

        f.AddPool("pool", 50, -1);
        expectSubscription();
        remove();
        expectSubscription();
        if (!ObservedBeforeConfirmation) {
            // An ordinary duplicate must not cancel a pending removal.
            f.Runtime.Send(new IEventHandle(f.Service, f.Sender, new NScheduler::TEvAddPool("db", "pool")));
            remove();
            UNIT_ASSERT(!pool());
        }

        f.Runtime.Send(new IEventHandle(f.Service, f.Sender, new NScheduler::TEvAddPool("db", "pool")));
        if (ObservedBeforeConfirmation) {
            UNIT_ASSERT_VALUES_EQUAL(pool()->GetCpuLimit(), 4);
        } else {
            expectSubscription();
        }
        NResourcePool::TPoolSettings settings;
        settings.TotalCpuLimitPercentPerNode = 25;
        f.Runtime.Send(new IEventHandle(f.Service, wm, new TEvUpdatePoolInfo("db", "pool", settings, std::nullopt)));
        UNIT_ASSERT_VALUES_EQUAL(pool()->GetCpuLimit(), 2);
    }

    Y_UNIT_TEST_TWIN(QueryRegistersPoolAfterRemoval, DefaultPool) {
        TTestBasicRuntime runtime;
        runtime.Initialize(TAppPrepare().Unwrap());
        auto scheduler = std::make_shared<NScheduler::TComputeScheduler>(
            MakeIntrusive<NMonitoring::TDynamicCounters>(),
            NScheduler::TOptions{.MemoryEnabled = false});
        runtime.GetAppData().KqpComputeScheduler = scheduler;
        const auto wm = runtime.AllocateEdgeActor();
        runtime.RegisterService(NWorkloadManager::MakeResourcePoolRegistryId(runtime.GetNodeId()), wm);
        const auto service = runtime.Register(CreateKqpComputeSchedulerService(TDuration::Hours(1)));
        const auto sender = runtime.AllocateEdgeActor();
        const TString poolId = DefaultPool ? NResourcePool::DEFAULT_POOL_ID : "pool";
        auto expectSubscription = [&] {
            auto ev = runtime.GrabEdgeEvent<NWorkloadManager::TEvSubscribeOnPoolChanges>(wm);
            UNIT_ASSERT_VALUES_EQUAL(ev->Get()->DatabaseId, "db");
            UNIT_ASSERT_VALUES_EQUAL(ev->Get()->PoolId, poolId);
        };
        runtime.Send(IEventHandle::Create(service, sender, NActors::NewEvent<NScheduler::TEvAddPool>("db", poolId)), 0, true);
        expectSubscription();
        auto remove = [&] {
            runtime.Send(IEventHandle::Create(service, wm,
                NActors::NewEvent<NWorkloadManager::TEvUpdatePoolInfo>("db", poolId, std::nullopt, std::nullopt)));
        };
        remove();
        expectSubscription();
        remove();
        UNIT_ASSERT(!scheduler->GetStaticTree()->GetDatabase("db")->GetPool(poolId));

        auto add = THolder(NActors::NewEvent<NScheduler::TEvAddQuery>());
        add->DatabaseId = "db";
        if (!DefaultPool) {
            add->PoolId = poolId;
        }
        add->QueryId = 42;
        runtime.Send(IEventHandle::Create(service, sender, add.Release()), 0, true);
        auto response = runtime.GrabEdgeEvent<NScheduler::TEvQueryResponse>(sender);
        UNIT_ASSERT_VALUES_EQUAL(response->Cookie, 42);
        UNIT_ASSERT(response->Get()->Query);
        UNIT_ASSERT_VALUES_EQUAL(response->Get()->Query->GetFullPoolId().PoolId, poolId);
        UNIT_ASSERT_VALUES_EQUAL(response->Get()->Query->GetFullPoolId().DatabaseId, "db");
        expectSubscription();
    }

    Y_UNIT_TEST_TWIN(NewPoolSnapshotPrecedesQueryResponse, MemoryEnabled) {
        // The runtime pool may be new, or already created by memory accounting or reads.
        for (ui32 precreated : {0u, 1u, 2u}) {
            TTestBasicRuntime runtime;
            runtime.Initialize(TAppPrepare().Unwrap());
            auto scheduler = std::make_shared<NScheduler::TComputeScheduler>(
                MakeIntrusive<NMonitoring::TDynamicCounters>(),
                NScheduler::TOptions{.MemoryEnabled = MemoryEnabled});
            auto configuration = std::make_unique<NScheduler::NHdrf::NStatic::TRoot>(4, 1000);
            auto& database = configuration->GetOrCreateDatabase("db");
            database.GetOrCreatePool("existing");
            database.GetOrCreatePool("pool");
            scheduler->UpdateConfiguration(std::move(configuration));
            auto existing = scheduler->AddOrUpdateQuery("db", "existing", 1);
            const auto previous = existing->GetSnapshot();
            UNIT_ASSERT(previous);
            if (precreated == 1) {
                scheduler->GetOrCreateMemoryPool("db", "pool");
            } else if (precreated == 2) {
                UNIT_ASSERT(scheduler->GetReadQuery("db", "pool"));
            }
            UNIT_ASSERT(existing->GetSnapshot() == previous);

            runtime.GetAppData().KqpComputeScheduler = scheduler;
            runtime.RegisterService(NMemory::MakeMemoryControllerId(), runtime.AllocateEdgeActor());
            runtime.RegisterService(MakeKqpRmServiceID(runtime.GetNodeId()), runtime.AllocateEdgeActor());
            runtime.RegisterService(NWorkloadManager::MakeResourcePoolRegistryId(runtime.GetNodeId()), runtime.AllocateEdgeActor());
            const auto service = runtime.Register(CreateKqpComputeSchedulerService(TDuration::Hours(1)));
            const auto sender = runtime.AllocateEdgeActor();
            NResourcePool::TPoolSettings settings;
            settings.TotalMemoryLimitPercentPerNode = 30;
            runtime.Send(IEventHandle::Create(service, sender, NActors::NewEvent<NScheduler::TEvAddPool>("db", "pool", settings)), 0, true);

            auto registerQuery = [&](ui64 id) {
                auto event = NActors::MakeEventUnique<NScheduler::TEvAddQuery>();
                event->DatabaseId = "db";
                event->PoolId = "pool";
                event->QueryId = id;
                runtime.Send(IEventHandle::Create(service, sender, event.release(), 0, id), 0, true);
                return runtime.GrabEdgeEvent<NScheduler::TEvQueryResponse>(sender)->Get()->Query;
            };

            auto first = registerQuery(2);
            UNIT_ASSERT(first);
            UNIT_ASSERT(first->GetSnapshot());
            UNIT_ASSERT(!first->GetSnapshot()->IsDetached());
            UNIT_ASSERT(existing->GetSnapshot() != previous);
            const auto updated = existing->GetSnapshot();
            auto second = registerQuery(3);
            UNIT_ASSERT(second);
            UNIT_ASSERT(existing->GetSnapshot() == updated);
            UNIT_ASSERT(registerQuery(2) == first);
            UNIT_ASSERT(existing->GetSnapshot() == updated);

            if (MemoryEnabled) {
                UNIT_ASSERT_VALUES_EQUAL(first->GetSnapshot()->MemoryFairShare, 300);
                UNIT_ASSERT(second->GetSnapshot());
                UNIT_ASSERT_VALUES_EQUAL(second->GetSnapshot()->MemoryFairShare, 300);
                NScheduler::TSchedulableMemory firstMemory(first);
                NScheduler::TSchedulableMemory secondMemory(second);
                UNIT_ASSERT(!firstMemory.TryIncreaseUsage(301, false));
                UNIT_ASSERT(firstMemory.TryIncreaseUsage(200, false));
                UNIT_ASSERT(secondMemory.TryIncreaseUsage(100, false));
                UNIT_ASSERT(!secondMemory.TryIncreaseUsage(1, false));
                firstMemory.DecreaseUsage(200);
                secondMemory.DecreaseUsage(100);
            }
        }
    }

    /* Scenario:
        - Cancel a remote Start while waiting for QueryResponse.
        - Release only this Start's registration; preserve other owners and the canonical pointer.
        - A nullptr response must not produce RemoveQuery.
     */
    Y_UNIT_TEST_TWIN(CancelledStartReleasesOnlyItsRegistration, Enabled) {
        for (const ui32 otherOwners : {0u, 1u, 2u}) {
            NActors::TTestActorRuntime runtime(2);
            auto names = MakeIntrusive<NActors::TTableNameserverSetup>();
            for (ui32 node = 0; node < runtime.GetNodeCount(); ++node) {
                names->StaticNodeTable[runtime.GetNodeId(node)] = std::make_pair(TString("localhost"), 10000u + node);
            }
            for (ui32 node = 0; node < runtime.GetNodeCount(); ++node) {
                runtime.AddLocalService(NActors::GetNameserviceActorId(),
                    NActors::TActorSetupCmd(NActors::CreateNameserverTable(names), NActors::TMailboxType::ReadAsFilled,
                        runtime.InterconnectPoolId()), node);
            }
            runtime.Initialize(TAppPrepare().Unwrap());
            runtime.SetScheduledEventFilter([](auto&, auto&, auto, auto&) { return false; });
            const auto executer = runtime.AllocateEdgeActor(1);
            const auto schedulerActor = runtime.AllocateEdgeActor();
            runtime.RegisterService(MakeKqpSchedulerServiceId(runtime.GetNodeId(0)), schedulerActor);
            auto counters = MakeIntrusive<TKqpCounters>(MakeIntrusive<NMonitoring::TDynamicCounters>());
            NScheduler::TComputeScheduler scheduler(counters->GetKqpCounters(), {});
            auto configuration = std::make_unique<NScheduler::NHdrf::NStatic::TRoot>();
            configuration->GetOrCreateDatabase("database").GetOrCreatePool("pool");
            scheduler.UpdateConfiguration(std::move(configuration));
            NScheduler::NHdrf::NDynamic::TQueryPtr canonical;
            if (Enabled) {
                for (ui32 i = 0; i < otherOwners; ++i) {
                    canonical = scheduler.AddOrUpdateQuery("database", "pool", 42);
                }
            }
            auto state = std::make_shared<TNodeState>();
            std::shared_ptr<NRm::IKqpResourceManager> resourceManager;
            std::shared_ptr<NComputeActor::IKqpNodeComputeActorFactory> factory;
            const auto manager = runtime.Register(CreateKqpQueryManager(counters, state, resourceManager, factory, false, false));
            bool cancelled = false;
            TActorId registeredManager;
            UNIT_ASSERT(state->AddRequest(executer, manager, cancelled, registeredManager));
            if (otherOwners == 2 && Enabled) {
                std::vector<ui64> tasks{1};
                ui64 count = 0;
                UNIT_ASSERT(state->UpdateRequest(executer, 42, canonical, TInstant::Now(), {}, tasks, count));
            }

            auto start = MakeHolder<TEvKqpNode::TEvStartKqpTasksRequest>();
            start->Record.SetTxId(42);
            start->Record.SetDatabaseId("database");
            start->Record.SetPoolId("pool");
            start->Record.SetStartAllOrFail(true);
            start->Record.AddTasks()->SetId(2);
            runtime.Send(manager, executer, start.Release(), 1, true);
            auto request = runtime.GrabEdgeEvent<NScheduler::TEvAddQuery>(schedulerActor);
            state->MarkRequestAsCancelled(executer);
            auto response = THolder(NActors::NewEvent<NScheduler::TEvQueryResponse>());
            if (Enabled) {
                response->Query = scheduler.AddOrUpdateQuery("database", "pool", 42);
                if (canonical) {
                    UNIT_ASSERT(response->Query == canonical);
                } else {
                    canonical = response->Query;
                }
            }
            runtime.Send(IEventHandle::Create(manager, schedulerActor, response.Release(), 0, request->Cookie));
            runtime.Schedule(IEventHandle::Create(executer, {}, NActors::NewEvent<TEvents::TEvWakeup>()), TDuration::Seconds(2), 1);
            auto reply = runtime.GrabEdgeEvent<TEvKqpNode::TEvStartKqpTasksResponse>(executer, TDuration::Seconds(1));
            UNIT_ASSERT_C(reply, "Cancelled Start did not reply to the remote executor");
            UNIT_ASSERT_VALUES_EQUAL(reply->Get()->Record.NotStartedTasksSize(), 1);
            if (Enabled) {
                auto remove = runtime.GrabEdgeEvent<NScheduler::TEvRemoveQuery>(schedulerActor);
                UNIT_ASSERT_VALUES_EQUAL(remove->Get()->QueryId, 42);
                UNIT_ASSERT(!remove->Get()->IsForceRemove);
                UNIT_ASSERT(scheduler.RemoveQuery(remove->Get()->QueryId, remove->Get()->IsForceRemove));
                if (otherOwners) {
                    UNIT_ASSERT(canonical->GetParent()->GetQuery(42) == canonical);
                    for (ui32 i = 0; i < otherOwners; ++i) {
                        UNIT_ASSERT(scheduler.RemoveQuery(42));
                    }
                }
                UNIT_ASSERT(!canonical->GetParent()->GetQuery(42));
                UNIT_ASSERT(!scheduler.RemoveQuery(42));
            }
            runtime.Schedule(IEventHandle::Create(schedulerActor, {}, NActors::NewEvent<TEvents::TEvWakeup>()), TDuration::MilliSeconds(2));
            UNIT_ASSERT(!runtime.GrabEdgeEvent<NScheduler::TEvRemoveQuery>(schedulerActor, TDuration::MilliSeconds(1)));
        }
    }

    /* Scenario:
        - Keep multiple registrations while local tasks are running.
        - The last finished task sends force-remove and releases all registrations.
     */
    Y_UNIT_TEST(LastFinishedTaskForceRemovesSchedulerQuery) {
        NActors::TTestActorRuntime runtime;
        runtime.Initialize(TAppPrepare().Unwrap());
        const auto executer = runtime.AllocateEdgeActor();
        const auto schedulerActor = runtime.AllocateEdgeActor();
        runtime.RegisterService(MakeKqpSchedulerServiceId(runtime.GetNodeId(0)), schedulerActor);
        auto counters = MakeIntrusive<TKqpCounters>(MakeIntrusive<NMonitoring::TDynamicCounters>());
        NScheduler::TComputeScheduler scheduler(counters->GetKqpCounters(), {});
        auto configuration = std::make_unique<NScheduler::NHdrf::NStatic::TRoot>();
        configuration->GetOrCreateDatabase("database").GetOrCreatePool("pool");
        scheduler.UpdateConfiguration(std::move(configuration));
        auto query = scheduler.AddOrUpdateQuery("database", "pool", 42);
        scheduler.AddOrUpdateQuery("database", "pool", 42);
        TNodeState state;
        bool cancelled = false;
        TActorId manager;
        UNIT_ASSERT(state.AddRequest(executer, {}, cancelled, manager));
        std::vector<ui64> tasks{1, 2};
        ui64 count = 0;
        UNIT_ASSERT(state.UpdateRequest(executer, 42, query, TInstant::Now(), {}, tasks, count));
        runtime.RunCall([&] { state.OnTaskFinished(42, executer, 1, true); return true; });
        runtime.Schedule(IEventHandle::Create(schedulerActor, {}, NActors::NewEvent<TEvents::TEvWakeup>()), TDuration::MilliSeconds(2));
        UNIT_ASSERT(!runtime.GrabEdgeEvent<NScheduler::TEvRemoveQuery>(schedulerActor, TDuration::MilliSeconds(1)));
        runtime.RunCall([&] { state.OnTaskFinished(42, executer, 2, true); return true; });
        auto remove = runtime.GrabEdgeEvent<NScheduler::TEvRemoveQuery>(schedulerActor);
        UNIT_ASSERT(remove->Get()->IsForceRemove);
        UNIT_ASSERT(scheduler.RemoveQuery(remove->Get()->QueryId, remove->Get()->IsForceRemove));
        UNIT_ASSERT(!scheduler.RemoveQuery(42));
        UNIT_ASSERT(!query->GetParent()->GetQuery(42));
    }

    Y_UNIT_TEST_TWIN(FeatureFlagOnStart, Enabled) {
        auto ydb = TYdbSetupSettings()
            .EnableResourcePools(true)
            .EnableResourcePoolsScheduler(Enabled)
            .Create();

        const TString poolId = "limited_pool";
        NResourcePool::TPoolSettings poolSettings;
        poolSettings.TotalCpuLimitPercentPerNode = 10;
        ydb->CreateResourcePool(poolId, poolSettings);

        const auto result = ydb->ExecuteQuery(TSampleQueries::TSelect42::Query, TQueryRunnerSettings().PoolId(poolId));
        TSampleQueries::TSelect42::CheckResult(result);
        UNIT_ASSERT_EQUAL(result.Response.GetResponse().GetEffectivePoolId(), poolId);

        // This fixture uses real threads, so observe registration via a dedicated reply actor.
        auto& runtime = *ydb->GetRuntime();
        const auto sender = runtime.AllocateEdgeActor();
        const auto service = MakeKqpSchedulerServiceId(runtime.GetNodeId());
        auto add = MakeHolder<NScheduler::TEvAddQuery>();
        add->DatabaseId = "/Root";
        add->PoolId = poolId;
        add->QueryId = 42;
        runtime.Send(service, sender, add.Release());
        auto response = runtime.GrabEdgeEvent<NScheduler::TEvQueryResponse>(sender, FUTURE_WAIT_TIMEOUT);
        UNIT_ASSERT(response);
        UNIT_ASSERT_VALUES_EQUAL(bool(response->Get()->Query), Enabled);
        if (Enabled) {
            UNIT_ASSERT_VALUES_EQUAL(response->Get()->Query->GetFullPoolId().PoolId, poolId);
            auto remove = MakeHolder<NScheduler::TEvRemoveQuery>();
            remove->QueryId = response->Cookie;
            runtime.Send(service, sender, remove.Release());
        }
    }

    /* Scenario:
        - Create resource pool with zero CPU.
        - Enable Scheduler on start, but disable Workload Manager.
        - Run query inside this pool - it should actually go to default pool.
        - Query shouldn't timeout.
     */
    Y_UNIT_TEST(EnabledSchedulerWithDisabledWorkloadManager) {
        auto ydb = TYdbSetupSettings()
            .EnableResourcePools(false)
            .EnableResourcePoolsScheduler(true)
            .Create();

        const TString& poolId = "zero_pool";
        NResourcePool::TPoolSettings poolSettings;
        poolSettings.TotalCpuLimitPercentPerNode = 0;
        poolSettings.QueryCancelAfter = TDuration::Seconds(10);
        ydb->CreateResourcePool(poolId, poolSettings);

        auto request = ydb->ExecuteQueryAsync(TSampleQueries::TSelect42::Query, TQueryRunnerSettings().PoolId(poolId));
        auto result = request.GetResult();
        UNIT_ASSERT_EQUAL(result.Response.GetResponse().GetEffectivePoolId(), NResourcePool::DEFAULT_POOL_ID);
        TSampleQueries::TSelect42::CheckResult(result);
    }

    /* Scenario:
        - The service registers the query execution consumer in the memory controller on start.
        - The memory of the tracked queries is reported as the consumption on every fair-share update.
     */
    Y_UNIT_TEST(ReportMemoryToMemoryController) {
        TTestBasicRuntime runtime;
        runtime.Initialize(TAppPrepare().Unwrap());

        auto scheduler = std::make_shared<NScheduler::TComputeScheduler>(
            MakeIntrusive<NMonitoring::TDynamicCounters>(),
            NScheduler::TOptions{
                .DelayParams = NScheduler::TDelayParams{
                    .MaxDelay = TDuration::MicroSeconds(3'000'000),
                    .MinDelay = TDuration::MicroSeconds(10),
                    .AttemptBonus = TDuration::MicroSeconds(5),
                    .MaxRandomDelay = TDuration::MicroSeconds(100),
                },
            });
        runtime.GetAppData().KqpComputeScheduler = scheduler;

        const TActorId memoryController = runtime.AllocateEdgeActor();
        runtime.RegisterService(NMemory::MakeMemoryControllerId(), memoryController);

        const TActorId service = runtime.Register(CreateKqpComputeSchedulerService(TDuration::MilliSeconds(100)));
        runtime.EnableScheduleForActor(service);

        auto registerEvent = runtime.GrabEdgeEvent<NMemory::TEvConsumerRegister>(memoryController);
        UNIT_ASSERT_EQUAL(registerEvent->Get()->Kind, NMemory::EMemoryConsumerKind::QueryExecution);

        struct TRecorder : public NMemory::IMemoryConsumer {
            void SetReport(NMemory::TConsumerReport report) override {
                Used = report.Used;
                Demand = report.Demand;
            }

            std::atomic<ui64> Used = 0;
            std::atomic<ui64> Demand = 0;
        };

        auto recorder = MakeIntrusive<TRecorder>();
        runtime.Send(IEventHandle::Create(service, memoryController, NActors::NewEvent<NMemory::TEvConsumerRegistered>(recorder)));

        NScheduler::TSchedulableMemory memory(scheduler->GetOrCreateMemoryPool("db", ""));

        memory.IncreaseUsage(10_MB);
        runtime.SimulateSleep(TDuration::Seconds(1));
        UNIT_ASSERT_VALUES_EQUAL(recorder->Used.load(), 10_MB);
        UNIT_ASSERT_VALUES_EQUAL(recorder->Demand.load(), 10_MB);

        memory.DecreaseUsage(10_MB);
        runtime.SimulateSleep(TDuration::Seconds(1));
        UNIT_ASSERT_VALUES_EQUAL(recorder->Used.load(), 0);
    }

    /* Scenario:
        - The limit of the memory consumer is the total memory limit of the scheduler.
        - The memory limits of the pools are the shares of it, and follow it.
        - The memory limit of a pool is removed once the setting is reset in its config, as the CPU one.
     */
    Y_UNIT_TEST(ConsumerLimitIsTotalMemoryLimit) {
        TTestBasicRuntime runtime;
        runtime.Initialize(TAppPrepare().Unwrap());

        auto scheduler = std::make_shared<NScheduler::TComputeScheduler>(
            MakeIntrusive<NMonitoring::TDynamicCounters>(),
            NScheduler::TOptions{
                .DelayParams = NScheduler::TDelayParams{
                    .MaxDelay = TDuration::MicroSeconds(3'000'000),
                    .MinDelay = TDuration::MicroSeconds(10),
                    .AttemptBonus = TDuration::MicroSeconds(5),
                    .MaxRandomDelay = TDuration::MicroSeconds(100),
                },
            });
        scheduler->UpdateConfiguration(std::make_unique<NScheduler::NHdrf::NStatic::TRoot>(NScheduler::NHdrf::Infinity(), 1000_MB));
        runtime.GetAppData().KqpComputeScheduler = scheduler;

        const TActorId memoryController = runtime.AllocateEdgeActor();
        runtime.RegisterService(NMemory::MakeMemoryControllerId(), memoryController);

        const TActorId service = runtime.Register(CreateKqpComputeSchedulerService(TDuration::MilliSeconds(100)));
        runtime.GrabEdgeEvent<NMemory::TEvConsumerRegister>(memoryController);

        NResourcePool::TPoolSettings poolSettings;
        poolSettings.TotalMemoryLimitPercentPerNode = 30;
        poolSettings.TotalCpuLimitPercentPerNode = 50;
        const TActorId sender = runtime.AllocateEdgeActor();
        runtime.Send(IEventHandle::Create(service, sender, NActors::NewEvent<NScheduler::TEvAddPool>("db", "pool", poolSettings)));
        runtime.SimulateSleep(TDuration::MilliSeconds(10));

        auto pool = scheduler->GetOrCreateMemoryPool("db", "pool");
        UNIT_ASSERT_VALUES_EQUAL(pool->GetConfiguredAttributes().GetMemoryLimit(), 300_MB);
        UNIT_ASSERT_LT(pool->GetConfiguredAttributes().GetCpuLimit(), NScheduler::NHdrf::Infinity());
        UNIT_ASSERT_VALUES_EQUAL(pool->GetConfiguredAttributes().GetReadLimit(), TDuration::MilliSeconds(500));

        runtime.Send(IEventHandle::Create(service, memoryController, NActors::NewEvent<NMemory::TEvConsumerLimit>(500_MB)));
        runtime.SimulateSleep(TDuration::MilliSeconds(10));

        UNIT_ASSERT_VALUES_EQUAL(scheduler->GetTotalMemoryLimit(), 500_MB);
        UNIT_ASSERT_VALUES_EQUAL(pool->GetConfiguredAttributes().GetMemoryLimit(), 150_MB);

        // Adding an already registered pool without settings must retain its limits.
        runtime.Send(IEventHandle::Create(service, sender, NActors::NewEvent<NScheduler::TEvAddPool>("db", "pool")));
        runtime.SimulateSleep(TDuration::MilliSeconds(10));
        UNIT_ASSERT_VALUES_EQUAL(pool->GetConfiguredAttributes().GetMemoryLimit(), 150_MB);
        UNIT_ASSERT_LT(pool->GetConfiguredAttributes().GetCpuLimit(), NScheduler::NHdrf::Infinity());

        // the settings are reset in the config of the pool: the limits are removed, the memory one doesn't follow the
        // total limit anymore
        runtime.Send(IEventHandle::Create(service, sender,
            NActors::NewEvent<NWorkloadManager::TEvUpdatePoolInfo>("db", "pool", NResourcePool::TPoolSettings(), std::nullopt)));
        runtime.SimulateSleep(TDuration::MilliSeconds(10));
        UNIT_ASSERT_VALUES_EQUAL(pool->GetConfiguredAttributes().GetMemoryLimit(), NScheduler::NHdrf::Infinity());
        UNIT_ASSERT_VALUES_EQUAL(pool->GetConfiguredAttributes().GetCpuLimit(), NScheduler::NHdrf::Infinity());
        UNIT_ASSERT_VALUES_EQUAL(pool->GetConfiguredAttributes().GetReadLimit(), TDuration::Seconds(1));

        runtime.Send(IEventHandle::Create(service, memoryController, NActors::NewEvent<NMemory::TEvConsumerLimit>(400_MB)));
        runtime.SimulateSleep(TDuration::MilliSeconds(10));
        UNIT_ASSERT_VALUES_EQUAL(scheduler->GetTotalMemoryLimit(), 400_MB);
        UNIT_ASSERT_VALUES_EQUAL(pool->GetConfiguredAttributes().GetMemoryLimit(), NScheduler::NHdrf::Infinity());
    }

    /* Scenario:
        - The service pushes the limit and the usage of the query memory to the resource manager, which publishes
          the free memory to the other nodes.
        - It's pushed on the fair-share update once they change.
     */
    Y_UNIT_TEST(PublishQueryMemoryStateToResourceManager) {
        TTestBasicRuntime runtime;
        runtime.Initialize(TAppPrepare().Unwrap());

        auto scheduler = std::make_shared<NScheduler::TComputeScheduler>(
            MakeIntrusive<NMonitoring::TDynamicCounters>(),
            NScheduler::TOptions{
                .DelayParams = NScheduler::TDelayParams{
                    .MaxDelay = TDuration::MicroSeconds(3'000'000),
                    .MinDelay = TDuration::MicroSeconds(10),
                    .AttemptBonus = TDuration::MicroSeconds(5),
                    .MaxRandomDelay = TDuration::MicroSeconds(100),
                },
            });
        scheduler->UpdateConfiguration(std::make_unique<NScheduler::NHdrf::NStatic::TRoot>(NScheduler::NHdrf::Infinity(), 1000_MB));
        runtime.GetAppData().KqpComputeScheduler = scheduler;

        const TActorId resourceManager = runtime.AllocateEdgeActor();
        runtime.RegisterService(MakeKqpRmServiceID(runtime.GetNodeId()), resourceManager);

        const TActorId service = runtime.Register(CreateKqpComputeSchedulerService(TDuration::MilliSeconds(100)));
        runtime.EnableScheduleForActor(service);

        auto state = runtime.GrabEdgeEvent<NRm::TEvQueryMemoryState>(resourceManager);
        UNIT_ASSERT_VALUES_EQUAL(state->Get()->Limit, 1000_MB);
        UNIT_ASSERT_VALUES_EQUAL(state->Get()->Usage, 0);

        NScheduler::TSchedulableMemory memory(scheduler->GetOrCreateMemoryPool("db", ""));
        memory.IncreaseUsage(10_MB);

        state = runtime.GrabEdgeEvent<NRm::TEvQueryMemoryState>(resourceManager);
        UNIT_ASSERT_VALUES_EQUAL(state->Get()->Limit, 1000_MB);
        UNIT_ASSERT_VALUES_EQUAL(state->Get()->Usage, 10_MB);

        memory.DecreaseUsage(10_MB);
    }

    /* Scenario:
        - Without FeatureFlags.EnableComputeSchedulerMemory, or with it but without the CPU scheduled on the start, the
          memory is not scheduled: the service doesn't register in the memory controller and doesn't push the query
          memory state to the resource manager.
        - The memory limits of the pools are not set.
        - The query is added only with the CPU scheduled, as before the scheduler had the memory.
     */
    Y_UNIT_TEST_TWIN(MemoryDisabled, CpuEnabled) {
        TTestBasicRuntime runtime;
        runtime.Initialize(TAppPrepare().Unwrap());

        auto scheduler = std::make_shared<NScheduler::TComputeScheduler>(
            MakeIntrusive<NMonitoring::TDynamicCounters>(),
            NScheduler::TOptions{
                .Enabled = CpuEnabled,
                .DelayParams = NScheduler::TDelayParams{
                    .MaxDelay = TDuration::MicroSeconds(3'000'000),
                    .MinDelay = TDuration::MicroSeconds(10),
                    .AttemptBonus = TDuration::MicroSeconds(5),
                    .MaxRandomDelay = TDuration::MicroSeconds(100),
                },
                // without the CPU the memory is not scheduled even if asked to
                .MemoryEnabled = !CpuEnabled,
            });
        UNIT_ASSERT(!scheduler->IsMemoryEnabled());
        scheduler->UpdateConfiguration(std::make_unique<NScheduler::NHdrf::NStatic::TRoot>(NScheduler::NHdrf::Infinity(), 1000_MB));
        runtime.GetAppData().KqpComputeScheduler = scheduler;

        ui32 registrations = 0;
        auto registerObserver = runtime.AddObserver<NMemory::TEvConsumerRegister>([&](auto&) {
            ++registrations;
        });
        ui32 memoryStates = 0;
        auto stateObserver = runtime.AddObserver<NRm::TEvQueryMemoryState>([&](auto&) {
            ++memoryStates;
        });

        runtime.RegisterService(NMemory::MakeMemoryControllerId(), runtime.AllocateEdgeActor());
        runtime.RegisterService(MakeKqpRmServiceID(runtime.GetNodeId()), runtime.AllocateEdgeActor());

        const TActorId service = runtime.Register(CreateKqpComputeSchedulerService(TDuration::MilliSeconds(100)));
        runtime.EnableScheduleForActor(service);

        NResourcePool::TPoolSettings poolSettings;
        poolSettings.TotalMemoryLimitPercentPerNode = 30;
        const TActorId sender = runtime.AllocateEdgeActor();
        runtime.Send(IEventHandle::Create(service, sender, NActors::NewEvent<NScheduler::TEvAddPool>("db", "pool", poolSettings)), 0, true);

        auto addQuery = NActors::MakeEventUnique<NScheduler::TEvAddQuery>();
        addQuery->DatabaseId = "db";
        addQuery->PoolId = "pool";
        addQuery->QueryId = 1;
        runtime.Send(IEventHandle::Create(service, sender, addQuery.release(), 0, 1), 0, true);
        UNIT_ASSERT_VALUES_EQUAL(!!runtime.GrabEdgeEvent<NScheduler::TEvQueryResponse>(sender)->Get()->Query, CpuEnabled);

        runtime.SimulateSleep(TDuration::Seconds(1));

        UNIT_ASSERT_VALUES_EQUAL(registrations, 0);
        UNIT_ASSERT_VALUES_EQUAL(memoryStates, 0);
        UNIT_ASSERT_VALUES_EQUAL(scheduler->GetOrCreateMemoryPool("db", "pool")->GetConfiguredAttributes().GetMemoryLimit(), NScheduler::NHdrf::Infinity());
    }

    /* Scenario:
        - The scheduler is disabled at runtime by FeatureFlags.EnableResourcePoolsScheduler.
        - With the memory scheduled it stays enabled till the restart: the memory is never scheduled without the CPU.
     */
    Y_UNIT_TEST_TWIN(DisableAtRuntime, MemoryEnabled) {
        TTestBasicRuntime runtime;
        runtime.Initialize(TAppPrepare().Unwrap());

        auto scheduler = std::make_shared<NScheduler::TComputeScheduler>(
            MakeIntrusive<NMonitoring::TDynamicCounters>(),
            NScheduler::TOptions{
                .DelayParams = NScheduler::TDelayParams{
                    .MaxDelay = TDuration::MicroSeconds(3'000'000),
                    .MinDelay = TDuration::MicroSeconds(10),
                    .AttemptBonus = TDuration::MicroSeconds(5),
                    .MaxRandomDelay = TDuration::MicroSeconds(100),
                },
                .MemoryEnabled = MemoryEnabled,
            });
        runtime.GetAppData().KqpComputeScheduler = scheduler;

        runtime.RegisterService(NMemory::MakeMemoryControllerId(), runtime.AllocateEdgeActor());
        runtime.RegisterService(MakeKqpRmServiceID(runtime.GetNodeId()), runtime.AllocateEdgeActor());

        const TActorId service = runtime.Register(CreateKqpComputeSchedulerService(TDuration::MilliSeconds(100)));

        auto request = MakeHolder<NConsole::TEvConsole::TEvConfigNotificationRequest>();
        request->Record.MutableConfig()->MutableFeatureFlags()->SetEnableResourcePoolsScheduler(false);
        const TActorId sender = runtime.AllocateEdgeActor();
        runtime.Send(new IEventHandle(service, sender, request.Release()), 0, true);
        runtime.GrabEdgeEvent<NConsole::TEvConsole::TEvConfigNotificationResponse>(sender);

        UNIT_ASSERT_VALUES_EQUAL(scheduler->IsEnabled(), MemoryEnabled);
        UNIT_ASSERT_VALUES_EQUAL(scheduler->IsMemoryEnabled(), MemoryEnabled);
    }

    Y_UNIT_TEST(AddQueryForwardsInitialMemoryDemand) {
        TTestBasicRuntime runtime;
        runtime.Initialize(TAppPrepare().Unwrap());

        auto scheduler = std::make_shared<NScheduler::TComputeScheduler>(
            MakeIntrusive<NMonitoring::TDynamicCounters>(),
            NScheduler::TOptions{
                .DelayParams = NScheduler::TDelayParams{
                    .MaxDelay = TDuration::MicroSeconds(3'000'000),
                    .MinDelay = TDuration::MicroSeconds(10),
                    .AttemptBonus = TDuration::MicroSeconds(5),
                    .MaxRandomDelay = TDuration::MicroSeconds(100),
                },
                .MemoryEnabled = true,
            });
        scheduler->UpdateConfiguration(std::make_unique<NScheduler::NHdrf::NStatic::TRoot>(NScheduler::NHdrf::Infinity(), 1000_MB));
        runtime.GetAppData().KqpComputeScheduler = scheduler;

        runtime.RegisterService(NMemory::MakeMemoryControllerId(), runtime.AllocateEdgeActor());
        runtime.RegisterService(MakeKqpRmServiceID(runtime.GetNodeId()), runtime.AllocateEdgeActor());

        const TActorId service = runtime.Register(CreateKqpComputeSchedulerService(TDuration::MilliSeconds(100)));

        NResourcePool::TPoolSettings poolSettings;
        const TActorId sender = runtime.AllocateEdgeActor();
        runtime.Send(new IEventHandle(service, sender, new NScheduler::TEvAddPool("db", "pool", poolSettings)), 0, true);

        auto addQuery = MakeHolder<NScheduler::TEvAddQuery>();
        addQuery->DatabaseId = "db";
        addQuery->PoolId = "pool";
        addQuery->QueryId = 1;
        addQuery->InitialMemoryDemand = 128_MB;
        runtime.Send(new IEventHandle(service, sender, addQuery.Release(), 0, 1), 0, true);

        auto response = runtime.GrabEdgeEvent<NScheduler::TEvQueryResponse>(sender);
        auto query = response->Get()->Query;
        UNIT_ASSERT(query);
        UNIT_ASSERT(response->Get()->InitialMemory);
        UNIT_ASSERT_VALUES_EQUAL(query->MemoryDemand.load(), 128_MB);
        UNIT_ASSERT_VALUES_EQUAL(scheduler->GetTotalMemoryDemand(), 128_MB);

        response->Get()->InitialMemory.reset();
        UNIT_ASSERT_VALUES_EQUAL(query->MemoryDemand.load(), 0u);
        scheduler->UpdateFairShare();
        UNIT_ASSERT_VALUES_EQUAL(scheduler->GetTotalMemoryDemand(), 0u);
    }

    Y_UNIT_TEST(SpillingPercentUpdatesMandatoryMemoryReserveAtRuntime) {
        TTestBasicRuntime runtime;
        runtime.Initialize(TAppPrepare().Unwrap());

        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableFeatureFlags()->SetEnableResourcePoolsScheduler(true);
        appConfig.MutableFeatureFlags()->SetEnableComputeSchedulerMemory(true);
        appConfig.MutableTableServiceConfig()->MutableResourceManager()->SetQueryMemoryLimit(1000_MB);
        appConfig.MutableTableServiceConfig()->MutableResourceManager()->SetSpillingPercent(75.0);
        auto* delaySettings = appConfig.MutableTableServiceConfig()->MutableComputeSchedulerSettings();
        delaySettings->SetMaxTaskDelayUs(3'000'000);
        delaySettings->SetMinTaskDelayUs(10);
        delaySettings->SetAttemptTaskBonusUs(5);
        delaySettings->SetMaxTaskRandomDelayUs(100);

        auto scheduler = CreateKqpComputeScheduler(MakeIntrusive<NMonitoring::TDynamicCounters>(), appConfig);
        UNIT_ASSERT_DOUBLES_EQUAL(scheduler->GetStaticTree()->MandatoryMemoryReservePercent, 25.0, 1e-9);
        runtime.GetAppData().KqpComputeScheduler = scheduler;

        runtime.RegisterService(NMemory::MakeMemoryControllerId(), runtime.AllocateEdgeActor());
        runtime.RegisterService(MakeKqpRmServiceID(runtime.GetNodeId()), runtime.AllocateEdgeActor());

        const TActorId service = runtime.Register(CreateKqpComputeSchedulerService(TDuration::MilliSeconds(100)));
        const TActorId sender = runtime.AllocateEdgeActor();
        UNIT_ASSERT_DOUBLES_EQUAL(scheduler->GetStaticTree()->MandatoryMemoryReservePercent, 25.0, 1e-9);

        // Update SpillingPercent at runtime without sending FeatureFlags.
        {
            auto request = MakeHolder<NConsole::TEvConsole::TEvConfigNotificationRequest>();
            request->Record.MutableConfig()->MutableTableServiceConfig()->MutableResourceManager()->SetSpillingPercent(85.0);
            runtime.Send(new IEventHandle(service, sender, request.Release()), 0, true);
            runtime.GrabEdgeEvent<NConsole::TEvConsole::TEvConfigNotificationResponse>(sender);
            UNIT_ASSERT(scheduler->IsEnabled());
            UNIT_ASSERT_DOUBLES_EQUAL(scheduler->GetStaticTree()->MandatoryMemoryReservePercent, 15.0, 1e-9);
        }

        // Empty TableServiceConfig falls back to the proto default SpillingPercent = 80 (reserve = 20%).
        {
            auto request = MakeHolder<NConsole::TEvConsole::TEvConfigNotificationRequest>();
            request->Record.MutableConfig()->MutableTableServiceConfig();
            runtime.Send(new IEventHandle(service, sender, request.Release()), 0, true);
            runtime.GrabEdgeEvent<NConsole::TEvConsole::TEvConfigNotificationResponse>(sender);
            UNIT_ASSERT_DOUBLES_EQUAL(scheduler->GetStaticTree()->MandatoryMemoryReservePercent, 20.0, 1e-9);
        }
    }

}

} // namespace NKikimr::NKqp
