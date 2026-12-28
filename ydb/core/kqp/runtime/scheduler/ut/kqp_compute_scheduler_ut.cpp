#include <ydb/core/kqp/runtime/scheduler/kqp_compute_scheduler_service.h>
#include <ydb/core/kqp/runtime/scheduler/kqp_compute_scheduler_ut_helpers.h>

#include <ydb/core/kqp/runtime/scheduler/kqp_schedulable_base.h>
#include <ydb/core/kqp/runtime/scheduler/kqp_schedulable_memory.h>
#include <ydb/core/kqp/runtime/scheduler/kqp_schedulable_read.h>
#include <ydb/core/kqp/runtime/scheduler/kqp_schedulable_task.h>
#include <ydb/core/kqp/runtime/scheduler/tree/dynamic.h>
#include <ydb/core/kqp/runtime/scheduler/tree/snapshot.h>

#include <library/cpp/testing/unittest/registar.h>
#include <ydb/library/testlib/helpers.h>

#include <barrier>
#include <limits>
#include <thread>
#include <utility>

namespace NKikimr::NKqp::NScheduler::NTests {

using TComputeScheduler = TTestComputeScheduler;
using TComputeSchedulerPtr = std::shared_ptr<TTestComputeScheduler>;

namespace {
    // hardcoded from ydb/core/protos/table_service_config.proto
    constexpr TDelayParams kDefaultDelayParams{
        .MaxDelay = TDuration::MicroSeconds(3'000'000),
        .MinDelay = TDuration::MicroSeconds(10),
        .AttemptBonus = TDuration::MicroSeconds(5),
        .MaxRandomDelay = TDuration::MicroSeconds(100),
    };

    // Creates the tasks which make the query demand `demand` CPUs at most, and `actualDemand` CPUs really:
    // - the max demand is the number of tasks;
    // - the actual demand is the number of the tasks wanting CPU, so the first `actualDemand` tasks are kept throttled.
    std::vector<TSchedulableTaskPtr> CreateDemandTasks(const NHdrf::NDynamic::TQueryPtr& query, ui64 demand, std::optional<ui64> actualDemand = {}) {
        std::vector<TSchedulableTaskPtr> tasks;

        tasks.reserve(demand);
        for (ui64 i = 0; i < demand; ++i) {
            tasks.emplace_back(std::make_shared<TSchedulableTask>(query));
        }

        for (ui64 i = 0; i < actualDemand.value_or(demand); ++i) {
            tasks.at(i)->IncreaseThrottle();
        }

        return tasks;
    }

    // Expects the tasks created by CreateDemandTasks() with the actual demand equal to the max one
    void ShrinkDemand(std::vector<TSchedulableTaskPtr>& tasks, ui64 demand) {
        Y_ENSURE(demand < tasks.size());
        for (ui64 i = demand; i < tasks.size(); ++i) {
            tasks.at(i)->DecreaseThrottle();
        }
        tasks.resize(demand);
    }
} // namespace

Y_UNIT_TEST_SUITE(KqpReadQuotaRegression) {
    struct TFixture {
        TComputeSchedulerPtr Scheduler = std::make_shared<TComputeScheduler>(
            MakeIntrusive<NMonitoring::TDynamicCounters>(),
            TOptions{.DelayParams = kDefaultDelayParams});
        TSchedulableReadFactory Factory{Scheduler};

        explicit TFixture(TDuration limit = TDuration::MilliSeconds(5)) {
            Scheduler->ToggleEnabled(true);
            Scheduler->AddOrUpdateDatabase("db", {});
            Scheduler->AddOrUpdatePool("db", "pool", {.ReadLimit = limit});
        }

        TSchedulableReadPtr Read() {
            auto read = Factory.Get("db", "pool");
            UNIT_ASSERT(read);
            return read;
        }

        static NHPTimer::STime Cycles(TDuration duration) {
            return std::ceil(duration.SecondsFloat() * NHPTimer::GetCyclesPerSecond());
        }
    };

    Y_UNIT_TEST(FrequentPollingDoesNotLoseRefill) {
        TFixture f;
        auto read = f.Read();
        UNIT_ASSERT(read->TryConsumeQuota(TDuration::MilliSeconds(5)));
        read->ReturnQuota(TFixture::Cycles(TDuration::MilliSeconds(6)));
        const auto deadline = TMonotonic::Now() + TDuration::Seconds(2);
        bool available = false;
        do {
            Sleep(TDuration::MilliSeconds(1));
            available = read->HasAvailableQuota();
        } while (!available && TMonotonic::Now() < deadline);
        UNIT_ASSERT_C(available, "Positive quota must refill even when polled every millisecond");
    }

    Y_UNIT_TEST(DebtSurvivesLastIteratorAndCacheCleanup) {
        TFixture f;
        {
            auto read = f.Read();
            UNIT_ASSERT(read->TryConsumeQuota(TDuration::MilliSeconds(5)));
            read->ReturnQuota(TFixture::Cycles(TDuration::Seconds(2)));
            UNIT_ASSERT(!read->HasAvailableQuota());
        }
        f.Factory.CleanupReadsCache();
        UNIT_ASSERT_C(!f.Read()->HasAvailableQuota(), "A new request must not receive a fresh burst over outstanding debt");
    }

    Y_UNIT_TEST(RetainedDebtDoesNotKeepReaderOrDemandAlive) {
        TFixture f;
        auto read = f.Read();
        auto query = read->Query;
        TSchedulableReadPtr::weak_type previousRead = read;
        UNIT_ASSERT(read->TryConsumeQuota(TDuration::MilliSeconds(5)));
        read->ReturnQuota(TFixture::Cycles(TDuration::Seconds(2)));
        read.reset();

        f.Factory.CleanupReadsCache();
        UNIT_ASSERT_C(previousRead.expired(), "Retaining debt must not retain the schedulable reader");
        UNIT_ASSERT_VALUES_EQUAL(query->CpuMaxDemand.load(), 0u);
        UNIT_ASSERT_VALUES_EQUAL(query->CpuUsage.load(), 0u);

        auto next = f.Read();
        UNIT_ASSERT_VALUES_EQUAL(next->Query.get(), query.get());
        UNIT_ASSERT_C(!next->HasAvailableQuota(), "A new reader must inherit the retained debt");
    }

    Y_UNIT_TEST(PartiallySpentQuotaSurvivesSequentialReaders) {
        TFixture f(TDuration::MilliSeconds(100));
        {
            auto read = f.Read();
            UNIT_ASSERT(read->TryConsumeQuota(TDuration::MilliSeconds(5)));
            read->ReturnQuota(TFixture::Cycles(TDuration::MilliSeconds(90)));
            UNIT_ASSERT(read->HasAvailableQuota());
        }
        f.Factory.CleanupReadsCache();
        auto next = f.Read();
        UNIT_ASSERT(next->TryConsumeQuota(TDuration::MilliSeconds(5)));
        next->ReturnQuota(TFixture::Cycles(TDuration::MilliSeconds(90)));
        UNIT_ASSERT_C(!next->HasAvailableQuota(), "Sequential one-shot reads must share the same budget");
    }
}

Y_UNIT_TEST_SUITE(KqpComputeScheduler) {

    Y_UNIT_TEST(TakeSnapshotDispatchesThroughDynamicElementBase) {
        auto counters = MakeIntrusive<NMonitoring::TDynamicCounters>();
        auto root = std::make_shared<NHdrf::NDynamic::TRoot>(counters);
        auto config = std::make_unique<NHdrf::NStatic::TRoot>(4, 1000);
        config->GetOrCreateDatabase("db").GetOrCreatePool("pool").CpuLimit = 2;
        root->SetStaticTree(std::move(config));
        auto database = std::make_shared<NHdrf::NDynamic::TDatabase>("db");
        auto pool = std::make_shared<NHdrf::NDynamic::TPool>("pool", counters);
        auto defaultPool = std::make_shared<NHdrf::NDynamic::TDefaultPool>(NResourcePool::DEFAULT_POOL_ID, counters);
        auto query = std::make_shared<NHdrf::NDynamic::TQuery>(1, &kDefaultDelayParams, true);
        root->AddDatabase(database);
        database->AddPool(pool);
        database->AddPool(defaultPool);
        pool->AddQuery(query);

        for (NHdrf::NDynamic::TTreeElement* element : {
            static_cast<NHdrf::NDynamic::TTreeElement*>(root.get()),
            static_cast<NHdrf::NDynamic::TTreeElement*>(database.get()),
            static_cast<NHdrf::NDynamic::TTreeElement*>(pool.get()),
            static_cast<NHdrf::NDynamic::TTreeElement*>(defaultPool.get()),
            static_cast<NHdrf::NDynamic::TTreeElement*>(query.get())})
        {
            std::unique_ptr<NHdrf::NSnapshot::TTreeElement> snapshot(element->TakeSnapshot());
            UNIT_ASSERT(snapshot);
            UNIT_ASSERT(snapshot->GetId() == element->GetId());
            UNIT_ASSERT_VALUES_EQUAL(snapshot->Origin.lock().get(), element);
            if (element == root.get()) {
                const auto* rootSnapshot = dynamic_cast<const NHdrf::NSnapshot::TRoot*>(snapshot.get());
                UNIT_ASSERT(rootSnapshot);
                UNIT_ASSERT(rootSnapshot->StaticTree == root->GetStaticTree());
            } else if (element == database.get()) {
                UNIT_ASSERT(dynamic_cast<NHdrf::NSnapshot::TDatabase*>(snapshot.get()));
            } else if (element == pool.get()) {
                UNIT_ASSERT_VALUES_EQUAL(snapshot->GetCpuLimit(), 2);
            } else if (element == defaultPool.get()) {
                UNIT_ASSERT(dynamic_cast<NHdrf::NSnapshot::TDefaultPool*>(snapshot.get()));
            } else {
                UNIT_ASSERT(dynamic_cast<NHdrf::NSnapshot::TQuery*>(snapshot.get()));
                UNIT_ASSERT_VALUES_EQUAL(snapshot->GetWeight(), 1);
                UNIT_ASSERT_VALUES_EQUAL(snapshot->GetCpuLimit(), NHdrf::Infinity());
                UNIT_ASSERT_VALUES_EQUAL(snapshot->GetCpuGuarantee(), 0);
                UNIT_ASSERT_VALUES_EQUAL(snapshot->GetMemoryLimit(), NHdrf::Infinity());
            }
        }
    }

    Y_UNIT_TEST(SnapshotKeepsIdAfterOriginExpires) {
        auto query = std::make_shared<NHdrf::NDynamic::TQuery>(42, &kDefaultDelayParams, false);
        const auto snapshot = std::make_shared<NHdrf::NSnapshot::TQuery>(query);
        query.reset();

        UNIT_ASSERT(snapshot->Origin.expired());
        UNIT_ASSERT_VALUES_EQUAL(std::get<NHdrf::TQueryId>(snapshot->GetId()), 42);
    }

    Y_UNIT_TEST(SnapshotUsesOnlyRuntimePathsAndPreservesThemAfterConfigRemoval) {
        auto counters = MakeIntrusive<NMonitoring::TDynamicCounters>();
        auto root = std::make_shared<NHdrf::NDynamic::TRoot>(counters);
        auto config = std::make_unique<NHdrf::NStatic::TRoot>(4, 1000);
        auto& database = config->GetOrCreateDatabase("db");
        database.GetOrCreatePool("pool").MemoryLimit = 400;
        database.GetOrCreatePool(NResourcePool::DEFAULT_POOL_ID);
        root->SetStaticTree(std::move(config));
        UNIT_ASSERT(!root->GetDatabase("db"));

        const auto empty = NHdrf::NSnapshot::TRootPtr(root->TakeSnapshot());
        UNIT_ASSERT(!empty->GetDatabase("db"));
        UNIT_ASSERT(!root->GetDatabase("db"));

        auto runtimeDatabase = std::make_shared<NHdrf::NDynamic::TDatabase>("db");
        auto runtimePool = std::make_shared<NHdrf::NDynamic::TPool>("pool", counters);
        root->AddDatabase(runtimeDatabase);
        runtimeDatabase->AddPool(runtimePool);
        runtimeDatabase->AddPool(std::make_shared<NHdrf::NDynamic::TDefaultPool>(NResourcePool::DEFAULT_POOL_ID, counters));
        const auto first = NHdrf::NSnapshot::TRootPtr(root->TakeSnapshot());
        UNIT_ASSERT_VALUES_EQUAL(runtimeDatabase->ChildrenSize(), 2);
        UNIT_ASSERT(dynamic_cast<NHdrf::NDynamic::TDefaultPool*>(
            runtimeDatabase->GetPool(NResourcePool::DEFAULT_POOL_ID).get()));
        UNIT_ASSERT(dynamic_cast<NHdrf::NSnapshot::TDefaultPool*>(
            first->GetDatabase("db")->GetPool(NResourcePool::DEFAULT_POOL_ID).get()));

        auto query = std::make_shared<NHdrf::NDynamic::TQuery>(1, &kDefaultDelayParams, true);
        runtimePool->AddQuery(query);
        TSchedulableMemory memory(query);
        UNIT_ASSERT(memory.TryIncreaseUsage(100, false));
        root->SetStaticTree(std::make_unique<NHdrf::NStatic::TRoot>(4, 1000));
        const auto second = NHdrf::NSnapshot::TRootPtr(root->TakeSnapshot());
        UNIT_ASSERT(root->GetDatabase("db") == runtimeDatabase);
        UNIT_ASSERT(runtimeDatabase->GetPool("pool") == runtimePool);
        UNIT_ASSERT(runtimePool->GetQuery(1) == query);
        UNIT_ASSERT_VALUES_EQUAL(root->MemoryUsage.load(), 100);
        const auto* poolSnapshot = dynamic_cast<const NHdrf::NSnapshot::TPool*>(
            second->GetDatabase("db")->GetPool("pool").get());
        UNIT_ASSERT(poolSnapshot);
        UNIT_ASSERT(!poolSnapshot->StaticPool);
        UNIT_ASSERT_VALUES_EQUAL(poolSnapshot->MemoryUsage, 100);
        UNIT_ASSERT_VALUES_EQUAL(poolSnapshot->GetConfiguredAttributes().GetMemoryLimit(), NHdrf::Infinity());
        memory.DecreaseUsage(100);
    }

    Y_UNIT_TEST(StaticPoolReferenceOwnsItsTreeVersion) {
        auto counters = MakeIntrusive<NMonitoring::TDynamicCounters>();
        NScheduler::TComputeScheduler scheduler(counters, {.DelayParams = kDefaultDelayParams});
        NHdrf::NStatic::TRoot config(8);
        config.GetOrCreateDatabase("db").GetOrCreatePool("pool").SetAttributes({.Weight = 3, .CpuLimit = 6});
        auto candidate = config.Clone();
        const auto* candidatePool = candidate->GetDatabase("db")->GetPool("pool");
        scheduler.UpdateConfiguration(std::move(candidate));
        UNIT_ASSERT(!candidate);
        auto runtime = scheduler.GetOrCreateMemoryPool("db", "pool");
        auto oldPool = runtime->GetStaticPool();
        UNIT_ASSERT(oldPool.get() == candidatePool);
        std::weak_ptr<const NHdrf::NStatic::TRoot> oldTree = scheduler.GetStaticTree();
        UNIT_ASSERT(oldPool);
        UNIT_ASSERT_VALUES_EQUAL(oldPool->GetId(), NHdrf::TId(TString("pool")));
        UNIT_ASSERT_VALUES_EQUAL(oldPool->GetParent()->GetId(), NHdrf::TId(TString("db")));
        UNIT_ASSERT(oldPool->GetParent()->GetParent() == scheduler.GetStaticTree().get());
        static_assert(std::is_base_of_v<NHdrf::TStaticAttributes, NHdrf::NStatic::TTreeElement>);
        static_assert(std::is_const_v<std::remove_reference_t<decltype((oldPool->Weight))>>);

        using TStaticBase = NHdrf::TTreeElementBase<NHdrf::ETreeType::STATIC>;
        static_assert(std::is_base_of_v<TStaticBase, NHdrf::NStatic::TTreeElement>);
        static_assert(!std::is_copy_constructible_v<TStaticBase>);
        const TStaticBase& published = *scheduler.GetStaticTree();
        size_t visited = 0;
        published.ForEachChild<NHdrf::NStatic::TDatabase>([&](auto* database, size_t) {
            static_assert(std::is_const_v<std::remove_pointer_t<decltype(database)>>);
            UNIT_ASSERT_VALUES_EQUAL(database->ChildrenSize(), 1);
            UNIT_ASSERT(database->GetParent() == &published);
            ++visited;
        });
        UNIT_ASSERT_VALUES_EQUAL(visited, 1);

        // Removal updates both the common children set and the pool lookup index.
        auto editable = scheduler.GetStaticTree()->Clone();
        auto& database = editable->GetOrCreateDatabase("db");
        database.RemovePool("pool");
        UNIT_ASSERT(database.IsLeaf());
        UNIT_ASSERT_VALUES_EQUAL(database.ChildrenSize(), 0);
        UNIT_ASSERT(!database.GetPool("pool"));
        UNIT_ASSERT_VALUES_EQUAL(oldPool->GetParent()->ChildrenSize(), 1);

        // Changing the producer's input cannot change a published node.
        config.GetOrCreateDatabase("db").GetOrCreatePool("pool").SetAttributes({.Weight = 7, .CpuLimit = 2});
        UNIT_ASSERT_VALUES_EQUAL(oldPool->GetWeight(), 3);
        scheduler.UpdateConfiguration(config.Clone());
        auto newPool = runtime->GetStaticPool();
        UNIT_ASSERT(newPool != oldPool);
        UNIT_ASSERT_VALUES_EQUAL(newPool->GetCpuLimit(), 2);
        UNIT_ASSERT_VALUES_EQUAL(oldPool->GetCpuLimit(), 6);
        UNIT_ASSERT(!oldTree.expired());
        UNIT_ASSERT(oldPool->GetParent()->GetParent() == oldTree.lock().get());
        oldPool.reset();
        UNIT_ASSERT(oldTree.expired());

        scheduler.UpdateConfiguration(std::make_unique<NHdrf::NStatic::TRoot>(
            config.TotalCpuLimit, config.TotalMemoryLimit));
        UNIT_ASSERT(!runtime->GetStaticPool());
        UNIT_ASSERT_VALUES_EQUAL(runtime->GetConfiguredAttributes().GetCpuLimit(), NHdrf::Infinity());
        UNIT_ASSERT_VALUES_EQUAL(newPool->GetCpuLimit(), 2);
        UNIT_ASSERT(newPool->GetParent()->GetParent()->IsRoot());
    }

    Y_UNIT_TEST_TWIN(LiveReadZeroQuotaRetryPolicy, MemoryEnabled) {
        auto counters = MakeIntrusive<NMonitoring::TDynamicCounters>();
        auto scheduler = std::make_shared<NScheduler::TComputeScheduler>(counters,
            TOptions{.DelayParams = kDefaultDelayParams, .MemoryEnabled = MemoryEnabled});
        TSchedulableReadFactory factory(scheduler);
        NHdrf::NStatic::TRoot config(8);
        auto& pool = config.GetOrCreateDatabase("db").GetOrCreatePool("pool");
        const NHdrf::TStaticAttributes enabled{.CpuLimit = 4, .ReadLimit = TDuration::MilliSeconds(500)};
        pool.SetAttributes(enabled);
        scheduler->UpdateConfiguration(config.Clone());
        auto read = factory.Get("db", "pool");
        UNIT_ASSERT(read && read->IsValid());
        UNIT_ASSERT(read->HasAvailableQuota());

        pool.SetAttributes({.CpuLimit = 0, .ReadLimit = TDuration::Zero()});
        scheduler->UpdateConfiguration(config.Clone());
        const auto slice = TDuration::MilliSeconds(10);
        UNIT_ASSERT(!read->IsValid());
        UNIT_ASSERT(!read->TryConsumeQuota(slice));
        UNIT_ASSERT(!read->HasAvailableQuota());
        UNIT_ASSERT(!read->EstimateQuotaDelay(slice));
        UNIT_ASSERT(!read->ConsumeQuotaForAdmittedRead(slice));

        pool.SetAttributes(enabled);
        scheduler->UpdateConfiguration(config.Clone());
        UNIT_ASSERT(read->IsValid());
        UNIT_ASSERT(read->Query->GetAllowMinFairShare());
    }

    Y_UNIT_TEST(FullConfigurationReplacesAllAttributesAndPreservesRuntime) {
        auto counters = MakeIntrusive<NMonitoring::TDynamicCounters>();
        NScheduler::TComputeScheduler scheduler(counters, {.DelayParams = kDefaultDelayParams});
        NHdrf::NStatic::TRoot config(8, 1000);
        config.GetOrCreateDatabase("db").SetAttributes({.Weight = 2, .MemoryLimit = 800});
        config.GetOrCreateDatabase("db").GetOrCreatePool("pool").SetAttributes({
            .Weight = 3, .CpuLimit = 6, .CpuGuarantee = 4, .MemoryLimit = 600, .ReadLimit = TDuration::MilliSeconds(500)});
        scheduler.UpdateConfiguration(config.Clone());
        const auto original = scheduler.GetStaticTree();
        auto query = scheduler.AddOrUpdateQuery("db", "pool", 1);
        auto pool = scheduler.GetOrCreateMemoryPool("db", "pool");
        auto tasks = CreateDemandTasks(query, 2);
        TSchedulableMemory memory(query);
        UNIT_ASSERT(memory.TryIncreaseUsage(100, false));
        const auto prevRoot = scheduler.UpdateFairShare();
        const auto prevPool = std::static_pointer_cast<NHdrf::NSnapshot::TPool>(
            prevRoot->GetDatabase("db")->GetPool("pool"));
        UNIT_ASSERT_VALUES_EQUAL(prevPool->GetConfiguredAttributes().GetCpuGuarantee(), 4);
        UNIT_ASSERT(prevPool->StaticPool == pool->GetStaticPool());
        UNIT_ASSERT_VALUES_EQUAL(prevPool->GetCpuGuarantee(), 2);

        config.TotalCpuLimit = 4;
        config.TotalMemoryLimit = 500;
        config.GetOrCreateDatabase("db").SetAttributes({});
        config.GetOrCreateDatabase("db").GetOrCreatePool("pool").SetAttributes({});
        scheduler.UpdateConfiguration(config.Clone());
        UNIT_ASSERT(scheduler.GetOrCreateMemoryPool("db", "pool") == pool);
        UNIT_ASSERT_VALUES_EQUAL(scheduler.GetTotalMemoryUsage(), 100);
        const auto nextRoot = scheduler.UpdateFairShare();
        const auto effective = std::static_pointer_cast<NHdrf::NSnapshot::TPool>(
            nextRoot->GetDatabase("db")->GetPool("pool"));
        UNIT_ASSERT(!effective->GetConfiguredAttributes().Weight);
        UNIT_ASSERT(!effective->GetConfiguredAttributes().CpuLimit);
        UNIT_ASSERT(!effective->GetConfiguredAttributes().CpuGuarantee);
        UNIT_ASSERT(!effective->GetConfiguredAttributes().MemoryLimit);
        UNIT_ASSERT(!effective->GetConfiguredAttributes().ReadLimit);
        UNIT_ASSERT_VALUES_EQUAL(original->GetDatabase("db")->GetPool("pool")->GetCpuGuarantee(), 4);
        UNIT_ASSERT_VALUES_EQUAL(prevPool->GetConfiguredAttributes().GetCpuGuarantee(), 4);

        scheduler.UpdateConfiguration(std::make_unique<NHdrf::NStatic::TRoot>(
            config.TotalCpuLimit, config.TotalMemoryLimit));
        scheduler.UpdateFairShare();
        UNIT_ASSERT(pool->GetQuery(1) == query);
        UNIT_ASSERT_VALUES_EQUAL(query->CpuMaxDemand.load(), 2);
        UNIT_ASSERT_VALUES_EQUAL(scheduler.GetTotalMemoryUsage(), 100);
        UNIT_ASSERT_VALUES_EQUAL(pool->GetConfiguredAttributes().GetMemoryLimit(), NHdrf::Infinity());
        UNIT_ASSERT(scheduler.AddOrUpdateQuery("db", "pool", 1) == query);
        memory.DecreaseUsage(100);
        UNIT_ASSERT_VALUES_EQUAL(scheduler.GetTotalMemoryUsage(), 0);
        UNIT_ASSERT(scheduler.RemoveQuery(1));
        UNIT_ASSERT(scheduler.RemoveQuery(1));
    }

    Y_UNIT_TEST(FullConfigurationValidationIsAtomicAndIndependentOfOldReservations) {
        auto counters = MakeIntrusive<NMonitoring::TDynamicCounters>();
        NScheduler::TComputeScheduler scheduler(counters, {.DelayParams = kDefaultDelayParams});
        NHdrf::NStatic::TRoot config(8, 1000);
        config.GetOrCreateDatabase("db").GetOrCreatePool("a").SetAttributes({.CpuGuarantee = 6});
        config.GetOrCreateDatabase("db").GetOrCreatePool("b").SetAttributes({.CpuGuarantee = 2});
        scheduler.UpdateConfiguration(config.Clone());
        const auto original = scheduler.GetStaticTree();
        auto unsupported = config.Clone();
        unsupported->GetOrCreateDatabase("db").GetOrCreatePool("a").GetOrCreatePool("nested");
        UNIT_ASSERT_EXCEPTION(scheduler.UpdateConfiguration(std::move(unsupported)), yexception);
        UNIT_ASSERT(scheduler.GetStaticTree() == original);
        config.TotalMemoryLimit = 500;
        config.GetOrCreateDatabase("db").GetOrCreatePool("b").CpuGuarantee = 3;
        UNIT_ASSERT_EXCEPTION(scheduler.UpdateConfiguration(config.Clone()), TCpuGuaranteeError);
        UNIT_ASSERT(scheduler.GetStaticTree() == original);
        UNIT_ASSERT_VALUES_EQUAL(scheduler.GetTotalMemoryLimit(), 1000);

        // Both reservations and the node budget change in one transaction.
        config.TotalCpuLimit = 4;
        config.GetOrCreateDatabase("db").GetOrCreatePool("a").SetAttributes({.CpuLimit = 1, .CpuGuarantee = 1});
        config.GetOrCreateDatabase("db").GetOrCreatePool("b").SetAttributes({.CpuLimit = 3, .CpuGuarantee = 3});
        UNIT_ASSERT(scheduler.UpdateConfiguration(config.Clone()));
        UNIT_ASSERT_VALUES_EQUAL(scheduler.GetTotalCpuLimit(), 4);
        UNIT_ASSERT_VALUES_EQUAL(scheduler.GetTotalMemoryLimit(), 500);

        config.GetOrCreateDatabase("db").GetOrCreatePool("a").SetAttributes({
            .CpuLimit = 0, .CpuGuarantee = 0, .MemoryLimit = 0, .ReadLimit = TDuration::Zero()});
        scheduler.UpdateConfiguration(config.Clone());
        const auto tree = scheduler.GetStaticTree();
        const auto& attrs = *tree->GetDatabase("db")->GetPool("a");
        UNIT_ASSERT(attrs.CpuLimit && *attrs.CpuLimit == 0);
        UNIT_ASSERT(attrs.CpuGuarantee && *attrs.CpuGuarantee == 0);
        UNIT_ASSERT(attrs.MemoryLimit && *attrs.MemoryLimit == 0);
        UNIT_ASSERT(attrs.ReadLimit && *attrs.ReadLimit == TDuration::Zero());
    }

    Y_UNIT_TEST(SnapshotCapturesOneCompleteConfiguration) {
        auto counters = MakeIntrusive<NMonitoring::TDynamicCounters>();
        NScheduler::TComputeScheduler scheduler(counters, {.DelayParams = kDefaultDelayParams});
        NHdrf::NStatic::TRoot config(4, 400);
        config.GetOrCreateDatabase("db").GetOrCreatePool("pool").SetAttributes({.CpuLimit = 4, .MemoryLimit = 400});
        scheduler.UpdateConfiguration(config.Clone());
        auto query = scheduler.AddOrUpdateQuery("db", "pool", 1);
        auto tasks = CreateDemandTasks(query, 8);
        for (ui64 cpu : {8, 4, 8}) {
            auto next = config.Clone();
            next->TotalCpuLimit = cpu;
            next->TotalMemoryLimit = cpu * 100;
            next->GetOrCreateDatabase("db").GetOrCreatePool("pool").SetAttributes({
                .CpuLimit = cpu, .MemoryLimit = next->TotalMemoryLimit});
            scheduler.UpdateConfiguration(std::move(next));
            const auto root = scheduler.UpdateFairShare();
            const auto pool = std::static_pointer_cast<NHdrf::NSnapshot::TPool>(
                root->GetDatabase("db")->GetPool("pool"));
            UNIT_ASSERT(root);
            UNIT_ASSERT_VALUES_EQUAL(root->TotalCpuLimit, cpu);
            UNIT_ASSERT_VALUES_EQUAL(root->StaticTree->TotalCpuLimit, cpu);
            UNIT_ASSERT_VALUES_EQUAL(root->TotalMemoryLimit, cpu * 100);
            UNIT_ASSERT_VALUES_EQUAL(pool->GetConfiguredAttributes().GetCpuLimit(), cpu);
            UNIT_ASSERT_VALUES_EQUAL(pool->GetConfiguredAttributes().GetMemoryLimit(), cpu * 100);
            UNIT_ASSERT(pool->StaticPool.get() == root->StaticTree->GetDatabase("db")->GetPool("pool"));
        }
    }

    Y_UNIT_TEST(RegistrationsKeepCanonicalQueryUntilLastRelease) {
        /* Scenario:
            - Register query ID 0 several times; reuse the same pointer.
            - Remove only after the last release; a subsequent Add creates a new query.
         */
        auto counters = MakeIntrusive<NMonitoring::TDynamicCounters>();
        TComputeScheduler scheduler(counters, {.DelayParams = kDefaultDelayParams});
        scheduler.AddOrUpdateDatabase("db", {});
        scheduler.AddOrUpdatePool("db", "pool", {});
        UNIT_ASSERT(!scheduler.RemoveQuery(0));
        auto first = scheduler.AddOrUpdateQuery("db", "pool", 0);
        auto pool = first->GetParent();
        UNIT_ASSERT(scheduler.AddOrUpdateQuery("db", "pool", 0) == first);
        UNIT_ASSERT(scheduler.RemoveQuery(0));
        UNIT_ASSERT(pool->GetQuery(0) == first);
        UNIT_ASSERT(scheduler.AddOrUpdateQuery("db", "pool", 0) == first);
        UNIT_ASSERT(scheduler.RemoveQuery(0));
        UNIT_ASSERT(pool->GetQuery(0) == first);
        UNIT_ASSERT(scheduler.RemoveQuery(0));
        UNIT_ASSERT(!pool->GetQuery(0));
        UNIT_ASSERT(!scheduler.RemoveQuery(0));
        auto next = scheduler.AddOrUpdateQuery("db", "pool", 0);
        UNIT_ASSERT(next != first);
        UNIT_ASSERT(scheduler.RemoveQuery(0));
        UNIT_ASSERT(!scheduler.RemoveQuery(0));
    }

    Y_UNIT_TEST(ForceRemoveDropsAllRegistrationsWithoutTombstones) {
        /* Scenario:
            - Force-remove a query with multiple registrations.
            - Unknown removes are no-ops; a subsequent Add starts with one registration.
         */
        auto counters = MakeIntrusive<NMonitoring::TDynamicCounters>();
        TComputeScheduler scheduler(counters, {.DelayParams = kDefaultDelayParams});
        scheduler.AddOrUpdateDatabase("db", {});
        scheduler.AddOrUpdatePool("db", "pool", {});
        UNIT_ASSERT(!scheduler.RemoveQuery(42, true));
        auto first = scheduler.AddOrUpdateQuery("db", "pool", 42);
        UNIT_ASSERT(scheduler.AddOrUpdateQuery("db", "pool", 42) == first);
        UNIT_ASSERT(scheduler.RemoveQuery(42, true));
        UNIT_ASSERT(!first->GetParent()->GetQuery(42));
        UNIT_ASSERT(!scheduler.RemoveQuery(42));
        UNIT_ASSERT(!scheduler.RemoveQuery(42, true));
        UNIT_ASSERT(scheduler.AddOrUpdateQuery("db", "pool", 42) != first);
        UNIT_ASSERT(scheduler.RemoveQuery(42));
        UNIT_ASSERT(!scheduler.RemoveQuery(42));
    }

    Y_UNIT_TEST(FailedRegistrationDoesNotAcquireReferenceOrChangePool) {
        /* Scenario:
            - Reject the reserved query ID, a missing pool and a different database/pool.
            - Failed adds preserve the original pool and do not acquire registrations.
         */
        auto counters = MakeIntrusive<NMonitoring::TDynamicCounters>();
        TComputeScheduler scheduler(counters, {.DelayParams = kDefaultDelayParams});
        scheduler.AddOrUpdateDatabase("db", {});
        scheduler.AddOrUpdateDatabase("other", {});
        scheduler.AddOrUpdatePool("db", "pool", {});
        scheduler.AddOrUpdatePool("db", "other", {});
        scheduler.AddOrUpdatePool("other", "pool", {});
        auto query = scheduler.AddOrUpdateQuery("db", "pool", 1);
        UNIT_ASSERT_EXCEPTION(scheduler.AddOrUpdateQuery("db", "pool", NHdrf::TQueryId(-1)), yexception);
        UNIT_ASSERT_EXCEPTION(scheduler.AddOrUpdateQuery("db", "other", 1), yexception);
        UNIT_ASSERT_EXCEPTION(scheduler.AddOrUpdateQuery("other", "pool", 1), yexception);
        UNIT_ASSERT_EXCEPTION(scheduler.AddOrUpdateQuery("db", "missing", 1), yexception);
        UNIT_ASSERT_VALUES_EQUAL(query->GetFullPoolId().DatabaseId, "db");
        UNIT_ASSERT_VALUES_EQUAL(query->GetFullPoolId().PoolId, "pool");
        UNIT_ASSERT(scheduler.RemoveQuery(1));
        UNIT_ASSERT(!query->GetParent()->GetQuery(1));
        UNIT_ASSERT(!scheduler.RemoveQuery(1));
    }

    Y_UNIT_TEST(SingleDatabasePoolQueryStructure) {
        /*
            Scenario:
            - 1 database with 1 pool that has 3 queries with demand 2
            - Demand fits, so the only database and pool receive the whole CPU limit.
              Each active query inherits the pool's fair-share.
            - MaxDemand for pools and databases is a sum of children's max demands
        */

        constexpr ui64 kCpuLimit = 12;
        constexpr size_t kNQueries = 3;
        constexpr ui64 kQueryDemand = 2;

        auto counters = MakeIntrusive<NMonitoring::TDynamicCounters>();
        const TOptions options{
            .DelayParams = kDefaultDelayParams,
        };
        auto scheduler = std::make_unique<TComputeScheduler>(counters, options);
        scheduler->SetTotalCpuLimit(kCpuLimit);

        const TString databaseId = "db1";
        scheduler->AddOrUpdateDatabase(databaseId, {});

        const TString poolId = "pool1";
        scheduler->AddOrUpdatePool(databaseId, poolId, {});

        std::vector<NHdrf::NDynamic::TQueryPtr> queries;
        std::vector<std::vector<TSchedulableTaskPtr>> tasks;
        for (NHdrf::TQueryId queryId = 0; queryId < kNQueries; ++queryId) {
            auto query = queries.emplace_back(scheduler->AddOrUpdateQuery(databaseId, poolId, queryId));
            tasks.emplace_back(CreateDemandTasks(query, kQueryDemand));
        }

        scheduler->UpdateFairShare();

        for (const auto& query : queries) {
            auto querySnapshot = query->GetSnapshot();
            UNIT_ASSERT(querySnapshot);
            UNIT_ASSERT_VALUES_EQUAL(querySnapshot->CpuFairShare, kCpuLimit);
        }

        auto poolSnapshot = scheduler->GetSnapshotPool(queries[0]);
        UNIT_ASSERT(poolSnapshot);
        UNIT_ASSERT_VALUES_EQUAL(poolSnapshot->CpuMaxDemand.load(), kNQueries * kQueryDemand);
        UNIT_ASSERT_VALUES_EQUAL(poolSnapshot->CpuFairShare, kCpuLimit);

        auto databaseSnapshot = scheduler->GetSnapshotDatabase(queries[0]);
        UNIT_ASSERT(databaseSnapshot);
        UNIT_ASSERT_VALUES_EQUAL(databaseSnapshot->CpuMaxDemand.load(), kNQueries * kQueryDemand);
        UNIT_ASSERT_VALUES_EQUAL(databaseSnapshot->CpuFairShare, kCpuLimit);
    }

    /* Scenario:
        - 1 database with 1 pool that has 5 queries with demand 1
        - CPU limit is 4
        - All queries have 4 fair-share
    */
    Y_UNIT_TEST(QueriesWithFairShareEqualAll) {
        constexpr ui64 kCpuLimit = 4;
        constexpr size_t kNQueries = 5;
        constexpr ui64 kQueryDemand = 1;

        auto counters = MakeIntrusive<NMonitoring::TDynamicCounters>();
        const TOptions options{
            .DelayParams = kDefaultDelayParams,
        };
        TComputeScheduler scheduler(counters, options);
        scheduler.SetTotalCpuLimit(kCpuLimit);

        const TString databaseId = "db1";
        scheduler.AddOrUpdateDatabase(databaseId, {});

        const TString poolId = "pool1";
        scheduler.AddOrUpdatePool(databaseId, poolId, {});

        std::vector<NHdrf::NDynamic::TQueryPtr> queries;
        std::vector<std::vector<TSchedulableTaskPtr>> tasks;
        for (NHdrf::TQueryId queryId = 0; queryId < kNQueries; ++queryId) {
            auto query = queries.emplace_back(scheduler.AddOrUpdateQuery(databaseId, poolId, queryId));
            tasks.emplace_back(CreateDemandTasks(query, kQueryDemand));
        }

        scheduler.UpdateFairShare();

        for (const auto& query : queries) {
            auto querySnapshot = query->GetSnapshot();
            UNIT_ASSERT(querySnapshot);
            UNIT_ASSERT_VALUES_EQUAL(querySnapshot->CpuFairShare, kCpuLimit);
        }

        auto poolSnapshot = scheduler.GetSnapshotPool(queries.front());
        UNIT_ASSERT(poolSnapshot);
        UNIT_ASSERT_VALUES_EQUAL(poolSnapshot->CpuFairShare, kCpuLimit);

        auto databaseSnapshot = scheduler.GetSnapshotDatabase(queries.front());
        UNIT_ASSERT(databaseSnapshot);
        UNIT_ASSERT_VALUES_EQUAL(databaseSnapshot->CpuFairShare, kCpuLimit);
    }

    Y_UNIT_TEST(MaxDemandIsCutOffByLimit) {
        /*
            Scenario:
            - 1 database with 2 pool, each having 3 queries with max demand 4
            - CPU limit is less than sum of max demands so the max demand of databases and pools should be limited by it
            - Checking the max demand cut off on each level, not only on query -> pool
            - The limited demands are equal, so the CPU limit is split between the pools equally
        */
        constexpr ui64 kCpuLimit = 10;
        constexpr size_t kNQueries = 3;
        constexpr ui64 kQueryDemand = 4;

        auto counters = MakeIntrusive<NMonitoring::TDynamicCounters>();
        const TOptions options{
            .DelayParams = kDefaultDelayParams,
        };
        TComputeScheduler scheduler(counters, options);
        scheduler.SetTotalCpuLimit(kCpuLimit);

        const TString databaseId = "db1";
        scheduler.AddOrUpdateDatabase(databaseId, {});

        const std::vector<TString> poolIds = {"pool1", "pool2"};
        for (const auto& poolId : poolIds) {
            scheduler.AddOrUpdatePool(databaseId, poolId, {});
        }

        std::vector<std::vector<NHdrf::NDynamic::TQueryPtr>> queries;
        std::vector<std::vector<TSchedulableTaskPtr>> tasks;
        NHdrf::TQueryId queryId = 0;
        for (const auto& poolId : poolIds) {
            queries.emplace_back();
            for (size_t i = 0; i < kNQueries; ++i, ++queryId) {
                auto query = queries.back().emplace_back(scheduler.AddOrUpdateQuery(databaseId, poolId, queryId));
                tasks.emplace_back(CreateDemandTasks(query, kQueryDemand));
            }
        }

        scheduler.UpdateFairShare();

        auto poolSnapshot1 = scheduler.GetSnapshotPool(queries[0].front());
        UNIT_ASSERT(poolSnapshot1);
        UNIT_ASSERT_VALUES_EQUAL(poolSnapshot1->CpuMaxDemand.load(), kCpuLimit);

        auto poolSnapshot2 = scheduler.GetSnapshotPool(queries[1].front());
        UNIT_ASSERT(poolSnapshot2);
        UNIT_ASSERT_VALUES_EQUAL(poolSnapshot2->CpuMaxDemand.load(), kCpuLimit);

        auto databaseSnapshot = scheduler.GetSnapshotDatabase(queries[0].front());
        UNIT_ASSERT(databaseSnapshot);
        UNIT_ASSERT_VALUES_EQUAL(databaseSnapshot->CpuMaxDemand.load(), kCpuLimit);

        UNIT_ASSERT_VALUES_EQUAL(databaseSnapshot->CpuFairShare, kCpuLimit);
        UNIT_ASSERT_VALUES_EQUAL(poolSnapshot1->CpuFairShare, kCpuLimit / 2);
        UNIT_ASSERT_VALUES_EQUAL(poolSnapshot2->CpuFairShare, kCpuLimit / 2);
    }

    Y_UNIT_TEST(WeightedDatabase) {
        /*
            Scenario:
            - 3 databases with different weights, each one with 1 pool and 1 query
            - The demand exceeds the CPU limit, so it is distributed by the weights - but db2 is able
              to use only 3, so it takes exactly that and the rest is split between the two remaining
              databases as 1:2, giving 3 and 6
            - Nobody is given more than it demands: an unusable share would idle instead of working
        */
        constexpr ui64 kCpuLimit = 12;
        const std::vector<ui64> kFairShares = {3, 3, 6};

        auto counters = MakeIntrusive<NMonitoring::TDynamicCounters>();
        const TOptions options{
            .DelayParams = kDefaultDelayParams,
        };
        auto scheduler = std::make_unique<TComputeScheduler>(counters, options);
        scheduler->SetTotalCpuLimit(kCpuLimit);

        const std::vector<TString> databaseIds = {"db1", "db2", "db3"};
        const std::vector<double> databaseWeights = {1., 2., 2.};
        for (size_t i = 0; i < databaseIds.size(); ++i) {
            scheduler->AddOrUpdateDatabase(databaseIds[i], {.Weight = databaseWeights[i]});
        }

        std::vector<NHdrf::NDynamic::TQueryPtr> queries;
        std::vector<std::vector<TSchedulableTaskPtr>> tasks;
        std::vector<ui64> queryDemands = {6, 3, 7};

        for (size_t i = 0; i < databaseIds.size(); ++i) {
            const TString poolId = "pool" + ToString(i + 1);
            scheduler->AddOrUpdatePool(databaseIds[i], poolId, {});

            auto query = queries.emplace_back(scheduler->AddOrUpdateQuery(databaseIds[i], poolId, i));
            tasks.emplace_back(CreateDemandTasks(query, queryDemands[i]));
        }

        scheduler->UpdateFairShare();

        for (size_t i = 0; i < databaseIds.size(); ++i) {
            const auto& query = queries[i];
            auto querySnapshot = query->GetSnapshot();
            UNIT_ASSERT(querySnapshot);
            UNIT_ASSERT_VALUES_EQUAL(querySnapshot->CpuFairShare, kFairShares[i]);

            auto poolSnapshot = scheduler->GetSnapshotPool(queries[i]);
            UNIT_ASSERT(poolSnapshot);
            UNIT_ASSERT_VALUES_EQUAL(poolSnapshot->CpuFairShare, kFairShares[i]);
        }

        for (size_t i = 0; i < databaseIds.size(); ++i) {
            auto databaseSnapshot = scheduler->GetSnapshotDatabase(queries[i]);
            UNIT_ASSERT(databaseSnapshot);
            UNIT_ASSERT_VALUES_EQUAL(databaseSnapshot->CpuFairShare, kFairShares[i]);
        }
    }

    Y_UNIT_TEST(WeightedPools) {
        /*
            Scenario:
            - 1 database with 3 pools with different weights, each one having 1 query
            - The demand exceeds the CPU limit, so it is distributed by the weights - but pool2 is able
              to use only 3, so it takes exactly that and the rest is split between the two remaining
              pools as 1:2, giving 3 and 6
            The test is almost the same as previous, but checks weight distribution for pools
        */
        constexpr ui64 kCpuLimit = 12;
        constexpr size_t kNQueries = 3;
        const std::vector<ui64> kFairShares = {3, 3, 6};

        auto counters = MakeIntrusive<NMonitoring::TDynamicCounters>();
        const TOptions options{
            .DelayParams = kDefaultDelayParams,
        };
        auto scheduler = std::make_unique<TComputeScheduler>(counters, options);
        scheduler->SetTotalCpuLimit(kCpuLimit);

        const TString databaseId = "db1";
        scheduler->AddOrUpdateDatabase(databaseId, {});

        std::vector<TString> pools = {"pool1", "pool2", "pool3"};
        const std::vector<double> weights = {1., 2., 2.};

        for (size_t i = 0; i < pools.size(); ++i) {
            scheduler->AddOrUpdatePool(databaseId, pools[i], {.Weight = weights[i]});
        }

        std::vector<NHdrf::NDynamic::TQueryPtr> queries;
        std::vector<std::vector<TSchedulableTaskPtr>> tasks;

        std::vector<ui64> queryDemands = {6, 3, 7};

        for (NHdrf::TQueryId queryId = 0; queryId < kNQueries; ++queryId) {
            auto query = queries.emplace_back(
                scheduler->AddOrUpdateQuery(databaseId, pools[queryId], queryId)
            );
            tasks.emplace_back(CreateDemandTasks(query, queryDemands[queryId]));
        }

        scheduler->UpdateFairShare();

        for (size_t queryId = 0; queryId < kNQueries; ++queryId) {
            const auto& query = queries[queryId];
            auto querySnapshot = query->GetSnapshot();
            UNIT_ASSERT(querySnapshot);
            UNIT_ASSERT_VALUES_EQUAL(querySnapshot->CpuFairShare, kFairShares[queryId]);

            auto poolSnapshot = scheduler->GetSnapshotPool(queries[queryId]);
            UNIT_ASSERT(poolSnapshot);
            UNIT_ASSERT_VALUES_EQUAL(poolSnapshot->CpuFairShare, kFairShares[queryId]);
        }

        auto databaseSnapshot = scheduler->GetSnapshotDatabase(queries[0]);
        UNIT_ASSERT(databaseSnapshot);
        UNIT_ASSERT_VALUES_EQUAL(databaseSnapshot->CpuFairShare, kCpuLimit);
    }

    Y_UNIT_TEST(ContestedFairShareIsCappedByDemand) {
        /*
            Scenario:
            - 1 database with 2 pools, the demand exceeds the CPU limit
            - The weight of the first pool entitles it to 4 * 8 / 5 = 6, which is way above its demand
            - It takes exactly its demand instead, and the surplus is given to the second pool, so
              the whole CPU limit is put to work rather than idling inside an unusable share
        */
        constexpr ui64 kCpuLimit = 8;

        auto counters = MakeIntrusive<NMonitoring::TDynamicCounters>();
        const TOptions options{
            .DelayParams = kDefaultDelayParams,
        };
        TComputeScheduler scheduler(counters, options);
        scheduler.SetTotalCpuLimit(kCpuLimit);

        const TString databaseId = "db1";
        scheduler.AddOrUpdateDatabase(databaseId, {});
        scheduler.AddOrUpdatePool(databaseId, "pool1", {.Weight = 4});
        scheduler.AddOrUpdatePool(databaseId, "pool2", {.Weight = 1});

        auto query1 = scheduler.AddOrUpdateQuery(databaseId, "pool1", 1);
        auto query2 = scheduler.AddOrUpdateQuery(databaseId, "pool2", 2);
        auto tasks1 = CreateDemandTasks(query1, 2);
        auto tasks2 = CreateDemandTasks(query2, 10);

        scheduler.UpdateFairShare();

        auto pool1 = scheduler.GetSnapshotPool(query1);
        auto pool2 = scheduler.GetSnapshotPool(query2);

        UNIT_ASSERT_VALUES_EQUAL_C(pool1->CpuFairShare, 2, "Nobody gets more than it demands");
        UNIT_ASSERT_VALUES_EQUAL_C(pool2->CpuFairShare, 6, "The surplus is redistributed");
        UNIT_ASSERT_VALUES_EQUAL_C(pool1->CpuFairShare + pool2->CpuFairShare, kCpuLimit, "Nothing is left idling");
    }

    Y_UNIT_TEST(SmallWeightIsNotStarved) {
        /*
            Scenario:
            - 1 database with 2 pools with weights 1 and 10, both demand more than the CPU limit
            - The proportions are 8/11 = 0.7 and 80/11 = 7.3 - rounded down the first pool would get no CPU at all,
              but the CPU lost on rounding is given to the one with the largest fractional part
        */
        constexpr ui64 kCpuLimit = 8;

        auto counters = MakeIntrusive<NMonitoring::TDynamicCounters>();
        const TOptions options{
            .DelayParams = kDefaultDelayParams,
        };
        TComputeScheduler scheduler(counters, options);
        scheduler.SetTotalCpuLimit(kCpuLimit);

        const TString databaseId = "db1";
        scheduler.AddOrUpdateDatabase(databaseId, {});
        scheduler.AddOrUpdatePool(databaseId, "pool1", {.Weight = 1});
        scheduler.AddOrUpdatePool(databaseId, "pool2", {.Weight = 10});

        auto query1 = scheduler.AddOrUpdateQuery(databaseId, "pool1", 1);
        auto query2 = scheduler.AddOrUpdateQuery(databaseId, "pool2", 2);
        auto tasks1 = CreateDemandTasks(query1, 10);
        auto tasks2 = CreateDemandTasks(query2, 10);

        scheduler.UpdateFairShare();

        auto pool1 = scheduler.GetSnapshotPool(query1);
        auto pool2 = scheduler.GetSnapshotPool(query2);

        UNIT_ASSERT_VALUES_EQUAL_C(pool1->CpuFairShare, 1, "The small weight still gets its rounded proportion");
        UNIT_ASSERT_VALUES_EQUAL(pool2->CpuFairShare, 7);
    }

    Y_UNIT_TEST_TWIN(RoundingLossIsDistributed, MorePoolsThanCpu) {
        constexpr ui64 kCpuLimit = 8;
        const size_t poolCount = MorePoolsThanCpu ? 10 : 3;

        auto counters = MakeIntrusive<NMonitoring::TDynamicCounters>();
        const TOptions options{
            .DelayParams = kDefaultDelayParams,
        };
        TComputeScheduler scheduler(counters, options);
        scheduler.SetTotalCpuLimit(0); // No rounding during the registration snapshots.

        const TString databaseId = "db1";
        scheduler.AddOrUpdateDatabase(databaseId, {});

        std::vector<NHdrf::NDynamic::TQueryPtr> queries;
        std::vector<std::vector<TSchedulableTaskPtr>> tasks;
        for (size_t i = 0; i < poolCount; ++i) {
            const TString poolId = "pool" + ToString(i);
            scheduler.AddOrUpdatePool(databaseId, poolId, {});
            auto query = queries.emplace_back(scheduler.AddOrUpdateQuery(databaseId, poolId, i));
            tasks.emplace_back(CreateDemandTasks(query, kCpuLimit));
        }
        scheduler.SetTotalCpuLimit(kCpuLimit);

        std::vector<ui64> accumulated(poolCount);
        for (size_t tick = 0; tick < poolCount; ++tick) {
            scheduler.UpdateFairShare();

            ui64 total = 0;
            for (size_t i = 0; i < poolCount; ++i) {
                const auto share = scheduler.GetSnapshotPool(queries[i])->CpuFairShare;
                accumulated[i] += share;
                total += share;
            }
            UNIT_ASSERT_VALUES_EQUAL_C(total, kCpuLimit, "Nothing is lost on rounding");
        }
        for (const auto total : accumulated) {
            UNIT_ASSERT_VALUES_EQUAL_C(total, kCpuLimit, "Equal weights get equal shares across snapshots");
        }
    }

    Y_UNIT_TEST(FractionalFairShareAccumulatesWithUnequalWeights) {
        auto counters = MakeIntrusive<NMonitoring::TDynamicCounters>();
        TComputeScheduler scheduler(counters, TOptions{.DelayParams = kDefaultDelayParams});
        scheduler.SetTotalCpuLimit(0);

        scheduler.AddOrUpdatePool("db", "a", {.Weight = 3});
        scheduler.AddOrUpdatePool("db", "b", {.Weight = 2});
        const auto a = scheduler.AddOrUpdateQuery("db", "a", 1);
        const auto b = scheduler.AddOrUpdateQuery("db", "b", 2);
        const auto tasksA = CreateDemandTasks(a, 1);
        const auto tasksB = CreateDemandTasks(b, 1);
        scheduler.SetTotalCpuLimit(1);

        ui64 totalA = 0;
        ui64 totalB = 0;
        for (size_t tick = 0; tick < 5; ++tick) {
            scheduler.UpdateFairShare();
            const auto shareA = a->GetSnapshot()->CpuFairShare;
            const auto shareB = b->GetSnapshot()->CpuFairShare;
            UNIT_ASSERT_VALUES_EQUAL(shareA + shareB, 1);
            totalA += shareA;
            totalB += shareB;
        }
        UNIT_ASSERT_VALUES_EQUAL(totalA, 3);
        UNIT_ASSERT_VALUES_EQUAL(totalB, 2);
    }

    /* Scenario:
        - 2 databases with 3 and 2 pools respectively, each having 1 or 2 queries
        - Demand totals 14 of 20 CPUs. The databases get 3 idle CPUs each on top of demand.
        - db1 splits its headroom equally among three pools; db2 splits its three slots as 2 and 1.
          Each active query inherits its pool's share.
    */
    Y_UNIT_TEST(MultipleDatabasesPoolsQueries) {
        constexpr ui64 kCpuLimit = 20;

        auto counters = MakeIntrusive<NMonitoring::TDynamicCounters>();
        const TOptions options{
            .DelayParams = kDefaultDelayParams,
        };
        auto scheduler = std::make_unique<TComputeScheduler>(counters, options);
        scheduler->SetTotalCpuLimit(kCpuLimit);

        const std::vector<TString> databaseIds = {"db1", "db2"};
        for (const auto& databaseId : databaseIds) {
            scheduler->AddOrUpdateDatabase(databaseId, {});
        }

        const std::vector<std::vector<TString>> poolIds = {{"pool1", "pool2", "pool3"}, {"pool4", "pool5"}};
        const std::vector<std::vector<double>> poolWeights = {{2., 2., 2.}, {2., 2.}};
        for (size_t i = 0; i < databaseIds.size(); ++i) {
            const auto& databaseId = databaseIds[i];
            for (size_t j = 0; j < poolIds[i].size(); ++j) {
                const auto& poolId = poolIds[i][j];
                scheduler->AddOrUpdatePool(databaseId, poolId, {.Weight = poolWeights[i][j]});
            }
        }

        std::vector<NHdrf::NDynamic::TQueryPtr> queries;
        std::vector<std::vector<TSchedulableTaskPtr>> tasks;
        std::vector<std::vector<ui64>> demands = {{2, 2}, {2}, {2}, {2, 3}, {1}};
        NHdrf::TQueryId queryId = 0;
        size_t poolIndex = 0;

        for (size_t i = 0; i < databaseIds.size(); ++i) {
            const auto& databaseId = databaseIds[i];
            for (size_t j = 0; j < poolIds[i].size(); ++j, ++poolIndex) {
                const auto& poolId = poolIds[i][j];
                for (size_t k = 0; k < demands[poolIndex].size(); ++k, ++queryId) {
                    auto query = queries.emplace_back(scheduler->AddOrUpdateQuery(databaseId, poolId, queryId));
                    tasks.emplace_back(CreateDemandTasks(query, demands[poolIndex][k]));
                }
            }
        }

        scheduler->UpdateFairShare();

        constexpr size_t kFirstPoolOfFirstDB = 0;
        constexpr size_t kFirstPoolOfSecondDB = 4;

        // this is queries indices corresponding to each pool
        std::vector<ui64> queriesForPoolsIndices = {0, 2, 3, 4, 6};
        std::vector<ui64> poolFairShares = {5, 3, 3, 7, 2};
        std::vector<ui64> databaseFairShares = {11, 9};

        const std::vector<ui64> fairShares = {5, 5, 3, 3, 7, 7, 2};
        for (size_t i = 0; i < queries.size(); ++i) {
            const auto& query = queries[i];
            auto querySnapshot = query->GetSnapshot();
            UNIT_ASSERT(querySnapshot);
            UNIT_ASSERT_VALUES_EQUAL(querySnapshot->CpuFairShare, fairShares[i]);
        }

        for (size_t i = 0; i < queriesForPoolsIndices.size(); ++i) {
            auto poolSnapshot = scheduler->GetSnapshotPool(queries[queriesForPoolsIndices[i]]);
            UNIT_ASSERT(poolSnapshot);
            UNIT_ASSERT_VALUES_EQUAL(poolSnapshot->CpuFairShare, poolFairShares[i]);

            if (queriesForPoolsIndices[i] == kFirstPoolOfFirstDB) {
                auto databaseSnapshot = scheduler->GetSnapshotDatabase(queries[queriesForPoolsIndices[i]]);
                UNIT_ASSERT(databaseSnapshot);
                UNIT_ASSERT_VALUES_EQUAL(databaseSnapshot->CpuFairShare, databaseFairShares[0]);
            } else if (queriesForPoolsIndices[i] == kFirstPoolOfSecondDB) {
                auto databaseSnapshot = scheduler->GetSnapshotDatabase(queries[queriesForPoolsIndices[i]]);
                UNIT_ASSERT(databaseSnapshot);
                UNIT_ASSERT_VALUES_EQUAL(databaseSnapshot->CpuFairShare, databaseFairShares[1]);
            }
        }

        ui64 sumOfFairShares = 0;
        for (auto& fairshare : databaseFairShares) {
            sumOfFairShares += fairshare;
        }

        auto root = scheduler->GetLastSnapshot();
        UNIT_ASSERT_VALUES_EQUAL(root->CpuFairShare, sumOfFairShares);
    }

    Y_UNIT_TEST(DefaultPoolExistsWithDatabaseButGetsNoIdleCpu) {
        TComputeScheduler scheduler(MakeIntrusive<NMonitoring::TDynamicCounters>(), {.DelayParams = kDefaultDelayParams});
        scheduler.SetTotalCpuLimit(8);
        scheduler.AddOrUpdatePool("db", "named", {});
        const auto named = scheduler.AddOrUpdateQuery("db", "named", 1);
        const auto namedTasks = CreateDemandTasks(named, 1);
        scheduler.UpdateFairShare();
        const auto db = scheduler.GetSnapshotDatabase("db");
        const auto defaultPool = std::dynamic_pointer_cast<NHdrf::NSnapshot::TDefaultPool>(db->GetPool(NResourcePool::DEFAULT_POOL_ID));
        UNIT_ASSERT(defaultPool);
        UNIT_ASSERT_VALUES_EQUAL(defaultPool->CpuFairShare, 0);
        UNIT_ASSERT_VALUES_EQUAL(named->GetSnapshot()->CpuFairShare, 8);

        const auto query = scheduler.AddOrUpdateQuery("db", NResourcePool::DEFAULT_POOL_ID, 2);
        const auto tasks = CreateDemandTasks(query, 2);
        scheduler.UpdateFairShare();
        UNIT_ASSERT_VALUES_EQUAL(query->GetSnapshot()->CpuFairShare, 2);
        UNIT_ASSERT_VALUES_EQUAL(named->GetSnapshot()->CpuFairShare, 6);
    }

    Y_UNIT_TEST(ZeroQueries) {
        /*
            Scenario:
            - UpdateFairShare with no queries shouldn't throw exception
            - With zero demand the pool receives the idle CPU, but a query without tasks gets no share
        */
        constexpr ui64 kCpuLimit = 12;

        auto counters = MakeIntrusive<NMonitoring::TDynamicCounters>();
        const TOptions options{
            .DelayParams = kDefaultDelayParams,
        };
        TComputeScheduler scheduler(counters, options);
        scheduler.SetTotalCpuLimit(kCpuLimit);

        const TString databaseId = "db1";
        scheduler.AddOrUpdateDatabase(databaseId, {});

        const TString poolId = "pool1";
        scheduler.AddOrUpdatePool(databaseId, poolId, {});

        UNIT_ASSERT_NO_EXCEPTION(scheduler.UpdateFairShare());

        auto query = scheduler.AddOrUpdateQuery(databaseId, poolId, 0);
        scheduler.UpdateFairShare();

        auto querySnapshot = query->GetSnapshot();
        UNIT_ASSERT(querySnapshot);
        UNIT_ASSERT_VALUES_EQUAL(querySnapshot->CpuFairShare, 0);

        auto poolSnapshot = scheduler.GetSnapshotPool(databaseId, poolId);
        UNIT_ASSERT(poolSnapshot);
        UNIT_ASSERT_VALUES_EQUAL(poolSnapshot->CpuMaxDemand.load(), 0);
        UNIT_ASSERT_VALUES_EQUAL(poolSnapshot->CpuFairShare, kCpuLimit);

        auto databaseSnapshot = scheduler.GetSnapshotDatabase(databaseId);
        UNIT_ASSERT(databaseSnapshot);
        UNIT_ASSERT_VALUES_EQUAL(databaseSnapshot->CpuFairShare, kCpuLimit);

        auto root = scheduler.GetLastSnapshot();
        UNIT_ASSERT(root);
        UNIT_ASSERT_VALUES_EQUAL(root->CpuFairShare, kCpuLimit);
    }

    Y_UNIT_TEST(ZeroLimits) {
        /*
            Scenario:
            - 1 database with 1 pool and 3 queries
            - Database and pool has zero limit, queries shouldn't get any CpuFairShare
        */
        constexpr ui64 kCpuLimit = 12;
        constexpr ui64 kInternalLimit = 0;
        constexpr size_t kNQueries = 3;
        constexpr ui64 kQueryDemand = 2;

        auto counters = MakeIntrusive<NMonitoring::TDynamicCounters>();
        const TOptions options{
            .DelayParams = kDefaultDelayParams,
        };
        TComputeScheduler scheduler(counters, options);
        scheduler.SetTotalCpuLimit(kCpuLimit);

        const TString databaseId = "db1";
        scheduler.AddOrUpdateDatabase(databaseId, {.CpuLimit = kInternalLimit});

        const TString poolId = "pool1";
        scheduler.AddOrUpdatePool(databaseId, poolId, {.CpuLimit = kInternalLimit});

        std::vector<NHdrf::NDynamic::TQueryPtr> queries;
        std::vector<std::vector<TSchedulableTaskPtr>> tasks;
        for (NHdrf::TQueryId queryId = 0; queryId < kNQueries; ++queryId) {
            auto query = queries.emplace_back(scheduler.AddOrUpdateQuery(databaseId, poolId, queryId));
            tasks.emplace_back(CreateDemandTasks(query, kQueryDemand));
        }

        scheduler.UpdateFairShare();

        for (size_t queryId = 0; queryId < queries.size(); ++queryId) {
            auto querySnapshot = queries[queryId]->GetSnapshot();
            UNIT_ASSERT(querySnapshot);
            UNIT_ASSERT_VALUES_EQUAL_C(querySnapshot->CpuFairShare, kInternalLimit, "With zero limits nothing is given");
        }

        auto poolSnapshot = scheduler.GetSnapshotPool(queries[0]);
        UNIT_ASSERT(poolSnapshot);
        UNIT_ASSERT_VALUES_EQUAL(poolSnapshot->CpuFairShare, kInternalLimit);

        auto databaseSnapshot = scheduler.GetSnapshotDatabase(queries[0]);
        UNIT_ASSERT(databaseSnapshot);
        UNIT_ASSERT_VALUES_EQUAL(databaseSnapshot->CpuFairShare, kInternalLimit);
    }

    Y_UNIT_TEST(ZeroLimitDbWithNonZeroPools) {
        /*
            Scenario:
            - 1 database with 1 pool and 3 queries
            - Only the database has zero limit, the pool has none
            - Zero Limit and thus zero CpuFairShare should be inherited by pool, so queries shouldn't get any CpuFairShare
        */
        constexpr ui64 kCpuLimit = 10;
        constexpr ui64 kInternalLimit = 0;
        constexpr size_t kNQueries = 3;
        constexpr ui64 kQueryDemand = 2;

        auto counters = MakeIntrusive<NMonitoring::TDynamicCounters>();
        const TOptions options{
            .DelayParams = kDefaultDelayParams,
        };
        TComputeScheduler scheduler(counters, options);
        scheduler.SetTotalCpuLimit(kCpuLimit);

        const TString databaseId = "db1";
        scheduler.AddOrUpdateDatabase(databaseId, {.CpuLimit = kInternalLimit});

        const TString poolId = "pool1";
        scheduler.AddOrUpdatePool(databaseId, poolId, {});

        std::vector<NHdrf::NDynamic::TQueryPtr> queries;
        std::vector<std::vector<TSchedulableTaskPtr>> tasks;
        for (NHdrf::TQueryId queryId = 0; queryId < kNQueries; ++queryId) {
            auto query = queries.emplace_back(scheduler.AddOrUpdateQuery(databaseId, poolId, queryId));
            tasks.emplace_back(CreateDemandTasks(query, kQueryDemand));
        }

        scheduler.UpdateFairShare();

        for (const auto& querie : queries) {
            auto querySnapshot = querie->GetSnapshot();
            UNIT_ASSERT(querySnapshot);
            UNIT_ASSERT_VALUES_EQUAL_C(querySnapshot->CpuFairShare, kInternalLimit, "With zero limit nothing is given");
        }

        auto poolSnapshot = scheduler.GetSnapshotPool(queries[0]);
        UNIT_ASSERT(poolSnapshot);
        UNIT_ASSERT_VALUES_EQUAL(poolSnapshot->CpuFairShare, kInternalLimit);

        auto databaseSnapshot = scheduler.GetSnapshotDatabase(queries[0]);
        UNIT_ASSERT(databaseSnapshot);
        UNIT_ASSERT_VALUES_EQUAL(databaseSnapshot->CpuFairShare, kInternalLimit);
    }

    Y_UNIT_TEST(ZeroWeightDatabasePool) {
        /*
            Scenario:
            - Setting zero weight to database and pool is prohibited and should throw
        */
        constexpr ui64 kCpuLimit = 10;

        auto counters = MakeIntrusive<NMonitoring::TDynamicCounters>();
        const TOptions options{
            .DelayParams = kDefaultDelayParams,
        };
        TComputeScheduler scheduler(counters, options);
        scheduler.SetTotalCpuLimit(kCpuLimit);

        const TString databaseId = "db1";
        scheduler.AddOrUpdateDatabase(databaseId, {});

        const TString pool = "pool1";
        scheduler.AddOrUpdatePool(databaseId, pool, {});

        UNIT_ASSERT_EXCEPTION(scheduler.AddOrUpdatePool(databaseId, pool, {.Weight = 0}), yexception);
        UNIT_ASSERT_EXCEPTION(scheduler.AddOrUpdateDatabase(databaseId, {.Weight = 0}), yexception);
    }

    Y_UNIT_TEST(PoolGuaranteeAgainstLimit) {
        /*
            Scenario:
            - Setting a guarantee greater than the limit of the same pool is prohibited
            - Validation uses the entire replacement, never previous attributes
        */
        constexpr ui64 kCpuLimit = 10;
        constexpr ui64 kPoolLimit = 4;

        auto counters = MakeIntrusive<NMonitoring::TDynamicCounters>();
        const TOptions options{
            .DelayParams = kDefaultDelayParams,
        };
        TComputeScheduler scheduler(counters, options);
        scheduler.SetTotalCpuLimit(kCpuLimit);

        const TString databaseId = "db1";
        scheduler.AddOrUpdateDatabase(databaseId, {.CpuGuarantee = kCpuLimit});

        const TString poolId = "pool1";
        UNIT_ASSERT_EXCEPTION(scheduler.AddOrUpdatePool(databaseId, poolId, {.CpuLimit = kPoolLimit, .CpuGuarantee = kPoolLimit + 1}), TCpuGuaranteeError);

        // The rejected configuration should not be applied even partially
        scheduler.AddOrUpdatePool(databaseId, poolId, {.CpuLimit = kPoolLimit, .CpuGuarantee = kPoolLimit});

        UNIT_ASSERT_EXCEPTION(scheduler.AddOrUpdatePool(databaseId, poolId, {.CpuLimit = kPoolLimit, .CpuGuarantee = kPoolLimit + 1}), TCpuGuaranteeError);
        scheduler.AddOrUpdatePool(databaseId, poolId, {.CpuLimit = kPoolLimit - 1});
        UNIT_ASSERT(!scheduler.GetStaticTree()->GetDatabase(databaseId)->GetPool(poolId)->CpuGuarantee);
    }

    Y_UNIT_TEST(PoolGuaranteesAgainstDatabaseGuarantee) {
        /*
            Scenario:
            - A complete candidate is validated against the node and database budgets
            - The sum of the pools' guarantees is not allowed to exceed the guarantee of their database
            - An updated pool doesn't reserve its guarantee twice
            - Lowering the database's guarantee below the sum of the pools' ones is prohibited
            - A database with no guarantee configured promises its pools everything it may use itself
            - A child cannot be guaranteed anything until its parent is
        */
        constexpr ui64 kCpuLimit = 10;
        constexpr ui64 kDatabaseGuarantee = 6;

        auto counters = MakeIntrusive<NMonitoring::TDynamicCounters>();
        const TOptions options{
            .DelayParams = kDefaultDelayParams,
        };
        TComputeScheduler scheduler(counters, options);
        scheduler.SetTotalCpuLimit(kCpuLimit);

        const TString databaseId = "db1";
        scheduler.AddOrUpdateDatabase(databaseId, {.CpuGuarantee = kDatabaseGuarantee});

        scheduler.AddOrUpdatePool(databaseId, "pool1", {.CpuGuarantee = 4});
        UNIT_ASSERT_EXCEPTION(scheduler.AddOrUpdatePool(databaseId, "pool2", {.CpuGuarantee = 3}), TCpuGuaranteeError);
        scheduler.AddOrUpdatePool(databaseId, "pool2", {.CpuGuarantee = 2});
        scheduler.AddOrUpdatePool(databaseId, "pool2", {.CpuGuarantee = 2});

        UNIT_ASSERT_EXCEPTION(scheduler.AddOrUpdateDatabase(databaseId, {.CpuGuarantee = kDatabaseGuarantee - 1}), TCpuGuaranteeError);
        scheduler.AddOrUpdateDatabase(databaseId, {.CpuGuarantee = kDatabaseGuarantee});

    }

    Y_UNIT_TEST(ImplicitDatabase) {
        /*
            Scenario:
            - A pool of an unknown database creates that database implicitly, so that the pools don't
              depend on whether the explicit registration has already reached the scheduler
            - An implicitly created database is guaranteed everything it may use, so the guarantees of
              its pools are not rejected before it is registered
            - The explicit registration keeps the pools that have been added meanwhile
        */
        constexpr ui64 kCpuLimit = 10;

        auto counters = MakeIntrusive<NMonitoring::TDynamicCounters>();
        const TOptions options{
            .DelayParams = kDefaultDelayParams,
        };
        TComputeScheduler scheduler(counters, options);
        scheduler.SetTotalCpuLimit(kCpuLimit);

        const TString databaseId = "db1";
        const TString poolId = "pool1";

        // The database is not registered yet
        scheduler.AddOrUpdatePool(databaseId, poolId, {.CpuGuarantee = kCpuLimit});

        const NHdrf::TQueryId queryId = 1;
        auto query = scheduler.AddOrUpdateQuery(databaseId, poolId, queryId);
        UNIT_ASSERT(query);

        // The late registration doesn't drop the pool and doesn't conflict with its guarantee
        scheduler.AddOrUpdateDatabase(databaseId, {});
        UNIT_ASSERT(scheduler.AddOrUpdateQuery(databaseId, poolId, queryId) == query);

        // The whole guarantee of the database is reserved by the pool by now
        UNIT_ASSERT_EXCEPTION(scheduler.AddOrUpdatePool(databaseId, "pool2", {.CpuGuarantee = 1}), TCpuGuaranteeError);
    }

    Y_UNIT_TEST(ResetPoolGuarantee) {
        /*
            Scenario:
            - A zero guarantee releases the part of the database's guarantee the pool used to reserve
            - Resetting is allowed even when the database is not guaranteed anything itself
            - The database cannot be reset while its pools still reserve a part of its guarantee
        */
        constexpr ui64 kCpuLimit = 10;

        auto counters = MakeIntrusive<NMonitoring::TDynamicCounters>();
        const TOptions options{
            .DelayParams = kDefaultDelayParams,
        };
        TComputeScheduler scheduler(counters, options);
        scheduler.SetTotalCpuLimit(kCpuLimit);

        const TString databaseId = "db1";
        scheduler.AddOrUpdateDatabase(databaseId, {.CpuGuarantee = kCpuLimit});

        scheduler.AddOrUpdatePool(databaseId, "pool1", {.CpuGuarantee = 6});

        // Only 4 of the database's guarantee is left, so the second pool doesn't fit
        UNIT_ASSERT_EXCEPTION(scheduler.AddOrUpdatePool(databaseId, "pool2", {.CpuGuarantee = 5}), TCpuGuaranteeError);

        // The database cannot be reset while the first pool still reserves a part of its guarantee
        UNIT_ASSERT_EXCEPTION(scheduler.AddOrUpdateDatabase(databaseId, {.CpuGuarantee = 0}), TCpuGuaranteeError);

        // Resetting the first pool releases its reservation for the second one
        scheduler.AddOrUpdatePool(databaseId, "pool1", {.CpuGuarantee = 0});
        scheduler.AddOrUpdatePool(databaseId, "pool2", {.CpuGuarantee = 5});

        // The released guarantee is reserved by the second pool now, so only 5 is left
        UNIT_ASSERT_EXCEPTION(scheduler.AddOrUpdatePool(databaseId, "pool1", {.CpuGuarantee = 6}), TCpuGuaranteeError);
        scheduler.AddOrUpdatePool(databaseId, "pool1", {.CpuGuarantee = 5});

        // Now the whole database's guarantee is reserved and may be released back
        UNIT_ASSERT_EXCEPTION(scheduler.AddOrUpdateDatabase(databaseId, {.CpuGuarantee = kCpuLimit - 1}), TCpuGuaranteeError);
        scheduler.AddOrUpdatePool(databaseId, "pool1", {.CpuGuarantee = 0});
        scheduler.AddOrUpdatePool(databaseId, "pool2", {.CpuGuarantee = 0});
        scheduler.AddOrUpdateDatabase(databaseId, {.CpuGuarantee = 0});

        // Resetting is allowed even under a parent that is not guaranteed anything itself
        scheduler.AddOrUpdatePool(databaseId, "pool3", {});
        UNIT_ASSERT(scheduler.AddOrUpdateQuery(databaseId, "pool3", 1));
    }

    Y_UNIT_TEST(GuaranteeLiftsWeightedFairShare) {
        /*
            Scenario:
            - 1 database with 2 pools, the demand exceeds the CPU limit
            - Without any guarantees the fair-share is distributed by the weights 3:1, so 6 and 2
            - The guarantee of the second pool is satisfied first, and only the rest is distributed by
              the demand, so the pools get 4 and 4
        */
        constexpr ui64 kCpuLimit = 8;
        constexpr ui64 kGuarantee = 4;

        auto counters = MakeIntrusive<NMonitoring::TDynamicCounters>();
        const TOptions options{
            .DelayParams = kDefaultDelayParams,
        };
        TComputeScheduler scheduler(counters, options);
        scheduler.SetTotalCpuLimit(kCpuLimit);

        const TString databaseId = "db1";
        scheduler.AddOrUpdateDatabase(databaseId, {});
        scheduler.AddOrUpdatePool(databaseId, "pool1", {.Weight = 3});
        scheduler.AddOrUpdatePool(databaseId, "pool2", {});

        auto query1 = scheduler.AddOrUpdateQuery(databaseId, "pool1", 1);
        auto query2 = scheduler.AddOrUpdateQuery(databaseId, "pool2", 2);
        auto tasks1 = CreateDemandTasks(query1, 8);
        auto tasks2 = CreateDemandTasks(query2, 4);

        scheduler.UpdateFairShare();

        auto pool1 = scheduler.GetSnapshotPool(query1);
        auto pool2 = scheduler.GetSnapshotPool(query2);
        UNIT_ASSERT_VALUES_EQUAL(pool1->GetCpuGuarantee(), 0);
        UNIT_ASSERT_VALUES_EQUAL(pool2->GetCpuGuarantee(), 0);
        UNIT_ASSERT_VALUES_EQUAL_C(pool1->CpuFairShare, 6, "3 * 8 / 4");
        UNIT_ASSERT_VALUES_EQUAL_C(pool2->CpuFairShare, 2, "1 * 8 / 4");

        scheduler.AddOrUpdatePool(databaseId, "pool2", {.CpuGuarantee = kGuarantee});
        scheduler.UpdateFairShare();

        pool1 = scheduler.GetSnapshotPool(query1);
        pool2 = scheduler.GetSnapshotPool(query2);
        UNIT_ASSERT_VALUES_EQUAL(pool2->GetCpuGuarantee(), kGuarantee);
        UNIT_ASSERT_VALUES_EQUAL_C(pool2->CpuFairShare, kGuarantee, "The whole guarantee is satisfied first");
        UNIT_ASSERT_VALUES_EQUAL_C(pool1->CpuFairShare, kCpuLimit - kGuarantee, "The rest is left for the demand");

        // The database reserves exactly what its pools reserve
        auto database = scheduler.GetSnapshotDatabase(query1);
        UNIT_ASSERT_VALUES_EQUAL(database->GetCpuGuarantee(), kGuarantee);
        UNIT_ASSERT_VALUES_EQUAL(database->CpuFairShare, kCpuLimit);
    }

    Y_UNIT_TEST(GuaranteeIsCappedByActualDemand) {
        /*
            Scenario:
            - 1 database with 2 pools, the first one is guaranteed 6, but really wants only 2
            - The unused part of the guarantee is given to the second pool instead of idling
        */
        constexpr ui64 kCpuLimit = 8;

        auto counters = MakeIntrusive<NMonitoring::TDynamicCounters>();
        const TOptions options{
            .DelayParams = kDefaultDelayParams,
        };
        TComputeScheduler scheduler(counters, options);
        scheduler.SetTotalCpuLimit(kCpuLimit);

        const TString databaseId = "db1";
        scheduler.AddOrUpdateDatabase(databaseId, {});
        scheduler.AddOrUpdatePool(databaseId, "pool1", {.CpuGuarantee = 6});
        scheduler.AddOrUpdatePool(databaseId, "pool2", {});

        auto query1 = scheduler.AddOrUpdateQuery(databaseId, "pool1", 1);
        auto query2 = scheduler.AddOrUpdateQuery(databaseId, "pool2", 2);
        auto tasks1 = CreateDemandTasks(query1, 2);
        auto tasks2 = CreateDemandTasks(query2, 8);

        scheduler.UpdateFairShare();

        auto pool1 = scheduler.GetSnapshotPool(query1);
        auto pool2 = scheduler.GetSnapshotPool(query2);

        UNIT_ASSERT_VALUES_EQUAL_C(pool1->GetCpuGuarantee(), 2, "The guarantee is capped by the actual demand");
        UNIT_ASSERT_VALUES_EQUAL(pool1->CpuFairShare, 2);
        UNIT_ASSERT_VALUES_EQUAL_C(pool2->CpuFairShare, 6, "The unused guarantee is given away");
    }

    Y_UNIT_TEST(InflatedMaxDemandDoesNotHoldGuarantee) {
        /*
            Scenario:
            - 1 database with 2 pools, the first one is guaranteed 6 and has a lot of tasks,
              but all of them are parked (e.g. on the network) and want no CPU at all
            - The guarantee is capped by the actual demand - not by the number of tasks - and the pool keeps
              only 1 CPU to be able to wake up
            - The rest of the guarantee is given to the second pool, which really wants CPU
        */
        constexpr ui64 kCpuLimit = 8;

        auto counters = MakeIntrusive<NMonitoring::TDynamicCounters>();
        const TOptions options{
            .DelayParams = kDefaultDelayParams,
        };
        TComputeScheduler scheduler(counters, options);
        scheduler.SetTotalCpuLimit(kCpuLimit);

        const TString databaseId = "db1";
        scheduler.AddOrUpdateDatabase(databaseId, {});
        scheduler.AddOrUpdatePool(databaseId, "pool1", {.CpuGuarantee = 6});
        scheduler.AddOrUpdatePool(databaseId, "pool2", {});

        auto query1 = scheduler.AddOrUpdateQuery(databaseId, "pool1", 1);
        auto query2 = scheduler.AddOrUpdateQuery(databaseId, "pool2", 2);
        auto tasks1 = CreateDemandTasks(query1, 20, 0);
        auto tasks2 = CreateDemandTasks(query2, 8);

        scheduler.UpdateFairShare();

        auto pool1 = scheduler.GetSnapshotPool(query1);
        auto pool2 = scheduler.GetSnapshotPool(query2);

        UNIT_ASSERT_VALUES_EQUAL(pool1->CpuMaxDemand.load(), kCpuLimit);
        UNIT_ASSERT_VALUES_EQUAL_C(pool1->CpuActualDemand, 1, "The pool with tasks keeps at least 1 CPU");
        UNIT_ASSERT_VALUES_EQUAL_C(pool1->GetCpuGuarantee(), 1, "The guarantee is capped by the actual demand");
        UNIT_ASSERT_VALUES_EQUAL(pool1->CpuFairShare, 1);
        UNIT_ASSERT_VALUES_EQUAL_C(pool2->CpuFairShare, 7, "The unused guarantee is given away");

        // The snapshot values are accounted over the period between the snapshots
        Sleep(TDuration::MilliSeconds(1));
        scheduler.UpdateFairShare();

        auto group = counters->GetSubgroup("schedulerPool", "pool1");
        const auto actualDemand = group->GetCounter("ActualDemand", true)->Val();
        UNIT_ASSERT_GT(actualDemand, 0);
        UNIT_ASSERT_VALUES_EQUAL_C(group->GetCounter("Guarantee", false)->Val(), 6'000'000, "The configured guarantee");
        UNIT_ASSERT_VALUES_EQUAL_C(group->GetCounter("EffectiveGuarantee", true)->Val(), actualDemand, "1 CPU as well");
    }

    Y_UNIT_TEST(GuaranteeIsSatisfiedBeforeHeadroom) {
        /*
            Scenario:
            - 1 database with 2 pools with max demand 10 each, the CPU limit is 10
            - The first pool is guaranteed 4 and really wants 4, the second one really wants 2
            - The guarantee and the actual demands are satisfied first - 4 and 2, and the spare 4 CPUs are split
              as a headroom - 2 and 2, giving 6 and 4
        */
        constexpr ui64 kCpuLimit = 10;

        auto counters = MakeIntrusive<NMonitoring::TDynamicCounters>();
        const TOptions options{
            .DelayParams = kDefaultDelayParams,
        };
        TComputeScheduler scheduler(counters, options);
        scheduler.SetTotalCpuLimit(kCpuLimit);

        const TString databaseId = "db1";
        scheduler.AddOrUpdateDatabase(databaseId, {});
        scheduler.AddOrUpdatePool(databaseId, "pool1", {.CpuGuarantee = 4});
        scheduler.AddOrUpdatePool(databaseId, "pool2", {});

        auto query1 = scheduler.AddOrUpdateQuery(databaseId, "pool1", 1);
        auto query2 = scheduler.AddOrUpdateQuery(databaseId, "pool2", 2);
        auto tasks1 = CreateDemandTasks(query1, 10, 4);
        auto tasks2 = CreateDemandTasks(query2, 10, 2);

        scheduler.UpdateFairShare();

        auto pool1 = scheduler.GetSnapshotPool(query1);
        auto pool2 = scheduler.GetSnapshotPool(query2);

        UNIT_ASSERT_VALUES_EQUAL(pool1->GetCpuGuarantee(), 4);
        UNIT_ASSERT_VALUES_EQUAL(pool1->CpuFairShare, 6);
        UNIT_ASSERT_VALUES_EQUAL(pool2->CpuFairShare, 4);
    }

    Y_UNIT_TEST(MultipleDatabasesDisableGuarantees) {
        /*
            Scenario:
            - 2 databases retain requested guarantees in configuration, but disable effective reservations
            - CPU is shared by weights and demand instead
        */
        constexpr ui64 kCpuLimit = 8;
        constexpr ui64 kGuarantee = 6;
        constexpr ui64 kDemand = 6;

        auto counters = MakeIntrusive<NMonitoring::TDynamicCounters>();
        const TOptions options{
            .DelayParams = kDefaultDelayParams,
        };
        TComputeScheduler scheduler(counters, options);
        scheduler.SetTotalCpuLimit(kCpuLimit);

        const std::vector<TString> databaseIds = {"db1", "db2"};
        std::vector<NHdrf::NDynamic::TQueryPtr> queries;
        std::vector<std::vector<TSchedulableTaskPtr>> tasks;

        for (size_t i = 0; i < databaseIds.size(); ++i) {
            scheduler.AddOrUpdateDatabase(databaseIds[i], {});
            scheduler.AddOrUpdatePool(databaseIds[i], "pool1", {.CpuGuarantee = kGuarantee});

            auto query = queries.emplace_back(scheduler.AddOrUpdateQuery(databaseIds[i], "pool1", i));
            tasks.emplace_back(CreateDemandTasks(query, kDemand));
        }

        scheduler.UpdateFairShare();

        for (const auto& query : queries) {
            auto pool = scheduler.GetSnapshotPool(query);
            auto database = scheduler.GetSnapshotDatabase(query);

            UNIT_ASSERT_VALUES_EQUAL(database->GetCpuGuarantee(), 0);
            UNIT_ASSERT_VALUES_EQUAL_C(database->CpuFairShare, 4, "6 * 8 / 12");

            UNIT_ASSERT_VALUES_EQUAL(pool->GetCpuGuarantee(), 0);
            UNIT_ASSERT_VALUES_EQUAL(pool->GetConfiguredAttributes().GetCpuGuarantee(), kGuarantee);
            UNIT_ASSERT_VALUES_EQUAL(pool->CpuFairShare, 4);
        }

        auto root = scheduler.GetLastSnapshot();
        UNIT_ASSERT(root);
        UNIT_ASSERT_VALUES_EQUAL(root->GetCpuGuarantee(), 0);
    }

    Y_UNIT_TEST(AddUpdateQueries) {
        /*
            Scenario:
            - 1 database with 2 pools, the first one has 1 query with demand 2, the second one - 1 query with demand 10
            - The demand of the first pool is under its proportion, so it gets exactly its demand, and the rest goes to the second
            - Adding one more query with demand 1 to the first pool increases its demand, and the second pool gets less
            - Decreasing the demand of the first query gives it back to the second pool immediately - the departed tasks
              don't want anything anymore, even though the actual demand is smoothed
            - Every query gets the whole CpuFairShare of its pool
        */
        constexpr ui64 kCpuLimit = 10;

        auto counters = MakeIntrusive<NMonitoring::TDynamicCounters>();
        const TOptions options{
            .DelayParams = kDefaultDelayParams,
        };
        TComputeScheduler scheduler(counters, options);
        scheduler.SetTotalCpuLimit(kCpuLimit);

        const TString databaseId = "db1";
        scheduler.AddOrUpdateDatabase(databaseId, {});
        scheduler.AddOrUpdatePool(databaseId, "pool1", {});
        scheduler.AddOrUpdatePool(databaseId, "pool2", {});

        std::vector<NHdrf::NDynamic::TQueryPtr> queries;
        std::vector<std::vector<TSchedulableTaskPtr>> tasks;
        queries.emplace_back(scheduler.AddOrUpdateQuery(databaseId, "pool1", 1));
        tasks.emplace_back(CreateDemandTasks(queries.back(), 2));

        auto otherQuery = scheduler.AddOrUpdateQuery(databaseId, "pool2", 2);
        auto otherTasks = CreateDemandTasks(otherQuery, kCpuLimit);

        auto checkFairShares = [&](ui64 poolFairShare) {
            scheduler.UpdateFairShare();

            for (size_t i = 0; i < queries.size(); ++i) {
                auto querySnapshot = queries[i]->GetSnapshot();
                UNIT_ASSERT(querySnapshot);
                UNIT_ASSERT_VALUES_EQUAL_C(scheduler.GetSnapshotPool(queries[i])->CpuFairShare, poolFairShare, "Wrong fair-share for the pool");
                UNIT_ASSERT_VALUES_EQUAL_C(querySnapshot->CpuFairShare, poolFairShare, "Wrong fair-share for query " << i);
            }

            auto otherQuerySnapshot = otherQuery->GetSnapshot();
            UNIT_ASSERT(otherQuerySnapshot);
            UNIT_ASSERT_VALUES_EQUAL_C(scheduler.GetSnapshotPool(otherQuery)->CpuFairShare, kCpuLimit - poolFairShare, "Wrong fair-share for the other pool");
        };

        checkFairShares(2);

        // Add one more query
        queries.emplace_back(scheduler.AddOrUpdateQuery(databaseId, "pool1", 3));
        tasks.emplace_back(CreateDemandTasks(queries.back(), 1));

        checkFairShares(3);

        // Shrink demand of the first query
        ShrinkDemand(tasks[0], 1);

        checkFairShares(2);
    }

    Y_UNIT_TEST(DeleteQueries) {
        /*
            Scenario:
            - 1 database with 2 pools, the first one has 2 queries with demand 3, the second one - 1 query with demand 10
            - Both pools demand more than their proportions, so the CPU limit is split between them equally
            - After deleting the first query the demand of the first pool falls under its proportion,
              so it gets exactly its demand, and the rest goes to the second pool
            - Every query gets the whole CpuFairShare of its pool
        */
        constexpr ui64 kCpuLimit = 10;
        constexpr ui64 kQueryDemand = 3;

        auto counters = MakeIntrusive<NMonitoring::TDynamicCounters>();
        const TOptions options{
            .DelayParams = kDefaultDelayParams,
        };
        TComputeScheduler scheduler(counters, options);
        scheduler.SetTotalCpuLimit(kCpuLimit);

        const TString databaseId = "db1";
        scheduler.AddOrUpdateDatabase(databaseId, {});
        scheduler.AddOrUpdatePool(databaseId, "pool1", {});
        scheduler.AddOrUpdatePool(databaseId, "pool2", {});

        std::vector<NHdrf::NDynamic::TQueryPtr> queries;
        std::vector<std::vector<TSchedulableTaskPtr>> tasks;
        for (NHdrf::TQueryId queryId = 1; queryId <= 2; ++queryId) {
            queries.emplace_back(scheduler.AddOrUpdateQuery(databaseId, "pool1", queryId));
            tasks.emplace_back(CreateDemandTasks(queries.back(), kQueryDemand));
        }

        auto otherQuery = scheduler.AddOrUpdateQuery(databaseId, "pool2", 3);
        auto otherTasks = CreateDemandTasks(otherQuery, kCpuLimit);

        auto checkFairShares = [&](ui64 poolFairShare) {
            scheduler.UpdateFairShare();

            for (size_t i = 0; i < queries.size(); ++i) {
                auto querySnapshot = queries[i]->GetSnapshot();
                UNIT_ASSERT(querySnapshot);
                UNIT_ASSERT_VALUES_EQUAL_C(scheduler.GetSnapshotPool(queries[i])->CpuFairShare, poolFairShare, "Wrong fair-share for the pool");
                UNIT_ASSERT_VALUES_EQUAL_C(querySnapshot->CpuFairShare, poolFairShare, "Wrong fair-share for query " << i);
            }

            auto otherQuerySnapshot = otherQuery->GetSnapshot();
            UNIT_ASSERT(otherQuerySnapshot);
            UNIT_ASSERT_VALUES_EQUAL_C(scheduler.GetSnapshotPool(otherQuery)->CpuFairShare, kCpuLimit - poolFairShare, "Wrong fair-share for the other pool");
        };

        checkFairShares(kCpuLimit / 2);

        UNIT_ASSERT(scheduler.RemoveQuery(std::get<NHdrf::TQueryId>(queries[0]->GetId())));
        queries.erase(queries.begin());
        tasks.erase(tasks.begin());

        checkFairShares(kQueryDemand);
    }

    Y_UNIT_TEST(AddUpdatePools) {
        /*
            Scenario:
            - 1 database with 3 pool, each having 1 query with demand 3
            - With 3 pools the first one gets the single idle slot on top of its demand
            - Adding one more pool with query with demand 3 should redistribute FairShares with everyone getting 10/4 = 2.5:
              the rounding balances favor the second and third pools, which did not get the idle slot
            - Updating the first pool's weight to 2 once again redistribute FairShares: its proportion
              2/5 * 10 = 4 exceeds its demand, so it takes exactly 3 and the remaining 7 is split
              between the other three pools, with the extra slot going to the fourth pool this time
        */
        constexpr ui64 kCpuLimit = 10;
        constexpr size_t kNQueries = 3;
        constexpr ui64 kQueryDemand = 3;

        auto counters = MakeIntrusive<NMonitoring::TDynamicCounters>();
        const TOptions options{
            .DelayParams = kDefaultDelayParams,
        };
        auto scheduler = std::make_unique<TComputeScheduler>(counters, options);
        scheduler->SetTotalCpuLimit(kCpuLimit);

        const TString databaseId = "db1";
        scheduler->AddOrUpdateDatabase(databaseId, {});

        std::vector<TString> pools = {"pool1", "pool2", "pool3"};
        for (const auto& pool : pools) {
            scheduler->AddOrUpdatePool(databaseId, pool, {});
        }

        std::vector<NHdrf::NDynamic::TQueryPtr> queries;
        std::vector<std::vector<TSchedulableTaskPtr>> tasks;
        for (NHdrf::TQueryId queryId = 0; queryId < kNQueries; ++queryId) {
            auto query = queries.emplace_back(scheduler->AddOrUpdateQuery(databaseId, pools[queryId], queryId));
            tasks.emplace_back(CreateDemandTasks(query, kQueryDemand));
        }

        scheduler->UpdateFairShare();

        for (size_t i = 0; i < queries.size(); ++i) {
            auto querySnapshot = queries[i]->GetSnapshot();
            UNIT_ASSERT(querySnapshot);
            const ui64 expected = i == 0 ? kQueryDemand + 1 : kQueryDemand;
            UNIT_ASSERT_VALUES_EQUAL(querySnapshot->CpuFairShare, expected);

            auto poolSnapshot = scheduler->GetSnapshotPool(queries[i]);
            UNIT_ASSERT(poolSnapshot);
            UNIT_ASSERT_VALUES_EQUAL(poolSnapshot->CpuFairShare, expected);
        }

        auto databaseSnapshot = scheduler->GetSnapshotDatabase(queries[0]);
        UNIT_ASSERT(databaseSnapshot);
        UNIT_ASSERT_VALUES_EQUAL(databaseSnapshot->CpuFairShare, kCpuLimit);

        scheduler->AddOrUpdatePool(databaseId, "pool4", {});
        pools.emplace_back("pool4");

        NHdrf::NDynamic::TQueryPtr new_query = queries.emplace_back(scheduler->AddOrUpdateQuery(databaseId, "pool4", 4));
        tasks.emplace_back(CreateDemandTasks(new_query, kQueryDemand));

        auto checkFairShares = [&](const std::vector<ui64>& expected) {
            scheduler->UpdateFairShare();

            for (size_t queryId = 0; queryId < queries.size(); ++queryId) {
                auto querySnapshot = queries[queryId]->GetSnapshot();
                UNIT_ASSERT(querySnapshot);
                UNIT_ASSERT_VALUES_EQUAL(querySnapshot->CpuFairShare, expected.at(queryId));

                auto poolSnapshot = scheduler->GetSnapshotPool(queries[queryId]);
                UNIT_ASSERT(poolSnapshot);
                UNIT_ASSERT_VALUES_EQUAL(poolSnapshot->CpuFairShare, expected.at(queryId));
            }
        };

        checkFairShares({2, 3, 3, 2});

        databaseSnapshot = scheduler->GetSnapshotDatabase(queries[0]);
        UNIT_ASSERT(databaseSnapshot);
        UNIT_ASSERT_VALUES_EQUAL(databaseSnapshot->CpuFairShare, kCpuLimit);

        scheduler->AddOrUpdatePool(databaseId, "pool1", {.Weight = 2});

        checkFairShares({3, 2, 2, 3});

        databaseSnapshot = scheduler->GetSnapshotDatabase(queries[0]);
        UNIT_ASSERT(databaseSnapshot);
        UNIT_ASSERT_VALUES_EQUAL(databaseSnapshot->CpuFairShare, kCpuLimit);
    }

    Y_UNIT_TEST(AddUpdateDeleteNonExistent) {
        /*
            Scenario:
            - Double removing of query or removing of non-existent query doesn't throw, but is reported
            - Adding a pool to an unknown database creates that database implicitly
            - Adding or updating a query of a non-existent database/pool should throw exception
        */
        constexpr ui64 kCpuLimit = 12;

        auto counters = MakeIntrusive<NMonitoring::TDynamicCounters>();
        const TOptions options{
            .DelayParams = kDefaultDelayParams,
        };
        TComputeScheduler scheduler(counters, options);
        scheduler.SetTotalCpuLimit(kCpuLimit);

        const TString databaseId = "db1";
        scheduler.AddOrUpdateDatabase(databaseId, {});

        const TString poolId = "pool1";
        scheduler.AddOrUpdatePool(databaseId, poolId, {});

        NHdrf::TQueryId queryId = 1;
        NHdrf::NDynamic::TQueryPtr query = scheduler.AddOrUpdateQuery(databaseId, poolId, queryId);

        UNIT_ASSERT(scheduler.RemoveQuery(std::get<NHdrf::TQueryId>(query->GetId())));
        UNIT_ASSERT(!scheduler.RemoveQuery(0));
        UNIT_ASSERT(!scheduler.RemoveQuery(std::get<NHdrf::TQueryId>(query->GetId())));
        UNIT_ASSERT_NO_EXCEPTION(scheduler.AddOrUpdatePool("implicit-db", poolId, {}));
        UNIT_ASSERT_EXCEPTION(scheduler.AddOrUpdateQuery("non-existent", poolId, queryId), yexception);
        UNIT_ASSERT_EXCEPTION(scheduler.AddOrUpdateQuery(databaseId, "non-existent", queryId), yexception);
        UNIT_ASSERT_EXCEPTION(scheduler.AddOrUpdateQuery("non-existent", "non-existent", queryId), yexception);
    }

    Y_UNIT_TEST(StarvingPoolIsNotSatisfied) {
        /*
            Scenario:
            - 1 database with 2 pools, the second one has zero limit
            - The second pool wants CPU, but has no fair-share at all - its adjusted satisfaction is 0,
              while the first pool, which wants nothing more, is fully satisfied
        */
        constexpr ui64 kCpuLimit = 2;

        auto counters = MakeIntrusive<NMonitoring::TDynamicCounters>();
        const TOptions options{
            .DelayParams = kDefaultDelayParams,
        };
        TComputeScheduler scheduler(counters, options);
        scheduler.SetTotalCpuLimit(kCpuLimit);

        const TString databaseId = "db1";
        scheduler.AddOrUpdateDatabase(databaseId, {});
        scheduler.AddOrUpdatePool(databaseId, "pool1", {});
        scheduler.AddOrUpdatePool(databaseId, "pool2", {.CpuLimit = 0});

        auto query1 = scheduler.AddOrUpdateQuery(databaseId, "pool1", 1);
        auto query2 = scheduler.AddOrUpdateQuery(databaseId, "pool2", 2);
        auto tasks1 = CreateDemandTasks(query1, kCpuLimit);
        auto tasks2 = CreateDemandTasks(query2, 1);

        scheduler.UpdateFairShare();
        auto satisfaction = [&](const TString& poolId) {
            return counters->GetSubgroup("schedulerPool", poolId)->GetCounter("AdjustedSatisfaction", true)->Val();
        };
        // Registration snapshots already accounted the idle time before the tasks appeared.
        const auto previous1 = satisfaction("pool1");
        const auto previous2 = satisfaction("pool2");
        tasks2.at(0)->IncreaseBurstThrottle(TDuration::MilliSeconds(1));
        Sleep(TDuration::MilliSeconds(1));
        scheduler.UpdateFairShare();

        UNIT_ASSERT_VALUES_EQUAL(scheduler.GetSnapshotPool(query2)->CpuFairShare, 0);

        UNIT_ASSERT_VALUES_EQUAL(satisfaction("pool2"), previous2);
        UNIT_ASSERT_GT(satisfaction("pool1"), previous1);
    }

    Y_UNIT_TEST(ActualDemandCountsWantingTasks) {
        /*
            Scenario:
            - 1 pool with 1 query, which has max demand 4, and only 2 of its tasks want CPU - being throttled
            - The tasks want CPU at the moment of the snapshot, so they are counted, even if their time is not accounted yet
            - The actual demand is not used in the distribution of the fair-share yet
        */
        constexpr ui64 kCpuLimit = 10;

        auto counters = MakeIntrusive<NMonitoring::TDynamicCounters>();
        const TOptions options{
            .DelayParams = kDefaultDelayParams,
        };
        TComputeScheduler scheduler(counters, options);
        scheduler.SetTotalCpuLimit(kCpuLimit);

        const TString databaseId = "db1";
        scheduler.AddOrUpdateDatabase(databaseId, {});
        scheduler.AddOrUpdatePool(databaseId, "pool1", {});

        auto query = scheduler.AddOrUpdateQuery(databaseId, "pool1", 1);
        auto tasks = CreateDemandTasks(query, 4, 0);
        tasks.at(0)->IncreaseThrottle();
        tasks.at(1)->IncreaseThrottle();

        scheduler.UpdateFairShare();

        auto pool = scheduler.GetSnapshotPool(query);
        UNIT_ASSERT_VALUES_EQUAL(pool->CpuActualDemand, 2);
        UNIT_ASSERT_VALUES_EQUAL_C(scheduler.GetSnapshotDatabase(query)->CpuActualDemand, 2, "The database sums up the actual demands of its pools");
        UNIT_ASSERT_VALUES_EQUAL_C(pool->CpuFairShare, kCpuLimit, "The only pool gets all the idle CPU");
    }

    Y_UNIT_TEST(ParkedTasksWantNothing) {
        /*
            Scenario:
            - 1 pool with 1 query, which has max demand 4, but none of its tasks is running or throttled - e.g. all of them
              are parked on the network
            - The actual demand of the query is 0, but the pool keeps at least 1 to be able to wake up
        */
        constexpr ui64 kCpuLimit = 10;

        auto counters = MakeIntrusive<NMonitoring::TDynamicCounters>();
        const TOptions options{
            .DelayParams = kDefaultDelayParams,
        };
        TComputeScheduler scheduler(counters, options);
        scheduler.SetTotalCpuLimit(kCpuLimit);

        const TString databaseId = "db1";
        scheduler.AddOrUpdateDatabase(databaseId, {});
        scheduler.AddOrUpdatePool(databaseId, "pool1", {});

        auto query = scheduler.AddOrUpdateQuery(databaseId, "pool1", 1);
        auto tasks = CreateDemandTasks(query, 4, 0);

        scheduler.UpdateFairShare();

        auto querySnapshot = query->GetSnapshot();
        UNIT_ASSERT_VALUES_EQUAL(querySnapshot->CpuActualDemand, 0);

        auto pool = scheduler.GetSnapshotPool(query);
        UNIT_ASSERT_VALUES_EQUAL_C(pool->CpuActualDemand, 1, "The pool with tasks keeps at least 1 CPU");
        UNIT_ASSERT_VALUES_EQUAL(pool->CpuMaxDemand.load(), 4);
    }

    Y_UNIT_TEST(ActualDemandCountsWantedTime) {
        /*
            Scenario:
            - 1 pool with 1 query which has 2 tasks, none of them is running or throttled at the moment of the snapshot
            - But during the period the tasks wanted CPU for a long time - so the actual demand is based on it,
              and it is limited by the number of tasks
        */
        constexpr ui64 kCpuLimit = 10;

        auto counters = MakeIntrusive<NMonitoring::TDynamicCounters>();
        const TOptions options{
            .DelayParams = kDefaultDelayParams,
        };
        TComputeScheduler scheduler(counters, options);
        scheduler.SetTotalCpuLimit(kCpuLimit);

        const TString databaseId = "db1";
        scheduler.AddOrUpdateDatabase(databaseId, {});
        scheduler.AddOrUpdatePool(databaseId, "pool1", {});

        auto query = scheduler.AddOrUpdateQuery(databaseId, "pool1", 1);
        auto tasks = CreateDemandTasks(query, 2, 0);

        scheduler.UpdateFairShare();
        UNIT_ASSERT_VALUES_EQUAL_C(scheduler.GetSnapshotPool(query)->CpuActualDemand, 1, "The pool with tasks keeps at least 1 CPU");

        tasks.at(0)->IncreaseBurstThrottle(TDuration::Hours(1));

        // The period between the snapshots shouldn't be zero
        Sleep(TDuration::MilliSeconds(1));
        scheduler.UpdateFairShare();

        UNIT_ASSERT_VALUES_EQUAL_C(scheduler.GetSnapshotPool(query)->CpuActualDemand, tasks.size(), "Every task is able to use at most one CPU");
    }

    Y_UNIT_TEST(ActualDemandIsSticky) {
        /*
            Scenario:
            - 1 pool with 1 query which wants 4 CPUs, and then only 1
            - The actual demand of the pool falls only after it stays low for two snapshots in a row,
              so that the pool doesn't lose its share on a short pause between the bursts of work
            - The actual demand grows immediately
        */
        constexpr ui64 kCpuLimit = 10;

        auto counters = MakeIntrusive<NMonitoring::TDynamicCounters>();
        const TOptions options{
            .DelayParams = kDefaultDelayParams,
        };
        TComputeScheduler scheduler(counters, options);
        scheduler.SetTotalCpuLimit(kCpuLimit);

        const TString databaseId = "db1";
        scheduler.AddOrUpdateDatabase(databaseId, {});
        scheduler.AddOrUpdatePool(databaseId, "pool1", {});

        auto query = scheduler.AddOrUpdateQuery(databaseId, "pool1", 1);
        auto tasks = CreateDemandTasks(query, 4, 0);
        for (size_t i = 0; i < 4; ++i) {
            tasks.at(i)->IncreaseThrottle();
        }

        auto actualDemand = [&] {
            scheduler.UpdateFairShare();
            return scheduler.GetSnapshotPool(query)->CpuActualDemand;
        };

        UNIT_ASSERT_VALUES_EQUAL(actualDemand(), 4);

        for (size_t i = 1; i < 4; ++i) {
            tasks.at(i)->DecreaseThrottle();
        }

        // The previous actual demand is kept for one more snapshot
        UNIT_ASSERT_VALUES_EQUAL(actualDemand(), 4);
        UNIT_ASSERT_VALUES_EQUAL(actualDemand(), 1);

        // Grows immediately
        tasks.at(1)->IncreaseThrottle();
        tasks.at(2)->IncreaseThrottle();
        UNIT_ASSERT_VALUES_EQUAL(actualDemand(), 3);
    }

    Y_UNIT_TEST(ActualDemandIsSmoothedPerQuery) {
        /*
            Scenario:
            - 1 pool with 2 queries, the first one wants 4 CPUs, and then the second one wants 4 CPUs instead
            - The actual demand is smoothed per query and summed up above, so that the actual demand of the pool
              is always the sum of its queries' - and for one snapshot both queries keep their 4 CPUs
        */
        constexpr ui64 kCpuLimit = 10;

        auto counters = MakeIntrusive<NMonitoring::TDynamicCounters>();
        const TOptions options{
            .DelayParams = kDefaultDelayParams,
        };
        TComputeScheduler scheduler(counters, options);
        scheduler.SetTotalCpuLimit(kCpuLimit);

        const TString databaseId = "db1";
        scheduler.AddOrUpdateDatabase(databaseId, {});
        scheduler.AddOrUpdatePool(databaseId, "pool1", {});

        auto query1 = scheduler.AddOrUpdateQuery(databaseId, "pool1", 1);
        auto query2 = scheduler.AddOrUpdateQuery(databaseId, "pool1", 2);
        auto tasks1 = CreateDemandTasks(query1, 4, 0);
        auto tasks2 = CreateDemandTasks(query2, 4, 0);

        auto setWanting = [](std::vector<TSchedulableTaskPtr>& tasks, bool wanting) {
            for (auto& task : tasks) {
                wanting ? task->IncreaseThrottle() : task->DecreaseThrottle();
            }
        };

        auto checkActualDemands = [&](ui64 expected1, ui64 expected2) {
            scheduler.UpdateFairShare();

            auto querySnapshot1 = query1->GetSnapshot();
            auto querySnapshot2 = query2->GetSnapshot();
            UNIT_ASSERT_VALUES_EQUAL(querySnapshot1->CpuActualDemand, expected1);
            UNIT_ASSERT_VALUES_EQUAL(querySnapshot2->CpuActualDemand, expected2);
            UNIT_ASSERT_VALUES_EQUAL_C(scheduler.GetSnapshotPool(query1)->CpuActualDemand, expected1 + expected2,
                "The actual demand of the pool is the sum of its queries'");
        };

        setWanting(tasks1, true);
        checkActualDemands(4, 0);

        setWanting(tasks1, false);
        setWanting(tasks2, true);
        checkActualDemands(4, 4); // the first query keeps its actual demand for one more snapshot
        checkActualDemands(0, 4);
    }

    Y_UNIT_TEST(SpareFairShareIsGivenAsHeadroom) {
        /*
            Scenario:
            - 1 database with 2 pools, both have max demand 4 while really wanting only 1 and 2
            - Both pools receive their max demand, then split the remaining 4 idle CPUs equally
        */
        constexpr ui64 kCpuLimit = 12;

        auto counters = MakeIntrusive<NMonitoring::TDynamicCounters>();
        const TOptions options{
            .DelayParams = kDefaultDelayParams,
        };
        TComputeScheduler scheduler(counters, options);
        scheduler.SetTotalCpuLimit(kCpuLimit);

        const TString databaseId = "db1";
        scheduler.AddOrUpdateDatabase(databaseId, {});
        scheduler.AddOrUpdatePool(databaseId, "pool1", {});
        scheduler.AddOrUpdatePool(databaseId, "pool2", {});

        auto query1 = scheduler.AddOrUpdateQuery(databaseId, "pool1", 1);
        auto query2 = scheduler.AddOrUpdateQuery(databaseId, "pool2", 2);
        auto tasks1 = CreateDemandTasks(query1, 4, 1);
        auto tasks2 = CreateDemandTasks(query2, 4, 2);

        scheduler.UpdateFairShare();

        auto pool1 = scheduler.GetSnapshotPool(query1);
        auto pool2 = scheduler.GetSnapshotPool(query2);

        UNIT_ASSERT_VALUES_EQUAL(pool1->CpuActualDemand, 1);
        UNIT_ASSERT_VALUES_EQUAL(pool2->CpuActualDemand, 2);
        UNIT_ASSERT_VALUES_EQUAL(pool1->CpuFairShare, 6);
        UNIT_ASSERT_VALUES_EQUAL(pool2->CpuFairShare, 6);
    }

    Y_UNIT_TEST(IdleCpuIsSplitByWeightUpToPoolLimits) {
        auto counters = MakeIntrusive<NMonitoring::TDynamicCounters>();
        TComputeScheduler scheduler(counters, {.DelayParams = kDefaultDelayParams});
        NHdrf::NStatic::TRoot config;
        config.TotalCpuLimit = 24;
        config.CpuLimit = 16;
        auto& db = config.GetOrCreateDatabase("db");
        db.GetOrCreatePool("a").Weight = 3;
        db.GetOrCreatePool("b").Weight = 1;
        scheduler.UpdateConfiguration(config.Clone());
        const auto a = scheduler.AddOrUpdateQuery("db", "a", 1);
        const auto b = scheduler.AddOrUpdateQuery("db", "b", 2);
        const auto tasksA = CreateDemandTasks(a, 2, 1);
        const auto tasksB = CreateDemandTasks(b, 6, 1);

        auto check = [&](ui64 shareA, ui64 shareB) {
            scheduler.UpdateFairShare();
            const auto poolA = scheduler.GetSnapshotPool(a);
            const auto poolB = scheduler.GetSnapshotPool(b);
            UNIT_ASSERT_VALUES_EQUAL(poolA->CpuMaxDemand.load(), 2);
            UNIT_ASSERT_VALUES_EQUAL(poolB->CpuMaxDemand.load(), 6);
            UNIT_ASSERT_VALUES_EQUAL(poolA->CpuFairShare, shareA);
            UNIT_ASSERT_VALUES_EQUAL(poolB->CpuFairShare, shareB);
        };
        check(8, 8); // Demand (2, 6) plus 8 idle slots split 3:1.
        db.GetOrCreatePool("a").CpuLimit = 5;
        scheduler.UpdateConfiguration(config.Clone());
        check(5, 11); // B takes the headroom A cannot use.
        db.GetOrCreatePool("b").CpuLimit = 9;
        scheduler.UpdateConfiguration(config.Clone());
        check(5, 9); // Two slots cannot be allocated.
    }

    Y_UNIT_TEST(ActualDemandIsDividedUnderContention) {
        /*
            Scenario:
            - 1 database with 2 pools, both have max demand above the CPU limit
            - The first pool has a lot of tasks, but really wants only 2, while the second one wants 6
            - Dividing by the max demand would give 4 and 4, but the fair division is based on what is really wanted,
              so the pools get 2 and 6, and nothing is left for the headroom
        */
        constexpr ui64 kCpuLimit = 8;

        auto counters = MakeIntrusive<NMonitoring::TDynamicCounters>();
        const TOptions options{
            .DelayParams = kDefaultDelayParams,
        };
        TComputeScheduler scheduler(counters, options);
        scheduler.SetTotalCpuLimit(kCpuLimit);

        const TString databaseId = "db1";
        scheduler.AddOrUpdateDatabase(databaseId, {});
        scheduler.AddOrUpdatePool(databaseId, "pool1", {});
        scheduler.AddOrUpdatePool(databaseId, "pool2", {});

        auto query1 = scheduler.AddOrUpdateQuery(databaseId, "pool1", 1);
        auto query2 = scheduler.AddOrUpdateQuery(databaseId, "pool2", 2);
        auto tasks1 = CreateDemandTasks(query1, 20, 2);
        auto tasks2 = CreateDemandTasks(query2, 10, 6);

        scheduler.UpdateFairShare();

        UNIT_ASSERT_VALUES_EQUAL(scheduler.GetSnapshotPool(query1)->CpuFairShare, 2);
        UNIT_ASSERT_VALUES_EQUAL(scheduler.GetSnapshotPool(query2)->CpuFairShare, 6);
    }

    Y_UNIT_TEST(HeadroomIsSplitAfterActualDemand) {
        /*
            Scenario:
            - 1 database with 2 pools, both have max demand 10 while really wanting 2 and 4, the CPU limit is 10
            - The actual demands are satisfied first, and the spare 4 CPUs are split equally as a headroom, giving 4 and 6
            - Dividing by the max demand would give 5 and 5 - the pool which wants more would get less
        */
        constexpr ui64 kCpuLimit = 10;

        auto counters = MakeIntrusive<NMonitoring::TDynamicCounters>();
        const TOptions options{
            .DelayParams = kDefaultDelayParams,
        };
        TComputeScheduler scheduler(counters, options);
        scheduler.SetTotalCpuLimit(kCpuLimit);

        const TString databaseId = "db1";
        scheduler.AddOrUpdateDatabase(databaseId, {});
        scheduler.AddOrUpdatePool(databaseId, "pool1", {});
        scheduler.AddOrUpdatePool(databaseId, "pool2", {});

        auto query1 = scheduler.AddOrUpdateQuery(databaseId, "pool1", 1);
        auto query2 = scheduler.AddOrUpdateQuery(databaseId, "pool2", 2);
        auto tasks1 = CreateDemandTasks(query1, 10, 2);
        auto tasks2 = CreateDemandTasks(query2, 10, 4);

        scheduler.UpdateFairShare();

        UNIT_ASSERT_VALUES_EQUAL(scheduler.GetSnapshotPool(query1)->CpuFairShare, 4);
        UNIT_ASSERT_VALUES_EQUAL(scheduler.GetSnapshotPool(query2)->CpuFairShare, 6);
    }

    Y_UNIT_TEST(MaxDemandIsTheNumberOfTasks) {
        /*
            Scenario:
            - 1 pool with 1 query, which has 6 tasks, and only 2 of them want CPU
            - Max demand remains the number of tasks, even though the pool gets all 10 CPUs
        */
        constexpr ui64 kCpuLimit = 10;

        auto counters = MakeIntrusive<NMonitoring::TDynamicCounters>();
        const TOptions options{
            .DelayParams = kDefaultDelayParams,
        };
        TComputeScheduler scheduler(counters, options);
        scheduler.SetTotalCpuLimit(kCpuLimit);

        const TString databaseId = "db1";
        scheduler.AddOrUpdateDatabase(databaseId, {});
        scheduler.AddOrUpdatePool(databaseId, "pool1", {});

        auto query = scheduler.AddOrUpdateQuery(databaseId, "pool1", 1);
        auto tasks = CreateDemandTasks(query, 6, 2);

        scheduler.UpdateFairShare();

        auto querySnapshot = query->GetSnapshot();
        UNIT_ASSERT_VALUES_EQUAL(querySnapshot->CpuMaxDemand.load(), 6);
        UNIT_ASSERT_VALUES_EQUAL(querySnapshot->CpuActualDemand, 2);
        UNIT_ASSERT_VALUES_EQUAL(scheduler.GetSnapshotPool(query)->CpuFairShare, kCpuLimit);
    }

    Y_UNIT_TEST_TWIN(InitialCpuDemandRespectsAllAncestorLimits, MemoryEnabled) {
        struct TLimits {
            ui64 Node;
            ui64 Root;
            ui64 Database;
            ui64 Pool;
            ui64 Expected;
        };
        for (const auto limits : {
            TLimits{2, 8, 8, 8, 2},
            TLimits{8, 2, 8, 8, 2},
            TLimits{8, 8, 2, 8, 2},
            TLimits{8, 8, 8, 2, 2},
            TLimits{0, 8, 8, 8, 0},
            TLimits{8, 0, 8, 8, 0},
            TLimits{8, 8, 0, 8, 0},
            TLimits{8, 8, 8, 0, 0}})
        {
            auto counters = MakeIntrusive<NMonitoring::TDynamicCounters>();
            NScheduler::TComputeScheduler scheduler(counters, {
                .DelayParams = kDefaultDelayParams, .MemoryEnabled = MemoryEnabled});
            auto config = std::make_unique<NHdrf::NStatic::TRoot>(limits.Node);
            config->CpuLimit = limits.Root;
            auto& database = config->GetOrCreateDatabase("db");
            database.CpuLimit = limits.Database;
            database.GetOrCreatePool("pool").CpuLimit = limits.Pool;
            scheduler.UpdateConfiguration(std::move(config));

            auto query = scheduler.AddOrUpdateQuery("db", "pool", 1);
            UNIT_ASSERT_VALUES_EQUAL(query->CpuMaxDemand.load(), 0);
            UNIT_ASSERT_VALUES_EQUAL(query->GetSnapshot()->CpuMaxDemand.load(), limits.Expected);
            UNIT_ASSERT_VALUES_EQUAL(query->GetSnapshot()->CpuFairShare, limits.Expected);
            UNIT_ASSERT_VALUES_EQUAL(query->GetSnapshot()->CpuActualDemand, 0);

            TSchedulableTask task(query);
            // A zero ancestor must also forbid the old zero-demand fallback.
            for (ui32 attempt = 0; attempt < 2; ++attempt) {
                UNIT_ASSERT_VALUES_EQUAL(task.TryIncreaseUsage(), limits.Expected > 0);
                if (limits.Expected > 0) {
                    task.DecreaseUsage(TDuration::Zero(), TSchedulableTask::CPU_DEFAULT);
                }
            }
        }
    }

    Y_UNIT_TEST_TWIN(InitialCpuDemandIsReplacedByRealTasks, MemoryEnabled) {
        auto counters = MakeIntrusive<NMonitoring::TDynamicCounters>();
        NScheduler::TComputeScheduler scheduler(counters, {
            .DelayParams = kDefaultDelayParams, .MemoryEnabled = MemoryEnabled});
        auto config = std::make_unique<NHdrf::NStatic::TRoot>(8);
        auto& database = config->GetOrCreateDatabase("db");
        database.CpuLimit = 2;
        database.GetOrCreatePool("pool").CpuLimit = 6;
        scheduler.UpdateConfiguration(std::move(config));

        auto query = scheduler.AddOrUpdateQuery("db", "pool", 1);
        UNIT_ASSERT_VALUES_EQUAL(query->GetSnapshot()->CpuMaxDemand.load(), 2);
        UNIT_ASSERT_VALUES_EQUAL(query->GetSnapshot()->CpuFairShare, 2);
        UNIT_ASSERT_VALUES_EQUAL(query->CpuMaxDemand.load(), 0);

        // The initial estimate expires even if no task has arrived yet.
        scheduler.UpdateFairShare();
        UNIT_ASSERT_VALUES_EQUAL(query->GetSnapshot()->CpuMaxDemand.load(), 0);
        UNIT_ASSERT_VALUES_EQUAL(query->GetSnapshot()->CpuFairShare, 0);

        auto tasks = CreateDemandTasks(query, 3);
        scheduler.UpdateFairShare();
        UNIT_ASSERT_VALUES_EQUAL(query->GetSnapshot()->CpuMaxDemand.load(), 3);
        UNIT_ASSERT_VALUES_EQUAL(query->GetSnapshot()->CpuActualDemand, 3);
        UNIT_ASSERT_VALUES_EQUAL(query->GetSnapshot()->CpuFairShare, 2);

        ShrinkDemand(tasks, 0);
        scheduler.UpdateFairShare();
        UNIT_ASSERT_VALUES_EQUAL(query->GetSnapshot()->CpuMaxDemand.load(), 0);
        UNIT_ASSERT_VALUES_EQUAL(query->GetSnapshot()->CpuFairShare, 0);
    }

    Y_UNIT_TEST_TWIN(InitialCpuDemandSharesBudgetWithExistingWork, MemoryEnabled) {
        for (const bool guaranteed : {false, true}) {
            auto counters = MakeIntrusive<NMonitoring::TDynamicCounters>();
            NScheduler::TComputeScheduler scheduler(counters, {
                .DelayParams = kDefaultDelayParams, .MemoryEnabled = MemoryEnabled});
            auto config = std::make_unique<NHdrf::NStatic::TRoot>(8);
            auto& database = config->GetOrCreateDatabase("db");
            database.GetOrCreatePool("active").CpuGuarantee = guaranteed ? 8 : 0;
            database.GetOrCreatePool("new");
            scheduler.UpdateConfiguration(std::move(config));
            auto active = scheduler.AddOrUpdateQuery("db", "active", 1);
            auto activeTasks = CreateDemandTasks(active, 8);
            scheduler.UpdateFairShare();
            UNIT_ASSERT_VALUES_EQUAL(active->GetSnapshot()->CpuFairShare, 8);

            auto query = scheduler.AddOrUpdateQuery("db", "new", 2);
            const ui64 expected = guaranteed ? 0 : 1;
            UNIT_ASSERT_VALUES_EQUAL(query->GetSnapshot()->CpuMaxDemand.load(), 8);
            UNIT_ASSERT_VALUES_EQUAL(query->GetSnapshot()->CpuActualDemand, 0);
            UNIT_ASSERT_VALUES_EQUAL(query->GetSnapshot()->CpuFairShare, expected);
            UNIT_ASSERT_VALUES_EQUAL(active->GetSnapshot()->CpuFairShare, 8 - expected);

            TSchedulableTask first(query);
            TSchedulableTask second(query);
            UNIT_ASSERT_VALUES_EQUAL(first.TryIncreaseUsage(), expected > 0);
            UNIT_ASSERT(!second.TryIncreaseUsage());
            if (expected > 0) {
                first.DecreaseUsage(TDuration::Zero(), TSchedulableTask::CPU_DEFAULT);
                UNIT_ASSERT(first.TryIncreaseUsage());
                first.DecreaseUsage(TDuration::Zero(), TSchedulableTask::CPU_DEFAULT);
            }
            ShrinkDemand(activeTasks, 0);
        }
    }

    Y_UNIT_TEST(DetachedSnapshotConsumesInitialCpuDemand) {
        auto counters = MakeIntrusive<NMonitoring::TDynamicCounters>();
        TComputeScheduler scheduler(counters, {.DelayParams = kDefaultDelayParams});
        scheduler.SetTotalCpuLimit(4);
        scheduler.AddOrUpdatePool("db", "pool", {});
        auto first = scheduler.AddOrUpdateQuery("db", "pool", 1);
        auto second = scheduler.AddOrUpdateQuery("db", "pool", 2);
        UNIT_ASSERT(second->GetSnapshot()->IsDetached());
        UNIT_ASSERT_VALUES_EQUAL(second->GetSnapshot()->CpuMaxDemand.load(), 4);
        UNIT_ASSERT_VALUES_EQUAL(second->CpuMaxDemand.load(), 0);

        scheduler.UpdateFairShare();
        UNIT_ASSERT_VALUES_EQUAL(first->GetSnapshot()->CpuMaxDemand.load(), 0);
        UNIT_ASSERT_VALUES_EQUAL(second->GetSnapshot()->CpuMaxDemand.load(), 0);
        UNIT_ASSERT_VALUES_EQUAL(second->GetSnapshot()->CpuFairShare, 0);
    }

    Y_UNIT_TEST(InitialCpuDemandRetainsLimitsWithoutStaticLeaf) {
        auto counters = MakeIntrusive<NMonitoring::TDynamicCounters>();
        NScheduler::TComputeScheduler scheduler(counters, {.DelayParams = kDefaultDelayParams});
        auto config = std::make_unique<NHdrf::NStatic::TRoot>(8);
        config->GetOrCreateDatabase("db").CpuLimit = 2;
        scheduler.UpdateConfiguration(std::move(config));
        scheduler.GetOrCreateMemoryPool("db", "pool");
        auto query = scheduler.AddOrUpdateQuery("db", "pool", 1);
        UNIT_ASSERT_VALUES_EQUAL(query->GetSnapshot()->CpuMaxDemand.load(), 2);
        UNIT_ASSERT_VALUES_EQUAL(query->GetSnapshot()->CpuFairShare, 2);
    }

    Y_UNIT_TEST(InitialCpuDemandIsConsumedByFirstCapture) {
        auto counters = MakeIntrusive<NMonitoring::TDynamicCounters>();
        auto root = std::make_shared<NHdrf::NDynamic::TRoot>(counters);
        auto config = std::make_unique<NHdrf::NStatic::TRoot>(8);
        auto& databaseConfig = config->GetOrCreateDatabase("db");
        databaseConfig.CpuLimit = 6;
        auto& outerConfig = databaseConfig.GetOrCreatePool("outer");
        outerConfig.CpuLimit = 2;
        outerConfig.GetOrCreatePool("inner").CpuLimit = 4;
        root->SetStaticTree(std::move(config));
        auto database = std::make_shared<NHdrf::NDynamic::TDatabase>("db");
        auto outer = std::make_shared<NHdrf::NDynamic::TPool>("outer", counters);
        auto inner = std::make_shared<NHdrf::NDynamic::TPool>("inner", counters);
        auto query = std::make_shared<NHdrf::NDynamic::TQuery>(1, &kDefaultDelayParams, true);
        root->AddDatabase(database);
        database->AddPool(outer);
        outer->AddPool(inner);
        inner->AddQuery(query);

        const NHdrf::NSnapshot::TQueryPtr first(query->TakeSnapshot());
        UNIT_ASSERT_VALUES_EQUAL(first->CpuMaxDemand.load(), 2);
        UNIT_ASSERT(!query->GetSnapshot());
        const NHdrf::NSnapshot::TQueryPtr second(query->TakeSnapshot());
        UNIT_ASSERT_VALUES_EQUAL(second->CpuMaxDemand.load(), 0);
    }

    Y_UNIT_TEST_TWIN(ReadQueryInitialSnapshotUsesOnlyPoolCpuBudget, MemoryEnabled) {
        for (const bool readFirst : {false, true}) {
            auto counters = MakeIntrusive<NMonitoring::TDynamicCounters>();
            NScheduler::TComputeScheduler scheduler(counters, {
                .DelayParams = kDefaultDelayParams, .MemoryEnabled = MemoryEnabled});
            auto config = std::make_unique<NHdrf::NStatic::TRoot>(4, 1000);
            config->GetOrCreateDatabase("db").GetOrCreatePool("pool").SetAttributes({
                .CpuLimit = 1, .MemoryLimit = 300});
            scheduler.UpdateConfiguration(std::move(config));
            auto pool = scheduler.GetOrCreateMemoryPool("db", "pool");
            scheduler.UpdateFairShare();

            // Exercise creation of R both through GetReadQuery and through ordinary Q registration.
            NHdrf::NDynamic::TQueryPtr readQuery;
            if (readFirst) {
                readQuery = scheduler.GetReadQuery("db", "pool");
            }
            auto query = scheduler.AddOrUpdateQuery("db", "pool", 1);
            if (!readQuery) {
                readQuery = scheduler.GetReadQuery("db", "pool");
            }
            const auto initial = readQuery->GetSnapshot();
            UNIT_ASSERT_VALUES_EQUAL(bool(initial), MemoryEnabled);
            UNIT_ASSERT_VALUES_EQUAL(readQuery->CpuMaxDemand.load(), 0);
            if (initial) {
                UNIT_ASSERT(initial->IsDetached());
                UNIT_ASSERT_VALUES_EQUAL(initial->CpuMaxDemand.load(), 0);
                UNIT_ASSERT_VALUES_EQUAL(initial->CpuFairShare, 1);
                UNIT_ASSERT_VALUES_EQUAL(initial->MemoryFairShare, 0);
            }
            UNIT_ASSERT(scheduler.GetReadQuery("db", "pool") == readQuery);
            UNIT_ASSERT(readQuery->GetSnapshot() == initial);

            TSchedulableTask task(query);
            UNIT_ASSERT(task.TryIncreaseUsage());
            UNIT_ASSERT_VALUES_EQUAL(pool->CpuUsage.load(), 1);
            TSchedulableRead read(readQuery);
            UNIT_ASSERT_VALUES_EQUAL(read.TryConsumeQuota(TDuration::MilliSeconds(1)), !MemoryEnabled);
            UNIT_ASSERT_VALUES_EQUAL(pool->CpuUsage.load(), MemoryEnabled ? 1 : 2);
            if (!MemoryEnabled) {
                read.ReturnQuota(0);
            }
            task.DecreaseUsage(TDuration::Zero(), TSchedulableTask::CPU_DEFAULT);

            UNIT_ASSERT(read.TryConsumeQuota(TDuration::MilliSeconds(1)));
            read.ReturnQuota(0);
            scheduler.UpdateFairShare();
            UNIT_ASSERT(readQuery->GetSnapshot() != initial);
            UNIT_ASSERT(!readQuery->GetSnapshot()->IsDetached());
            UNIT_ASSERT(read.TryConsumeQuota(TDuration::MilliSeconds(1)));
            read.ReturnQuota(0);
            UNIT_ASSERT_VALUES_EQUAL(pool->CpuUsage.load(), 0);
        }
    }

    Y_UNIT_TEST_TWIN(ReadQueryWithoutPoolSnapshotKeepsMinimumAdmission, MemoryEnabled) {
        // No root snapshot, a snapshot without this database, or one without this pool.
        for (ui32 publishedPath : {0u, 1u, 2u}) {
            auto counters = MakeIntrusive<NMonitoring::TDynamicCounters>();
            NScheduler::TComputeScheduler scheduler(counters, {
                .DelayParams = kDefaultDelayParams, .MemoryEnabled = MemoryEnabled});
            auto config = std::make_unique<NHdrf::NStatic::TRoot>(4);
            config->GetOrCreateDatabase("db").GetOrCreatePool("pool").CpuLimit = 1;
            config->GetOrCreateDatabase("db").GetOrCreatePool("other");
            config->GetOrCreateDatabase("other").GetOrCreatePool("pool");
            scheduler.UpdateConfiguration(std::move(config));
            if (publishedPath == 1) {
                scheduler.GetOrCreateMemoryPool("other", "pool");
                scheduler.UpdateFairShare();
            } else if (publishedPath == 2) {
                scheduler.GetOrCreateMemoryPool("db", "other");
                scheduler.UpdateFairShare();
            }

            auto query = scheduler.GetReadQuery("db", "pool");
            UNIT_ASSERT(!query->GetSnapshot());
            TSchedulableRead read(query);
            for (ui32 attempt = 0; attempt < 2; ++attempt) {
                UNIT_ASSERT(read.TryConsumeQuota(TDuration::MilliSeconds(1)));
                read.ReturnQuota(0);
            }
            scheduler.UpdateFairShare();
            UNIT_ASSERT(query->GetSnapshot());
            UNIT_ASSERT(!query->GetSnapshot()->IsDetached());
            UNIT_ASSERT(read.TryConsumeQuota(TDuration::MilliSeconds(1)));
            read.ReturnQuota(0);
        }
    }

    Y_UNIT_TEST(ReadQueryDoesNotReserveInitialCpuDemand) {
        auto counters = MakeIntrusive<NMonitoring::TDynamicCounters>();
        TComputeScheduler scheduler(counters, {.DelayParams = kDefaultDelayParams});
        scheduler.SetTotalCpuLimit(8);
        scheduler.AddOrUpdatePool("db", "pool", {});
        auto read = scheduler.GetReadQuery("db", "pool");
        scheduler.UpdateFairShare();
        UNIT_ASSERT_VALUES_EQUAL(read->GetSnapshot()->CpuMaxDemand.load(), 0);
        UNIT_ASSERT_VALUES_EQUAL(read->GetSnapshot()->CpuFairShare, 0);
        UNIT_ASSERT(read->GetAllowMinFairShare());
    }

    Y_UNIT_TEST(UnboundedInitialCpuDemandUsesFiniteMinimum) {
        auto counters = MakeIntrusive<NMonitoring::TDynamicCounters>();
        TComputeScheduler scheduler(counters, {.DelayParams = kDefaultDelayParams});
        scheduler.AddOrUpdatePool("db", "pool", {});
        auto query = scheduler.AddOrUpdateQuery("db", "pool", 1);
        UNIT_ASSERT_VALUES_EQUAL(query->GetSnapshot()->CpuMaxDemand.load(), 1);
        UNIT_ASSERT_VALUES_EQUAL(query->GetSnapshot()->CpuFairShare, 1);
        const auto tasks = CreateDemandTasks(query, 4, 1);
        scheduler.UpdateFairShare();
        UNIT_ASSERT_VALUES_EQUAL(query->GetSnapshot()->CpuFairShare, 4);
    }

    Y_UNIT_TEST(NewQueryGetsFairShareOfItsPool) {
        /*
            Scenario:
            - Only the first pool is live, so it gets the whole CPU limit for its 4 tasks
            - A new query gets the fair-share of its pool from the latest snapshot right away - before its own one
            - The first query of a new pool triggers a snapshot before registration returns
        */
        constexpr ui64 kCpuLimit = 10;

        auto counters = MakeIntrusive<NMonitoring::TDynamicCounters>();
        const TOptions options{
            .DelayParams = kDefaultDelayParams,
        };
        TComputeScheduler scheduler(counters, options);
        scheduler.SetTotalCpuLimit(kCpuLimit);

        const TString databaseId = "db1";
        scheduler.AddOrUpdateDatabase(databaseId, {});
        scheduler.AddOrUpdatePool(databaseId, "pool1", {});
        scheduler.AddOrUpdatePool(databaseId, "pool2", {});

        auto query1 = scheduler.AddOrUpdateQuery(databaseId, "pool1", 1);
        UNIT_ASSERT(query1->GetSnapshot());
        UNIT_ASSERT_VALUES_EQUAL(query1->GetSnapshot()->CpuFairShare, kCpuLimit);
        auto tasks = CreateDemandTasks(query1, 4);

        scheduler.UpdateFairShare();
        UNIT_ASSERT_VALUES_EQUAL(query1->GetSnapshot()->CpuFairShare, kCpuLimit);

        auto query2 = scheduler.AddOrUpdateQuery(databaseId, "pool1", 2);
        auto query2Snapshot = query2->GetSnapshot();
        UNIT_ASSERT(query2Snapshot);
        UNIT_ASSERT_VALUES_EQUAL(query2Snapshot->CpuFairShare, kCpuLimit);
        UNIT_ASSERT(query2Snapshot->IsDetached());

        auto query3 = scheduler.AddOrUpdateQuery(databaseId, "pool2", 3);
        UNIT_ASSERT(query3->GetSnapshot());
        UNIT_ASSERT_VALUES_EQUAL(query3->GetSnapshot()->CpuFairShare, kCpuLimit - 4);

        scheduler.AddOrUpdatePool(databaseId, "pool3", {});
        auto query4 = scheduler.AddOrUpdateQuery(databaseId, "pool3", 4);
        UNIT_ASSERT(query4->GetSnapshot());

        // The next snapshot replaces the initial one
        scheduler.UpdateFairShare();
        UNIT_ASSERT(!query2->GetSnapshot()->IsDetached());
        UNIT_ASSERT(query4->GetSnapshot());
    }

    Y_UNIT_TEST(NewQueriesOfIdlePoolUseHeadroomBeforeNextSnapshot) {
        /*
            Scenario:
            - New queries of the previously idle pool use its headroom before another snapshot
            - The first query of a new pool triggers a snapshot with headroom up to its CPU limit
        */
        constexpr ui64 kCpuLimit = 10;
        constexpr ui64 kQueries = 3;

        auto counters = MakeIntrusive<NMonitoring::TDynamicCounters>();
        const TOptions options{
            .DelayParams = kDefaultDelayParams,
        };
        TComputeScheduler scheduler(counters, options);
        scheduler.SetTotalCpuLimit(kCpuLimit);

        const TString databaseId = "db1";
        scheduler.AddOrUpdateDatabase(databaseId, {});
        scheduler.AddOrUpdatePool(databaseId, "idle", {});
        scheduler.GetOrCreateMemoryPool(databaseId, "idle");
        scheduler.UpdateFairShare();
        scheduler.AddOrUpdatePool(databaseId, "new", {});

        std::vector<std::vector<TSchedulableTaskPtr>> idleTasks;
        std::vector<std::vector<TSchedulableTaskPtr>> newTasks;
        for (ui64 i = 0; i < kQueries; ++i) {
            auto idleQuery = scheduler.AddOrUpdateQuery(databaseId, "idle", i);
            UNIT_ASSERT_VALUES_EQUAL(idleQuery->GetSnapshot()->CpuFairShare, kCpuLimit);
            idleTasks.emplace_back(CreateDemandTasks(idleQuery, 1));
            UNIT_ASSERT(idleTasks[i][0]->TryIncreaseUsage());
        }

        for (ui64 i = 0; i < kQueries; ++i) {
            auto newQuery = scheduler.AddOrUpdateQuery(databaseId, "new", kQueries + i);
            UNIT_ASSERT(newQuery->GetSnapshot());
            newTasks.emplace_back(CreateDemandTasks(newQuery, 1));
            UNIT_ASSERT(newTasks[i][0]->TryIncreaseUsage());
        }

        for (ui64 i = 0; i < kQueries; ++i) {
            idleTasks[i][0]->DecreaseUsage(TDuration::Zero(), TSchedulableTask::CPU_DEFAULT);
            newTasks[i][0]->DecreaseUsage(TDuration::Zero(), TSchedulableTask::CPU_DEFAULT);
        }
    }

    Y_UNIT_TEST(ThrottleTimeIsNotLostOnStop) {
        /*
            Scenario:
            - The task fails to start because its pool has zero limit, and then stops without any other attempt
            - The time it was throttled is accounted on the stop - there is no next attempt to account it
        */
        constexpr ui64 kCpuLimit = 10;
        constexpr auto kThrottleTime = TDuration::MilliSeconds(10);

        auto counters = MakeIntrusive<NMonitoring::TDynamicCounters>();
        const TOptions options{
            .DelayParams = kDefaultDelayParams,
        };
        TComputeScheduler scheduler(counters, options);
        scheduler.SetTotalCpuLimit(kCpuLimit);

        const TString databaseId = "db1";
        scheduler.AddOrUpdateDatabase(databaseId, {});
        scheduler.AddOrUpdatePool(databaseId, "pool1", {.CpuLimit = 0});

        auto query = scheduler.AddOrUpdateQuery(databaseId, "pool1", 1);

        // The attempt is made in the past, so there is no need to wait
        TSchedulableBase schedulable({.Query = query, .IsSchedulable = true});
        UNIT_ASSERT_C(schedulable.TryStartExecution(TMonotonic::Now() - kThrottleTime), "Should be throttled with zero limit");
        UNIT_ASSERT(schedulable.IsThrottled());

        schedulable.StopExecution();

        UNIT_ASSERT(!schedulable.IsThrottled());
        UNIT_ASSERT_GE(query->CpuBurstThrottle.load(), kThrottleTime.MicroSeconds());
    }

    Y_UNIT_TEST(ReleasedSlotWakesOwnQueryThenSiblingsInTheSamePool) {
        auto counters = MakeIntrusive<NMonitoring::TDynamicCounters>();
        TComputeScheduler scheduler(counters, {.DelayParams = kDefaultDelayParams});
        scheduler.SetTotalCpuLimit(1);
        scheduler.AddOrUpdatePool("db", "pool", {.CpuLimit = 1});
        scheduler.AddOrUpdatePool("db", "blocked", {.CpuLimit = 0});
        auto query = scheduler.AddOrUpdateQuery("db", "pool", 3);
        TSchedulableBase running({.Query = query, .IsSchedulable = true});
        TSchedulableBase own({.Query = query, .IsSchedulable = true});
        TSchedulableBase first({.Query = scheduler.AddOrUpdateQuery("db", "pool", 1), .IsSchedulable = true});
        TSchedulableBase second({.Query = scheduler.AddOrUpdateQuery("db", "pool", 2), .IsSchedulable = true});
        TSchedulableBase other({.Query = scheduler.AddOrUpdateQuery("db", "blocked", 0), .IsSchedulable = true});

        std::vector<ui32> wakeups;
        const auto now = TMonotonic::Now();
        own.RegisterForResume([&] { wakeups.push_back(3); });
        first.RegisterForResume([&] {
            wakeups.push_back(1);
            first.NotifyResumed(true);
            first.TryStartExecution(now); // Claim the slot synchronously.
        });
        second.RegisterForResume([&] { wakeups.push_back(2); });
        other.RegisterForResume([&] { wakeups.push_back(0); });
        scheduler.UpdateFairShare();

        UNIT_ASSERT(!running.TryStartExecution(now));
        UNIT_ASSERT(second.TryStartExecution(now));
        UNIT_ASSERT(first.TryStartExecution(now));
        UNIT_ASSERT(own.TryStartExecution(now));
        UNIT_ASSERT(other.TryStartExecution(now));

        running.StopExecution();
        UNIT_ASSERT_VALUES_EQUAL(wakeups, (std::vector<ui32>{3}));
        own.NotifyResumed(true);
        UNIT_ASSERT(!own.TryStartExecution(now));
        own.StopExecution();
        UNIT_ASSERT_VALUES_EQUAL(wakeups, (std::vector<ui32>{3, 1}));
        UNIT_ASSERT(first.IsExecuting());
        first.StopExecution();
        second.NotifyResumed(true);
        UNIT_ASSERT(!second.TryStartExecution(now));
        second.StopExecution();
        other.StopExecution();
        UNIT_ASSERT_VALUES_EQUAL(wakeups, (std::vector<ui32>{3, 1, 2}));
    }

    Y_UNIT_TEST(PoolRotatesBetweenQueriesBeforeWakeupDelivery) {
        auto counters = MakeIntrusive<NMonitoring::TDynamicCounters>();
        TComputeScheduler scheduler(counters, {.DelayParams = kDefaultDelayParams});
        scheduler.SetTotalCpuLimit(2);
        scheduler.AddOrUpdatePool("db", "pool", {});
        const auto holder = scheduler.AddOrUpdateQuery("db", "pool", 4);
        TSchedulableBase runningA({.Query = holder, .IsSchedulable = true});
        TSchedulableBase runningB({.Query = holder, .IsSchedulable = true});
        std::vector<ui32> wakeups;
        std::vector<std::unique_ptr<TSchedulableBase>> waiters;
        for (ui32 id : {1, 2, 3}) {
            const auto query = scheduler.AddOrUpdateQuery("db", "pool", id);
            auto& task = waiters.emplace_back(std::make_unique<TSchedulableBase>(
                TSchedulableBase::TOptions{.Query = query, .IsSchedulable = true}));
            task->RegisterForResume([&, id] { wakeups.push_back(id); }); // Queue delivery.
        }
        scheduler.UpdateFairShare();

        const auto now = TMonotonic::Now();
        UNIT_ASSERT(!runningA.TryStartExecution(now));
        UNIT_ASSERT(!runningB.TryStartExecution(now));
        for (const auto& waiter : waiters) {
            UNIT_ASSERT(waiter->TryStartExecution(now));
        }
        runningA.StopExecution();
        runningB.StopExecution();
        UNIT_ASSERT_VALUES_EQUAL(wakeups, (std::vector<ui32>{1, 2}));

        // No callback has started its task. Advance to query 3, then wrap to 1.
        for (ui32 i = 0; i < 2; ++i) {
            UNIT_ASSERT(!runningA.TryStartExecution(now));
            runningA.StopExecution();
        }
        UNIT_ASSERT_VALUES_EQUAL(wakeups, (std::vector<ui32>{1, 2, 3, 1}));

        // Unregister the child at the cursor while the others are still waiting.
        waiters[0]->StopExecution();
        waiters[0].reset();
        UNIT_ASSERT(scheduler.RemoveQuery(1));
        UNIT_ASSERT(!runningA.TryStartExecution(now));
        runningA.StopExecution();
        UNIT_ASSERT_VALUES_EQUAL(wakeups, (std::vector<ui32>{1, 2, 3, 1, 2}));
        for (size_t i = 1; i < waiters.size(); ++i) {
            waiters[i]->StopExecution();
        }
    }

    Y_UNIT_TEST(NewSiblingBecomesAWakeupCandidateAtNextSnapshot) {
        TComputeScheduler scheduler(MakeIntrusive<NMonitoring::TDynamicCounters>(), {.DelayParams = kDefaultDelayParams});
        scheduler.SetTotalCpuLimit(1);
        scheduler.AddOrUpdatePool("db", "pool", {});
        TSchedulableBase holder({.Query = scheduler.AddOrUpdateQuery("db", "pool", 1), .IsSchedulable = true});
        scheduler.UpdateFairShare();
        const auto now = TMonotonic::Now();
        UNIT_ASSERT(!holder.TryStartExecution(now));

        TSchedulableBase late({.Query = scheduler.AddOrUpdateQuery("db", "pool", 2), .IsSchedulable = true});
        ui32 wakeups = 0;
        late.RegisterForResume([&] { ++wakeups; });
        UNIT_ASSERT(late.TryStartExecution(now));
        holder.StopExecution();
        UNIT_ASSERT_VALUES_EQUAL(wakeups, 0);

        UNIT_ASSERT(!holder.TryStartExecution(now));
        scheduler.UpdateFairShare();
        holder.StopExecution();
        UNIT_ASSERT_VALUES_EQUAL(wakeups, 1);
        late.StopExecution();
    }

    Y_UNIT_TEST(ReleasedSlotSkipsSiblingWithZeroFairShare) {
        auto counters = MakeIntrusive<NMonitoring::TDynamicCounters>();
        TComputeScheduler scheduler(counters, {.DelayParams = kDefaultDelayParams});
        scheduler.SetTotalCpuLimit(1);
        scheduler.AddOrUpdatePool("db", "pool", {});
        auto idle = scheduler.AddOrUpdateQuery("db", "pool", 1);
        TSchedulableBase ready({.Query = scheduler.AddOrUpdateQuery("db", "pool", 2), .IsSchedulable = true});
        TSchedulableBase running({.Query = scheduler.AddOrUpdateQuery("db", "pool", 3), .IsSchedulable = true});
        scheduler.UpdateFairShare();
        UNIT_ASSERT_VALUES_EQUAL(idle->GetSnapshot()->CpuFairShare, 0);
        UNIT_ASSERT_VALUES_EQUAL(idle->GetSnapshot()->CpuMaxDemand.load(), 0);

        TSchedulableBase late({.Query = idle, .IsSchedulable = true});
        std::vector<ui32> wakeups;
        late.RegisterForResume([&] { wakeups.push_back(1); });
        ready.RegisterForResume([&] { wakeups.push_back(2); });
        const auto now = TMonotonic::Now();
        UNIT_ASSERT(!running.TryStartExecution(now));
        UNIT_ASSERT(late.TryStartExecution(now)); // Spends the minimum while the slot is occupied.
        UNIT_ASSERT(ready.TryStartExecution(now));
        running.StopExecution();
        UNIT_ASSERT_VALUES_EQUAL(wakeups, (std::vector<ui32>{2}));
        ready.NotifyResumed(true);
        UNIT_ASSERT(!ready.TryStartExecution(now));
        ready.StopExecution();
        UNIT_ASSERT_VALUES_EQUAL(wakeups, (std::vector<ui32>{2}));

        scheduler.UpdateFairShare();
        UNIT_ASSERT_VALUES_EQUAL(wakeups, (std::vector<ui32>{2, 1}));
        late.NotifyResumed(true);
        UNIT_ASSERT(!late.TryStartExecution(now));
        late.StopExecution();
    }

    Y_UNIT_TEST_TWIN(ReturningReadQuotaWakesComputeTask, AdmittedRead) {
        auto counters = MakeIntrusive<NMonitoring::TDynamicCounters>();
        TComputeScheduler scheduler(counters, {.DelayParams = kDefaultDelayParams});
        scheduler.SetTotalCpuLimit(1);
        scheduler.AddOrUpdatePool("db", "pool", {});
        TSchedulableBase compute({.Query = scheduler.AddOrUpdateQuery("db", "pool", 1), .IsSchedulable = true});
        const auto readQuery = scheduler.GetReadQuery("db", "pool");
        ui32 wakeups = 0;
        compute.RegisterForResume([&] { ++wakeups; });
        scheduler.UpdateFairShare();
        UNIT_ASSERT_VALUES_EQUAL(readQuery->GetSnapshot()->CpuFairShare, 0);

        TSchedulableRead read(readQuery);
        const auto quota = TDuration::MilliSeconds(1);
        UNIT_ASSERT(AdmittedRead ? read.ConsumeQuotaForAdmittedRead(quota) : read.TryConsumeQuota(quota));
        const auto now = TMonotonic::Now();
        UNIT_ASSERT(compute.TryStartExecution(now));
        UNIT_ASSERT_VALUES_EQUAL(wakeups, 0);
        read.ReturnQuota();
        UNIT_ASSERT_VALUES_EQUAL(wakeups, 1);
        compute.NotifyResumed(true);
        UNIT_ASSERT(!compute.TryStartExecution(now));
        compute.StopExecution();
        UNIT_ASSERT_VALUES_EQUAL(readQuery->GetParent()->CpuUsage.load(), 0);
    }

    Y_UNIT_TEST(CallbackWakeupDoesNotRequireAnActorContextOrVirtualClock) {
        auto counters = MakeIntrusive<NMonitoring::TDynamicCounters>();
        TComputeScheduler scheduler(counters, {.DelayParams = kDefaultDelayParams});
        scheduler.SetTotalCpuLimit(1);
        scheduler.AddOrUpdatePool("db", "pool", {});
        auto query = scheduler.AddOrUpdateQuery("db", "pool", 1);

        TSchedulableBase running({.Query = query, .IsSchedulable = true});
        TSchedulableBase actor({.Query = query, .IsSchedulable = true});
        TSchedulableBase callback({.Query = query, .IsSchedulable = true});
        ui32 wakeups = 0;
        actor.RegisterForResume(NActors::TActorId{});
        callback.RegisterForResume([&] { ++wakeups; });
        scheduler.UpdateFairShare();

        const bool runningDelayed = running.TryStartExecution(TMonotonic::Now()).has_value();
        const bool actorDelayed = actor.TryStartExecution(TMonotonic::Now()).has_value();
        const bool callbackDelayed = callback.TryStartExecution(TMonotonic::Now()).has_value();
        running.StopExecution();
        actor.StopExecution();
        callback.StopExecution();

        UNIT_ASSERT(!runningDelayed);
        UNIT_ASSERT(actorDelayed);
        UNIT_ASSERT(callbackDelayed);
        UNIT_ASSERT_VALUES_EQUAL(wakeups, 1);
    }

    Y_UNIT_TEST(StressTest) {
        constexpr ui64 kCpuLimit = 100;

        auto counters = MakeIntrusive<NMonitoring::TDynamicCounters>();
        const TOptions options{
            .DelayParams = kDefaultDelayParams,
        };

        TComputeScheduler scheduler(counters, options);
        scheduler.SetTotalCpuLimit(kCpuLimit);

        const TString databaseId = "db1";
        const TString poolId = "pool1";
        scheduler.AddOrUpdateDatabase(databaseId, {});
        scheduler.AddOrUpdatePool(databaseId, poolId, {});
        // Publish the pool first so concurrent registrations don't run their own fair-share updates.
        scheduler.GetOrCreateMemoryPool(databaseId, poolId);
        scheduler.UpdateFairShare();

        std::atomic<NHdrf::TQueryId> queryId = 1;
        std::atomic<bool> shutdown = false;

        auto updateFairShare = [&]() -> void {
            while(!shutdown) {
                scheduler.UpdateFairShare();
            }
        };

        struct TSchedulableActorMock : public TSchedulableBase {
            explicit TSchedulableActorMock(NHdrf::NDynamic::TQueryPtr query)
                : TSchedulableBase({.Query=std::move(query), .IsSchedulable=true}) {}

            void ExecuteAndPassAway(std::atomic<bool>& shutdown) {
                std::thread([&shutdown, this] {
                    std::optional<TDuration> delay;
                    while ((delay = TryStartExecution(TMonotonic::Now())) && !shutdown) {
                        Sleep(*delay);
                    }

                    if (!delay) {
                        StopExecution();
                    }
                }).join();
            }
        };

        auto instantQuery1Task = [&] {
            while(!shutdown) {
                auto query = scheduler.AddOrUpdateQuery(databaseId, poolId, queryId.fetch_add(1));
                TSchedulableActorMock(query).ExecuteAndPassAway(shutdown);
                scheduler.RemoveQuery(std::get<NHdrf::TQueryId>(query->GetId()));
            }
        };

        std::thread updateThread(updateFairShare);
        std::list<std::thread> queryThreads;

        // Make sure to use excessive number of threads to cause more jittering and yields
        for (auto i = 0u; i < std::thread::hardware_concurrency() * 4; ++i) {
            queryThreads.emplace_back(instantQuery1Task);
        }

        Sleep(TDuration::Minutes(1));
        shutdown = true;

        updateThread.join();
        for (auto& thread : queryThreads) {
            thread.join();
        }

        // TODO: check proper counters' values
    }

}

namespace {

    // The scheduler adds pools only right under the databases - so the deeper hierarchy is built from the tree itself:
    //
    //   root
    //   └── db
    //       ├── poolA
    //       │   ├── poolA1: query1
    //       │   └── poolA2: query2
    //       └── poolB: query3
    //
    struct THierarchy {
        explicit THierarchy(ui64 totalCpuLimit, const NHdrf::TStaticAttributes& poolAttrs = {})
            : Root(std::make_shared<NHdrf::NDynamic::TRoot>(MakeIntrusive<NMonitoring::TDynamicCounters>()))
        {
            auto configuration = std::make_unique<NHdrf::NStatic::TRoot>(totalCpuLimit);
            configuration->GetOrCreateDatabase("db").GetOrCreatePool("poolA").SetAttributes(poolAttrs);
            Root->SetStaticTree(std::move(configuration));

            auto database = std::make_shared<NHdrf::NDynamic::TDatabase>("db");
            Root->AddDatabase(database);

            auto poolA = AddPool(database, "poolA");
            auto poolB = AddPool(database, "poolB");
            Query1 = AddQuery(AddPool(poolA, "poolA1"), 1);
            Query2 = AddQuery(AddPool(poolA, "poolA2"), 2);
            Query3 = AddQuery(poolB, 3);
        }

        // The same as TComputeScheduler::UpdateFairShare() does
        void UpdateFairShare() {
            auto snapshot = NHdrf::NSnapshot::TRootPtr(Root->TakeSnapshot());
            snapshot->Update(Root->GetSnapshot());
            Root->SetSnapshot(snapshot);
        }

        NHdrf::NSnapshot::TRootPtr RootSnapshot() const { return Root->GetSnapshot(); }
        NHdrf::NSnapshot::TDatabasePtr Database() const { return RootSnapshot()->GetDatabase("db"); }
        NHdrf::NSnapshot::TPoolPtr PoolA() const { return std::static_pointer_cast<NHdrf::NSnapshot::TPool>(Database()->GetPool("poolA")); }
        NHdrf::NSnapshot::TPoolPtr PoolB() const { return std::static_pointer_cast<NHdrf::NSnapshot::TPool>(Database()->GetPool("poolB")); }
        NHdrf::NSnapshot::TPoolPtr PoolA1() const { return std::static_pointer_cast<NHdrf::NSnapshot::TPool>(PoolA()->GetPool("poolA1")); }
        NHdrf::NSnapshot::TPoolPtr PoolA2() const { return std::static_pointer_cast<NHdrf::NSnapshot::TPool>(PoolA()->GetPool("poolA2")); }

        NHdrf::NDynamic::TRootPtr Root;
        NHdrf::NDynamic::TQueryPtr Query1;
        NHdrf::NDynamic::TQueryPtr Query2;
        NHdrf::NDynamic::TQueryPtr Query3;

    private:
        static NHdrf::NDynamic::TPoolPtr AddPool(const NHdrf::NDynamic::TPoolPtr& parent, const TString& poolId) {
            auto pool = std::make_shared<NHdrf::NDynamic::TPool>(poolId, NMonitoring::TDynamicCounterPtr()); // no counters
            parent->AddPool(pool);
            return pool;
        }

        static NHdrf::NDynamic::TQueryPtr AddQuery(const NHdrf::NDynamic::TPoolPtr& parent, NHdrf::TQueryId queryId) {
            auto query = std::make_shared<NHdrf::NDynamic::TQuery>(queryId, &kDefaultDelayParams, true);
            parent->AddQuery(query);
            return query;
        }
    };

    void Throttle(std::vector<TSchedulableTaskPtr>& tasks, size_t count) {
        for (size_t i = 0; i < count; ++i) {
            tasks.at(i)->IncreaseThrottle();
        }
    }

    void Unthrottle(std::vector<TSchedulableTaskPtr>& tasks, size_t count) {
        for (size_t i = 0; i < count; ++i) {
            tasks.at(i)->DecreaseThrottle();
        }
    }

} // namespace

Y_UNIT_TEST_SUITE(KqpComputeSchedulerHierarchy) {

    Y_UNIT_TEST(WakeNearestWaitingBranchWithRoomAtEveryLevel) {
        THierarchy h(3, {.CpuLimit = 2}); // poolA1 and poolA2 share two slots; poolB has one.
        TSchedulableTask releasing(h.Query1);
        TSchedulableTask extra1(h.Query1);
        TSchedulableTask extra2(h.Query1);
        auto near = std::make_shared<TSchedulableTask>(h.Query2);
        auto far = std::make_shared<TSchedulableTask>(h.Query3);
        std::vector<ui32> wakeups;
        near->RegisterForResume([&] { wakeups.push_back(2); });
        far->RegisterForResume([&] { wakeups.push_back(3); });
        near->IncreaseThrottle();
        far->IncreaseThrottle();
        h.UpdateFairShare();
        UNIT_ASSERT_VALUES_EQUAL(h.PoolA()->CpuFairShare, 2);
        UNIT_ASSERT_VALUES_EQUAL(h.PoolA2()->CpuFairShare, 1);
        UNIT_ASSERT_VALUES_EQUAL(h.PoolB()->CpuFairShare, 1);

        UNIT_ASSERT(releasing.TryIncreaseUsage());
        releasing.DecreaseUsage(TDuration::Zero(), TSchedulableTask::CPU_DEFAULT);
        UNIT_ASSERT_VALUES_EQUAL(wakeups, (std::vector<ui32>{2}));

        // Already-admitted work can fill poolA even though poolA2 itself is idle.
        // The next release must skip that whole branch and find poolB via the database.
        extra1.IncreaseUsage();
        extra2.IncreaseUsage();
        releasing.IncreaseUsage();
        releasing.DecreaseUsage(TDuration::Zero(), TSchedulableTask::CPU_DEFAULT);
        UNIT_ASSERT_VALUES_EQUAL(wakeups, (std::vector<ui32>{2, 3}));

        near->DecreaseThrottle();
        far->DecreaseThrottle();
        extra1.DecreaseUsage(TDuration::Zero(), TSchedulableTask::CPU_DEFAULT);
        extra2.DecreaseUsage(TDuration::Zero(), TSchedulableTask::CPU_DEFAULT);
    }

    Y_UNIT_TEST(CpuRemainsUpdatedByFairShareCalculation) {
        THierarchy h(2);
        const auto tasksA1 = CreateDemandTasks(h.Query1, 1);
        const auto tasksA2 = CreateDemandTasks(h.Query2, 1);
        const auto tasksB = CreateDemandTasks(h.Query3, 1);
        const auto* poolA1 = h.Query1->GetParent();
        const auto* poolA2 = h.Query2->GetParent();

        const auto snapshot = NHdrf::NSnapshot::TRootPtr(h.Root->TakeSnapshot());
        UNIT_ASSERT_VALUES_EQUAL(poolA1->CpuRemains, 0.0);
        UNIT_ASSERT_VALUES_EQUAL(poolA2->CpuRemains, 0.0);

        snapshot->Update(h.Root->GetSnapshot());
        UNIT_ASSERT_VALUES_EQUAL(poolA1->CpuRemains, -0.5);
        UNIT_ASSERT_VALUES_EQUAL(poolA2->CpuRemains, 0.5);

        h.Root->SetSnapshot(snapshot);
        h.UpdateFairShare();
        UNIT_ASSERT_VALUES_EQUAL(h.PoolA1()->CpuFairShare, 0);
        UNIT_ASSERT_VALUES_EQUAL(h.PoolA2()->CpuFairShare, 1);
    }

    Y_UNIT_TEST_TWIN(CpuRemainsSurvivesIdleSnapshot, LimitAncestor) {
        THierarchy h(2);
        const auto tasksA1 = CreateDemandTasks(h.Query1, 1);
        auto tasksA2 = CreateDemandTasks(h.Query2, 1);
        const auto tasksB = CreateDemandTasks(h.Query3, 1);

        h.UpdateFairShare();
        const auto* poolA2 = h.Query2->GetParent();
        UNIT_ASSERT_VALUES_EQUAL(poolA2->CpuRemains, 0.5);

        const auto config = h.Root->GetStaticTree();
        if (LimitAncestor) {
            auto blocked = config->Clone();
            blocked->CpuLimit = 0;
            h.Root->SetStaticTree(std::move(blocked));
        } else {
            ShrinkDemand(tasksA2, 0);
        }

        h.UpdateFairShare();
        UNIT_ASSERT_VALUES_EQUAL(h.PoolA2()->CpuMaxDemand.load(), LimitAncestor ? 1 : 0);
        UNIT_ASSERT_VALUES_EQUAL(h.PoolA2()->CpuFairShare, 0);
        UNIT_ASSERT_VALUES_EQUAL(poolA2->CpuRemains, 0.5);

        if (LimitAncestor) {
            h.Root->SetStaticTree(config);
        } else {
            tasksA2 = CreateDemandTasks(h.Query2, 1);
        }
        h.UpdateFairShare();
        UNIT_ASSERT_VALUES_EQUAL(h.PoolA2()->CpuFairShare, 1);
    }

    Y_UNIT_TEST(ActualDemandIsSummedUp) {
        /*
            Scenario:
            - query1 wants 2 CPUs, query2 has tasks but wants nothing, query3 wants 3 CPUs
            - Every leaf pool gets the actual demand of its query - poolA2 keeps at least 1 CPU,
              since it has tasks - and every element above gets the sum of its children's
        */
        THierarchy hierarchy(16);

        auto tasks1 = CreateDemandTasks(hierarchy.Query1, 4, 0);
        auto tasks2 = CreateDemandTasks(hierarchy.Query2, 4, 0);
        auto tasks3 = CreateDemandTasks(hierarchy.Query3, 4, 0);
        Throttle(tasks1, 2);
        Throttle(tasks3, 3);

        hierarchy.UpdateFairShare();

        UNIT_ASSERT_VALUES_EQUAL(hierarchy.PoolA1()->CpuActualDemand, 2);
        UNIT_ASSERT_VALUES_EQUAL_C(hierarchy.PoolA2()->CpuActualDemand, 1, "The pool with tasks keeps at least 1 CPU");
        UNIT_ASSERT_VALUES_EQUAL(hierarchy.PoolA()->CpuActualDemand, 3);
        UNIT_ASSERT_VALUES_EQUAL(hierarchy.PoolB()->CpuActualDemand, 3);
        UNIT_ASSERT_VALUES_EQUAL(hierarchy.Database()->CpuActualDemand, 6);
        UNIT_ASSERT_VALUES_EQUAL(hierarchy.RootSnapshot()->CpuActualDemand, 6);
    }

    Y_UNIT_TEST(ActualDemandIsSmoothedAtTheBottom) {
        /*
            Scenario:
            - query1 wants 4 CPUs, and then query3 in the other branch wants 4 CPUs instead, query2 has no tasks at all
            - The actual demand is smoothed only per query, so for one snapshot both of them keep their 4 CPUs,
              and every element above - up to the root - is the sum of its children's
            - Then query1 wants nothing, but its pool keeps at least 1 CPU, and that is summed up as well
        */
        THierarchy hierarchy(16);

        // This test checks steady-state smoothing after the one-snapshot startup estimate expires.
        hierarchy.UpdateFairShare();

        auto tasks1 = CreateDemandTasks(hierarchy.Query1, 4, 0);
        auto tasks3 = CreateDemandTasks(hierarchy.Query3, 4, 0);

        auto check = [&](ui64 poolA1, ui64 poolB) {
            hierarchy.UpdateFairShare();

            UNIT_ASSERT_VALUES_EQUAL(hierarchy.PoolA1()->CpuActualDemand, poolA1);
            UNIT_ASSERT_VALUES_EQUAL_C(hierarchy.PoolA2()->CpuActualDemand, 0, "The pool without tasks wants nothing");
            UNIT_ASSERT_VALUES_EQUAL(hierarchy.PoolA()->CpuActualDemand, poolA1);
            UNIT_ASSERT_VALUES_EQUAL(hierarchy.PoolB()->CpuActualDemand, poolB);
            UNIT_ASSERT_VALUES_EQUAL(hierarchy.Database()->CpuActualDemand, poolA1 + poolB);
            UNIT_ASSERT_VALUES_EQUAL(hierarchy.RootSnapshot()->CpuActualDemand, poolA1 + poolB);
        };

        Throttle(tasks1, 4);
        check(4, 1);

        Unthrottle(tasks1, 4);
        Throttle(tasks3, 4);
        check(4, 4); // query1 keeps its actual demand for one more snapshot
        check(1, 4);
    }

    Y_UNIT_TEST(ActualDemandIsCutOffByIntermediateLimit) {
        /*
            Scenario:
            - poolA has limit 2, while its children want 2 CPUs each
            - The actual demand of poolA is cut off by its limit, so it's less than the sum of its children's -
              and the elements above sum up the cut off value
        */
        THierarchy hierarchy(16, {.CpuLimit = 2});

        auto tasks1 = CreateDemandTasks(hierarchy.Query1, 2, 0);
        auto tasks2 = CreateDemandTasks(hierarchy.Query2, 2, 0);
        auto tasks3 = CreateDemandTasks(hierarchy.Query3, 2, 0);
        Throttle(tasks1, 2);
        Throttle(tasks2, 2);
        Throttle(tasks3, 1);

        hierarchy.UpdateFairShare();

        UNIT_ASSERT_VALUES_EQUAL(hierarchy.PoolA1()->CpuActualDemand, 2);
        UNIT_ASSERT_VALUES_EQUAL(hierarchy.PoolA2()->CpuActualDemand, 2);
        UNIT_ASSERT_VALUES_EQUAL_C(hierarchy.PoolA()->CpuActualDemand, 2, "Cut off by the limit");
        UNIT_ASSERT_VALUES_EQUAL(hierarchy.PoolB()->CpuActualDemand, 1);
        UNIT_ASSERT_VALUES_EQUAL(hierarchy.Database()->CpuActualDemand, 3);
    }

    Y_UNIT_TEST(FairShareIsDistributedDownTheHierarchy) {
        /*
            Scenario:
            - The CPU limit is 8, query1 and query2 have max demand 4 each, query3 - max demand 2
            - The database distributes by max-min: poolB takes its whole max demand 2, and poolA gets the rest 6
            - poolA distributes its 6 between its children equally - 3 and 3
            - Every query gets the whole fair-share of its pool
        */
        THierarchy hierarchy(8);

        auto tasks1 = CreateDemandTasks(hierarchy.Query1, 4);
        auto tasks2 = CreateDemandTasks(hierarchy.Query2, 4);
        auto tasks3 = CreateDemandTasks(hierarchy.Query3, 2);

        hierarchy.UpdateFairShare();

        UNIT_ASSERT_VALUES_EQUAL(hierarchy.RootSnapshot()->CpuFairShare, 8);
        UNIT_ASSERT_VALUES_EQUAL(hierarchy.Database()->CpuFairShare, 8);
        UNIT_ASSERT_VALUES_EQUAL(hierarchy.PoolB()->CpuFairShare, 2);
        UNIT_ASSERT_VALUES_EQUAL(hierarchy.PoolA()->CpuFairShare, 6);
        UNIT_ASSERT_VALUES_EQUAL(hierarchy.PoolA1()->CpuFairShare, 3);
        UNIT_ASSERT_VALUES_EQUAL(hierarchy.PoolA2()->CpuFairShare, 3);

        UNIT_ASSERT_VALUES_EQUAL(hierarchy.Query1->GetSnapshot()->CpuFairShare, 3);
        UNIT_ASSERT_VALUES_EQUAL(hierarchy.Query2->GetSnapshot()->CpuFairShare, 3);
        UNIT_ASSERT_VALUES_EQUAL(hierarchy.Query3->GetSnapshot()->CpuFairShare, 2);
    }

    Y_UNIT_TEST(HeadroomIsDistributedDownTheHierarchy) {
        /*
            Scenario:
            - The CPU limit is 10, query1 and query2 have max demand 4 each but really want 1 each, query3 has max demand 8
              and really wants 4
            - The database satisfies the actual demands first - 2 for poolA and 4 for poolB - and splits the spare 4 CPUs
              equally as a headroom, giving 4 and 6
            - poolA does the same with its 4: 1 and 1 first, then the spare 2 as a headroom - 2 and 2
            - Dividing by the max demand would give poolA 5 and poolB 5, while poolB really wants more
        */
        THierarchy hierarchy(10);

        auto tasks1 = CreateDemandTasks(hierarchy.Query1, 4, 1);
        auto tasks2 = CreateDemandTasks(hierarchy.Query2, 4, 1);
        auto tasks3 = CreateDemandTasks(hierarchy.Query3, 8, 4);

        hierarchy.UpdateFairShare();

        UNIT_ASSERT_VALUES_EQUAL(hierarchy.RootSnapshot()->CpuFairShare, 10);
        UNIT_ASSERT_VALUES_EQUAL(hierarchy.Database()->CpuFairShare, 10);
        UNIT_ASSERT_VALUES_EQUAL(hierarchy.PoolA()->CpuFairShare, 4);
        UNIT_ASSERT_VALUES_EQUAL(hierarchy.PoolB()->CpuFairShare, 6);
        UNIT_ASSERT_VALUES_EQUAL(hierarchy.PoolA1()->CpuFairShare, 2);
        UNIT_ASSERT_VALUES_EQUAL(hierarchy.PoolA2()->CpuFairShare, 2);
    }

    Y_UNIT_TEST(MemoryFairShareIsDistributedDownTheHierarchy) {
        /*
            Scenario:
            - Database db1 without limit has pool1 with limit and pool2 without limit
            - Database db2 with limit has pool3 with a greater limit
            - With no demand, each level distributes its budget as headroom, up to each child's limit
            - A child's unused headroom goes to its siblings
        */
        constexpr ui64 kCpuLimit = 12;
        constexpr ui64 kMemoryLimit = 1'000;
        constexpr ui64 kPool1Limit = 100;
        constexpr ui64 kDatabase2Limit = 500;
        constexpr ui64 kPool3Limit = 700;

        auto counters = MakeIntrusive<NMonitoring::TDynamicCounters>();
        const TOptions options{
            .DelayParams = kDefaultDelayParams,
        };
        TComputeScheduler scheduler(counters, options);
        scheduler.SetTotalCpuLimit(kCpuLimit);
        scheduler.SetTotalMemoryLimit(kMemoryLimit);

        scheduler.AddOrUpdateDatabase("db1", {});
        scheduler.AddOrUpdatePool("db1", "pool1", {.MemoryLimit = kPool1Limit});
        scheduler.AddOrUpdatePool("db1", "pool2", {});

        scheduler.AddOrUpdateDatabase("db2", {.MemoryLimit = kDatabase2Limit});
        scheduler.AddOrUpdatePool("db2", "pool3", {.MemoryLimit = kPool3Limit});

        auto query1 = scheduler.AddOrUpdateQuery("db1", "pool1", 1);
        auto query2 = scheduler.AddOrUpdateQuery("db1", "pool2", 2);
        auto query3 = scheduler.AddOrUpdateQuery("db2", "pool3", 3);

        scheduler.UpdateFairShare();

        auto checkFairShare = [&](const NHdrf::NDynamic::TQueryPtr& query, ui64 expected) {
            auto querySnapshot = query->GetSnapshot();
            UNIT_ASSERT(querySnapshot);
            UNIT_ASSERT_VALUES_EQUAL(querySnapshot->MemoryFairShare, expected);

            auto poolSnapshot = scheduler.GetSnapshotPool(query);
            UNIT_ASSERT(poolSnapshot);
            UNIT_ASSERT_VALUES_EQUAL(poolSnapshot->MemoryFairShare, expected);
        };

        checkFairShare(query1, kPool1Limit);
        checkFairShare(query2, kMemoryLimit / 2 - kPool1Limit);
        checkFairShare(query3, kDatabase2Limit);

        auto databaseSnapshot = scheduler.GetSnapshotDatabase(query1);
        UNIT_ASSERT(databaseSnapshot);
        UNIT_ASSERT_VALUES_EQUAL(databaseSnapshot->MemoryFairShare, kMemoryLimit / 2);

        auto root = scheduler.GetLastSnapshot();
        UNIT_ASSERT(root);
        UNIT_ASSERT_VALUES_EQUAL(root->MemoryFairShare, kMemoryLimit);
    }

    Y_UNIT_TEST(MemoryUsageIsLimitedByQueryFairShare) {
        /*
            Scenario:
            - 1 database with 1 pool with memory limit and 2 queries
            - Registration publishes the first snapshot: the pool limits memory immediately
            - Unconditional increase may exceed the fair-share, then the availability becomes negative
            - Fair-share update doesn't reset the usage
        */
        constexpr ui64 kCpuLimit = 12;
        constexpr ui64 kMemoryLimit = 1'000;
        constexpr ui64 kPoolLimit = 300;

        auto counters = MakeIntrusive<NMonitoring::TDynamicCounters>();
        const TOptions options{
            .DelayParams = kDefaultDelayParams,
        };
        TComputeScheduler scheduler(counters, options);
        scheduler.SetTotalCpuLimit(kCpuLimit);
        scheduler.SetTotalMemoryLimit(kMemoryLimit);

        const TString databaseId = "db1";
        scheduler.AddOrUpdateDatabase(databaseId, {});

        const TString poolId = "pool1";
        scheduler.AddOrUpdatePool(databaseId, poolId, {.MemoryLimit = kPoolLimit});

        TSchedulableMemory memory1(scheduler.AddOrUpdateQuery(databaseId, poolId, 1));
        TSchedulableMemory memory2(scheduler.AddOrUpdateQuery(databaseId, poolId, 2));
        scheduler.UpdateFairShare();

        const ui64 queryShare = kPoolLimit / 2;
        UNIT_ASSERT_VALUES_EQUAL(memory1.GetAvailability(), static_cast<i64>(queryShare));
        UNIT_ASSERT(!memory1.TryIncreaseUsage(queryShare + 1, false));
        UNIT_ASSERT(memory1.TryIncreaseUsage(queryShare, false));
        UNIT_ASSERT(!memory1.TryIncreaseUsage(1, false));
        UNIT_ASSERT_VALUES_EQUAL(memory2.GetAvailability(), static_cast<i64>(queryShare));
        UNIT_ASSERT(memory2.TryIncreaseUsage(queryShare, false));
        UNIT_ASSERT_VALUES_EQUAL(memory1.GetAvailability(), 0);
        UNIT_ASSERT_VALUES_EQUAL(memory2.GetAvailability(), 0);

        auto pool = scheduler.GetOrCreateMemoryPool(databaseId, poolId);
        auto* database = pool->GetParent();
        UNIT_ASSERT_VALUES_EQUAL(pool->MemoryUsage.load(), kPoolLimit);
        UNIT_ASSERT_VALUES_EQUAL(database->MemoryUsage.load(), kPoolLimit);
        UNIT_ASSERT_VALUES_EQUAL(database->GetParent()->MemoryUsage.load(), kPoolLimit);
        UNIT_ASSERT_VALUES_EQUAL(scheduler.GetTotalMemoryUsage(), kPoolLimit);

        memory2.IncreaseUsage(50);
        UNIT_ASSERT_VALUES_EQUAL(memory1.GetAvailability(), -50);
        UNIT_ASSERT(!memory1.TryIncreaseUsage(1, false));

        scheduler.UpdateFairShare();

        UNIT_ASSERT_VALUES_EQUAL(pool->MemoryUsage.load(), kPoolLimit + 50);
        UNIT_ASSERT_VALUES_EQUAL(memory1.GetAvailability(), -50);

        memory1.DecreaseUsage(queryShare);
        memory2.DecreaseUsage(queryShare + 50);
        UNIT_ASSERT_VALUES_EQUAL(pool->MemoryUsage.load(), 0);
        UNIT_ASSERT_VALUES_EQUAL(scheduler.GetTotalMemoryUsage(), 0);
        UNIT_ASSERT_VALUES_EQUAL(memory1.GetAvailability(), static_cast<i64>(queryShare));
    }

}

Y_UNIT_TEST_SUITE(KqpComputeSchedulerMemory) {

    TComputeSchedulerPtr MakeScheduler(ui64 totalMemoryLimit) {
        auto counters = MakeIntrusive<NMonitoring::TDynamicCounters>();
        auto scheduler = std::make_shared<TComputeScheduler>(counters, TOptions{.DelayParams = kDefaultDelayParams});
        scheduler->SetTotalCpuLimit(12);
        scheduler->SetTotalMemoryLimit(totalMemoryLimit);
        return scheduler;
    }

    Y_UNIT_TEST(UsageNeverExceedsTotalMemoryLimit) {
        /*
            Scenario:
            - 2 databases with default pools without limits - the sum of their fair-shares exceeds the total limit
            - The memory is taken on the first-come basis, but never past the total limit
            - A refusal by the total limit doesn't leave anything accounted for the pool
        */
        auto scheduler = MakeScheduler(1'000);

        TSchedulableMemory memory1(scheduler->GetOrCreateMemoryPool("db1", ""));
        TSchedulableMemory memory2(scheduler->GetOrCreateMemoryPool("db2", ""));

        scheduler->UpdateFairShare();

        UNIT_ASSERT(memory1.TryIncreaseUsage(700, false));
        UNIT_ASSERT(!memory2.TryIncreaseUsage(400, false));
        UNIT_ASSERT(memory2.TryIncreaseUsage(300, false));
        UNIT_ASSERT(!memory1.TryIncreaseUsage(1, false));
        UNIT_ASSERT(!memory2.TryIncreaseUsage(1, false));

        UNIT_ASSERT_VALUES_EQUAL(scheduler->GetTotalMemoryUsage(), 1'000);
        UNIT_ASSERT_VALUES_EQUAL(scheduler->GetOrCreateMemoryPool("db1", "")->MemoryUsage.load(), 700);
        UNIT_ASSERT_VALUES_EQUAL(scheduler->GetOrCreateMemoryPool("db2", "")->MemoryUsage.load(), 300);
        UNIT_ASSERT_VALUES_EQUAL(memory1.GetAvailability(), 0);

        memory1.DecreaseUsage(700);
        memory2.DecreaseUsage(300);
        UNIT_ASSERT_VALUES_EQUAL(scheduler->GetTotalMemoryUsage(), 0);
    }

    Y_UNIT_TEST(ConcurrentUsageNeverExceedsTotalMemoryLimit) {
        constexpr ui64 kTotalMemoryLimit = 1'000; // less than the sum the worker threads can hold
        auto scheduler = MakeScheduler(kTotalMemoryLimit);
        scheduler->AddOrUpdatePool("db1", "pool1", {});
        scheduler->AddOrUpdatePool("db1", "pool2", {});

        std::vector<std::shared_ptr<TSchedulableMemory>> memories;
        memories.push_back(std::make_shared<TSchedulableMemory>(scheduler->AddOrUpdateQuery("db1", "pool1", 1)));
        memories.push_back(std::make_shared<TSchedulableMemory>(scheduler->AddOrUpdateQuery("db1", "pool2", 2)));
        memories.push_back(std::make_shared<TSchedulableMemory>(scheduler->GetOrCreateMemoryPool("db2", "")));
        memories.push_back(std::make_shared<TSchedulableMemory>(scheduler->GetOrCreateMemoryPool("", "")));
        scheduler->UpdateFairShare();

        std::atomic<bool> exceeded = false;
        std::vector<std::thread> threads;
        for (ui32 i = 0; i < 8; ++i) {
            threads.emplace_back([&, i] {
                auto& memory = *memories.at(i % memories.size());
                for (ui32 j = 0; j < 10'000; ++j) {
                    const ui64 bytes = 1 + (i * 31 + j) % 1'000;
                    const bool optional = j % 2;
                    if (memory.TryIncreaseUsage(bytes, optional)) {
                        if (scheduler->GetTotalMemoryUsage() > kTotalMemoryLimit) {
                            exceeded = true;
                        }
                        memory.DecreaseUsage(bytes);
                    }
                }
            });
        }
        for (auto& thread : threads) {
            thread.join();
        }

        UNIT_ASSERT(!exceeded);
        UNIT_ASSERT_VALUES_EQUAL(scheduler->GetTotalMemoryUsage(), 0);
        memories.clear();
        scheduler->UpdateFairShare();
        UNIT_ASSERT_VALUES_EQUAL(scheduler->GetTotalMemoryDemand(), 0);
    }

    Y_UNIT_TEST(DefaultPoolIsLimitedOnlyByTotalMemoryLimit) {
        /*
            Scenario:
            - The default pool (an empty pool id) has a limit, but it's never applied
            - The usage of the default pool is subtracted from the fair-share of the other pools on the next snapshot
        */
        auto scheduler = MakeScheduler(1'000);

        auto defaultPool = scheduler->GetOrCreateMemoryPool("db1", "");
        UNIT_ASSERT_VALUES_EQUAL(std::get<NHdrf::TPoolId>(defaultPool->GetId()), NResourcePool::DEFAULT_POOL_ID);
        UNIT_ASSERT(std::dynamic_pointer_cast<NHdrf::NDynamic::TDefaultPool>(defaultPool));
        UNIT_ASSERT_EQUAL(defaultPool, scheduler->GetOrCreateMemoryPool("db1", NResourcePool::DEFAULT_POOL_ID));

        scheduler->AddOrUpdatePool("db1", NResourcePool::DEFAULT_POOL_ID, {.MemoryLimit = 100});
        scheduler->AddOrUpdatePool("db1", "pool1", {});

        auto query = scheduler->AddOrUpdateQuery("db1", "pool1", 1);

        TSchedulableMemory defaultMemory(defaultPool);
        TSchedulableMemory poolMemory(query);

        scheduler->UpdateFairShare();

        UNIT_ASSERT(defaultMemory.TryIncreaseUsage(400, false));
        UNIT_ASSERT_VALUES_EQUAL(defaultMemory.GetAvailability(), 600);

        // The fair-share of the pool is not updated yet - only the total limit is left
        UNIT_ASSERT_VALUES_EQUAL(query->GetSnapshot()->MemoryFairShare, 1'000);
        UNIT_ASSERT_VALUES_EQUAL(poolMemory.GetAvailability(), 600);

        scheduler->UpdateFairShare();
        UNIT_ASSERT_VALUES_EQUAL(query->GetSnapshot()->MemoryFairShare, 600);

        UNIT_ASSERT(poolMemory.TryIncreaseUsage(500, false));
        UNIT_ASSERT(!defaultMemory.TryIncreaseUsage(200, false));
        UNIT_ASSERT(defaultMemory.TryIncreaseUsage(100, false));
        UNIT_ASSERT_VALUES_EQUAL(scheduler->GetTotalMemoryUsage(), 1'000);

        poolMemory.DecreaseUsage(500);
        defaultMemory.DecreaseUsage(500);
        UNIT_ASSERT_VALUES_EQUAL(scheduler->GetTotalMemoryUsage(), 0);
    }

    Y_UNIT_TEST(DefaultPoolQueriesDoNotSplitMemoryFairShare) {
        /*
            Scenario:
            - Queries registered directly in the default pool (e.g. AccountDefaultPoolInScheduler=true)
              must not split memory fair-share among themselves via DistributeMemoryFairShare().
            - A high-demand query in default does not starve a zero-demand query in default, and a
              configured MemoryLimit on default is ignored.
            - The ReadOnly query in default keeps zero memory fair-share.
            - Named pools still have default pool's usage subtracted from their share.
        */
        auto scheduler = MakeScheduler(1'000);
        scheduler->SetMandatoryMemoryReserve(20.0);
        scheduler->AddOrUpdatePool("db1", NResourcePool::DEFAULT_POOL_ID, {.MemoryLimit = 100});
        scheduler->AddOrUpdatePool("db1", "pool1", {.MemoryLimit = 1'000});

        auto q1 = scheduler->AddOrUpdateQuery("db1", NResourcePool::DEFAULT_POOL_ID, 1);
        auto q2 = scheduler->AddOrUpdateQuery("db1", NResourcePool::DEFAULT_POOL_ID, 2);
        auto qNamed = scheduler->AddOrUpdateQuery("db1", "pool1", 3);

        TSchedulableMemory m1(q1);
        TSchedulableMemory m2(q2);
        TSchedulableMemory mNamed(qNamed);

        m1.IncreaseDemand(1'000);
        UNIT_ASSERT(m1.TryIncreaseUsage(200, false));
        mNamed.IncreaseDemand(100);
        scheduler->UpdateFairShare();

        // Active default queries stay unbounded at the leaf (like TDefaultPool itself) and are bounded
        // dynamically by TRoot; read-only query stays at 0.
        UNIT_ASSERT_VALUES_EQUAL(q1->GetSnapshot()->MemoryFairShare, NHdrf::Infinity());
        UNIT_ASSERT_VALUES_EQUAL(q1->GetSnapshot()->MemoryStartShare, NHdrf::Infinity());
        UNIT_ASSERT_VALUES_EQUAL(ui64(q1->MemoryFairShare), NHdrf::Infinity());
        UNIT_ASSERT_VALUES_EQUAL(q2->GetSnapshot()->MemoryFairShare, NHdrf::Infinity());
        UNIT_ASSERT_VALUES_EQUAL(q2->GetSnapshot()->MemoryStartShare, NHdrf::Infinity());
        UNIT_ASSERT_VALUES_EQUAL(ui64(q2->MemoryFairShare), NHdrf::Infinity());
        UNIT_ASSERT_VALUES_EQUAL(ui64(scheduler->GetOrCreateMemoryPool("db1", "")->MemoryFairShare), NHdrf::Infinity());

        const auto readQuery = scheduler->GetReadQuery("db1", NResourcePool::DEFAULT_POOL_ID);
        UNIT_ASSERT(readQuery && readQuery->GetSnapshot());
        UNIT_ASSERT_VALUES_EQUAL(readQuery->GetSnapshot()->MemoryFairShare, 0);
        UNIT_ASSERT_VALUES_EQUAL(ui64(readQuery->MemoryFairShare), 0);

        // Named pool gets node budget minus default usage.
        UNIT_ASSERT_VALUES_EQUAL(qNamed->GetSnapshot()->MemoryFairShare, 800);

        // Zero-demand q2 sees the full remaining node budget (600 optional / 800 mandatory).
        UNIT_ASSERT_VALUES_EQUAL(m1.GetAvailability(), 600);
        UNIT_ASSERT_VALUES_EQUAL(m2.GetAvailability(), 600);
        UNIT_ASSERT(m2.TryIncreaseUsage(600, /* optional */ true));
        UNIT_ASSERT(!m2.TryIncreaseUsage(1, /* optional */ true));
        UNIT_ASSERT(m2.TryIncreaseUsage(200, /* optional */ false));
        UNIT_ASSERT(!m2.TryIncreaseUsage(1, /* optional */ false));
        UNIT_ASSERT_VALUES_EQUAL(scheduler->GetTotalMemoryUsage(), 1'000);

        m2.DecreaseUsage(600);
        m2.DecreaseUsage(200);
        m1.DecreaseUsage(200);
        m1.DecreaseDemand(1'000);
        mNamed.DecreaseDemand(100);

        // Zero node memory limit blocks default pool queries immediately via TRoot::MemoryFairShare.
        scheduler->SetTotalMemoryLimit(0);
        UNIT_ASSERT_VALUES_EQUAL(m2.GetAvailability(), 0);
        UNIT_ASSERT(!m2.TryIncreaseUsage(1, false));
        scheduler->UpdateFairShare();
        UNIT_ASSERT(!m2.TryIncreaseUsage(1, false));
    }

    Y_UNIT_TEST(PoolLocalMemoryInvariantAndChildShareReservation) {
        /*
            Scenario:
            - Pool-level TSchedulableMemory without a query is only allowed for TDefaultPool;
              constructing it on a named pool throws.
            - When RemoveQuery() is called while a query or its memory consumers are still alive,
              the query is unregistered by ID, but remains attached as a closing child until no
              external references remain and MemoryUsage returns to 0.
            - DistributeMemoryFairShare() reserves the closing query's held usage before splitting
              the remaining pool fair-share among live child queries.
            - Re-registering a new query with the same ID while the old one is still closing works
              without collision, and once draining memory and external handles are released the
              closing query is detached.
        */
        auto scheduler = MakeScheduler(1'000);
        scheduler->AddOrUpdatePool("db1", "pool1", {.MemoryLimit = 600});
        scheduler->AddOrUpdatePool("db1", "pool2", {.MemoryLimit = 1'000});

        auto namedPool = scheduler->GetOrCreateMemoryPool("db1", "pool1");
        auto defaultPool = scheduler->GetOrCreateMemoryPool("db1", "");
        UNIT_ASSERT_EXCEPTION(TSchedulableMemory(namedPool), yexception);
        {
            TSchedulableMemory defaultMemory(defaultPool);
            UNIT_ASSERT(defaultMemory.TryIncreaseUsage(10, false));
            defaultMemory.DecreaseUsage(10);
        }

        auto draining = scheduler->AddOrUpdateQuery("db1", "pool1", 1);
        auto q1 = scheduler->AddOrUpdateQuery("db1", "pool1", 2);
        auto q2 = scheduler->AddOrUpdateQuery("db1", "pool1", 3);
        auto qOther = scheduler->AddOrUpdateQuery("db1", "pool2", 4);

        auto mDraining = std::make_unique<TSchedulableMemory>(draining);
        TSchedulableMemory m1(q1);
        TSchedulableMemory m2(q2);
        TSchedulableMemory mOther(qOther);

        mDraining->IncreaseDemand(200);
        scheduler->UpdateFairShare();
        UNIT_ASSERT(mDraining->TryIncreaseUsage(200, false));
        // Remove draining query while it still holds 200 bytes -> stays attached as closing child until freed.
        UNIT_ASSERT(scheduler->RemoveQuery(1));
        UNIT_ASSERT(draining->IsClosing());
        UNIT_ASSERT(!namedPool->GetQuery(1));
        UNIT_ASSERT_VALUES_EQUAL(namedPool->QueriesSize(), 3);  // read query + q1 + q2
        UNIT_ASSERT_VALUES_EQUAL(namedPool->ChildrenSize(), 4); // + closing draining query
        mDraining->DecreaseDemand(200);

        m1.IncreaseDemand(100);
        m2.IncreaseDemand(400);
        mOther.IncreaseDemand(400);
        scheduler->UpdateFairShare();

        // pool1 gets its full 600 limit (200 closing + 500 live children clamped to 600); 200 is reserved
        // for the closing query, so q1 and q2 split only the remaining 400 (100 and 300) without overpromising.
        const auto pool1Snap = scheduler->GetSnapshotPool("db1", "pool1");
        UNIT_ASSERT(!pool1Snap->GetQuery(1));
        UNIT_ASSERT_VALUES_EQUAL(pool1Snap->ChildrenSize(), 4);
        UNIT_ASSERT_VALUES_EQUAL(pool1Snap->MemoryDemand, 600);
        UNIT_ASSERT_VALUES_EQUAL(pool1Snap->MemoryFairShare, 600);
        UNIT_ASSERT_VALUES_EQUAL(ui64(draining->MemoryFairShare), 200);
        UNIT_ASSERT(!mDraining->TryIncreaseUsage(1, false));
        UNIT_ASSERT_VALUES_EQUAL(q1->GetSnapshot()->MemoryFairShare, 100);
        UNIT_ASSERT_VALUES_EQUAL(q2->GetSnapshot()->MemoryFairShare, 300);
        UNIT_ASSERT_VALUES_EQUAL(ui64(q1->MemoryFairShare), 100);
        UNIT_ASSERT_VALUES_EQUAL(ui64(q2->MemoryFairShare), 300);
        UNIT_ASSERT_VALUES_EQUAL(ui64(namedPool->MemoryFairShare), 600);

        // Reusing queryId = 1 while the old query is still draining works without ID collision.
        {
            auto qReused = scheduler->AddOrUpdateQuery("db1", "pool1", 1);
            UNIT_ASSERT_UNEQUAL(qReused, draining);
            UNIT_ASSERT_EQUAL(namedPool->GetQuery(1), qReused);
            UNIT_ASSERT_VALUES_EQUAL(namedPool->ChildrenSize(), 5);
            scheduler->UpdateFairShare();
            UNIT_ASSERT(scheduler->GetSnapshotPool("db1", "pool1")->GetQuery(1));
        }
        // Removing a zero-usage query with no external handles detaches it immediately.
        UNIT_ASSERT(scheduler->RemoveQuery(1));
        UNIT_ASSERT(!namedPool->GetQuery(1));
        UNIT_ASSERT_VALUES_EQUAL(namedPool->ChildrenSize(), 4);
        scheduler->UpdateFairShare();

        // Both live queries can allocate their full promised share without hitting the pool cap early.
        UNIT_ASSERT(m1.TryIncreaseUsage(100, false));
        UNIT_ASSERT(m2.TryIncreaseUsage(300, false));
        UNIT_ASSERT(!m1.TryIncreaseUsage(1, false));
        UNIT_ASSERT(!m2.TryIncreaseUsage(1, false));
        m1.DecreaseUsage(100);
        m2.DecreaseUsage(300);

        // If draining usage fills the entire pool fair-share (600), live queries get 0 share and 0 start share.
        mDraining->IncreaseUsage(400);
        scheduler->UpdateFairShare();
        UNIT_ASSERT_VALUES_EQUAL(scheduler->GetSnapshotPool("db1", "pool1")->MemoryDemand, 600);
        UNIT_ASSERT_VALUES_EQUAL(q1->GetSnapshot()->MemoryFairShare, 0);
        UNIT_ASSERT_VALUES_EQUAL(q1->GetSnapshot()->MemoryStartShare, 0);
        UNIT_ASSERT_VALUES_EQUAL(q2->GetSnapshot()->MemoryFairShare, 0);
        UNIT_ASSERT(!m1.TryIncreaseUsage(1, false));

        // Once draining memory is released, pool1 gets 550 (500 demand + 50 headroom vs pool2's 400),
        // split among live queries as 125 / 425; dropping external handles then detaches the closing query.
        mDraining->DecreaseUsage(600);
        scheduler->UpdateFairShare();
        UNIT_ASSERT_VALUES_EQUAL(namedPool->ChildrenSize(), 4);
        UNIT_ASSERT_VALUES_EQUAL(scheduler->GetSnapshotPool("db1", "pool1")->MemoryDemand, 500);
        UNIT_ASSERT_VALUES_EQUAL(scheduler->GetSnapshotPool("db1", "pool1")->MemoryFairShare, 550);
        UNIT_ASSERT_VALUES_EQUAL(q1->GetSnapshot()->MemoryFairShare, 125);
        UNIT_ASSERT_VALUES_EQUAL(q2->GetSnapshot()->MemoryFairShare, 425);

        mDraining.reset();
        draining.reset();
        scheduler->UpdateFairShare();
        UNIT_ASSERT_VALUES_EQUAL(namedPool->ChildrenSize(), 3);
        UNIT_ASSERT_VALUES_EQUAL(scheduler->GetSnapshotPool("db1", "pool1")->ChildrenSize(), 3);

        m1.DecreaseDemand(100);
        m2.DecreaseDemand(400);
        mOther.DecreaseDemand(400);
    }

    Y_UNIT_TEST(OptionalMemoryStopsAtElasticPart) {
        /*
            Scenario:
            - The elastic part is 80% of the pool fair-share and of the total limit
            - The optional memory is refused past it, the mandatory one is not
            - The availability is the rest of the nearest elastic part, negative past it
        */
        auto scheduler = MakeScheduler(1'000);
        scheduler->SetMandatoryMemoryReserve(20.0);
        scheduler->AddOrUpdatePool("db1", "pool1", {.MemoryLimit = 500});
        auto query = scheduler->AddOrUpdateQuery("db1", "pool1", 1);
        scheduler->UpdateFairShare();

        TSchedulableMemory poolMemory(query);
        TSchedulableMemory defaultMemory(scheduler->GetOrCreateMemoryPool("db1", ""));

        UNIT_ASSERT_VALUES_EQUAL(query->GetSnapshot()->MemoryFairShare, 500);

        UNIT_ASSERT_VALUES_EQUAL(poolMemory.GetAvailability(), 400);
        UNIT_ASSERT(poolMemory.TryIncreaseUsage(300, true));
        UNIT_ASSERT(!poolMemory.TryIncreaseUsage(200, true));
        UNIT_ASSERT(poolMemory.TryIncreaseUsage(200, false));
        UNIT_ASSERT_VALUES_EQUAL(poolMemory.GetAvailability(), -100);

        // The default pool gets 80% of its remaining 500 reachable bytes on the node (400 elastic + 100 mandatory),
        // without double-charging pool1's 100 mandatory cushion.
        UNIT_ASSERT_VALUES_EQUAL(defaultMemory.GetAvailability(), 400);
        UNIT_ASSERT(!defaultMemory.TryIncreaseUsage(401, true));
        UNIT_ASSERT(defaultMemory.TryIncreaseUsage(400, true));
        UNIT_ASSERT(!defaultMemory.TryIncreaseUsage(1, true));
        UNIT_ASSERT(defaultMemory.TryIncreaseUsage(100, false));
        UNIT_ASSERT_VALUES_EQUAL(defaultMemory.GetAvailability(), -100);
        UNIT_ASSERT(!defaultMemory.TryIncreaseUsage(1, false));

        poolMemory.DecreaseUsage(300);
        poolMemory.DecreaseUsage(200);
        defaultMemory.DecreaseUsage(400);
        defaultMemory.DecreaseUsage(100);
        UNIT_ASSERT_VALUES_EQUAL(scheduler->GetTotalMemoryUsage(), 0);
    }

    Y_UNIT_TEST(TotalMemoryLimitChange) {
        /*
            Scenario:
            - The total limit is lowered under the live usage: nothing more is given, the availability is negative
            - The fair-shares follow the total limit on the next snapshot
        */
        auto scheduler = MakeScheduler(1'000);
        scheduler->GetOrCreateMemoryPool("db1", "pool1");
        auto query = scheduler->AddOrUpdateQuery("db1", "pool1", 1);
        scheduler->UpdateFairShare();

        TSchedulableMemory memory(query);
        UNIT_ASSERT(memory.TryIncreaseUsage(600, false));

        scheduler->SetTotalMemoryLimit(500);
        UNIT_ASSERT_VALUES_EQUAL(scheduler->GetTotalMemoryLimit(), 500);
        UNIT_ASSERT(!memory.TryIncreaseUsage(1, false));
        UNIT_ASSERT_VALUES_EQUAL(memory.GetAvailability(), -100);

        scheduler->UpdateFairShare();
        UNIT_ASSERT_VALUES_EQUAL(query->GetSnapshot()->MemoryFairShare, 500);

        memory.DecreaseUsage(200);
        UNIT_ASSERT(memory.TryIncreaseUsage(100, false));
        UNIT_ASSERT(!memory.TryIncreaseUsage(1, false));

        memory.DecreaseUsage(500);
    }

    Y_UNIT_TEST(NewQueryGetsMemoryFairShareOfItsPool) {
        /*
            Scenario:
            - A new query gets the memory fair-share of its pool from the latest snapshot - before its own one
            - So its memory is limited by the pool right away
        */
        auto scheduler = MakeScheduler(1'000);
        scheduler->AddOrUpdatePool("db1", "pool1", {.MemoryLimit = 300});
        auto query1 = scheduler->AddOrUpdateQuery("db1", "pool1", 1);
        scheduler->UpdateFairShare();

        auto query2 = scheduler->AddOrUpdateQuery("db1", "pool1", 2);
        UNIT_ASSERT(query2->GetSnapshot());
        UNIT_ASSERT_VALUES_EQUAL(query2->GetSnapshot()->MemoryFairShare, 300);

        TSchedulableMemory memory(query2);
        UNIT_ASSERT(!memory.TryIncreaseUsage(301, false));
        UNIT_ASSERT(memory.TryIncreaseUsage(300, false));
        UNIT_ASSERT_VALUES_EQUAL(memory.GetAvailability(), 0);

        memory.DecreaseUsage(300);
        UNIT_ASSERT_VALUES_EQUAL(scheduler->GetTotalMemoryUsage(), 0);
    }

    Y_UNIT_TEST(ConcurrentInitialQueriesSharePoolBudget) {
        auto scheduler = MakeScheduler(1'000);
        scheduler->AddOrUpdatePool("db1", "pool1", {.MemoryLimit = 300});
        auto first = scheduler->AddOrUpdateQuery("db1", "pool1", 1);
        auto second = scheduler->AddOrUpdateQuery("db1", "pool1", 2);
        UNIT_ASSERT_VALUES_EQUAL(first->GetSnapshot()->MemoryFairShare, 300);
        UNIT_ASSERT_VALUES_EQUAL(second->GetSnapshot()->MemoryFairShare, 300);
        UNIT_ASSERT(second->GetSnapshot()->IsDetached()); // both see 300 before the next update

        TSchedulableMemory memory1(first);
        TSchedulableMemory memory2(second);
        std::barrier start(2);
        bool granted1 = false;
        bool granted2 = false;
        std::thread t1([&] {
            start.arrive_and_wait();
            granted1 = memory1.TryIncreaseUsage(200, false);
        });
        std::thread t2([&] {
            start.arrive_and_wait();
            granted2 = memory2.TryIncreaseUsage(200, false);
        });
        t1.join();
        t2.join();
        UNIT_ASSERT_VALUES_UNEQUAL(granted1, granted2);
        UNIT_ASSERT_VALUES_EQUAL(scheduler->GetTotalMemoryUsage(), 200);
        UNIT_ASSERT_VALUES_EQUAL(first->MemoryUsage.load(), granted1 ? 200 : 0);
        UNIT_ASSERT_VALUES_EQUAL(second->MemoryUsage.load(), granted2 ? 200 : 0);
        (granted1 ? memory1 : memory2).DecreaseUsage(200);
    }

    Y_UNIT_TEST(MemoryDemandTakesPrecedenceOverHeadroom) {
        auto scheduler = MakeScheduler(1'000);
        scheduler->AddOrUpdatePool("db1", "pool1", {.MemoryLimit = 600});
        auto first = scheduler->AddOrUpdateQuery("db1", "pool1", 1);
        auto second = scheduler->AddOrUpdateQuery("db1", "pool1", 2);
        auto read = scheduler->GetReadQuery("db1", "pool1");
        TSchedulableMemory memory1(first);
        TSchedulableMemory memory2(second);
        memory1.IncreaseDemand(500);
        memory2.IncreaseDemand(100);

        scheduler->UpdateFairShare();
        UNIT_ASSERT_VALUES_EQUAL(first->GetSnapshot()->MemoryFairShare, 500);
        UNIT_ASSERT_VALUES_EQUAL(second->GetSnapshot()->MemoryFairShare, 100);
        UNIT_ASSERT_VALUES_EQUAL(read->GetSnapshot()->MemoryFairShare, 0);

        memory1.DecreaseDemand(350);
        scheduler->UpdateFairShare();
        UNIT_ASSERT_VALUES_EQUAL(first->GetSnapshot()->MemoryFairShare, 325);
        UNIT_ASSERT_VALUES_EQUAL(second->GetSnapshot()->MemoryFairShare, 275);
        UNIT_ASSERT_VALUES_EQUAL(read->GetSnapshot()->MemoryFairShare, 0);
        memory1.DecreaseDemand(150);
        memory2.DecreaseDemand(100);
    }

    Y_UNIT_TEST(MemoryDemandIsSummedUp) {
        /*
            Scenario:
            - The demand of the queries is summed up by the snapshot for the pools and the databases
            - The root has the live total of the demand, also of the pools without the query nodes
        */
        auto scheduler = MakeScheduler(1'000);
        scheduler->AddOrUpdatePool("db1", "pool1", {});
        auto query1 = scheduler->AddOrUpdateQuery("db1", "pool1", 1);
        auto query2 = scheduler->AddOrUpdateQuery("db1", "pool1", 2);

        TSchedulableMemory memory1(query1);
        TSchedulableMemory memory2(query2);
        TSchedulableMemory defaultMemory(scheduler->GetOrCreateMemoryPool("db1", ""));

        memory1.IncreaseDemand(100);
        memory2.IncreaseDemand(200);
        defaultMemory.IncreaseDemand(30);
        defaultMemory.IncreaseDemand(20);
        {
            TSchedulableMemory other(scheduler->GetOrCreateMemoryPool("db1", ""));
            other.IncreaseDemand(2'000);
            scheduler->UpdateFairShare();
            UNIT_ASSERT_VALUES_EQUAL(scheduler->GetTotalMemoryDemand(), 2'350);
        }
        scheduler->UpdateFairShare();
        UNIT_ASSERT_VALUES_EQUAL(scheduler->GetTotalMemoryDemand(), 350);
        UNIT_ASSERT_VALUES_EQUAL(query1->GetSnapshot()->MemoryDemand, 100);
        auto poolSnapshot = scheduler->GetSnapshotPool(query1);
        UNIT_ASSERT_VALUES_EQUAL(poolSnapshot->MemoryDemand, 300);
        UNIT_ASSERT_VALUES_EQUAL(scheduler->GetSnapshotDatabase(query1)->MemoryDemand, 300);

        UNIT_ASSERT(scheduler->RemoveQuery(1));
        scheduler->UpdateFairShare();
        UNIT_ASSERT_VALUES_EQUAL(scheduler->GetTotalMemoryDemand(), 250);
        memory1.DecreaseDemand(100);
        memory2.DecreaseDemand(200);
        defaultMemory.DecreaseDemand(50);
        scheduler->UpdateFairShare();
        UNIT_ASSERT_VALUES_EQUAL(scheduler->GetTotalMemoryDemand(), 0);
    }

    Y_UNIT_TEST(MemoryDemandIncludesActualUsage) {
        /*
            Scenario:
            - A query with a small declared demand grows via allocations while alone, then a sibling arrives
              with a large declared demand: the grown query keeps a fair share based on Max(usage, demand)
              instead of collapsing to its small declared demand.
            - The same holds across sibling pools, and snapshots capture live MemoryUsage at every tree level.
            - Once usage shrinks, effective demand drops back down to Max(usage, declared demand).
        */
        auto scheduler = MakeScheduler(600);
        scheduler->AddOrUpdatePool("db1", "pool1", {.MemoryLimit = 600});
        auto query1 = scheduler->AddOrUpdateQuery("db1", "pool1", 1);
        scheduler->UpdateFairShare();

        TSchedulableMemory memory1(query1);
        memory1.IncreaseDemand(10);
        UNIT_ASSERT(memory1.TryIncreaseUsage(400, false));

        auto query2 = scheduler->AddOrUpdateQuery("db1", "pool1", 2);
        TSchedulableMemory memory2(query2);
        memory2.IncreaseDemand(600);

        scheduler->UpdateFairShare();

        const auto snap1 = query1->GetSnapshot();
        const auto snap2 = query2->GetSnapshot();
        const auto pool1Snap = scheduler->GetSnapshotPool("db1", "pool1");
        const auto dbSnap = scheduler->GetSnapshotDatabase("db1");
        const auto rootSnap = scheduler->GetLastSnapshot();

        UNIT_ASSERT_VALUES_EQUAL(snap1->MemoryUsage, 400);
        UNIT_ASSERT_VALUES_EQUAL(snap1->MemoryDemand, 400);
        UNIT_ASSERT_VALUES_EQUAL(snap2->MemoryUsage, 0);
        UNIT_ASSERT_VALUES_EQUAL(snap2->MemoryDemand, 600);
        UNIT_ASSERT_VALUES_EQUAL(pool1Snap->MemoryUsage, 400);
        UNIT_ASSERT_VALUES_EQUAL(pool1Snap->MemoryDemand, 600); // clamped by pool1 limit
        UNIT_ASSERT_VALUES_EQUAL(dbSnap->MemoryUsage, 400);
        UNIT_ASSERT_VALUES_EQUAL(rootSnap->MemoryUsage, 400);
        UNIT_ASSERT_VALUES_EQUAL(snap1->MemoryFairShare, 300);
        UNIT_ASSERT_VALUES_EQUAL(snap2->MemoryFairShare, 300);

        // Read-only query stays at zero demand and share.
        const auto readSnap = scheduler->GetReadQuery("db1", "pool1")->GetSnapshot();
        UNIT_ASSERT_VALUES_EQUAL(readSnap->MemoryDemand, 0);
        UNIT_ASSERT_VALUES_EQUAL(readSnap->MemoryFairShare, 0);

        // Shrinking query1 reduces its effective demand accordingly.
        memory1.DecreaseUsage(350);
        scheduler->UpdateFairShare();
        UNIT_ASSERT_VALUES_EQUAL(query1->GetSnapshot()->MemoryUsage, 50);
        UNIT_ASSERT_VALUES_EQUAL(query1->GetSnapshot()->MemoryDemand, 50);
        UNIT_ASSERT_VALUES_EQUAL(query1->GetSnapshot()->MemoryFairShare, 50);
        UNIT_ASSERT_VALUES_EQUAL(query2->GetSnapshot()->MemoryFairShare, 550);

        // Cross-pool: pool1 holds 400 (declared 10) vs pool2 declaring 600 under total 600 -> 300 / 300.
        memory2.DecreaseDemand(600);
        UNIT_ASSERT(scheduler->RemoveQuery(2));
        scheduler->UpdateFairShare();
        UNIT_ASSERT(memory1.TryIncreaseUsage(350, false));

        scheduler->AddOrUpdatePool("db1", "pool2", {.MemoryLimit = 600});
        auto query3 = scheduler->AddOrUpdateQuery("db1", "pool2", 3);
        TSchedulableMemory memory3(query3);
        memory3.IncreaseDemand(600);
        scheduler->UpdateFairShare();

        UNIT_ASSERT_VALUES_EQUAL(scheduler->GetSnapshotPool("db1", "pool1")->MemoryDemand, 400);
        UNIT_ASSERT_VALUES_EQUAL(scheduler->GetSnapshotPool("db1", "pool2")->MemoryDemand, 600);
        UNIT_ASSERT_VALUES_EQUAL(scheduler->GetSnapshotPool("db1", "pool1")->MemoryFairShare, 300);
        UNIT_ASSERT_VALUES_EQUAL(scheduler->GetSnapshotPool("db1", "pool2")->MemoryFairShare, 300);

        memory1.DecreaseUsage(400);
        memory1.DecreaseDemand(10);
        memory3.DecreaseDemand(600);
    }

    Y_UNIT_TEST(TotalMemoryDemandCombinesPerConsumerUsageAndDeclaredDemand) {
        /*
            Scenario:
            - Query 1 holds 500 with declared demand 10; query 2 holds 10 with declared demand 500;
              default pool holds 200 with declared demand 50.
            - Live total demand is per-leaf Max(usage, demand) summed: 500 + 500 + 200 = 1200,
              not Max(totalUsage=710, totalDeclared=560) = 710.
            - Default pool usage does not leak into database snapshot MemoryDemand, while pool-local
              usage (e.g., a removed query still releasing memory) stays accounted on its pool.
        */
        auto scheduler = MakeScheduler(2'000);
        scheduler->AddOrUpdatePool("db1", "pool1", {});
        auto query1 = scheduler->AddOrUpdateQuery("db1", "pool1", 1);
        auto query2 = scheduler->AddOrUpdateQuery("db1", "pool1", 2);
        auto defaultPool = scheduler->GetOrCreateMemoryPool("db1", "");
        scheduler->UpdateFairShare();

        TSchedulableMemory memory1(query1);
        TSchedulableMemory memory2(query2);
        TSchedulableMemory defaultMemory(defaultPool);

        memory1.IncreaseDemand(10);
        UNIT_ASSERT(memory1.TryIncreaseUsage(500, false));
        memory2.IncreaseDemand(500);
        UNIT_ASSERT(memory2.TryIncreaseUsage(10, false));
        defaultMemory.IncreaseDemand(50);
        UNIT_ASSERT(defaultMemory.TryIncreaseUsage(200, false));

        UNIT_ASSERT_VALUES_EQUAL(scheduler->GetTotalMemoryUsage(), 710);

        scheduler->UpdateFairShare();
        UNIT_ASSERT_VALUES_EQUAL(scheduler->GetTotalMemoryDemand(), 1'200);
        const auto poolSnap = scheduler->GetSnapshotPool("db1", "pool1");
        const auto dbSnap = scheduler->GetSnapshotDatabase("db1");
        const auto rootSnap = scheduler->GetLastSnapshot();
        UNIT_ASSERT_VALUES_EQUAL(poolSnap->MemoryDemand, 1'000);
        UNIT_ASSERT_VALUES_EQUAL(dbSnap->MemoryDemand, 1'000); // default pool excluded from db named-pool demand
        UNIT_ASSERT_VALUES_EQUAL(dbSnap->MemoryUsage, 510);    // default pool excluded from db named-pool usage
        UNIT_ASSERT_VALUES_EQUAL(rootSnap->MemoryUsage, 710);  // default pool included in node total usage

        // Removing query1 while its memory is still held keeps those 500 bytes in pool-local demand.
        UNIT_ASSERT(scheduler->RemoveQuery(1));
        scheduler->UpdateFairShare();
        UNIT_ASSERT_VALUES_EQUAL(scheduler->GetTotalMemoryDemand(), 1'200);
        UNIT_ASSERT_VALUES_EQUAL(scheduler->GetSnapshotPool("db1", "pool1")->MemoryDemand, 1'000);

        memory1.DecreaseUsage(500);
        memory2.DecreaseUsage(10);
        defaultMemory.DecreaseUsage(200);
        memory1.DecreaseDemand(10);
        memory2.DecreaseDemand(500);
        defaultMemory.DecreaseDemand(50);
        scheduler->UpdateFairShare();
        UNIT_ASSERT_VALUES_EQUAL(scheduler->GetTotalMemoryUsage(), 0);
        UNIT_ASSERT_VALUES_EQUAL(scheduler->GetTotalMemoryDemand(), 0);
    }

    Y_UNIT_TEST(IdlePoolsDoNotStarveActivePoolsOfHeadroom) {
        /*
            Scenario:
            - 10 pools in db1 (p0 active with 1 query, p1..p9 idle with read queries only):
              p0 gets the entire node budget as headroom instead of ~10%.
            - When p0 has a finite MemoryLimit below TotalMemoryLimit, the leftover headroom
              still spills over to the idle pools in pass 3.
            - Weighted active pools split all headroom by their weights without high-weight idle
              pools taking any share.
            - Across databases, default-pool usage in an otherwise idle db2 does not mark db2
              as an active named-pool consumer.
            - When all pools become idle, the full budget is split among them.
        */
        auto scheduler = MakeScheduler(1'000);
        scheduler->SetMandatoryMemoryReserve(20.0);
        for (int i = 0; i < 10; ++i) {
            const TString poolId = TStringBuilder() << "p" << i;
            scheduler->AddOrUpdatePool("db1", poolId, {.MemoryLimit = 1'000});
            // Materialize each pool in the dynamic tree (as happens once a pool has been used).
            UNIT_ASSERT(scheduler->GetReadQuery("db1", poolId));
        }
        auto query1 = scheduler->AddOrUpdateQuery("db1", "p0", 1);
        TSchedulableMemory memory1(query1);
        memory1.IncreaseDemand(10);
        scheduler->UpdateFairShare();

        UNIT_ASSERT_VALUES_EQUAL(query1->GetSnapshot()->MemoryFairShare, 1'000);
        UNIT_ASSERT_VALUES_EQUAL(memory1.GetAvailability(), 800);
        for (int i = 1; i < 10; ++i) {
            const auto poolSnap = scheduler->GetSnapshotPool("db1", TStringBuilder() << "p" << i);
            UNIT_ASSERT(poolSnap);
            UNIT_ASSERT_VALUES_EQUAL(poolSnap->MemoryFairShare, 0);
        }
        // Active query can grow freely on an empty node without hitting an artificial ~10% ceiling.
        UNIT_ASSERT(memory1.TryIncreaseUsage(500, /* optional */ true));
        memory1.DecreaseUsage(500);

        // When the active pool hits its own MemoryLimit (400), idle pools receive the remaining 600.
        scheduler->AddOrUpdatePool("db1", "p0", {.MemoryLimit = 400});
        scheduler->UpdateFairShare();
        UNIT_ASSERT_VALUES_EQUAL(query1->GetSnapshot()->MemoryFairShare, 400);
        ui64 idleSum = 0;
        for (int i = 1; i < 10; ++i) {
            const auto share = scheduler->GetSnapshotPool("db1", TStringBuilder() << "p" << i)->MemoryFairShare;
            UNIT_ASSERT_GE(share, 66u);
            UNIT_ASSERT_LE(share, 67u);
            idleSum += share;
        }
        UNIT_ASSERT_VALUES_EQUAL(idleSum, 600);

        // Weighted active pools (p0 w=1, p1 w=3) split the full 1000 while a heavy idle pool (p2 w=10) gets 0.
        scheduler->AddOrUpdatePool("db1", "p0", {.Weight = 1.0, .MemoryLimit = 1'000});
        scheduler->AddOrUpdatePool("db1", "p1", {.Weight = 3.0, .MemoryLimit = 1'000});
        scheduler->AddOrUpdatePool("db1", "p2", {.Weight = 10.0, .MemoryLimit = 1'000});
        auto query2 = scheduler->AddOrUpdateQuery("db1", "p1", 2);
        TSchedulableMemory memory2(query2);
        memory1.IncreaseDemand(90);
        memory2.IncreaseDemand(100);
        scheduler->UpdateFairShare();
        // Inflated demands 125 + 125 = 250; remaining 750 headroom splits 1:3 -> 125+188=313 and 125+562=687.
        UNIT_ASSERT_VALUES_EQUAL(query1->GetSnapshot()->MemoryFairShare, 313);
        UNIT_ASSERT_VALUES_EQUAL(query2->GetSnapshot()->MemoryFairShare, 687);
        UNIT_ASSERT_VALUES_EQUAL(scheduler->GetSnapshotPool("db1", "p2")->MemoryFairShare, 0);

        // Default-pool activity in db2 subtracts from total budget (1000 - 200 = 800),
        // but does not let db2's idle named pool steal headroom from active db1.
        scheduler->AddOrUpdatePool("db2", "idle_pool", {.MemoryLimit = 1'000});
        UNIT_ASSERT(scheduler->GetReadQuery("db2", "idle_pool"));
        auto db2Default = scheduler->GetOrCreateMemoryPool("db2", "");
        TSchedulableMemory db2DefaultMem(db2Default);
        UNIT_ASSERT(db2DefaultMem.TryIncreaseUsage(200, false));
        scheduler->UpdateFairShare();
        UNIT_ASSERT_VALUES_EQUAL(scheduler->GetSnapshotDatabase("db1")->MemoryFairShare, 800);
        UNIT_ASSERT_VALUES_EQUAL(scheduler->GetSnapshotPool("db2", "idle_pool")->MemoryFairShare, 0);

        // Once all queries finish, idle pools split the available budget again.
        db2DefaultMem.DecreaseUsage(200);
        memory1.DecreaseDemand(100);
        memory2.DecreaseDemand(100);
        UNIT_ASSERT(scheduler->RemoveQuery(1));
        UNIT_ASSERT(scheduler->RemoveQuery(2));
        scheduler->UpdateFairShare();
        UNIT_ASSERT_GT(scheduler->GetSnapshotPool("db1", "p0")->MemoryFairShare, 0u);
        UNIT_ASSERT_GT(scheduler->GetSnapshotPool("db2", "idle_pool")->MemoryFairShare, 0u);
    }

    Y_UNIT_TEST(ColdStartMemoryStartShareCoversIdleAndSaturatedPools) {
        /*
            Scenario:
            - Active p0 takes 100% of node budget (either via B2 headroom or via saturated demand=1000),
              leaving idle pools with MemoryFairShare == 0.
            - Each eligible idle pool gets a weighted MemoryStartShare capped by its MemoryLimit;
              a pool with MemoryLimit == 0 keeps MemoryStartShare == 0.
            - A newly arriving query uses MemoryStartShare via CreateSnapshot() so it can allocate
              startup memory before the next UpdateFairShare(), while honoring MemoryLimit == 0.
            - Across databases, an idle db2 propagates its MemoryStartShare to its child pools.
        */
        auto scheduler = MakeScheduler(1'000);
        scheduler->SetMandatoryMemoryReserve(20.0);
        scheduler->AddOrUpdatePool("db1", "p0", {.Weight = 3.0, .MemoryLimit = 1'000});
        scheduler->AddOrUpdatePool("db1", "p1", {.Weight = 1.0, .MemoryLimit = 1'000});
        scheduler->AddOrUpdatePool("db1", "p_small", {.Weight = 1.0, .MemoryLimit = 100});
        scheduler->AddOrUpdatePool("db1", "p_zero", {.Weight = 1.0, .MemoryLimit = 0});
        scheduler->AddOrUpdatePool("db2", "p_db2", {.Weight = 1.0, .MemoryLimit = 300});
        UNIT_ASSERT(scheduler->GetReadQuery("db1", "p0"));
        UNIT_ASSERT(scheduler->GetReadQuery("db1", "p1"));
        UNIT_ASSERT(scheduler->GetReadQuery("db1", "p_small"));
        UNIT_ASSERT(scheduler->GetReadQuery("db1", "p_zero"));
        UNIT_ASSERT(scheduler->GetReadQuery("db2", "p_db2"));

        auto query1 = scheduler->AddOrUpdateQuery("db1", "p0", 1);
        TSchedulableMemory memory1(query1);
        memory1.IncreaseDemand(10);
        scheduler->UpdateFairShare();

        // p0 takes all 1000; idle pools have MemoryFairShare == 0 and weighted MemoryStartShare.
        UNIT_ASSERT_VALUES_EQUAL(query1->GetSnapshot()->MemoryFairShare, 1'000);
        const auto p1Snap = scheduler->GetSnapshotPool("db1", "p1");
        const auto pSmallSnap = scheduler->GetSnapshotPool("db1", "p_small");
        const auto pZeroSnap = scheduler->GetSnapshotPool("db1", "p_zero");
        const auto pDb2Snap = scheduler->GetSnapshotPool("db2", "p_db2");
        UNIT_ASSERT_VALUES_EQUAL(p1Snap->MemoryFairShare, 0);
        UNIT_ASSERT_VALUES_EQUAL(p1Snap->MemoryStartShare, 250); // 1000 * 1 / (3 + 1)
        UNIT_ASSERT_VALUES_EQUAL(pSmallSnap->MemoryFairShare, 0);
        UNIT_ASSERT_VALUES_EQUAL(pSmallSnap->MemoryStartShare, 100); // capped by MemoryLimit
        UNIT_ASSERT_VALUES_EQUAL(pZeroSnap->MemoryFairShare, 0);
        UNIT_ASSERT_VALUES_EQUAL(pZeroSnap->MemoryStartShare, 0);
        UNIT_ASSERT_VALUES_EQUAL(pDb2Snap->MemoryFairShare, 0);
        UNIT_ASSERT_VALUES_EQUAL(pDb2Snap->MemoryStartShare, 300); // db2 start share 500, capped by pool limit 300

        // Cold start in idle p1 works immediately before UpdateFairShare().
        auto query2 = scheduler->AddOrUpdateQuery("db1", "p1", 2);
        UNIT_ASSERT(query2->GetSnapshot());
        UNIT_ASSERT_VALUES_EQUAL(query2->GetSnapshot()->MemoryFairShare, 250);
        UNIT_ASSERT_VALUES_EQUAL(query2->MemoryFairShare.load(), 250);
        UNIT_ASSERT_VALUES_EQUAL(scheduler->GetOrCreateMemoryPool("db1", "p1")->MemoryFairShare.load(), 250);
        TSchedulableMemory memory2(query2);
        UNIT_ASSERT(memory2.TryIncreaseUsage(200, false));
        UNIT_ASSERT(!memory2.TryIncreaseUsage(51, false)); // cannot exceed weighted MemoryStartShare
        memory2.DecreaseUsage(200);
        UNIT_ASSERT(scheduler->RemoveQuery(2));

        // Cold start in p_zero is still strictly refused.
        auto queryZero = scheduler->AddOrUpdateQuery("db1", "p_zero", 3);
        UNIT_ASSERT_VALUES_EQUAL(queryZero->GetSnapshot()->MemoryFairShare, 0);
        TSchedulableMemory memoryZero(queryZero);
        UNIT_ASSERT(!memoryZero.TryIncreaseUsage(1, false));
        UNIT_ASSERT(scheduler->RemoveQuery(3));

        // Cold start in idle db2/p_db2 works before UpdateFairShare(), while parallel cold-starts across
        // multiple idle named pools in db2 cannot collectively exceed db2's configured MemoryLimit / MemoryStartShare.
        scheduler->AddOrUpdateDatabase("db2", {.Weight = 1.0, .MemoryLimit = 300});
        scheduler->AddOrUpdatePool("db2", "p_db2_b", {.Weight = 1.0, .MemoryLimit = 300});
        UNIT_ASSERT(scheduler->GetReadQuery("db2", "p_db2_b"));
        scheduler->UpdateFairShare();
        UNIT_ASSERT_VALUES_EQUAL(scheduler->GetSnapshotPool("db2", "p_db2")->MemoryStartShare, 300);
        UNIT_ASSERT_VALUES_EQUAL(scheduler->GetSnapshotPool("db2", "p_db2_b")->MemoryStartShare, 300);

        auto queryDb2 = scheduler->AddOrUpdateQuery("db2", "p_db2", 4);
        auto queryDb2B = scheduler->AddOrUpdateQuery("db2", "p_db2_b", 40);
        UNIT_ASSERT_VALUES_EQUAL(queryDb2->GetSnapshot()->MemoryFairShare, 300);
        UNIT_ASSERT_VALUES_EQUAL(queryDb2B->GetSnapshot()->MemoryFairShare, 300);
        TSchedulableMemory memoryDb2(queryDb2);
        TSchedulableMemory memoryDb2B(queryDb2B);
        UNIT_ASSERT(memoryDb2.TryIncreaseUsage(200, false));
        UNIT_ASSERT(!memoryDb2B.TryIncreaseUsage(101, false)); // blocked by db2's 300 limit with clean rollback
        UNIT_ASSERT_VALUES_EQUAL(queryDb2B->MemoryUsage.load(), 0);
        UNIT_ASSERT_VALUES_EQUAL(scheduler->GetOrCreateMemoryPool("db2", "p_db2_b")->MemoryUsage.load(), 0);
        UNIT_ASSERT(memoryDb2B.TryIncreaseUsage(100, false));

        // Default pool in db2 bypasses db2's named-pool limit and is bounded only by the node total limit (1000).
        {
            TSchedulableMemory db2DefaultMem(scheduler->GetOrCreateMemoryPool("db2", ""));
            UNIT_ASSERT(db2DefaultMem.TryIncreaseUsage(500, false));
            db2DefaultMem.DecreaseUsage(500);
        }

        memoryDb2B.DecreaseUsage(100);
        memoryDb2.DecreaseUsage(200);
        UNIT_ASSERT(scheduler->RemoveQuery(40));
        UNIT_ASSERT(scheduler->RemoveQuery(4));

        // Saturated demand on p0 (usage=200, demand=1000): cold start in p1 still succeeds before update.
        memory1.IncreaseDemand(990);
        UNIT_ASSERT(memory1.TryIncreaseUsage(200, false));
        scheduler->UpdateFairShare();
        UNIT_ASSERT_VALUES_EQUAL(scheduler->GetSnapshotPool("db1", "p1")->MemoryFairShare, 0);
        UNIT_ASSERT_VALUES_EQUAL(scheduler->GetSnapshotPool("db1", "p1")->MemoryStartShare, 250);

        auto querySat = scheduler->AddOrUpdateQuery("db1", "p1", 5);
        TSchedulableMemory memorySat(querySat);
        UNIT_ASSERT(memorySat.TryIncreaseUsage(250, false));
        memorySat.DecreaseUsage(250);
        UNIT_ASSERT(scheduler->RemoveQuery(5));

        memory1.DecreaseUsage(200);
        memory1.DecreaseDemand(1'000);
    }

    Y_UNIT_TEST(InitialMemoryDemandSurvivesUpdateBeforeAllocation) {
        /*
            Scenario:
            - Cross-pool saturation: p0 demands 1000 (usage 200); q2 registers in p1 with initialMemoryDemand=300
              and receives an RAII TSchedulableMemory guard holding 300 on q2->MemoryDemand until task allocation.
              Even if UpdateFairShare() runs before q2 allocates, q2 receives its fair share (not 0).
            - Handoff (m2.IncreaseDemand + initialMemory.reset()) transfers demand without double-counting or a zero dip,
              and subsequent IncreaseDemand() calls (e.g. channel steps) never clobber another wave's startup guard.
            - Same-pool and cross-pool cold start after an idle UpdateFairShare() (local executer -> planner flow):
              a query registered with 0 demand keeps its weighted MemoryStartShare on NDynamic::TQuery::MemoryFairShare
              across UpdateFairShare() ticks so local task allocation succeeds without re-registration, while keeping
              its attached snapshot and zero snapshot MemoryFairShare until it actually demands or uses memory.
            - Re-registering with initialMemoryDemand (node_service flow) reserves demand for subsequent ticks;
              cancelling that wave destroys its guard and leaves zero leaked demand while executer remains alive.
            - Overlapping and sequential multi-wave guards accumulate and release demand additively via RAII.
        */
        auto scheduler = MakeScheduler(1'000);
        scheduler->AddOrUpdatePool("db1", "p0", {.MemoryLimit = 1'000});
        scheduler->AddOrUpdatePool("db1", "p1", {.MemoryLimit = 1'000});
        UNIT_ASSERT(scheduler->GetReadQuery("db1", "p0"));
        UNIT_ASSERT(scheduler->GetReadQuery("db1", "p1"));

        auto q1 = scheduler->AddOrUpdateQuery("db1", "p0", 1);
        TSchedulableMemory m1(q1);
        m1.IncreaseDemand(1'000);
        UNIT_ASSERT(m1.TryIncreaseUsage(200, false));
        scheduler->UpdateFairShare();

        // Cross-pool: register q2 with initial demand 300, tick UpdateFairShare() BEFORE allocating.
        auto [q2, init2] = scheduler->AddOrUpdateQuery("db1", "p1", 2, /* initialMemoryDemand = */ 300);
        UNIT_ASSERT(init2);
        UNIT_ASSERT_VALUES_EQUAL(q2->MemoryDemand.load(), 300);

        scheduler->UpdateFairShare();
        UNIT_ASSERT_VALUES_EQUAL(scheduler->GetTotalMemoryDemand(), 1'300);
        UNIT_ASSERT_VALUES_EQUAL(q2->GetSnapshot()->MemoryDemand, 300);
        UNIT_ASSERT_VALUES_EQUAL(q2->GetSnapshot()->MemoryFairShare, 300);
        TSchedulableMemory m2(q2);
        UNIT_ASSERT(m2.TryIncreaseUsage(50, false));

        // RAII handoff transfers startup estimate to live TSchedulableMemory demand without double-counting.
        m2.AcquireDemand(250, init2.get());
        UNIT_ASSERT_VALUES_EQUAL(ui64(q2->MemoryDemand), 300);
        init2.reset();
        UNIT_ASSERT_VALUES_EQUAL(ui64(q2->MemoryDemand), 250);
        scheduler->UpdateFairShare();
        UNIT_ASSERT_VALUES_EQUAL(scheduler->GetTotalMemoryDemand(), 1'250);

        m2.DecreaseUsage(50);
        m2.DecreaseDemand(250);
        UNIT_ASSERT(scheduler->RemoveQuery(2));

        // Cross-pool local planner flow: qLocal registers in idle p1 with 0 demand while p0 saturates all 1000,
        // survives UpdateFairShare() (snapshot MemoryFairShare == 0), and still allocates via MemoryStartShare (500).
        auto qLocal = scheduler->AddOrUpdateQuery("db1", "p1", 30);
        scheduler->UpdateFairShare();
        UNIT_ASSERT_VALUES_EQUAL(qLocal->GetSnapshot()->MemoryFairShare, 0);
        UNIT_ASSERT_VALUES_EQUAL(qLocal->MemoryFairShare.load(), 500);
        {
            TSchedulableMemory mLocal(qLocal);
            UNIT_ASSERT(mLocal.TryIncreaseUsage(100, false));
            mLocal.DecreaseUsage(100);
        }
        UNIT_ASSERT(scheduler->RemoveQuery(30));

        // Same-pool saturation + executer(0) -> tick -> local or node_service allocation.
        scheduler->AddOrUpdatePool("db1", "p0", {.MemoryLimit = 600});
        m1.DecreaseDemand(400);
        scheduler->UpdateFairShare();

        auto q3 = scheduler->AddOrUpdateQuery("db1", "p0", 3);
        scheduler->UpdateFairShare();
        UNIT_ASSERT(!q3->GetSnapshot()->IsDetached());
        UNIT_ASSERT_VALUES_EQUAL(q3->GetSnapshot()->MemoryFairShare, 0);
        UNIT_ASSERT_VALUES_EQUAL(q3->GetSnapshot()->MemoryStartShare, 300);
        UNIT_ASSERT_VALUES_EQUAL(q3->MemoryFairShare.load(), 300);

        // Local planner flow: q3 can allocate mandatory startup memory directly without re-registering.
        TSchedulableMemory m3(q3);
        UNIT_ASSERT(m3.TryIncreaseUsage(50, false));
        m3.DecreaseUsage(50);

        // Second registration (node_service) brings initialMemoryDemand=200 while keeping the attached snapshot.
        auto [q3Wave, init3] = scheduler->AddOrUpdateQuery("db1", "p0", 3, /* initialMemoryDemand = */ 200);
        UNIT_ASSERT_EQUAL(q3Wave, q3);
        UNIT_ASSERT(!q3->GetSnapshot()->IsDetached());
        UNIT_ASSERT_VALUES_EQUAL(q3->MemoryDemand.load(), 200);
        UNIT_ASSERT_VALUES_EQUAL(q3->MemoryFairShare.load(), 300);

        // Even if another tick fires before AllocateTasks(), q3 keeps its fair share (200) inside p0.
        scheduler->UpdateFairShare();
        UNIT_ASSERT_VALUES_EQUAL(q3->GetSnapshot()->MemoryFairShare, 200);
        UNIT_ASSERT_VALUES_EQUAL(q3->MemoryFairShare.load(), 200);
        UNIT_ASSERT(m3.TryIncreaseUsage(50, false));
        m3.DecreaseUsage(50);

        // Cancelling this start wave before AllocateTasks while executer still holds AddQueryCount=1
        // destroys init3 and leaves zero leaked demand on the live query.
        init3.reset();
        UNIT_ASSERT(scheduler->RemoveQuery(3));
        UNIT_ASSERT_VALUES_EQUAL(q3->MemoryDemand.load(), 0);
        scheduler->UpdateFairShare();
        UNIT_ASSERT_VALUES_EQUAL(scheduler->GetTotalMemoryDemand(), 600);

        // Removing a query and dropping its startup guard leaves zero demand.
        {
            auto [q4, init4] = scheduler->AddOrUpdateQuery("db1", "p1", 4, /* initialMemoryDemand = */ 400);
            scheduler->UpdateFairShare();
            UNIT_ASSERT_VALUES_EQUAL(scheduler->GetTotalMemoryDemand(), 1'000);
            UNIT_ASSERT(scheduler->RemoveQuery(4));
            scheduler->UpdateFairShare();
            UNIT_ASSERT_VALUES_EQUAL(scheduler->GetTotalMemoryDemand(), 600);
            init4.reset();
            UNIT_ASSERT_VALUES_EQUAL(q4->MemoryDemand.load(), 0);
        }

        // Overlapping waves (300 + 200), channel IncreaseDemand() on wave 1, failed wave 2, and sequential wave 3.
        auto [q5, init5a] = scheduler->AddOrUpdateQuery("db1", "p1", 5, /* initialMemoryDemand = */ 300);
        auto [q5b, init5b] = scheduler->AddOrUpdateQuery("db1", "p1", 5, /* initialMemoryDemand = */ 200);
        UNIT_ASSERT_EQUAL(q5b, q5);
        UNIT_ASSERT_VALUES_EQUAL(q5->MemoryDemand.load(), 500);
        scheduler->UpdateFairShare();
        UNIT_ASSERT_VALUES_EQUAL(scheduler->GetTotalMemoryDemand(), 1'100);

        TSchedulableMemory m5(q5);
        m5.IncreaseDemand(250);
        init5a.reset();
        UNIT_ASSERT_VALUES_EQUAL(q5->MemoryDemand.load(), 450);
        scheduler->UpdateFairShare();
        UNIT_ASSERT_VALUES_EQUAL(scheduler->GetTotalMemoryDemand(), 1'050);

        // Channel quota step on wave 1 does not clobber wave 2's pending 200.
        m5.IncreaseDemand(50);
        UNIT_ASSERT_VALUES_EQUAL(q5->MemoryDemand.load(), 500);
        scheduler->UpdateFairShare();
        UNIT_ASSERT_VALUES_EQUAL(scheduler->GetTotalMemoryDemand(), 1'100);

        // Wave 2 fails AllocateTasks and drops only its own 200 guard.
        init5b.reset();
        UNIT_ASSERT_VALUES_EQUAL(q5->MemoryDemand.load(), 300);

        // Sequential wave 3 arrives while wave 1 already holds usage and live demand.
        scheduler->UpdateFairShare();
        UNIT_ASSERT_VALUES_EQUAL(scheduler->GetTotalMemoryDemand(), 900);
        UNIT_ASSERT(m5.TryIncreaseUsage(50, false));
        auto [q5c, init5c] = scheduler->AddOrUpdateQuery("db1", "p1", 5, /* initialMemoryDemand = */ 150);
        UNIT_ASSERT_EQUAL(q5c, q5);
        UNIT_ASSERT_VALUES_EQUAL(q5->MemoryDemand.load(), 450);
        scheduler->UpdateFairShare();
        UNIT_ASSERT_VALUES_EQUAL(scheduler->GetTotalMemoryDemand(), 1'050);
        init5c.reset();
        UNIT_ASSERT_VALUES_EQUAL(q5->MemoryDemand.load(), 300);

        m5.DecreaseUsage(50);
        m5.DecreaseDemand(300);
        UNIT_ASSERT(scheduler->RemoveQuery(5, /* isForceRemove = */ true));

        UNIT_ASSERT(scheduler->RemoveQuery(3));
        m1.DecreaseUsage(200);
        m1.DecreaseDemand(600);
        scheduler->UpdateFairShare();
        UNIT_ASSERT_VALUES_EQUAL(scheduler->GetTotalMemoryDemand(), 0);
    }

    Y_UNIT_TEST(MemoryPoolGetsReadQueryWithConfig) {
        /*
            Scenario:
            - The pool created for the memory accounting has no read query - the reads aren't scheduled
            - Once the pool is configured, it gets the read query
        */
        auto scheduler = MakeScheduler(1'000);

        auto pool = scheduler->GetOrCreateMemoryPool("db1", "pool1");
        UNIT_ASSERT(!scheduler->GetReadQuery("db1", "pool1"));
        UNIT_ASSERT_VALUES_EQUAL(pool->ChildrenSize(), 0);

        scheduler->AddOrUpdatePool("db1", "pool1", {.MemoryLimit = 100});
        UNIT_ASSERT(scheduler->GetReadQuery("db1", "pool1"));
        UNIT_ASSERT_EQUAL(pool, scheduler->GetOrCreateMemoryPool("db1", "pool1"));
        UNIT_ASSERT_VALUES_EQUAL(pool->GetConfiguredAttributes().GetMemoryLimit(), 100);
    }

    Y_UNIT_TEST(ArbitraryDepthMemoryFairShareEnforcement) {
        /*
            Scenario:
            - Multi-level hierarchy: Root -> Database -> ParentPool -> {ChildPool1, ChildPool2} -> Query,
              plus a sibling TDefaultPool under the same Database.
            - MemoryFairShare is published onto TDatabase, every named pool level, and leaf query, while
              TDefaultPool stays Infinity() (skipping TDatabase) and TRoot holds the node total limit directly.
            - Unconditional overshoot in ChildPool1 reduces ParentPool headroom, so ChildPool2 is blocked
              by the intermediate ParentPool (with clean atomic rollback and matching GetAvailability)
              even when ChildPool2's own share and Root's total limit still have plenty of room.
            - Coexisting TDefaultPool usage in the same TDatabase is never double-subtracted on TDatabase.
        */
        auto counters = MakeIntrusive<NMonitoring::TDynamicCounters>();
        auto root = std::make_shared<NHdrf::NDynamic::TRoot>(counters);

        auto staticTree = std::make_shared<NHdrf::NStatic::TRoot>(12, 1'000);
        staticTree->MandatoryMemoryReservePercent = 20.0;
        auto& staticDb = staticTree->GetOrCreateDatabase("db1");
        auto& staticParent = staticDb.GetOrCreatePool("parent");
        staticParent.MemoryLimit = 500;
        staticParent.GetOrCreatePool("child1").MemoryLimit = 400;
        staticParent.GetOrCreatePool("child2").MemoryLimit = 400;
        root->SetStaticTree(staticTree);

        auto db = std::make_shared<NHdrf::NDynamic::TDatabase>("db1");
        auto defaultPool = std::make_shared<NHdrf::NDynamic::TDefaultPool>(NResourcePool::DEFAULT_POOL_ID, counters);
        auto parentPool = std::make_shared<NHdrf::NDynamic::TPool>("parent", counters);
        auto childPool1 = std::make_shared<NHdrf::NDynamic::TPool>("child1", counters);
        auto childPool2 = std::make_shared<NHdrf::NDynamic::TPool>("child2", counters);
        auto q1 = std::make_shared<NHdrf::NDynamic::TQuery>(1, &kDefaultDelayParams, false);
        auto q2 = std::make_shared<NHdrf::NDynamic::TQuery>(2, &kDefaultDelayParams, false);

        root->AddDatabase(db);
        db->AddPool(defaultPool);
        db->AddPool(parentPool);
        parentPool->AddPool(childPool1);
        parentPool->AddPool(childPool2);
        childPool1->AddQuery(q1);
        childPool2->AddQuery(q2);

        TSchedulableMemory m1(q1);
        TSchedulableMemory m2(q2);
        TSchedulableMemory mDefault(defaultPool);

        auto update = [&] {
            NHdrf::NSnapshot::TRootPtr snap(root->TakeSnapshot());
            snap->Update(root->GetSnapshot());
            root->SetSnapshot(snap);
        };

        // Default pool holds 300 bytes in db1; remaining node budget for named pools is 700,
        // and parentPool is capped at its configured 500 -> split 250 / 250 between child1 and child2.
        UNIT_ASSERT(mDefault.TryIncreaseUsage(300, false));
        m1.IncreaseDemand(250);
        m2.IncreaseDemand(250);
        update();

        UNIT_ASSERT_VALUES_EQUAL(root->MemoryFairShare.load(), 1'000);
        UNIT_ASSERT_VALUES_EQUAL(db->MemoryFairShare.load(), 700);
        UNIT_ASSERT_VALUES_EQUAL(defaultPool->MemoryFairShare.load(), NHdrf::Infinity());
        UNIT_ASSERT_VALUES_EQUAL(parentPool->MemoryFairShare.load(), 500);
        UNIT_ASSERT_VALUES_EQUAL(childPool1->MemoryFairShare.load(), 250);
        UNIT_ASSERT_VALUES_EQUAL(childPool2->MemoryFairShare.load(), 250);
        UNIT_ASSERT_VALUES_EQUAL(q1->MemoryFairShare.load(), 250);
        UNIT_ASSERT_VALUES_EQUAL(q2->MemoryFairShare.load(), 250);

        // Child1 fills its 250 share and overshoots unconditionally by 100 -> parentPool usage is 350/500.
        // Remaining reachable budget on parentPool for child2/q2 is 500 - 350 = 150 -> 80% elastic part is 120
        // (preserving 30 mandatory cushion inside the remaining 150), even though q2/childPool2 nominal share is 250.
        UNIT_ASSERT(m1.TryIncreaseUsage(250, false));
        m1.IncreaseUsage(100);
        UNIT_ASSERT_VALUES_EQUAL(parentPool->MemoryUsage.load(), 350);
        UNIT_ASSERT_VALUES_EQUAL(db->MemoryUsage.load(), 350); // named-pool usage only (defaultPool skips TDatabase)
        UNIT_ASSERT_VALUES_EQUAL(m2.GetAvailability(), 120);

        // Optional allocation past q2's compressed elastic limit (120) fails before touching ancestors.
        UNIT_ASSERT(!m2.TryIncreaseUsage(121, /* optional */ true));
        UNIT_ASSERT_VALUES_EQUAL(q2->MemoryUsage.load(), 0);
        UNIT_ASSERT_VALUES_EQUAL(childPool2->MemoryUsage.load(), 0);
        UNIT_ASSERT_VALUES_EQUAL(parentPool->MemoryUsage.load(), 350);
        UNIT_ASSERT_VALUES_EQUAL(db->MemoryUsage.load(), 350);
        UNIT_ASSERT_VALUES_EQUAL(root->MemoryUsage.load(), 650);

        // Optional up to 120 + mandatory 30 up to intermediate parentPool's limit (500) succeeds, then stops at 500.
        UNIT_ASSERT(m2.TryIncreaseUsage(120, /* optional */ true));
        UNIT_ASSERT(m2.TryIncreaseUsage(30, /* optional */ false));
        UNIT_ASSERT(!m2.TryIncreaseUsage(1, /* optional */ false));
        UNIT_ASSERT_VALUES_EQUAL(parentPool->MemoryUsage.load(), 500);
        UNIT_ASSERT_VALUES_EQUAL(db->MemoryUsage.load(), 500);
        UNIT_ASSERT_VALUES_EQUAL(root->MemoryUsage.load(), 800);

        // Default pool in the same db1 can still take the remaining 200 up to Root's 1000 (not blocked by db1).
        UNIT_ASSERT(mDefault.TryIncreaseUsage(200, false));
        UNIT_ASSERT(!mDefault.TryIncreaseUsage(1, false));
        UNIT_ASSERT_VALUES_EQUAL(root->MemoryUsage.load(), 1'000);

        // Lowering TotalMemoryLimit via SetStaticTree takes effect immediately without UpdateFairShare().
        auto tighterTree = std::make_shared<NHdrf::NStatic::TRoot>(12, 900);
        tighterTree->MandatoryMemoryReservePercent = 20.0;
        root->SetStaticTree(tighterTree);
        UNIT_ASSERT_VALUES_EQUAL(ui64(root->MemoryFairShare), 900);
        UNIT_ASSERT_VALUES_EQUAL(mDefault.GetAvailability(), -180); // 80% of (900 - 500) = 320; 320 - 500 = -180

        mDefault.DecreaseUsage(500);
        m2.DecreaseUsage(120);
        m2.DecreaseUsage(30);
        m1.DecreaseUsage(350);
        m1.DecreaseDemand(250);
        m2.DecreaseDemand(250);
        UNIT_ASSERT_VALUES_EQUAL(root->MemoryUsage.load(), 0);
    }

    Y_UNIT_TEST(TargetedPressureAndCompressedSubtreeOvershootCushion) {
        /*
            Scenario:
            - Cross-pool and same-pool peers using 100% of their own mandatory share (pushing pool or root
              above 80%) do NOT reduce a compliant query's availability or block its optional allocations.
            - When a neighbor overshoots its share unconditionally (e.g. 750 / 500 on a 1000 node, leaving 250
              physical bytes for a sibling pool with 5 child queries of 100 share each), the compressed pool
              (250 reachable < 500 nominal) caps aggregate optional allocations in that pool at 80% * 250 = 200,
              so all 5 optional consumers combined stop at 200 and preserve the 50 mandatory cushion without drift.
        */
        auto scheduler = MakeScheduler(1'000);
        scheduler->SetMandatoryMemoryReserve(20.0);
        scheduler->AddOrUpdatePool("db1", "pA", {.Weight = 1.0, .MemoryLimit = 1'000});
        scheduler->AddOrUpdatePool("db1", "pB", {.Weight = 1.0, .MemoryLimit = 1'000});

        // 1. Same-pool & cross-pool isolation when mandatory peers use 100% of their share.
        auto qNoble = scheduler->AddOrUpdateQuery("db1", "pA", 1);
        auto qPeerSamePool = scheduler->AddOrUpdateQuery("db1", "pA", 2);
        auto qPeerOtherPool = scheduler->AddOrUpdateQuery("db1", "pB", 3);
        TSchedulableMemory mNoble(qNoble);
        TSchedulableMemory mPeerSame(qPeerSamePool);
        TSchedulableMemory mPeerOther(qPeerOtherPool);

        mNoble.IncreaseDemand(250);
        mPeerSame.IncreaseDemand(250);
        mPeerOther.IncreaseDemand(500);
        scheduler->UpdateFairShare();

        // Mandatory peers use 100% of their shares (250 + 500 = 750; with qNoble's 190 -> 940 > 800 on Root,
        // and 440 > 400 = 80% of pA!). qNoble (share 250 -> elastic 200) stays completely isolated.
        UNIT_ASSERT(mPeerSame.TryIncreaseUsage(250, /* optional */ false));
        UNIT_ASSERT(mPeerOther.TryIncreaseUsage(500, /* optional */ false));
        UNIT_ASSERT_VALUES_EQUAL(mPeerSame.GetAvailability(), -50);
        UNIT_ASSERT_VALUES_EQUAL(mPeerOther.GetAvailability(), -100);
        UNIT_ASSERT_VALUES_EQUAL(mNoble.GetAvailability(), 200);
        UNIT_ASSERT(mNoble.TryIncreaseUsage(200, /* optional */ true));
        UNIT_ASSERT_VALUES_EQUAL(mNoble.GetAvailability(), 0);
        UNIT_ASSERT(!mNoble.TryIncreaseUsage(1, /* optional */ true));

        mNoble.DecreaseUsage(200);
        mPeerSame.DecreaseUsage(250);
        mNoble.DecreaseDemand(250);
        mPeerSame.DecreaseDemand(250);
        UNIT_ASSERT(scheduler->RemoveQuery(1));
        UNIT_ASSERT(scheduler->RemoveQuery(2));

        // 2. Non-preemptible cross-pool overshoot in pB (750 / 500 share -> 250 left on Root) with 5 queries in pA (100 share each).
        mPeerOther.IncreaseUsage(250); // pB now holds 750
        std::vector<NHdrf::NDynamic::TQueryPtr> queries;
        std::vector<std::unique_ptr<TSchedulableMemory>> memories;
        for (ui64 i = 0; i < 5; ++i) {
            queries.push_back(scheduler->AddOrUpdateQuery("db1", "pA", 10 + i));
            memories.push_back(std::make_unique<TSchedulableMemory>(queries.back()));
            memories.back()->IncreaseDemand(100);
        }
        scheduler->UpdateFairShare();

        // Each of the 5 queries has leaf elastic share 80 (80% of 100), while compressed pA (250 reachable < 500)
        // caps pA's aggregate elastic budget at 80% * 250 = 200 regardless of whether queries allocate evenly or greedily.
        for (size_t i = 0; i < memories.size(); ++i) {
            UNIT_ASSERT_VALUES_EQUAL(memories[i]->GetAvailability(), Min<i64>(80, 200 - i * 40));
            UNIT_ASSERT(memories[i]->TryIncreaseUsage(40, /* optional */ true));
        }
        for (auto& mem : memories) {
            UNIT_ASSERT_VALUES_EQUAL(mem->GetAvailability(), 0);
            UNIT_ASSERT(!mem->TryIncreaseUsage(1, /* optional */ true));
        }
        // Total usage is 750 + 5 * 40 = 950 -> exact 50 mandatory cushion remains on Root!
        UNIT_ASSERT_VALUES_EQUAL(scheduler->GetTotalMemoryUsage(), 950);
        UNIT_ASSERT(memories[0]->TryIncreaseUsage(50, /* optional */ false));
        UNIT_ASSERT(!memories[1]->TryIncreaseUsage(1, /* optional */ false));

        memories[0]->DecreaseUsage(50);
        for (auto& mem : memories) {
            mem->DecreaseUsage(40);
            mem->DecreaseDemand(100);
        }
        for (ui64 i = 0; i < 5; ++i) {
            UNIT_ASSERT(scheduler->RemoveQuery(10 + i));
        }
        mPeerOther.DecreaseUsage(750);
        mPeerOther.DecreaseDemand(500);
        UNIT_ASSERT(scheduler->RemoveQuery(3));

        // 3. Intra-pool overshoot: q1 overshoots to 350 inside a 500-limit pool (target shares 250 / 250);
        //    compressed parent check caps q2's optional growth at 80% * (500 - 350) = 120 (preserving 30
        //    mandatory cushion), and releasing q1's overshoot restores q2's full 200 elastic availability
        //    immediately without waiting for UpdateFairShare().
        scheduler->AddOrUpdatePool("db1", "pA", {.Weight = 1.0, .MemoryLimit = 500});
        auto qIntra1 = scheduler->AddOrUpdateQuery("db1", "pA", 21);
        auto qIntra2 = scheduler->AddOrUpdateQuery("db1", "pA", 22);
        TSchedulableMemory mIntra1(qIntra1);
        TSchedulableMemory mIntra2(qIntra2);
        mIntra1.IncreaseDemand(500);
        mIntra2.IncreaseDemand(500);
        mIntra1.IncreaseUsage(350);
        scheduler->UpdateFairShare();

        UNIT_ASSERT_VALUES_EQUAL(ui64(qIntra1->MemoryFairShare), 250);
        UNIT_ASSERT_VALUES_EQUAL(ui64(qIntra2->MemoryFairShare), 250);
        UNIT_ASSERT_VALUES_EQUAL(mIntra1.GetAvailability(), -150);
        UNIT_ASSERT_VALUES_EQUAL(mIntra2.GetAvailability(), 120);
        UNIT_ASSERT(!mIntra2.TryIncreaseUsage(121, /* optional */ true));
        UNIT_ASSERT(mIntra2.TryIncreaseUsage(120, /* optional */ true));
        UNIT_ASSERT(!mIntra2.TryIncreaseUsage(1, /* optional */ true));
        UNIT_ASSERT(mIntra2.TryIncreaseUsage(30, /* optional */ false));
        UNIT_ASSERT(!mIntra2.TryIncreaseUsage(1, /* optional */ false));

        mIntra2.DecreaseUsage(150);
        mIntra1.DecreaseUsage(100); // 350 -> 250 (no longer overshooting!)
        UNIT_ASSERT_VALUES_EQUAL(mIntra2.GetAvailability(), 200);
        mIntra1.DecreaseUsage(250);
        mIntra1.DecreaseDemand(500);
        mIntra2.DecreaseDemand(500);
    }

    Y_UNIT_TEST(ConcurrentDemandUpdatesNeverUnderflowOrDrift) {
        /*
            Scenario:
            - Multiple worker threads concurrently call IncreaseDemand/DecreaseDemand on the same query
              TSchedulableMemory and on separate TSchedulableMemory instances sharing a default pool leaf,
              while a reader thread polls GetTotalMemoryDemand() and UpdateFairShare().
            - Lock-free additive demand updates never cause transient underflow or drift, and leaving
              unreleased demand on destruction is cleaned up automatically.
        */
        constexpr ui64 kTotalMemoryLimit = 100'000;
        constexpr ui32 kWorkers = 8;
        constexpr ui32 kIterations = 5'000;
        constexpr ui64 kMaxStep = 1'000;
        constexpr ui64 kMaxPossibleDemand = kWorkers * kMaxStep * 2;

        auto scheduler = MakeScheduler(kTotalMemoryLimit);
        scheduler->AddOrUpdatePool("db1", "pool1", {.MemoryLimit = kTotalMemoryLimit});
        auto query = scheduler->AddOrUpdateQuery("db1", "pool1", 1);
        auto defaultPool = std::dynamic_pointer_cast<NHdrf::NDynamic::TDefaultPool>(
            scheduler->GetOrCreateMemoryPool("db1", ""));
        UNIT_ASSERT(defaultPool);
        scheduler->UpdateFairShare();

        TSchedulableMemory sharedQueryMemory(query);
        std::vector<std::unique_ptr<TSchedulableMemory>> defaultMemories;
        for (ui32 i = 0; i < kWorkers; ++i) {
            defaultMemories.push_back(std::make_unique<TSchedulableMemory>(defaultPool));
        }

        std::atomic<bool> done = false;
        std::atomic<bool> anomaly = false;
        std::thread reader([&] {
            while (!done.load(std::memory_order_relaxed)) {
                scheduler->UpdateFairShare();
                const ui64 total = scheduler->GetTotalMemoryDemand();
                const ui64 qDemand = query->MemoryDemand.load();
                const ui64 dDemand = defaultPool->MemoryDemand.load();
                if (total > kMaxPossibleDemand || qDemand > kMaxPossibleDemand || dDemand > kMaxPossibleDemand) {
                    anomaly = true;
                }
            }
        });

        std::vector<std::thread> workers;
        for (ui32 i = 0; i < kWorkers; ++i) {
            workers.emplace_back([&, i] {
                auto& defaultMem = *defaultMemories.at(i);
                for (ui32 j = 0; j < kIterations; ++j) {
                    const ui64 step = 1 + (i * 37 + j) % kMaxStep;
                    sharedQueryMemory.IncreaseDemand(step);
                    defaultMem.IncreaseDemand(step);
                    if (j % 64 == 0) {
                        sharedQueryMemory.IncreaseDemand(0);
                    }
                    defaultMem.DecreaseDemand(step);
                    sharedQueryMemory.DecreaseDemand(step);
                }
            });
        }
        for (auto& worker : workers) {
            worker.join();
        }
        done = true;
        reader.join();

        UNIT_ASSERT(!anomaly);
        scheduler->UpdateFairShare();
        UNIT_ASSERT_VALUES_EQUAL(query->MemoryDemand.load(), 0);
        UNIT_ASSERT_VALUES_EQUAL(defaultPool->MemoryDemand.load(), 0);
        UNIT_ASSERT_VALUES_EQUAL(scheduler->GetTotalMemoryDemand(), 0);

        // Unreleased demand on a destroyed consumer is subtracted cleanly from the leaf.
        {
            TSchedulableMemory transient(defaultPool);
            transient.IncreaseDemand(777);
            UNIT_ASSERT_VALUES_EQUAL(defaultPool->MemoryDemand.load(), 777);
            scheduler->UpdateFairShare();
            UNIT_ASSERT_VALUES_EQUAL(scheduler->GetTotalMemoryDemand(), 777);
        }
        scheduler->UpdateFairShare();
        UNIT_ASSERT_VALUES_EQUAL(defaultPool->MemoryDemand.load(), 0);
        UNIT_ASSERT_VALUES_EQUAL(scheduler->GetTotalMemoryDemand(), 0);
    }

    Y_UNIT_TEST(PendingOptionalDemandDrivesElasticGrowthWithoutLeaks) {
        /*
            Scenario:
            - Leaf demand fields live only on TQuery and TDefaultPool (not on intermediate TPool/TDatabase/TRoot).
            - Refused optional allocations publish unsatisfied PendingOptionalDemand idempotently per consumer
              and additively across independent consumers sharing a leaf, allowing UpdateFairShare() to shift
              share to a growing elastic query.
            - Mandatory partial frees do not clear PendingOptionalDemand, whereas explicit shrink
              (ClearPendingOptionalDemand), satisfying an optional request, draining all usage, or destroying
              the consumer clears PendingOptionalDemand without leaks.
        */
        static_assert(!std::is_base_of_v<NHdrf::NDynamic::TMemoryDemandLeaf, NHdrf::NDynamic::TPool>);
        static_assert(![]<class T = NHdrf::NDynamic::TPool> {
            return requires(T& pool) { pool.MemoryDemand; } || requires(T& pool) { pool.PendingOptionalDemand; };
        }());

        auto scheduler = MakeScheduler(1'000);
        scheduler->SetMandatoryMemoryReserve(20.0);
        scheduler->AddOrUpdatePool("db1", "pA", {.MemoryLimit = 1'000});
        scheduler->AddOrUpdatePool("db1", "pB", {.MemoryLimit = 1'000});

        auto q1 = scheduler->AddOrUpdateQuery("db1", "pA", 1);
        auto q2 = scheduler->AddOrUpdateQuery("db1", "pB", 2);
        TSchedulableMemory m1(q1);
        TSchedulableMemory m2(q2);

        m1.IncreaseDemand(100);
        m2.IncreaseDemand(100);
        scheduler->UpdateFairShare();
        UNIT_ASSERT_VALUES_EQUAL(q1->MemoryFairShare.load(), 500);
        UNIT_ASSERT_VALUES_EQUAL(m1.GetAvailability(), 400);
        UNIT_ASSERT_VALUES_EQUAL(q2->MemoryFairShare.load(), 500);
        UNIT_ASSERT_VALUES_EQUAL(m2.GetAvailability(), 400);

        UNIT_ASSERT(m1.TryIncreaseUsage(120, /* optional */ false));
        UNIT_ASSERT(m1.TryIncreaseUsage(280, /* optional */ true));
        UNIT_ASSERT_VALUES_EQUAL(q1->MemoryUsage.load(), 400);
        m1.DecreaseUsage(20);
        UNIT_ASSERT(m1.TryIncreaseUsage(20, /* optional */ true));

        // 1. Repeated refused optional requests set PendingOptionalDemand idempotently (no += accumulation).
        UNIT_ASSERT(!m1.TryIncreaseUsage(200, /* optional */ true));
        UNIT_ASSERT(!m1.TryIncreaseUsage(200, /* optional */ true));
        UNIT_ASSERT_VALUES_EQUAL(q1->PendingOptionalDemand.load(), 200);

        // Partial mandatory free does not wipe out pending optional demand.
        m1.DecreaseUsage(20);
        UNIT_ASSERT_VALUES_EQUAL(q1->PendingOptionalDemand.load(), 200);
        UNIT_ASSERT(m1.TryIncreaseUsage(20, /* optional */ false));

        m2.IncreaseDemand(100); // q2 raw demand becomes 200 -> pB inflated demand = 250
        scheduler->UpdateFairShare();
        // Raw query demands: q1 = MemoryUsage(400) + PendingOptionalDemand(200) = 600; q2 = 200 -> Total = 800.
        // Leaf-pool demands with 20% reserve: pA = 600 / 0.8 = 750, pB = 200 / 0.8 = 250 -> exact 750 / 250 split!
        UNIT_ASSERT_VALUES_EQUAL(scheduler->GetTotalMemoryDemand(), 800);
        UNIT_ASSERT_VALUES_EQUAL(q1->GetSnapshot()->MemoryDemand, 600);
        UNIT_ASSERT_VALUES_EQUAL(q1->MemoryFairShare.load(), 750);
        UNIT_ASSERT_VALUES_EQUAL(m1.GetAvailability(), 200);
        UNIT_ASSERT_VALUES_EQUAL(q2->MemoryFairShare.load(), 250);
        UNIT_ASSERT_VALUES_EQUAL(m2.GetAvailability(), 200);

        // 2. Once fair-share expands, optional grant succeeds and clears PendingOptionalDemand immediately.
        UNIT_ASSERT(m1.TryIncreaseUsage(200, /* optional */ true));
        UNIT_ASSERT_VALUES_EQUAL(q1->PendingOptionalDemand.load(), 0);
        scheduler->UpdateFairShare();
        UNIT_ASSERT_VALUES_EQUAL(scheduler->GetTotalMemoryDemand(), 800);

        // 3. Explicit optional shrink clears PendingOptionalDemand.
        UNIT_ASSERT(!m1.TryIncreaseUsage(50, /* optional */ true));
        UNIT_ASSERT_VALUES_EQUAL(q1->PendingOptionalDemand.load(), 50);
        m1.DecreaseUsage(100);
        m1.ClearPendingOptionalDemand();
        UNIT_ASSERT_VALUES_EQUAL(q1->PendingOptionalDemand.load(), 0);
        scheduler->UpdateFairShare();
        UNIT_ASSERT_VALUES_EQUAL(scheduler->GetTotalMemoryDemand(), 700);

        // 4. Multiple consumers sharing one leaf sum PendingOptionalDemand additively and clean up on destruction.
        {
            TSchedulableMemory transient1(q2); // elastic ceiling = 200
            TSchedulableMemory transient2(q2);
            UNIT_ASSERT(!transient1.TryIncreaseUsage(250, /* optional */ true));
            UNIT_ASSERT(!transient2.TryIncreaseUsage(300, /* optional */ true));
            UNIT_ASSERT_VALUES_EQUAL(q2->PendingOptionalDemand.load(), 550);
        }
        UNIT_ASSERT_VALUES_EQUAL(q2->PendingOptionalDemand.load(), 0);

        // 5. Draining all usage also clears PendingOptionalDemand.
        UNIT_ASSERT(!m1.TryIncreaseUsage(150, /* optional */ true));
        UNIT_ASSERT_VALUES_EQUAL(q1->PendingOptionalDemand.load(), 150);
        m1.DecreaseUsage(500);
        UNIT_ASSERT_VALUES_EQUAL(q1->PendingOptionalDemand.load(), 0);
        m1.DecreaseDemand(100);
        m2.DecreaseDemand(200);
        scheduler->UpdateFairShare();
        UNIT_ASSERT_VALUES_EQUAL(scheduler->GetTotalMemoryUsage(), 0);
        UNIT_ASSERT_VALUES_EQUAL(scheduler->GetTotalMemoryDemand(), 0);
    }

    Y_UNIT_TEST(LeafPoolMandatoryReserveIsolationAndDemandInflation) {
        /*
            Scenario:
            - Intermediate nodes (Root, Database) distribute full MemoryFairShare without cascading
              reserves; TSchedulableMemory derives the elastic ceiling directly from TRoot's
              MandatoryMemoryReservePercent.
            - Demand inflation protects both cross-pool and same-pool queries from the 0.8^n contraction
              spiral without inflating external GetTotalMemoryDemand().
            - Inside a leaf pool, MemoryFairShare is split fairly without overcommit (sum of children's
              MemoryFairShare equals the pool's MemoryFairShare), while each query's elastic ceiling
              leaves its own mandatory reserve headroom.
            - Runtime MandatoryMemoryReservePercent updates apply immediately without waiting for
              UpdateFairShare(), and small compressed budgets keep exact CalculateElasticMemoryShare
              precision.
        */
        auto scheduler = MakeScheduler(1'000);
        scheduler->SetMandatoryMemoryReserve(20.0);
        scheduler->AddOrUpdatePool("db1", "pA", {});
        scheduler->AddOrUpdatePool("db1", "pB", {});
        scheduler->AddOrUpdatePool("db1", "pIdle", {});
        UNIT_ASSERT(scheduler->GetReadQuery("db1", "pIdle"));

        UNIT_ASSERT_EXCEPTION(scheduler->SetMandatoryMemoryReserve(-1.0), yexception);
        UNIT_ASSERT_EXCEPTION(scheduler->SetMandatoryMemoryReserve(100.1), yexception);
        UNIT_ASSERT_EXCEPTION(scheduler->SetMandatoryMemoryReserve(std::numeric_limits<double>::quiet_NaN()), yexception);

        auto qA = scheduler->AddOrUpdateQuery("db1", "pA", 1);
        auto qB = scheduler->AddOrUpdateQuery("db1", "pB", 2);
        TSchedulableMemory mA(qA);
        TSchedulableMemory mB(qB);

        // 1. Cross-pool: qA wants 400 while qB wants 1000 -> pA inflates demand to 400 / 0.8 = 500 -> gets share=500, elastic=400.
        mA.IncreaseDemand(400);
        mB.IncreaseDemand(1'000);
        scheduler->UpdateFairShare();

        // External TotalMemoryDemand stays the uninflated sum of query demands (400 + 1000 = 1400).
        UNIT_ASSERT_VALUES_EQUAL(scheduler->GetTotalMemoryDemand(), 1'400);

        const auto dbSnap = scheduler->GetSnapshotDatabase("db1");
        UNIT_ASSERT_VALUES_EQUAL(dbSnap->MemoryFairShare, 1'000);

        const auto pASnap = scheduler->GetSnapshotPool("db1", "pA");
        const auto pBSnap = scheduler->GetSnapshotPool("db1", "pB");
        const auto pIdleSnap = scheduler->GetSnapshotPool("db1", "pIdle");
        UNIT_ASSERT_VALUES_EQUAL(pASnap->MemoryDemand, 400);
        UNIT_ASSERT_VALUES_EQUAL(pASnap->MemoryFairShare, 500);
        UNIT_ASSERT_VALUES_EQUAL(pBSnap->MemoryFairShare, 500);

        UNIT_ASSERT_VALUES_EQUAL(qA->GetSnapshot()->MemoryDemand, 400);
        UNIT_ASSERT_VALUES_EQUAL(qA->GetSnapshot()->MemoryFairShare, 500);
        UNIT_ASSERT_VALUES_EQUAL(qA->MemoryFairShare.load(), 500);
        UNIT_ASSERT_VALUES_EQUAL(mA.GetAvailability(), 400);
        UNIT_ASSERT_VALUES_EQUAL(mB.GetAvailability(), 400);

        // Runtime reserve changes take effect immediately without UpdateFairShare().
        scheduler->SetMandatoryMemoryReserve(30.0);
        UNIT_ASSERT_VALUES_EQUAL(mA.GetAvailability(), 350);
        scheduler->SetMandatoryMemoryReserve(20.0);
        UNIT_ASSERT_VALUES_EQUAL(mA.GetAvailability(), 400);

        // 2. Idle pool cold-start: pIdle has 0 fair share, weighted MemoryStartShare = 1000 / 3 = 333, elastic = 266.
        UNIT_ASSERT_VALUES_EQUAL(pIdleSnap->MemoryFairShare, 0);
        UNIT_ASSERT_VALUES_EQUAL(pIdleSnap->MemoryStartShare, 333);

        auto qCold = scheduler->AddOrUpdateQuery("db1", "pIdle", 3);
        UNIT_ASSERT_VALUES_EQUAL(qCold->MemoryFairShare.load(), 333);
        UNIT_ASSERT_VALUES_EQUAL(TSchedulableMemory(qCold).GetAvailability(), 266);
        UNIT_ASSERT(scheduler->RemoveQuery(3));

        // 3. Small growing demand 28 in pA vs 1000 in pB -> ceil(28 / 0.8) = 35 -> pA gets share=35 (elastic=28); pB gets share=965 (elastic=772).
        mA.DecreaseDemand(372); // 400 -> 28
        scheduler->UpdateFairShare();
        UNIT_ASSERT_VALUES_EQUAL(scheduler->GetSnapshotPool("db1", "pA")->MemoryFairShare, 35);
        UNIT_ASSERT_VALUES_EQUAL(qA->MemoryFairShare.load(), 35);
        UNIT_ASSERT_VALUES_EQUAL(mA.GetAvailability(), 28);
        UNIT_ASSERT_VALUES_EQUAL(scheduler->GetSnapshotPool("db1", "pB")->MemoryFairShare, 965);
        UNIT_ASSERT_VALUES_EQUAL(mB.GetAvailability(), 772);

        // Compressed small reachable budget (3 bytes left on node) keeps exact CalculateElasticMemoryShare(3, 20.0) == 2.
        scheduler->SetTotalMemoryLimit(3);
        UNIT_ASSERT_VALUES_EQUAL(mA.GetAvailability(), 2);
        scheduler->SetTotalMemoryLimit(1'000);

        // 4. Constrained pool (400) on a large node (4000): share=400 splits fairly as 200 + 200 (no overcommit),
        //    each query getting elastic=160 + 40 mandatory cushion, and same-pool inflation prevents 0.8^n contraction.
        mA.DecreaseDemand(28);
        mB.DecreaseDemand(1'000);
        UNIT_ASSERT(scheduler->RemoveQuery(1));
        UNIT_ASSERT(scheduler->RemoveQuery(2));

        scheduler->SetTotalMemoryLimit(4'000);
        scheduler->SetMandatoryMemoryReserve(20.0);
        scheduler->AddOrUpdatePool("db1", "pSmall", {.MemoryLimit = 400});
        auto qS1 = scheduler->AddOrUpdateQuery("db1", "pSmall", 10);
        auto qS2 = scheduler->AddOrUpdateQuery("db1", "pSmall", 11);
        scheduler->UpdateFairShare();

        const auto pSmallSnap = scheduler->GetSnapshotPool("db1", "pSmall");
        TSchedulableMemory mS1(qS1);
        TSchedulableMemory mS2(qS2);
        UNIT_ASSERT_VALUES_EQUAL(pSmallSnap->MemoryFairShare, 400);
        UNIT_ASSERT_VALUES_EQUAL(qS1->MemoryFairShare.load(), 200);
        UNIT_ASSERT_VALUES_EQUAL(mS1.GetAvailability(), 160);
        UNIT_ASSERT_VALUES_EQUAL(qS2->MemoryFairShare.load(), 200);
        UNIT_ASSERT_VALUES_EQUAL(mS2.GetAvailability(), 160);

        mS1.IncreaseDemand(160);
        mS2.IncreaseDemand(400);
        scheduler->UpdateFairShare();
        UNIT_ASSERT_VALUES_EQUAL(qS1->MemoryFairShare.load(), 200);
        UNIT_ASSERT_VALUES_EQUAL(mS1.GetAvailability(), 160);
        UNIT_ASSERT_VALUES_EQUAL(qS2->MemoryFairShare.load(), 200);
        UNIT_ASSERT_VALUES_EQUAL(mS2.GetAvailability(), 160);
        mS1.DecreaseDemand(160);
        mS2.DecreaseDemand(400);

        // 5. Default pool queries stay unbounded at the leaf while TRoot enforces node-level 4000 (elastic=3200).
        auto defaultPool = scheduler->GetOrCreateMemoryPool("db1", "");
        auto* root = defaultPool->GetParent()->GetParent();
        UNIT_ASSERT_VALUES_EQUAL(ui64(root->MemoryFairShare), 4'000);
        auto qDef = scheduler->AddOrUpdateQuery("db1", NResourcePool::DEFAULT_POOL_ID, 12);
        scheduler->UpdateFairShare();
        UNIT_ASSERT_VALUES_EQUAL(ui64(qDef->MemoryFairShare), NHdrf::Infinity());
        UNIT_ASSERT_VALUES_EQUAL(TSchedulableMemory(qDef).GetAvailability(), 3'200);
    }

    Y_UNIT_TEST(DefaultPoolIsolationAndUninflatedPoolDemandCounters) {
        /*
            Scenario:
            - A compliant named pool using its mandatory share does not trigger false negative availability
              on default-pool queries when total node usage crosses 80% of TotalMemoryLimit.
            - Pool snapshot MemoryDemand and exported Counters->MemoryDemand report true uninflated demand
              even under high MandatoryMemoryReservePercent, while fair-share distribution still inflates
              budget so the configured elastic share covers declared demand.
        */
        auto counters = MakeIntrusive<NMonitoring::TDynamicCounters>();
        auto scheduler = std::make_shared<TComputeScheduler>(counters, TOptions{.DelayParams = kDefaultDelayParams});
        scheduler->SetTotalCpuLimit(12);
        scheduler->SetTotalMemoryLimit(1'000);
        scheduler->SetMandatoryMemoryReserve(20.0);
        scheduler->AddOrUpdatePool("db1", "pNamed", {.MemoryLimit = 500});
        scheduler->AddOrUpdatePool("db1", "pHeavy", {.MemoryLimit = 1'000});

        auto qNamed = scheduler->AddOrUpdateQuery("db1", "pNamed", 1);
        auto qDef = scheduler->AddOrUpdateQuery("db1", NResourcePool::DEFAULT_POOL_ID, 2);
        TSchedulableMemory mNamed(qNamed);
        TSchedulableMemory mDef(qDef);
        mNamed.IncreaseDemand(500);
        scheduler->UpdateFairShare();

        // qDef holds 350 optional; pNamed then takes its full 500 mandatory share -> total usage 850 > 800,
        // yet default's reachable budget is 1000 - 500 = 500 (elastic 400), so qDef still has +50 headroom!
        UNIT_ASSERT(mDef.TryIncreaseUsage(350, /* optional */ true));
        UNIT_ASSERT(mNamed.TryIncreaseUsage(500, /* optional */ false));
        UNIT_ASSERT_VALUES_EQUAL(scheduler->GetTotalMemoryUsage(), 850);
        UNIT_ASSERT_VALUES_EQUAL(mDef.GetAvailability(), 50);
        UNIT_ASSERT(mDef.TryIncreaseUsage(50, /* optional */ true));
        UNIT_ASSERT(!mDef.TryIncreaseUsage(1, /* optional */ true));

        mDef.DecreaseUsage(400);
        mNamed.DecreaseUsage(500);
        mNamed.DecreaseDemand(500);

        // With 75% mandatory reserve (25% elastic), demand 100 inflates 4x to 400 so elastic availability
        // equals the full 100 demand, while pNamed->MemoryDemand and Counters->MemoryDemand stay at 100.
        scheduler->SetMandatoryMemoryReserve(75.0);
        auto qHeavy = scheduler->AddOrUpdateQuery("db1", "pHeavy", 3);
        TSchedulableMemory mHeavy(qHeavy);
        mNamed.IncreaseDemand(100);
        mHeavy.IncreaseDemand(1'000);
        scheduler->UpdateFairShare();
        Sleep(TDuration::MicroSeconds(50));
        scheduler->UpdateFairShare();

        const auto pNamedSnap = scheduler->GetSnapshotPool("db1", "pNamed");
        const auto pHeavySnap = scheduler->GetSnapshotPool("db1", "pHeavy");
        UNIT_ASSERT_VALUES_EQUAL(pNamedSnap->MemoryDemand, 100);
        UNIT_ASSERT_VALUES_EQUAL(pNamedSnap->MemoryFairShare, 400);
        UNIT_ASSERT_VALUES_EQUAL(pHeavySnap->MemoryFairShare, 600);
        UNIT_ASSERT_VALUES_EQUAL(
            counters->GetSubgroup("schedulerPool", "pNamed")->GetCounter("MemoryDemand", false)->Val(),
            100);
        UNIT_ASSERT_VALUES_EQUAL(mNamed.GetAvailability(), 100);
        UNIT_ASSERT_VALUES_EQUAL(mHeavy.GetAvailability(), 150);

        mNamed.DecreaseDemand(100);
        mHeavy.DecreaseDemand(1'000);
    }

    Y_UNIT_TEST(EmptyCoordinatorsDoNotStealHeadroomAndActivePoolColdStartsFairly) {
        /*
            Scenario:
            - Empty TKqpExecuter coordinator registrations (MemoryDemand == 0, MemoryUsage == 0) in a
              sibling pool or in the same pool do not mark HasActiveMemoryConsumer, so active consumers
              keep 100% of Pass-2 headroom while empty coordinators still receive MemoryStartShare.
            - Newcomers arriving mid-tick into an already active pool receive CalculateColdStartShare
              (poolShare / (K + 1)) via CreateSnapshot instead of 100% of the loaded pool.
        */
        auto scheduler = MakeScheduler(1'000);
        scheduler->SetMandatoryMemoryReserve(20.0);
        scheduler->AddOrUpdatePool("db1", "pActive", {});
        scheduler->AddOrUpdatePool("db1", "pCoord", {});

        auto qActive = scheduler->AddOrUpdateQuery("db1", "pActive", 1);
        auto qCoord = scheduler->AddOrUpdateQuery("db1", "pCoord", 2);
        auto qSamePoolCoord = scheduler->AddOrUpdateQuery("db1", "pActive", 3);
        TSchedulableMemory mActive(qActive);
        mActive.IncreaseDemand(100);
        scheduler->UpdateFairShare();

        // 1. Neither pCoord nor qSamePoolCoord steals Pass-2 headroom from qActive, while both still get
        //    weighted cold-start shares (1000 / 2 = 500) published to their dynamic queries.
        const auto pActiveSnap = scheduler->GetSnapshotPool("db1", "pActive");
        const auto pCoordSnap = scheduler->GetSnapshotPool("db1", "pCoord");
        UNIT_ASSERT_VALUES_EQUAL(pActiveSnap->MemoryFairShare, 1'000);
        UNIT_ASSERT_VALUES_EQUAL(pCoordSnap->MemoryFairShare, 0);
        UNIT_ASSERT_VALUES_EQUAL(pCoordSnap->MemoryStartShare, 500);

        UNIT_ASSERT_VALUES_EQUAL(qActive->GetSnapshot()->MemoryFairShare, 1'000);
        UNIT_ASSERT_VALUES_EQUAL(ui64(qActive->MemoryFairShare), 1'000);
        UNIT_ASSERT_VALUES_EQUAL(mActive.GetAvailability(), 800);

        UNIT_ASSERT_VALUES_EQUAL(qSamePoolCoord->GetSnapshot()->MemoryFairShare, 0);
        UNIT_ASSERT_VALUES_EQUAL(qSamePoolCoord->GetSnapshot()->MemoryStartShare, 500);
        UNIT_ASSERT_VALUES_EQUAL(ui64(qSamePoolCoord->MemoryFairShare), 500);
        UNIT_ASSERT_VALUES_EQUAL(TSchedulableMemory(qSamePoolCoord).GetAvailability(), 400);

        UNIT_ASSERT_VALUES_EQUAL(qCoord->GetSnapshot()->MemoryFairShare, 0);
        UNIT_ASSERT_VALUES_EQUAL(qCoord->GetSnapshot()->MemoryStartShare, 500);
        UNIT_ASSERT_VALUES_EQUAL(ui64(qCoord->MemoryFairShare), 500);
        UNIT_ASSERT_VALUES_EQUAL(TSchedulableMemory(qCoord).GetAvailability(), 400);

        UNIT_ASSERT(scheduler->RemoveQuery(2));
        UNIT_ASSERT(scheduler->RemoveQuery(3));
        scheduler->UpdateFairShare();

        // 2. Sequential mid-tick newcomers in active pActive (1 active consumer qActive) get 1000/2 = 500
        //    and then 1000/3 = 333 via CreateSnapshot instead of 1000.
        auto [qNew1, init1] = scheduler->AddOrUpdateQuery("db1", "pActive", 10, 100);
        UNIT_ASSERT_VALUES_EQUAL(ui64(qNew1->MemoryFairShare), 500);
        UNIT_ASSERT_VALUES_EQUAL(TSchedulableMemory(qNew1).GetAvailability(), 400);

        auto [qNew2, init2] = scheduler->AddOrUpdateQuery("db1", "pActive", 11, 100);
        UNIT_ASSERT_VALUES_EQUAL(ui64(qNew2->MemoryFairShare), 333);
        UNIT_ASSERT_VALUES_EQUAL(TSchedulableMemory(qNew2).GetAvailability(), 266);

        init1.reset();
        init2.reset();
        mActive.DecreaseDemand(100);
    }

    Y_UNIT_TEST(AtomicStartupDemandTransferClosingPoolInflationAndIntraQueryTaskRotation) {
        /*
            Regressions for external review P2.1, P2.2, P2.3:
            - P2.1: AcquireDemand transfers published startup demand across batch tasks without a
              transient 1.5x/2x spike while initialMemory is still alive.
            - P2.2: Closing queries reserve only their held MemoryUsage without mandatory-reserve
              inflation, so a pool holding only a closing query at 400 MiB leaves 600 MiB (not 500 MiB)
              to an active sibling pool under 20% mandatory reserve.
            - P2.3: TQuery::ResumeTasks rotates across throttled tasks of the same query when multiple
              CPU slots are released before wakeup events are delivered.
        */
        auto scheduler = MakeScheduler(1'000);
        scheduler->SetTotalCpuLimit(2);
        scheduler->SetMandatoryMemoryReserve(20.0);
        scheduler->AddOrUpdatePool("db1", "pA", {});
        scheduler->AddOrUpdatePool("db1", "pB", {});

        // 1. P2.1: Multi-task batch demand transfer keeps leaf demand flat at 60 during handoff.
        {
            auto [qBatch, initBatch] = scheduler->AddOrUpdateQuery("db1", "pA", 1, /* initialMemoryDemand = */ 60);
            TSchedulableMemory working(qBatch);
            UNIT_ASSERT_VALUES_EQUAL(ui64(qBatch->MemoryDemand), 60);

            working.AcquireDemand(30, initBatch.get());
            UNIT_ASSERT_VALUES_EQUAL(ui64(qBatch->MemoryDemand), 60);

            working.AcquireDemand(40, initBatch.get()); // 30 transferred + 10 deficit added
            UNIT_ASSERT_VALUES_EQUAL(ui64(qBatch->MemoryDemand), 70);

            initBatch.reset();
            UNIT_ASSERT_VALUES_EQUAL(ui64(qBatch->MemoryDemand), 70);
            working.DecreaseDemand(70);
            UNIT_ASSERT(scheduler->RemoveQuery(1));
        }

        // 2. P2.2: Closing query holding 400 in pA vs active query demanding 1000 in pB (20% reserve).
        {
            auto qClosing = scheduler->AddOrUpdateQuery("db1", "pA", 2);
            auto qPeer = scheduler->AddOrUpdateQuery("db1", "pB", 3);
            auto mClosing = std::make_unique<TSchedulableMemory>(qClosing);
            TSchedulableMemory mPeer(qPeer);

            scheduler->UpdateFairShare();
            UNIT_ASSERT(mClosing->TryIncreaseUsage(400, /* optional = */ false));
            mPeer.IncreaseDemand(1'000);
            UNIT_ASSERT(scheduler->RemoveQuery(2));
            UNIT_ASSERT(qClosing->IsClosing());

            scheduler->UpdateFairShare();
            const auto pASnap = scheduler->GetSnapshotPool("db1", "pA");
            const auto pBSnap = scheduler->GetSnapshotPool("db1", "pB");
            UNIT_ASSERT_VALUES_EQUAL(pASnap->MemoryDemand, 400);
            UNIT_ASSERT_VALUES_EQUAL(pASnap->MemoryFairShare, 400);
            UNIT_ASSERT_VALUES_EQUAL(pBSnap->MemoryFairShare, 600);
            UNIT_ASSERT_VALUES_EQUAL(ui64(qClosing->MemoryFairShare), 400);
            UNIT_ASSERT_VALUES_EQUAL(ui64(qPeer->MemoryFairShare), 600);

            // Adding an active query in pA wanting 80 inflates only the active 80 (-> 100), so pA gets 400 + 100 = 500.
            auto qLiveA = scheduler->AddOrUpdateQuery("db1", "pA", 4);
            TSchedulableMemory mLiveA(qLiveA);
            mLiveA.IncreaseDemand(80);
            scheduler->UpdateFairShare();
            UNIT_ASSERT_VALUES_EQUAL(scheduler->GetSnapshotPool("db1", "pA")->MemoryFairShare, 500);
            UNIT_ASSERT_VALUES_EQUAL(scheduler->GetSnapshotPool("db1", "pB")->MemoryFairShare, 500);
            UNIT_ASSERT_VALUES_EQUAL(ui64(qClosing->MemoryFairShare), 400);
            UNIT_ASSERT_VALUES_EQUAL(ui64(qLiveA->MemoryFairShare), 100);
            UNIT_ASSERT_VALUES_EQUAL(mLiveA.GetAvailability(), 80);

            mLiveA.DecreaseDemand(80);
            UNIT_ASSERT(scheduler->RemoveQuery(4));
            mClosing->DecreaseUsage(400);
            mClosing.reset();
            mPeer.DecreaseDemand(1'000);
            UNIT_ASSERT(scheduler->RemoveQuery(3));
            scheduler->UpdateFairShare();
        }

        // 3. P2.3: Intra-query task rotation when two running tasks release CPU before wakeup delivery.
        {
            auto qCpu = scheduler->AddOrUpdateQuery("db1", "pA", 5);
            TSchedulableBase running1({.Query = qCpu, .IsSchedulable = true});
            TSchedulableBase running2({.Query = qCpu, .IsSchedulable = true});
            TSchedulableBase waiting1({.Query = qCpu, .IsSchedulable = true});
            TSchedulableBase waiting2({.Query = qCpu, .IsSchedulable = true});
            std::vector<ui32> wakeups;
            waiting1.RegisterForResume([&] { wakeups.push_back(1); });
            waiting2.RegisterForResume([&] { wakeups.push_back(2); });
            scheduler->UpdateFairShare();

            const auto now = TMonotonic::Now();
            UNIT_ASSERT(!running1.TryStartExecution(now));
            UNIT_ASSERT(!running2.TryStartExecution(now));
            UNIT_ASSERT(waiting1.TryStartExecution(now));
            UNIT_ASSERT(waiting2.TryStartExecution(now));

            running1.StopExecution();
            running2.StopExecution();
            UNIT_ASSERT_VALUES_EQUAL(wakeups, (std::vector<ui32>{1, 2}));

            waiting1.StopExecution();
            waiting2.StopExecution();
            UNIT_ASSERT(scheduler->RemoveQuery(5));
        }
    }

}

} // namespace NKikimr::NKqp::NScheduler
