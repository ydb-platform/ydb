#include <consumer_collection.h>
#include <library/cpp/testing/unittest/registar.h>
#include <library/cpp/testing/unittest/tests_data.h>
#include <memory_controller.h>
#include <memory_controller_config.h>
#include <ydb/core/control/lib/immediate_control_board_impl.h>
#include <ydb/core/base/counters.h>
#include <ydb/core/cms/console/console.h>
#include <ydb/core/control/lib/immediate_control_board_impl.h>
#include <ydb/core/tablet/resource_broker.h>
#include <ydb/core/testlib/actors/wait_events.h>
#include <ydb/core/testlib/basics/appdata.h>
#include <ydb/core/testlib/basics/runtime.h>
#include <ydb/core/tablet_flat/flat_sausage_packet.h>
#include <ydb/core/tablet_flat/flat_sausage_record.h>
#include <ydb/core/tablet_flat/shared_cache_counters.h>
#include <ydb/core/tablet_flat/shared_cache_events.h>
#include <ydb/core/tablet_flat/shared_sausagecache.h>
#include <ydb/core/tx/datashard/ut_common/datashard_ut_common.h>
#include <ydb/core/tx/columnshard/blob_cache.h>
#include <ydb/core/tx/columnshard/blobs_action/counters/storage.h>
#include <ydb/core/tx/columnshard/common/limits.h>
#include <ydb/core/tx/columnshard/engines/storage/optimizer/abstract/optimizer.h>
#include <ydb/core/tx/general_cache/service/service.h>
#include <ydb/core/tx/limiter/grouped_memory/usage/service.h>
#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/testlib/test_runtime.h>
#include <library/cpp/malloc/api/malloc.h>
#include <util/generic/scope.h>

#include <limits>

#ifdef _linux_
#include <sys/resource.h>
#endif

namespace NKikimr::NMemory {

using namespace Tests;
using namespace NSharedCache;

namespace {

void UpsertRows(TServer::TPtr server, TActorId sender, ui32 keyFrom = 0, ui32 keyTo = 2000) {
    TString query = "UPSERT INTO `/Root/table-1` (key, value) VALUES ";
    for (auto key : xrange(keyFrom, keyTo)) {
        if (key != keyFrom)
            query += ", ";
        query += "(" + ToString(key) + ", " + ToString(key) + ") ";
    }
    ExecSQL(server, sender, query);
}

// Bare-runtime tests need a provider they can drive without a whole server
struct TFixedProcessMemoryInfoProvider : public IProcessMemoryInfoProvider {
    TProcessMemoryInfo Get() const override {
        auto sample = ProcessMemoryInfo;
        if (AfterSample) {
            AfterSample();
        }
        return sample;
    }

    std::function<void()> AfterSample;
    TProcessMemoryInfo ProcessMemoryInfo{0_MB, 0_MB, {}, {}, {}, {}, {}};
};

NKikimrConfig::TMemoryControllerConfig MakeBudgetConfig(ui64 hardLimit = 100_MB) {
    NKikimrConfig::TMemoryControllerConfig config;
    config.SetHardLimitBytes(hardLimit);
    config.SetTargetUtilizationBytes(hardLimit);
    config.SetSoftLimitBytes(hardLimit);
    config.SetMemTableMinBytes(0);
    config.SetMemTableMaxBytes(0);
    return config;
}

NKikimrConfig::TMemoryControllerConfig MakeCacheAndQueryConfig(ui64 cacheMin, ui64 cacheMax, ui64 queryLimit) {
    auto config = MakeBudgetConfig();
    config.SetSharedCacheMinBytes(cacheMin);
    config.SetSharedCacheMaxBytes(cacheMax);
    config.SetQueryExecutionLimitBytes(queryLimit);
    return config;
}

// A memory controller on a bare runtime, driven through the provider and edge actors
struct TControllerFixture {
    TTestBasicRuntime Runtime;
    TIntrusivePtr<TFixedProcessMemoryInfoProvider> Provider = MakeIntrusive<TFixedProcessMemoryInfoProvider>();
    TIntrusivePtr<::NMonitoring::TDynamicCounters> CountersRoot = MakeIntrusive<::NMonitoring::TDynamicCounters>();
    TIntrusivePtr<::NMonitoring::TDynamicCounters> Counters;
    TActorId MemoryController;

    explicit TControllerFixture(
        const NKikimrConfig::TMemoryControllerConfig& config,
        bool enablePeriodicTicks = true)
    {
        Runtime.Initialize(TAppPrepare().Unwrap());
        MemoryController = Runtime.Register(CreateMemoryController(
            TDuration::Seconds(1), TIntrusivePtr<IProcessMemoryInfoProvider>(Provider), config, TResourceBrokerConfig{}, CountersRoot));
        if (enablePeriodicTicks) {
            Runtime.EnableScheduleForActor(MemoryController);
        }
        NActors::TDispatchOptions bootstrapOptions;
        bootstrapOptions.FinalEvents.emplace_back(TEvents::TSystem::Bootstrap, 1);
        Runtime.DispatchEvents(bootstrapOptions);
        Counters = GetServiceCounters(CountersRoot, "utils")->GetSubgroup("component", "memory_controller");
    }

    i64 Counter(const TString& name, bool derivative = false) const {
        return Counters->GetCounter(name, derivative)->Val();
    }

    TIntrusivePtr<IMemoryConsumer> Register(TActorId registrant, EMemoryConsumerKind kind, bool demandOnly = false) {
        Runtime.Send(IEventHandle::Create(MemoryController, registrant, NActors::NewEvent<TEvConsumerRegister>(kind, 0, Max<ui64>(), demandOnly)));
        return Runtime.GrabEdgeEvent<TEvConsumerRegistered>(registrant)->Get()->Consumer;
    }

    TIntrusivePtr<IMemoryConsumer> RegisterMemTable(TActorId owner, ui32 table) {
        Runtime.Send(IEventHandle::Create(MemoryController, owner, NActors::NewEvent<TEvMemTableRegister>(table)));
        return Runtime.GrabEdgeEvent<TEvMemTableRegistered>(owner)->Get()->Consumer;
    }

    void Tick() {
        Runtime.SimulateSleep(TDuration::Seconds(2));
    }

    void RequestLimit(TActorId registrant, EMemoryConsumerKind kind, std::optional<ui64> desired) {
        Runtime.Send(new IEventHandle(MemoryController, registrant, new TEvConsumerDemand(kind, desired)));
    }
};

NKikimrConfig::TMemoryControllerConfig AllocatorPressureConfig() {
    NKikimrConfig::TMemoryControllerConfig config;
    config.SetHardLimitBytes(16_GB);
    config.SetSharedCacheMinBytes(8_GB);
    config.SetSharedCacheMaxBytes(8_GB);
    config.SetMemTableMinBytes(0);
    config.SetMemTableMaxBytes(0);
    return config;
}

class TWithMemoryControllerServer : public TServer {
public:
    TWithMemoryControllerServer(const TServerSettings& settings)
        : TServer(settings, false)
    {
        PreInitialize();
        Initialize();
    }

    void PrintCounters() const {
        Cerr << "SharedCache:" << Endl;
        Cerr << "    ActiveBytes = " << SharedPageCacheCounters->ActiveBytes->Val() << Endl;
        Cerr << "    PassiveBytes = " << SharedPageCacheCounters->PassiveBytes->Val() << Endl;
        Cerr << "    ConfigLimitBytes = " << SharedPageCacheCounters->ConfigLimitBytes->Val() << Endl;
        Cerr << "    MemLimitBytes = " << SharedPageCacheCounters->MemLimitBytes->Val() << Endl;
    }

private:
    void PreInitialize() {
        ProcessMemoryInfoProvider = MakeIntrusive<TFixedProcessMemoryInfoProvider>();
        ProcessMemoryInfo = &ProcessMemoryInfoProvider->ProcessMemoryInfo;

        // copy-paste from TMemoryControllerInitializer::InitializeServices
        NMemory::TResourceBrokerConfig resourceBrokerSelfConfig;
        const auto& resourceBrokerConfig = Settings->AppConfig->GetResourceBrokerConfig();
        if (resourceBrokerConfig.HasResourceLimit() && resourceBrokerConfig.GetResourceLimit().HasMemory()) {
            resourceBrokerSelfConfig.LimitBytes = resourceBrokerConfig.GetResourceLimit().GetMemory();
        }
        for (const auto& queue : resourceBrokerConfig.GetQueues()) {
            if (queue.HasLimit() && queue.GetLimit().HasMemory()) {
                resourceBrokerSelfConfig.QueueLimits[queue.GetName()] = queue.GetLimit().GetMemory();
            }
        }
        Cerr << "ResourceBrokerSelfConfig: " << resourceBrokerSelfConfig.ToString() << Endl;

        for (ui32 nodeIndex = 0; nodeIndex < Runtime->GetNodeCount(); ++nodeIndex) {
            Runtime->AddLocalService(MakeMemoryControllerId(nodeIndex),
                TActorSetupCmd(
                    CreateMemoryController(TDuration::Seconds(1), (TIntrusivePtr<IProcessMemoryInfoProvider>)ProcessMemoryInfoProvider,
                        Settings->AppConfig->GetMemoryControllerConfig(), resourceBrokerSelfConfig,
                        Runtime->GetDynamicCounters()),
                    TMailboxType::ReadAsFilled,
                    0),
                nodeIndex);
        }

        SharedPageCacheCounters = MakeHolder<TSharedPageCacheCounters>(GetServiceCounters(Runtime->GetDynamicCounters(), "tablets")->GetSubgroup("type", "S_CACHE"));
        MemoryControllerCounters = GetServiceCounters(Runtime->GetDynamicCounters(), "utils")->GetSubgroup("component", "memory_controller");

        Runtime->SetLogPriority(NKikimrServices::MEMORY_CONTROLLER, NLog::PRI_TRACE);
        Runtime->SetLogPriority(NKikimrServices::TABLET_SAUSAGECACHE, NLog::PRI_TRACE);
        Runtime->SetLogPriority(NKikimrServices::RESOURCE_BROKER, NLog::PRI_TRACE);
    }

private:
    TIntrusivePtr<TFixedProcessMemoryInfoProvider> ProcessMemoryInfoProvider;

public:
    THolder<TSharedPageCacheCounters> SharedPageCacheCounters;
    TIntrusivePtr<::NMonitoring::TDynamicCounters> MemoryControllerCounters;
    TProcessMemoryInfo* ProcessMemoryInfo;
};

// Objects carry a byte size so the real cache can be exercised without large allocations.
struct TStartupCachePolicy {
    using TAddress = ui64;
    using TObject = ui64;
    using TSourceId = ui64;
    using EConsumer = NOlap::NBlobOperations::EConsumer;

    struct TSizeCalcer {
        size_t operator()(ui64 bytes) const { return bytes; }
    };

    static TSourceId GetSourceId(TAddress) { return 0; }
    static TString GetCacheName() { return "startup_test"; }
    static EMemoryConsumerKind GetConsumerKind() { return EMemoryConsumerKind::ColumnTablesDataAccessorCache; }
    static std::shared_ptr<NGeneralCache::NSource::IObjectsProcessor<TStartupCachePolicy>> BuildObjectsProcessor(TActorId) {
        return nullptr; // The test injects source results directly.
    }
};

// A killable registrant for the death-detection test; edge actors never die
class TStubRegistrant : public TActorBootstrapped<TStubRegistrant> {
public:
    TStubRegistrant(TActorId controller, EMemoryConsumerKind kind, TIntrusivePtr<IMemoryConsumer>* out)
        : Controller(controller)
        , Kind(kind)
        , Out(out)
    {
    }

    void Bootstrap() {
        Become(&TThis::StateWork);
        Send(Controller, NActors::NewEvent<TEvConsumerRegister>(Kind));
    }

    STFUNC(StateWork) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvConsumerRegistered, Handle);
            cFunc(TEvents::TEvPoison::EventType, PassAway);
        }
    }

private:
    void Handle(TEvConsumerRegistered::TPtr& ev) {
        *Out = ev->Get()->Consumer;
    }

private:
    const TActorId Controller;
    const EMemoryConsumerKind Kind;
    TIntrusivePtr<IMemoryConsumer>* const Out;
};

}

Y_UNIT_TEST_SUITE(TMemoryController) {

Y_UNIT_TEST(GeneralCacheReceivesFirstReductionWhileOverBudget) {
    TControllerFixture fixture(MakeCacheAndQueryConfig(0, 400_MB, 40_MB));
    fixture.Runtime.RegisterService(MakeMemoryControllerId(), fixture.MemoryController);
    const auto waiter = fixture.Runtime.AllocateEdgeActor();
    fixture.Register(waiter, EMemoryConsumerKind::ColumnTablesScanGroupedMemory);

    ui64 initialLimit = 0;
    ui64 ceiling = 0;
    bool registered = false;
    THashMap<TActorId, ui64> limits;
    auto registrations = fixture.Runtime.AddObserver<TEvConsumerRegister>([&](TEvConsumerRegister::TPtr& ev) {
        initialLimit = ev->Get()->InitialLimitBytes;
        ceiling = ev->Get()->LimitCeiling;
    });
    auto acknowledgements = fixture.Runtime.AddObserver<TEvConsumerRegistered>([&](TEvConsumerRegistered::TPtr&) {
        registered = true;
    });
    auto grants = fixture.Runtime.AddObserver<TEvConsumerLimit>([&](TEvConsumerLimit::TPtr& ev) {
        limits[ev->Recipient] = ev->Get()->LimitBytes;
    });
    NKikimrConfig::TGeneralCacheConfig proto;
    proto.SetMemoryLimit(120_MB);
    const auto config = NGeneralCache::NPublic::TConfig::BuildFromProto(proto).GetResult();
    NGeneralCache::NPrivate::TActorCounters counters(TStartupCachePolicy::GetCacheName(), fixture.CountersRoot, config);
    const auto cache = fixture.Runtime.Register(NGeneralCache::CreateService<TStartupCachePolicy>(config, fixture.CountersRoot));
    fixture.Runtime.WaitFor("cache registration", [&] { return registered; });
    UNIT_ASSERT_VALUES_EQUAL(initialLimit, 120_MB);
    UNIT_ASSERT_VALUES_EQUAL(ceiling, 120_MB);

    THashMap<ui64, ui64> objects;
    for (ui64 i = 0; i < 24; ++i) {
        objects.emplace(i, 5_MB);
    }
    using TSourceEvents = NGeneralCache::NSource::TEvents<TStartupCachePolicy>;
    fixture.Runtime.Send(new IEventHandle(cache, waiter,
        new TSourceEvents::TEvObjectsInfo(0, std::move(objects), {}, {})));
    fixture.Runtime.WaitFor("cache filled before first grant", [&] {
        return counters.GetManager()->CacheSizeBytes->Val() == 120_MB;
    });
    UNIT_ASSERT(!limits.contains(cache));

    fixture.Runtime.WaitFor("startup reduction", [&] { return limits.contains(cache); });
    UNIT_ASSERT_VALUES_EQUAL(limits.at(cache), 10_MB);
    UNIT_ASSERT(!limits.contains(waiter));
    fixture.Runtime.WaitFor("grant after eviction report", [&] { return limits.contains(waiter); });
    UNIT_ASSERT_VALUES_EQUAL(counters.GetManager()->CacheSizeBytes->Val(), 10_MB);
    UNIT_ASSERT_VALUES_EQUAL(fixture.Counter("Consumer/ColumnTablesDataAccessorCache/Consumption"), 10_MB);
    UNIT_ASSERT_VALUES_EQUAL(fixture.Counter("Stats/ConsumersBudgetDeficit"), 0);
    UNIT_ASSERT_VALUES_EQUAL(limits.at(waiter), 20_MB);

    for (ui64 grant : {0_MB, 1_MB, 2_GB}) {
        fixture.Runtime.Send(new IEventHandle(cache, fixture.MemoryController, new TEvConsumerLimit(grant)));
        const ui64 expectedLimit = Min(grant, 120_MB);
        fixture.Runtime.WaitFor("cache applies controller ceiling", [&] {
            return counters.GetManager()->CacheSizeLimitBytes->Val() == i64(expectedLimit);
        });
        UNIT_ASSERT(counters.GetManager()->CacheSizeBytes->Val() <= i64(expectedLimit));
        THashMap<ui64, ui64> refill;
        for (ui64 i = 0; i < 24; ++i) {
            refill.emplace(i, 5_MB);
        }
        fixture.Runtime.Send(new IEventHandle(cache, waiter,
            new TSourceEvents::TEvObjectsInfo(0, std::move(refill), {}, {})));
        const ui64 expectedCount = expectedLimit / 5_MB;
        UNIT_ASSERT_VALUES_EQUAL(counters.GetManager()->CacheSizeCount->Val(), expectedCount);
        UNIT_ASSERT_VALUES_EQUAL(counters.GetManager()->CacheSizeBytes->Val(), expectedCount * 5_MB);
    }
}

Y_UNIT_TEST(GroupedMemoryRegistersAndAppliesHardLimits) {
    using namespace NOlap::NGroupedMemoryManager;
    TTestBasicRuntime runtime;
    runtime.Initialize(TAppPrepare().Unwrap());
    const auto controller = runtime.AllocateEdgeActor();
    runtime.RegisterService(MakeMemoryControllerId(), controller);
    NKikimrConfig::TGroupedMemoryLimiterConfig proto;
    proto.SetCountBuckets(2);
    proto.SetMemoryLimit(100);
    proto.SetHardMemoryLimit(259);
    TConfig config;
    UNIT_ASSERT(config.DeserializeFromProto(proto));
    constexpr ui64 multiplier = NOlap::TGlobalLimits::CompGroupedMemoryHardLimitMultiplier;
    const auto limiter = runtime.Register(new TMemoryLimiterActor(config, "Test", runtime.GetDynamicCounters(),
        EMemoryConsumerKind::ColumnTablesCompGroupedMemory, multiplier));
    const auto registration = runtime.GrabEdgeEvent<TEvConsumerRegister>(controller);
    // Two 129-byte buckets require a rounded-up nominal grant of 65 at multiplier 4.
    UNIT_ASSERT_VALUES_EQUAL(registration->Get()->InitialLimitBytes, 65);
    UNIT_ASSERT_VALUES_EQUAL(registration->Get()->LimitCeiling, 65);
    for (ui64 grant : {20, 1000}) {
        runtime.Send(new IEventHandle(limiter, controller, new TEvConsumerLimit(grant)));
        runtime.SimulateSleep(TDuration::MilliSeconds(100));
        const ui64 hard = Min<ui64>(grant * multiplier / 2, 129);
        for (ui64 bucket = 0; bucket < 2; ++bucket) {
            TCounters counters(runtime.GetDynamicCounters(), "Test_" + ToString(bucket));
            const auto stage = counters.BuildStageCounters("general");
            UNIT_ASSERT_VALUES_EQUAL(stage->ValueHardLimit->Val(), hard);
            UNIT_ASSERT_VALUES_EQUAL(stage->ValueSoftLimit->Val(), Min<ui64>(50, hard));
        }
    }
}

Y_UNIT_TEST(BlobCacheRegistersAndAppliesLimits) {
    TTestBasicRuntime runtime;
    runtime.Initialize(TAppPrepare().Unwrap());
    const auto controller = runtime.AllocateEdgeActor();
    runtime.RegisterService(MakeMemoryControllerId(), controller);
    const auto settings = NBlobCache::TBlobCacheSettings::FromProto({});
    auto counters = runtime.GetDynamicCounters();
    const auto cache = runtime.Register(NBlobCache::CreateBlobCache(settings, counters));
    runtime.EnableScheduleForActor(cache);
    const auto registration = runtime.GrabEdgeEvent<TEvConsumerRegister>(controller);
    UNIT_ASSERT_VALUES_EQUAL(registration->Get()->InitialLimitBytes, settings.MaxCacheDataSize);
    UNIT_ASSERT_VALUES_EQUAL(registration->Get()->LimitCeiling, std::numeric_limits<ui64>::max());
    auto consumer = MakeIntrusive<TRegistrantConsumer>();
    runtime.Send(new IEventHandle(cache, controller, new TEvConsumerRegistered(consumer)));
    runtime.Send(new IEventHandle(cache, controller, new TEvConsumerLimit(60)));
    for (ui32 i = 0; i < 16; ++i) {
        NOlap::TBlobRange range(NOlap::TUnifiedBlobId(0, TLogoBlobID(1, 1, 1, 1, 5, i)), 0, 5);
        runtime.Send(new IEventHandle(cache, controller,
            new NBlobCache::TEvBlobCache::TEvCacheBlobRange(range, TString(5, 'a'), true)));
    }
    runtime.SimulateSleep(TDuration::MilliSeconds(100));
    UNIT_ASSERT_VALUES_EQUAL(counters->GetCounter("MaxSizeBytes")->Val(), 60);
    UNIT_ASSERT_VALUES_EQUAL(counters->GetCounter("SizeBytes")->Val(), 60);
    TControlBoard::SetValue(10, runtime.GetAppData(0).Icb->BlobCache.MaxCacheDataSize);
    runtime.SimulateSleep(TDuration::MilliSeconds(100));
    UNIT_ASSERT_VALUES_EQUAL(counters->GetCounter("MaxSizeBytes")->Val(), 10);
    UNIT_ASSERT_VALUES_EQUAL(consumer->GetLimitCeiling(), 10);
}

Y_UNIT_TEST(Counters) {
    TPortManager pm;
    TServerSettings serverSettings(pm.GetPort(2134));
    serverSettings.SetDomainName("Root")
        .SetUseRealThreads(false);

    auto memoryControllerConfig = serverSettings.AppConfig->MutableMemoryControllerConfig();
    memoryControllerConfig->SetHardLimitBytes(200_MB);

    auto server = MakeIntrusive<TWithMemoryControllerServer>(serverSettings);
    auto& runtime = *server->GetRuntime();

    runtime.SimulateSleep(TDuration::Seconds(2));
    UNIT_ASSERT_VALUES_EQUAL(server->MemoryControllerCounters->GetCounter("Stats/AnonRss")->Val(), 0_MB);
    UNIT_ASSERT_VALUES_EQUAL(server->MemoryControllerCounters->GetCounter("Stats/CGroupLimit")->Val(), 0_MB);
    UNIT_ASSERT_VALUES_EQUAL(server->MemoryControllerCounters->GetCounter("Stats/AllocatedMemory")->Val(), 0_MB);
    UNIT_ASSERT_VALUES_EQUAL(server->MemoryControllerCounters->GetCounter("Stats/HardLimit")->Val(), 200_MB);
    UNIT_ASSERT_VALUES_EQUAL(server->MemoryControllerCounters->GetCounter("Stats/SoftLimit")->Val(), 150_MB);
    UNIT_ASSERT_VALUES_EQUAL(server->MemoryControllerCounters->GetCounter("Stats/TargetUtilization")->Val(), 100_MB);

    server->ProcessMemoryInfo->AnonRss = 44_MB;
    runtime.SimulateSleep(TDuration::Seconds(2));
    UNIT_ASSERT_VALUES_EQUAL(server->MemoryControllerCounters->GetCounter("Stats/AnonRss")->Val(), 44_MB);

    server->ProcessMemoryInfo->AllocatedMemory = 33_MB;
    runtime.SimulateSleep(TDuration::Seconds(2));
    UNIT_ASSERT_VALUES_EQUAL(server->MemoryControllerCounters->GetCounter("Stats/AllocatedMemory")->Val(), 33_MB);

    server->ProcessMemoryInfo->CGroupLimit = 1000_MB;
    runtime.SimulateSleep(TDuration::Seconds(2));
    UNIT_ASSERT_VALUES_EQUAL(server->MemoryControllerCounters->GetCounter("Stats/CGroupLimit")->Val(), 1000_MB);
    UNIT_ASSERT_VALUES_EQUAL(server->MemoryControllerCounters->GetCounter("Stats/HardLimit")->Val(), 200_MB);

    server->ProcessMemoryInfo->CGroupLimit = 100_MB;
    runtime.SimulateSleep(TDuration::Seconds(2));
    UNIT_ASSERT_VALUES_EQUAL(server->MemoryControllerCounters->GetCounter("Stats/CGroupLimit")->Val(), 100_MB);
    UNIT_ASSERT_VALUES_EQUAL(server->MemoryControllerCounters->GetCounter("Stats/HardLimit")->Val(), 100_MB);
}

#ifdef _linux_
Y_UNIT_TEST(Counters_MemMapsUnavailable) {
    TPortManager pm;
    TServerSettings serverSettings(pm.GetPort(2134));
    serverSettings.SetDomainName("Root")
        .SetUseRealThreads(false);

    auto server = MakeIntrusive<TWithMemoryControllerServer>(serverSettings);
    auto& runtime = *server->GetRuntime();

    runtime.SimulateSleep(TDuration::Seconds(2));
    UNIT_ASSERT_GT(server->MemoryControllerCounters->GetCounter("Stats/MemMapsCount")->Val(), 0);

    rlimit saved;
    UNIT_ASSERT_VALUES_EQUAL(getrlimit(RLIMIT_NOFILE, &saved), 0);
    rlimit noFiles = saved;
    noFiles.rlim_cur = 0;
    UNIT_ASSERT_VALUES_EQUAL(setrlimit(RLIMIT_NOFILE, &noFiles), 0);
    Y_DEFER { setrlimit(RLIMIT_NOFILE, &saved); };

    runtime.SimulateSleep(TDuration::Seconds(2));
    UNIT_ASSERT_VALUES_EQUAL(server->MemoryControllerCounters->GetCounter("Stats/MemMapsCount")->Val(), 0);
}
#endif

Y_UNIT_TEST(Counters_HardLimit) {
    TPortManager pm;
    TServerSettings serverSettings(pm.GetPort(2134));
    serverSettings.SetDomainName("Root")
        .SetUseRealThreads(false);

    auto memoryControllerConfig = serverSettings.AppConfig->MutableMemoryControllerConfig();
    memoryControllerConfig->SetHardLimitBytes(1000_MB);

    auto server = MakeIntrusive<TWithMemoryControllerServer>(serverSettings);
    auto& runtime = *server->GetRuntime();

    runtime.SimulateSleep(TDuration::Seconds(2));
    UNIT_ASSERT_VALUES_EQUAL(server->MemoryControllerCounters->GetCounter("Stats/AnonRss")->Val(), 0_MB);
    UNIT_ASSERT_VALUES_EQUAL(server->MemoryControllerCounters->GetCounter("Stats/CGroupLimit")->Val(), 0_MB);
    UNIT_ASSERT_VALUES_EQUAL(server->MemoryControllerCounters->GetCounter("Stats/MemTotal")->Val(), 0_MB);
    UNIT_ASSERT_VALUES_EQUAL(server->MemoryControllerCounters->GetCounter("Stats/AllocatedMemory")->Val(), 0_MB);
    UNIT_ASSERT_VALUES_EQUAL(server->MemoryControllerCounters->GetCounter("Stats/HardLimit")->Val(), 1000_MB);
    UNIT_ASSERT_VALUES_EQUAL(server->MemoryControllerCounters->GetCounter("Stats/SoftLimit")->Val(), 750_MB);
    UNIT_ASSERT_VALUES_EQUAL(server->MemoryControllerCounters->GetCounter("Stats/TargetUtilization")->Val(), 500_MB);

    server->ProcessMemoryInfo->CGroupLimit = 200_MB;
    runtime.SimulateSleep(TDuration::Seconds(2));
    UNIT_ASSERT_VALUES_EQUAL(server->MemoryControllerCounters->GetCounter("Stats/AnonRss")->Val(), 0_MB);
    UNIT_ASSERT_VALUES_EQUAL(server->MemoryControllerCounters->GetCounter("Stats/CGroupLimit")->Val(), 200_MB);
    UNIT_ASSERT_VALUES_EQUAL(server->MemoryControllerCounters->GetCounter("Stats/MemTotal")->Val(), 0_MB);
    UNIT_ASSERT_VALUES_EQUAL(server->MemoryControllerCounters->GetCounter("Stats/AllocatedMemory")->Val(), 0_MB);
    UNIT_ASSERT_VALUES_EQUAL(server->MemoryControllerCounters->GetCounter("Stats/HardLimit")->Val(), 200_MB);
    UNIT_ASSERT_VALUES_EQUAL(server->MemoryControllerCounters->GetCounter("Stats/SoftLimit")->Val(), 150_MB);
    UNIT_ASSERT_VALUES_EQUAL(server->MemoryControllerCounters->GetCounter("Stats/TargetUtilization")->Val(), 100_MB);
}

Y_UNIT_TEST(Counters_NoHardLimit) {
    TPortManager pm;
    TServerSettings serverSettings(pm.GetPort(2134));
    serverSettings.SetDomainName("Root")
        .SetUseRealThreads(false);

    auto server = MakeIntrusive<TWithMemoryControllerServer>(serverSettings);
    auto& runtime = *server->GetRuntime();

    runtime.SimulateSleep(TDuration::Seconds(2));
    UNIT_ASSERT_VALUES_EQUAL(server->MemoryControllerCounters->GetCounter("Stats/AnonRss")->Val(), 0_MB);
    UNIT_ASSERT_VALUES_EQUAL(server->MemoryControllerCounters->GetCounter("Stats/CGroupLimit")->Val(), 0_MB);
    UNIT_ASSERT_VALUES_EQUAL(server->MemoryControllerCounters->GetCounter("Stats/MemTotal")->Val(), 0_MB);
    UNIT_ASSERT_VALUES_EQUAL(server->MemoryControllerCounters->GetCounter("Stats/AllocatedMemory")->Val(), 0_MB);
    UNIT_ASSERT_VALUES_EQUAL(server->MemoryControllerCounters->GetCounter("Stats/HardLimit")->Val(), 2_GB); // default
    UNIT_ASSERT_VALUES_EQUAL(server->MemoryControllerCounters->GetCounter("Stats/SoftLimit")->Val(), 1536_MB);
    UNIT_ASSERT_VALUES_EQUAL(server->MemoryControllerCounters->GetCounter("Stats/TargetUtilization")->Val(), 1_GB);

    server->ProcessMemoryInfo->CGroupLimit = 200_MB;
    runtime.SimulateSleep(TDuration::Seconds(2));
    UNIT_ASSERT_VALUES_EQUAL(server->MemoryControllerCounters->GetCounter("Stats/AnonRss")->Val(), 0_MB);
    UNIT_ASSERT_VALUES_EQUAL(server->MemoryControllerCounters->GetCounter("Stats/CGroupLimit")->Val(), 200_MB);
    UNIT_ASSERT_VALUES_EQUAL(server->MemoryControllerCounters->GetCounter("Stats/MemTotal")->Val(), 0_MB);
    UNIT_ASSERT_VALUES_EQUAL(server->MemoryControllerCounters->GetCounter("Stats/AllocatedMemory")->Val(), 0_MB);
    UNIT_ASSERT_VALUES_EQUAL(server->MemoryControllerCounters->GetCounter("Stats/HardLimit")->Val(), 200_MB);
    UNIT_ASSERT_VALUES_EQUAL(server->MemoryControllerCounters->GetCounter("Stats/SoftLimit")->Val(), 150_MB);
    UNIT_ASSERT_VALUES_EQUAL(server->MemoryControllerCounters->GetCounter("Stats/TargetUtilization")->Val(), 100_MB);

    server->ProcessMemoryInfo->CGroupLimit = {};
    server->ProcessMemoryInfo->MemTotal = 220_MB;
    runtime.SimulateSleep(TDuration::Seconds(2));
    UNIT_ASSERT_VALUES_EQUAL(server->MemoryControllerCounters->GetCounter("Stats/AnonRss")->Val(), 0_MB);
    UNIT_ASSERT_VALUES_EQUAL(server->MemoryControllerCounters->GetCounter("Stats/CGroupLimit")->Val(), 0_MB);
    UNIT_ASSERT_VALUES_EQUAL(server->MemoryControllerCounters->GetCounter("Stats/MemTotal")->Val(), 220_MB);
    UNIT_ASSERT_VALUES_EQUAL(server->MemoryControllerCounters->GetCounter("Stats/AllocatedMemory")->Val(), 0_MB);
    UNIT_ASSERT_VALUES_EQUAL(server->MemoryControllerCounters->GetCounter("Stats/HardLimit")->Val(), 220_MB);
    UNIT_ASSERT_VALUES_EQUAL(server->MemoryControllerCounters->GetCounter("Stats/SoftLimit")->Val(), 165_MB);
    UNIT_ASSERT_VALUES_EQUAL(server->MemoryControllerCounters->GetCounter("Stats/TargetUtilization")->Val(), 110_MB);
    server->ProcessMemoryInfo->AnonRss = 0;
    server->ProcessMemoryInfo->MemAvailable = 20_MB;
    runtime.SimulateSleep(TDuration::Seconds(2));
    UNIT_ASSERT_VALUES_EQUAL(server->MemoryControllerCounters->GetCounter("Stats/ExternalConsumption")->Val(), 200_MB);
    // Usage can lag a reduction; issued limits, including Comp's multiplier, must fit.
    const auto extraCompaction = (NOlap::TGlobalLimits::CompGroupedMemoryHardLimitMultiplier - 1)
        * server->MemoryControllerCounters->GetCounter("Consumer/ColumnTablesCompGroupedMemory/Limit")->Val();
    UNIT_ASSERT_LE(server->MemoryControllerCounters->GetCounter("Stats/ConsumersLimit")->Val() + extraCompaction, 20_MB);
}

Y_UNIT_TEST(Config_ConsumerLimits) {
    TPortManager pm;
    TServerSettings serverSettings(pm.GetPort(2134));
    serverSettings.SetDomainName("Root")
        .SetUseRealThreads(false);

    auto memoryControllerConfig = serverSettings.AppConfig->MutableMemoryControllerConfig();

    memoryControllerConfig->SetSharedCacheMinPercent(20);
    memoryControllerConfig->SetSharedCacheMaxPercent(30);
    memoryControllerConfig->SetSharedCacheMinBytes(100_MB);
    memoryControllerConfig->SetSharedCacheMaxBytes(500_MB);

    memoryControllerConfig->SetMemTableMinPercent(10);
    memoryControllerConfig->SetMemTableMaxPercent(20);
    memoryControllerConfig->SetMemTableMinBytes(10_MB);
    memoryControllerConfig->SetMemTableMaxBytes(50_MB);

    memoryControllerConfig->SetQueryExecutionLimitPercent(15);
    memoryControllerConfig->SetQueryExecutionLimitBytes(30_MB);

    auto server = MakeIntrusive<TWithMemoryControllerServer>(serverSettings);
    auto& runtime = *server->GetRuntime();

    server->ProcessMemoryInfo->CGroupLimit = 1000_MB;
    runtime.SimulateSleep(TDuration::Seconds(2));
    UNIT_ASSERT_VALUES_EQUAL(server->MemoryControllerCounters->GetCounter("Consumer/SharedCache/LimitMin")->Val(), 200_MB);
    UNIT_ASSERT_VALUES_EQUAL(server->MemoryControllerCounters->GetCounter("Consumer/SharedCache/LimitMax")->Val(), 300_MB);
    UNIT_ASSERT_VALUES_EQUAL(server->MemoryControllerCounters->GetCounter("Consumer/MemTable/LimitMin")->Val(), 50_MB);
    UNIT_ASSERT_VALUES_EQUAL(server->MemoryControllerCounters->GetCounter("Consumer/MemTable/LimitMax")->Val(), 50_MB);
    UNIT_ASSERT_VALUES_EQUAL(server->MemoryControllerCounters->GetCounter("Consumer/QueryExecution/Limit")->Val(), 30_MB);

    server->ProcessMemoryInfo->CGroupLimit = 400_MB;
    runtime.SimulateSleep(TDuration::Seconds(2));
    UNIT_ASSERT_VALUES_EQUAL(server->MemoryControllerCounters->GetCounter("Consumer/SharedCache/LimitMin")->Val(), 100_MB);
    UNIT_ASSERT_VALUES_EQUAL(server->MemoryControllerCounters->GetCounter("Consumer/SharedCache/LimitMax")->Val(), 120_MB);
    UNIT_ASSERT_VALUES_EQUAL(server->MemoryControllerCounters->GetCounter("Consumer/MemTable/LimitMin")->Val(), 40_MB);
    UNIT_ASSERT_VALUES_EQUAL(server->MemoryControllerCounters->GetCounter("Consumer/MemTable/LimitMax")->Val(), 50_MB);
    UNIT_ASSERT_VALUES_EQUAL(server->MemoryControllerCounters->GetCounter("Consumer/QueryExecution/Limit")->Val(), 30_MB);

    server->ProcessMemoryInfo->CGroupLimit = 100_MB;
    runtime.SimulateSleep(TDuration::Seconds(2));
    UNIT_ASSERT_VALUES_EQUAL(server->MemoryControllerCounters->GetCounter("Consumer/SharedCache/LimitMin")->Val(), 30_MB);
    UNIT_ASSERT_VALUES_EQUAL(server->MemoryControllerCounters->GetCounter("Consumer/SharedCache/LimitMax")->Val(), 30_MB);
    UNIT_ASSERT_VALUES_EQUAL(server->MemoryControllerCounters->GetCounter("Consumer/MemTable/LimitMin")->Val(), 10_MB);
    UNIT_ASSERT_VALUES_EQUAL(server->MemoryControllerCounters->GetCounter("Consumer/MemTable/LimitMax")->Val(), 20_MB);
    UNIT_ASSERT_VALUES_EQUAL(server->MemoryControllerCounters->GetCounter("Consumer/QueryExecution/LimitMin")->Val(), 15_MB);
    UNIT_ASSERT_VALUES_EQUAL(server->MemoryControllerCounters->GetCounter("Consumer/QueryExecution/LimitMax")->Val(), 15_MB);
    // The 116 MB of minimum permissions share the available 100 MB Hard budget.
    UNIT_ASSERT_VALUES_EQUAL(server->MemoryControllerCounters->GetCounter("Consumer/QueryExecution/Limit")->Val(), 15_MB * 100_MB / 116_MB);
    UNIT_ASSERT_LE(server->MemoryControllerCounters->GetCounter("Stats/ConsumersCommitted")->Val(), i64(100_MB));
}

Y_UNIT_TEST(SharedCache) {
    TPortManager pm;
    TServerSettings serverSettings(pm.GetPort(2134));
    serverSettings.SetDomainName("Root")
        .SetUseRealThreads(false);

    auto memoryControllerConfig = serverSettings.AppConfig->MutableMemoryControllerConfig();
    memoryControllerConfig->SetHardLimitBytes(200_MB);
    // Keep room for this consumer after the scheduler and GML reservations.
    memoryControllerConfig->SetCompactionLimitPercent(5);

    auto server = MakeIntrusive<TWithMemoryControllerServer>(serverSettings);
    auto& runtime = *server->GetRuntime();
    auto sender = runtime.AllocateEdgeActor();

    InitRoot(server, sender);
    auto [shards, tableId1] = CreateShardedTable(server, sender, "/Root", "table-1", 1);
    UpsertRows(server, sender);
    CompactTable(runtime, shards[0], tableId1);

    server->PrintCounters();
    UNIT_ASSERT_VALUES_EQUAL(server->SharedPageCacheCounters->ConfigLimitBytes->Val(), 32_MB);
    UNIT_ASSERT_VALUES_EQUAL(server->SharedPageCacheCounters->ActiveLimitBytes->Val(), 32_MB);

    runtime.SimulateSleep(TDuration::Seconds(2));
    server->PrintCounters();
    UNIT_ASSERT_VALUES_EQUAL(server->SharedPageCacheCounters->MemLimitBytes->Val(), 32_MB);
    UNIT_ASSERT_VALUES_EQUAL(server->SharedPageCacheCounters->ActiveLimitBytes->Val(), server->SharedPageCacheCounters->ConfigLimitBytes->Val());

    // Idle fixed grants reserve Hard capacity without reducing cache at Soft.
    server->ProcessMemoryInfo->AllocatedMemory = 4_MB;
    runtime.SimulateSleep(TDuration::Seconds(2));
    server->PrintCounters();
    UNIT_ASSERT_VALUES_EQUAL(server->SharedPageCacheCounters->MemLimitBytes->Val(), 32_MB);
    UNIT_ASSERT_VALUES_EQUAL(server->SharedPageCacheCounters->ActiveLimitBytes->Val(), 32_MB);

    const auto sharedCacheConsumption = [&] {
        return server->SharedPageCacheCounters->UsedBytes->Val();
    };
    UNIT_ASSERT_GT(server->SharedPageCacheCounters->MetadataBytes->Val(), 0);
    UNIT_ASSERT_VALUES_EQUAL(sharedCacheConsumption(),
        server->MemoryControllerCounters->GetCounter("Consumer/SharedCache/Consumption")->Val());

    server->ProcessMemoryInfo->AllocatedMemory = 60_MB; // idle reservations share the Hard reduction
    runtime.SimulateSleep(TDuration::Seconds(2));
    server->PrintCounters();
    UNIT_ASSERT_GT(server->SharedPageCacheCounters->MemLimitBytes->Val(), 0);
    UNIT_ASSERT_LT(server->SharedPageCacheCounters->MemLimitBytes->Val(), i64(32_MB));
    UNIT_ASSERT_VALUES_EQUAL(server->SharedPageCacheCounters->ActiveLimitBytes->Val(), server->SharedPageCacheCounters->MemLimitBytes->Val());
    UNIT_ASSERT_GT(server->SharedPageCacheCounters->ActiveBytes->Val(), 0);

    server->ProcessMemoryInfo->AllocatedMemory = 1000_MB;
    runtime.SimulateSleep(TDuration::Seconds(2));
    UNIT_ASSERT_VALUES_EQUAL(server->SharedPageCacheCounters->MemLimitBytes->Val(), 0);
    UNIT_ASSERT_VALUES_EQUAL(server->SharedPageCacheCounters->ActiveBytes->Val(), 0);
    UNIT_ASSERT_GT(server->SharedPageCacheCounters->PassiveBytes->Val(), 0);
    UNIT_ASSERT_VALUES_EQUAL(sharedCacheConsumption(),
        server->MemoryControllerCounters->GetCounter("Consumer/SharedCache/Consumption")->Val());

    server->ProcessMemoryInfo->AllocatedMemory = 70_MB;
    runtime.SimulateSleep(TDuration::Seconds(2));
    server->PrintCounters();
    const auto checkCacheBudget = [&] {
        const auto limit = server->SharedPageCacheCounters->MemLimitBytes->Val();
        const auto cap = server->SharedPageCacheCounters->ConfigLimitBytes->Val();
        UNIT_ASSERT_LE(limit, cap);
        UNIT_ASSERT_VALUES_EQUAL(
            server->SharedPageCacheCounters->ActiveLimitBytes->Val(), Min(limit, cap));
        const auto observed =
            server->MemoryControllerCounters->GetCounter("Stats/ConsumersConsumption")->Val();
        const auto target =
            server->MemoryControllerCounters->GetCounter("Stats/TargetConsumersConsumption")->Val();
        const auto memTableMinimum =
            server->MemoryControllerCounters->GetCounter("Consumer/MemTable/LimitMin")->Val();
        const auto memTableUsed =
            server->MemoryControllerCounters->GetCounter("Consumer/MemTable/Consumption")->Val();
        const auto memTableMinimumGrowth = Max<i64>(0, memTableMinimum - memTableUsed);
        UNIT_ASSERT_LE(
            server->MemoryControllerCounters->GetCounter("Stats/ResultingConsumersConsumption")
                ->Val(),
            Max(observed + memTableMinimumGrowth, target));
    };
    checkCacheBudget();

    server->ProcessMemoryInfo->AllocatedMemory = 90_MB;
    runtime.SimulateSleep(TDuration::Seconds(2));
    server->PrintCounters();
    checkCacheBudget();

    server->ProcessMemoryInfo->AllocatedMemory = 120_MB;
    runtime.SimulateSleep(TDuration::Seconds(2));
    server->PrintCounters();
    checkCacheBudget();
    UNIT_ASSERT_VALUES_EQUAL(
        server->MemoryControllerCounters->GetCounter("Consumer/SharedCache/Reservation")->Val(), 0);
}

Y_UNIT_TEST(SharedCache_ConfigLimit) {
    TPortManager pm;
    TServerSettings serverSettings(pm.GetPort(2134));
    serverSettings.SetDomainName("Root")
        .SetUseRealThreads(false);

    auto memoryControllerConfig = serverSettings.AppConfig->MutableMemoryControllerConfig();
    memoryControllerConfig->SetHardLimitBytes(300_MB);
    // Keep room for this consumer after the scheduler and GML reservations.
    memoryControllerConfig->SetCompactionLimitPercent(5);
    serverSettings.AppConfig->MutableSharedCacheConfig()->SetMemoryLimit(50_MB);

    auto server = MakeIntrusive<TWithMemoryControllerServer>(serverSettings);
    auto& runtime = *server->GetRuntime();

    server->PrintCounters();
    UNIT_ASSERT_VALUES_EQUAL(server->SharedPageCacheCounters->ConfigLimitBytes->Val(), 50_MB);
    UNIT_ASSERT_VALUES_EQUAL(server->SharedPageCacheCounters->MemLimitBytes->Val(), 0);
    UNIT_ASSERT_VALUES_EQUAL(server->SharedPageCacheCounters->ActiveLimitBytes->Val(), 50_MB);

    runtime.SimulateSleep(TDuration::Seconds(2));
    server->PrintCounters();
    UNIT_ASSERT_VALUES_EQUAL(server->SharedPageCacheCounters->ConfigLimitBytes->Val(), 50_MB);
    UNIT_ASSERT_VALUES_EQUAL(server->SharedPageCacheCounters->MemLimitBytes->Val(), 50_MB);
    UNIT_ASSERT_VALUES_EQUAL(server->SharedPageCacheCounters->ActiveLimitBytes->Val(), server->SharedPageCacheCounters->ConfigLimitBytes->Val());

    server->ProcessMemoryInfo->AllocatedMemory = 60_MB;
    runtime.SimulateSleep(TDuration::Seconds(2));
    server->PrintCounters();
    UNIT_ASSERT_VALUES_EQUAL(server->SharedPageCacheCounters->ConfigLimitBytes->Val(), 50_MB);
    UNIT_ASSERT_GT(server->SharedPageCacheCounters->MemLimitBytes->Val(), 0);
    UNIT_ASSERT_LT(server->SharedPageCacheCounters->MemLimitBytes->Val(), i64(50_MB));
    UNIT_ASSERT_VALUES_EQUAL(server->SharedPageCacheCounters->ActiveLimitBytes->Val(), server->SharedPageCacheCounters->MemLimitBytes->Val());
}

Y_UNIT_TEST(MemTable) {
    TPortManager pm;
    TServerSettings serverSettings(pm.GetPort(2134));
    serverSettings.SetDomainName("Root")
        .SetUseRealThreads(false);

    auto memoryControllerConfig = serverSettings.AppConfig->MutableMemoryControllerConfig();
    memoryControllerConfig->SetHardLimitBytes(200_MB);
    // Keep room for this consumer after the scheduler and GML reservations.
    memoryControllerConfig->SetCompactionLimitPercent(5);
    memoryControllerConfig->SetSharedCacheMinBytes(0);
    memoryControllerConfig->SetSharedCacheMaxBytes(0);
    memoryControllerConfig->SetMemTableMinPercent(0);
    memoryControllerConfig->SetMemTableMaxPercent(100);
    // Leave room for system-table memtables, which share the node-wide limit.
    memoryControllerConfig->SetMemTableMinBytes(1_MB);
    memoryControllerConfig->SetMemTableMaxBytes(10_MB);

    auto server = MakeIntrusive<TWithMemoryControllerServer>(serverSettings);
    auto& runtime = *server->GetRuntime();
    auto sender = runtime.AllocateEdgeActor();

    InitRoot(server, sender);
    CreateShardedTable(server, sender, "/Root", "table-1", 1);
    const auto tableId1 = ResolveTableId(server, sender, "/Root/table-1");
    // Generate enough rows to exceed the low limit without a large VALUES expression.
    ExecSQL(server, sender, R"(
        $rows = ListMap(ListFromRange(0u, 20000u), ($key) -> {
            RETURN AsStruct($key AS key, $key AS value);
        });
        UPSERT INTO `/Root/table-1` SELECT * FROM AS_TABLE($rows);
    )");

    runtime.SimulateSleep(TDuration::Seconds(2));
    UNIT_ASSERT_DOUBLES_EQUAL(
        server->MemoryControllerCounters->GetCounter("Consumer/MemTable/Limit")->Val(),
        static_cast<i64>(10_MB), static_cast<i64>(1_MB));
    UNIT_ASSERT_GT(server->MemoryControllerCounters->GetCounter("Consumer/MemTable/Consumption")->Val(), static_cast<i64>(1_MB));

    server->ProcessMemoryInfo->AllocatedMemory = 1000_MB;
    // Consumption is refreshed on a controller tick after asynchronous compactions finish.
    runtime.WaitFor("MemTable consumption below limit", [&] {
        return server->MemoryControllerCounters->GetCounter("Consumer/MemTable/Consumption")->Val() <= static_cast<i64>(1_MB);
    }, TDuration::Seconds(10));
    // Hard takes precedence over configured minimums when no capacity remains.
    UNIT_ASSERT_VALUES_EQUAL(server->MemoryControllerCounters->GetCounter("Consumer/MemTable/Limit")->Val(), 0);
    UNIT_ASSERT_LE(server->MemoryControllerCounters->GetCounter("Consumer/MemTable/Consumption")->Val(), static_cast<i64>(1_MB));
    UNIT_ASSERT_GT(server->MemoryControllerCounters->GetCounter("Consumer/MemTable/Consumption")->Val(), static_cast<i64>(1_KB));
}

Y_UNIT_TEST_TWIN(ResourceBroker, EnableComputeSchedulerMemory) {
    using namespace NResourceBroker;

    TPortManager pm;
    TServerSettings serverSettings(pm.GetPort(2134));
    serverSettings.SetDomainName("Root")
        .SetUseRealThreads(false);
    serverSettings.AppConfig->MutableFeatureFlags()->SetEnableComputeSchedulerMemory(EnableComputeSchedulerMemory);

    auto memoryControllerConfig = serverSettings.AppConfig->MutableMemoryControllerConfig();
    memoryControllerConfig->SetQueryExecutionLimitPercent(15);

    auto resourceBrokerConfig = serverSettings.AppConfig->MutableResourceBrokerConfig();
    auto queue = resourceBrokerConfig->AddQueues();
    queue->SetName("queue_cs_scan_read");
    queue->MutableLimit()->SetMemory(13_MB);

    auto server = MakeIntrusive<TWithMemoryControllerServer>(serverSettings);
    server->ProcessMemoryInfo->CGroupLimit = 1000_MB;
    auto& runtime = *server->GetRuntime();
    TAutoPtr<IEventHandle> handle;
    auto sender = runtime.AllocateEdgeActor();
    auto senderSubscriber = runtime.AllocateEdgeActor();

    InitRoot(server, sender);

    // With the memory in the compute scheduler the queue of the queries is only for the services other than the queries
    // (see TKqpResourceManager), its limit is still the one of the query execution; the query execution is taken out of
    // the activities limit
    runtime.SimulateSleep(TDuration::Seconds(2));
    runtime.Send(IEventHandle::Create(MakeResourceBrokerID(), sender, NActors::NewEvent<TEvResourceBroker::TEvConfigRequest>(NLocalDb::KqpResourceManagerQueue)));
    auto config = runtime.GrabEdgeEvent<TEvResourceBroker::TEvConfigResponse>(sender);
    UNIT_ASSERT_VALUES_EQUAL(config->Get()->QueueConfig->GetLimit().GetMemory(), 150_MB);
    UNIT_ASSERT_VALUES_EQUAL(server->MemoryControllerCounters->GetCounter("Consumer/QueryExecution/Limit")->Val(), 150_MB);
    UNIT_ASSERT_VALUES_EQUAL(server->MemoryControllerCounters->GetCounter("Stats/ActivitiesLimitBytes")->Val(),
        EnableComputeSchedulerMemory ? 300_MB - 150_MB : 300_MB);

    runtime.SimulateSleep(TDuration::Seconds(2));
    runtime.Send(IEventHandle::Create(MakeResourceBrokerID(), senderSubscriber, NActors::NewEvent<TEvResourceBroker::TEvConfigRequest>(NLocalDb::KqpResourceManagerQueue, /*subscribe=*/ true)));
    config = runtime.GrabEdgeEvent<TEvResourceBroker::TEvConfigResponse>(senderSubscriber);
    UNIT_ASSERT_VALUES_EQUAL(config->Get()->QueueConfig->GetLimit().GetMemory(), 150_MB);

    server->ProcessMemoryInfo->CGroupLimit = 500_MB;
    runtime.SimulateSleep(TDuration::Seconds(2));
    runtime.Send(IEventHandle::Create(MakeResourceBrokerID(), sender, NActors::NewEvent<TEvResourceBroker::TEvConfigRequest>(NLocalDb::KqpResourceManagerQueue)));
    config = runtime.GrabEdgeEvent<TEvResourceBroker::TEvConfigResponse>(sender);
    UNIT_ASSERT_VALUES_EQUAL(config->Get()->QueueConfig->GetLimit().GetMemory(), 75_MB);
    UNIT_ASSERT_VALUES_EQUAL(server->MemoryControllerCounters->GetCounter("Consumer/QueryExecution/Limit")->Val(), 75_MB);
    UNIT_ASSERT_VALUES_EQUAL(server->MemoryControllerCounters->GetCounter("Stats/ActivitiesLimitBytes")->Val(),
        EnableComputeSchedulerMemory ? 150_MB - 75_MB : 150_MB);

    config = runtime.GrabEdgeEvent<TEvResourceBroker::TEvConfigResponse>(senderSubscriber);
    UNIT_ASSERT_VALUES_EQUAL(config->Get()->QueueConfig->GetLimit().GetMemory(), 75_MB);

    // ensure that other settings are not affected:
    runtime.Send(IEventHandle::Create(MakeResourceBrokerID(), sender, NActors::NewEvent<TEvResourceBroker::TEvConfigRequest>("queue_cs_scan_read")));
    config = runtime.GrabEdgeEvent<TEvResourceBroker::TEvConfigResponse>(sender);
    UNIT_ASSERT_VALUES_EQUAL(config->Get()->QueueConfig->GetLimit().GetCpu(), 3);
    UNIT_ASSERT_VALUES_EQUAL(config->Get()->QueueConfig->GetLimit().GetMemory(), 13_MB);
}

// The query execution is taken out of the activities limit, the rest is the limit of the resource broker: it's never
// empty by default
Y_UNIT_TEST(DefaultQueryExecutionLimitIsLessThanActivitiesLimit) {
    const NKikimrConfig::TMemoryControllerConfig config;
    UNIT_ASSERT_LT(GetQueryExecutionLimitBytes(config, 1000_MB), GetActivitiesLimitBytes(config, 1000_MB));
}

// The query execution limit is not less than the activities limit - a misconfiguration: it's not taken out of the
// activities limit, otherwise the resource broker would get no memory at all
Y_UNIT_TEST(ResourceBroker_QueryExecutionLimitNotLessThanActivitiesLimit) {
    using namespace NResourceBroker;

    TPortManager pm;
    TServerSettings serverSettings(pm.GetPort(2134));
    serverSettings.SetDomainName("Root")
        .SetUseRealThreads(false);
    serverSettings.AppConfig->MutableFeatureFlags()->SetEnableComputeSchedulerMemory(true);

    auto memoryControllerConfig = serverSettings.AppConfig->MutableMemoryControllerConfig();
    memoryControllerConfig->SetActivitiesLimitPercent(30);
    memoryControllerConfig->SetQueryExecutionLimitPercent(40);
    // Isolate resource-broker configuration from competing compaction reservations.
    memoryControllerConfig->SetCompactionLimitPercent(0);

    auto server = MakeIntrusive<TWithMemoryControllerServer>(serverSettings);
    server->ProcessMemoryInfo->CGroupLimit = 1000_MB;
    auto& runtime = *server->GetRuntime();
    auto sender = runtime.AllocateEdgeActor();

    InitRoot(server, sender);

    runtime.SimulateSleep(TDuration::Seconds(2));
    UNIT_ASSERT_VALUES_EQUAL(server->MemoryControllerCounters->GetCounter("Consumer/QueryExecution/Limit")->Val(), 400_MB);
    UNIT_ASSERT_VALUES_EQUAL(server->MemoryControllerCounters->GetCounter("Stats/ActivitiesLimitBytes")->Val(), 300_MB);

    // the misconfiguration is fixed - the query execution is taken out again
    memoryControllerConfig->SetQueryExecutionLimitPercent(10);
    auto request = MakeHolder<NConsole::TEvConsole::TEvConfigNotificationRequest>();
    request->Record.MutableConfig()->MutableMemoryControllerConfig()->CopyFrom(*memoryControllerConfig);
    runtime.Send(new IEventHandle(MakeMemoryControllerId(), sender, request.Release()));

    runtime.SimulateSleep(TDuration::Seconds(2));
    UNIT_ASSERT_VALUES_EQUAL(server->MemoryControllerCounters->GetCounter("Consumer/QueryExecution/Limit")->Val(), 100_MB);
    UNIT_ASSERT_VALUES_EQUAL(server->MemoryControllerCounters->GetCounter("Stats/ActivitiesLimitBytes")->Val(), 300_MB - 100_MB);
}

Y_UNIT_TEST_TWIN(ResourceBroker_ConfigLimit, EnableComputeSchedulerMemory) {
    using namespace NResourceBroker;

    TPortManager pm;
    TServerSettings serverSettings(pm.GetPort(2134));
    serverSettings.SetDomainName("Root")
        .SetUseRealThreads(false);
    serverSettings.AppConfig->MutableFeatureFlags()->SetEnableComputeSchedulerMemory(EnableComputeSchedulerMemory);

    auto memoryControllerConfig = serverSettings.AppConfig->MutableMemoryControllerConfig();
    memoryControllerConfig->SetQueryExecutionLimitPercent(15);

    auto resourceBrokerConfig = serverSettings.AppConfig->MutableResourceBrokerConfig();
    resourceBrokerConfig->MutableResourceLimit()->SetMemory(1000_MB);
    auto queue = resourceBrokerConfig->AddQueues();
    queue->SetName(NLocalDb::KqpResourceManagerQueue);
    queue->MutableLimit()->SetMemory(999_MB);
    queue = resourceBrokerConfig->AddQueues();
    queue->SetName("queue_cs_scan_read");
    queue->MutableLimit()->SetMemory(13_MB);

    auto server = MakeIntrusive<TWithMemoryControllerServer>(serverSettings);
    server->ProcessMemoryInfo->CGroupLimit = 500_MB;
    auto& runtime = *server->GetRuntime();
    TAutoPtr<IEventHandle> handle;
    auto sender = runtime.AllocateEdgeActor();

    InitRoot(server, sender);

    // With the memory in the compute scheduler the explicit limit of the queue of the queries is kept for the services
    // other than the queries, but it doesn't override the limit of the query execution anymore
    runtime.SimulateSleep(TDuration::Seconds(2));
    runtime.Send(IEventHandle::Create(MakeResourceBrokerID(), sender, NActors::NewEvent<TEvResourceBroker::TEvConfigRequest>(NLocalDb::KqpResourceManagerQueue)));
    auto config = runtime.GrabEdgeEvent<TEvResourceBroker::TEvConfigResponse>(handle);
    UNIT_ASSERT_VALUES_EQUAL(config->QueueConfig->GetLimit().GetMemory(), 999_MB);
    UNIT_ASSERT_VALUES_EQUAL(server->MemoryControllerCounters->GetCounter("Consumer/QueryExecution/Limit")->Val(),
        EnableComputeSchedulerMemory ? 75_MB : 999_MB);
    UNIT_ASSERT_VALUES_EQUAL(server->MemoryControllerCounters->GetCounter("Stats/ActivitiesLimitBytes")->Val(), 1000_MB);

    server->ProcessMemoryInfo->CGroupLimit = 200_MB;
    runtime.SimulateSleep(TDuration::Seconds(2));
    runtime.Send(IEventHandle::Create(MakeResourceBrokerID(), sender, NActors::NewEvent<TEvResourceBroker::TEvConfigRequest>(NLocalDb::KqpResourceManagerQueue)));
    config = runtime.GrabEdgeEvent<TEvResourceBroker::TEvConfigResponse>(handle);
    UNIT_ASSERT_VALUES_EQUAL(config->QueueConfig->GetLimit().GetMemory(), 999_MB);
    UNIT_ASSERT_VALUES_EQUAL(server->MemoryControllerCounters->GetCounter("Consumer/QueryExecution/Limit")->Val(),
        EnableComputeSchedulerMemory ? 30_MB : 999_MB);
    UNIT_ASSERT_VALUES_EQUAL(server->MemoryControllerCounters->GetCounter("Stats/ActivitiesLimitBytes")->Val(), 1000_MB);

    // ensure that other settings are not affected:
    runtime.Send(IEventHandle::Create(MakeResourceBrokerID(), sender, NActors::NewEvent<TEvResourceBroker::TEvConfigRequest>("queue_cs_scan_read")));
    config = runtime.GrabEdgeEvent<TEvResourceBroker::TEvConfigResponse>(handle);
    UNIT_ASSERT_VALUES_EQUAL(config->QueueConfig->GetLimit().GetCpu(), 3);
    UNIT_ASSERT_VALUES_EQUAL(config->QueueConfig->GetLimit().GetMemory(), 13_MB);
}

Y_UNIT_TEST(ResourceBroker_ConfigCS) {
    using namespace NResourceBroker;

    TPortManager pm;
    TServerSettings serverSettings(pm.GetPort(2134));
    serverSettings.SetDomainName("Root").SetUseRealThreads(false);

    const ui64 compactionMemoryLimitPercent = 36;
    auto memoryControllerConfig = serverSettings.AppConfig->MutableMemoryControllerConfig();
    memoryControllerConfig->SetCompactionLimitPercent(compactionMemoryLimitPercent);

    auto server = MakeIntrusive<TWithMemoryControllerServer>(serverSettings);
    auto& runtime = *server->GetRuntime();
    TAutoPtr<IEventHandle> handle;
    auto sender = runtime.AllocateEdgeActor();
    InitRoot(server, sender);

    ui64 currentHardMemoryLimit = 1000_MB;
    server->ProcessMemoryInfo->CGroupLimit = currentHardMemoryLimit;
    runtime.SimulateSleep(TDuration::Seconds(2));

    auto checkMemoryLimit = [&](const TString& queueName, const double coeff) {
        runtime.Send(IEventHandle::Create(MakeResourceBrokerID(), sender, NActors::NewEvent<TEvResourceBroker::TEvConfigRequest>(queueName)));
        auto config = runtime.GrabEdgeEvent<TEvResourceBroker::TEvConfigResponse>(handle);
        UNIT_ASSERT_DOUBLES_EQUAL_C(
            static_cast<double>(config->QueueConfig->GetLimit().GetMemory()),
            static_cast<double>(currentHardMemoryLimit * coeff * compactionMemoryLimitPercent / 100),
            1_KB,
            queueName << " " << coeff);
    };

    checkMemoryLimit(NLocalDb::ColumnShardCompactionIndexationQueue, ColumnTablesCompactionIndexationQueueFraction);
    checkMemoryLimit(NLocalDb::ColumnShardCompactionTtlQueue, ColumnTablesTtlQueueFraction);
    checkMemoryLimit(NLocalDb::ColumnShardCompactionGeneralQueue, ColumnTablesGeneralQueueFraction);
    checkMemoryLimit(NLocalDb::ColumnShardCompactionNormalizerQueue, ColumnTablesNormalizerQueueFraction);

    Cerr << "Check memory change" << Endl;
    currentHardMemoryLimit = 100_MB;
    server->ProcessMemoryInfo->CGroupLimit = currentHardMemoryLimit;
    runtime.SimulateSleep(TDuration::Seconds(2));

    checkMemoryLimit(NLocalDb::ColumnShardCompactionIndexationQueue, ColumnTablesCompactionIndexationQueueFraction);
    checkMemoryLimit(NLocalDb::ColumnShardCompactionTtlQueue, ColumnTablesTtlQueueFraction);
    checkMemoryLimit(NLocalDb::ColumnShardCompactionGeneralQueue, ColumnTablesGeneralQueueFraction);
    checkMemoryLimit(NLocalDb::ColumnShardCompactionNormalizerQueue, ColumnTablesNormalizerQueueFraction);
}

Y_UNIT_TEST(GroupedMemoryLimiter_ConfigCS) {
    using namespace NResourceBroker;

    TPortManager pm;
    TServerSettings serverSettings(pm.GetPort(2134));
    serverSettings.SetDomainName("Root").SetUseRealThreads(false);

    const ui64 compactionMemoryLimitPercent = 36;
    const ui64 readExecutionMemoryLimitPercent = 20;
    auto memoryControllerConfig = serverSettings.AppConfig->MutableMemoryControllerConfig();
    memoryControllerConfig->SetCompactionLimitPercent(compactionMemoryLimitPercent);
    memoryControllerConfig->SetQueryExecutionLimitPercent(readExecutionMemoryLimitPercent);

    ui64 currentHardMemoryLimit = 1000_MB;
    auto server = MakeIntrusive<TWithMemoryControllerServer>(serverSettings);
    server->ProcessMemoryInfo->CGroupLimit = currentHardMemoryLimit;
    auto& runtime = *server->GetRuntime();
    TAutoPtr<IEventHandle> handle;
    auto sender = runtime.AllocateEdgeActor();

    auto counters = runtime.GetAppData().Counters;
    auto compactionCounters = counters->GetSubgroup("module_id", "grouped_memory_limiter")->GetSubgroup("limiter_name", "Comp_0")->GetSubgroup("stage", "general");
    auto scanCounters = counters->GetSubgroup("module_id", "grouped_memory_limiter")->GetSubgroup("limiter_name", "Scan_0")->GetSubgroup("stage", "general");
    auto dedupCounters = counters->GetSubgroup("module_id", "grouped_memory_limiter")->GetSubgroup("limiter_name", "Dedu_0")->GetSubgroup("stage", "general");
    auto dedupBackgroundCounters = counters->GetSubgroup("module_id", "grouped_memory_limiter")->GetSubgroup("limiter_name", "Dedu_1")->GetSubgroup("stage", "general");

    InitRoot(server, sender);

    auto checkMemoryLimits = [&]() {
        using OlapLimits = NKikimr::NOlap::TGlobalLimits;
        const auto issued = [&](const TString& kind) {
            return server->MemoryControllerCounters->GetCounter("Consumer/" + kind + "/Limit")->Val();
        };
        const auto check = [&](const auto& counters, const TString& kind, ui64 multiplier, ui64 buckets = 1) {
            const auto limit = issued(kind) * multiplier / buckets;
            UNIT_ASSERT_DOUBLES_EQUAL(counters->GetCounter("Value/Limit/Soft/Bytes")->Val(),
                limit * OlapLimits::GroupedMemoryLimiterSoftLimitCoefficient, 1_KB);
            UNIT_ASSERT_VALUES_EQUAL(counters->GetCounter("Value/Limit/Hard/Bytes")->Val(), limit);
        };
        check(scanCounters, "ColumnTablesScanGroupedMemory", NOlap::NGroupedMemoryManager::TScanMemoryLimiterPolicy::HardLimitMultiplier);
        check(dedupCounters, "ColumnTablesDeduplicationGroupedMemory", NOlap::NGroupedMemoryManager::TDeduplicationMemoryLimiterPolicy::HardLimitMultiplier, 2);
        check(dedupBackgroundCounters, "ColumnTablesDeduplicationGroupedMemory", NOlap::NGroupedMemoryManager::TDeduplicationMemoryLimiterPolicy::HardLimitMultiplier, 2);
        check(compactionCounters, "ColumnTablesCompGroupedMemory", NOlap::NGroupedMemoryManager::TCompMemoryLimiterPolicy::HardLimitMultiplier);
        // The configured Comp hard ceiling alone is 144% of Hard. Actual grants
        // must be smaller and collectively fit, also after a runtime decrease.
        const ui64 effective = issued("ColumnTablesScanGroupedMemory") + issued("ColumnTablesDeduplicationGroupedMemory")
            + issued("ColumnTablesCompGroupedMemory") * NOlap::NGroupedMemoryManager::TCompMemoryLimiterPolicy::HardLimitMultiplier;
        UNIT_ASSERT(effective <= currentHardMemoryLimit);
        UNIT_ASSERT_LT(ui64(issued("ColumnTablesCompGroupedMemory")), currentHardMemoryLimit * compactionMemoryLimitPercent / 100);
    };

    runtime.SimulateSleep(TDuration::Seconds(2));
    checkMemoryLimits();

    // Check memory decrease
    currentHardMemoryLimit = 500_MB;
    server->ProcessMemoryInfo->CGroupLimit = currentHardMemoryLimit;
    runtime.SimulateSleep(TDuration::Seconds(2));
    checkMemoryLimits();

    // Check memory increase
    currentHardMemoryLimit = 2000_MB;
    server->ProcessMemoryInfo->CGroupLimit = currentHardMemoryLimit;
    runtime.SimulateSleep(TDuration::Seconds(2));
    checkMemoryLimits();
}

Y_UNIT_TEST(ColumnShardCaches_Config) {
    using namespace NResourceBroker;

    TPortManager pm;
    TServerSettings serverSettings(pm.GetPort(2134));
    serverSettings.SetDomainName("Root").SetUseRealThreads(false);

    const ui64 sharedCacheMaxPercent = 50;
    auto memoryControllerConfig = serverSettings.AppConfig->MutableMemoryControllerConfig();
    memoryControllerConfig->SetSharedCacheMaxPercent(sharedCacheMaxPercent);

    ui64 currentHardMemoryLimit = 1000_MB;
    auto server = MakeIntrusive<TWithMemoryControllerServer>(serverSettings);
    server->ProcessMemoryInfo->CGroupLimit = currentHardMemoryLimit;
    auto& runtime = *server->GetRuntime();
    TAutoPtr<IEventHandle> handle;
    auto sender = runtime.AllocateEdgeActor();

    InitRoot(server, sender);
    auto counters = runtime.GetAppData().Counters;
    auto dataAccessorCache = counters->GetSubgroup("module_id", "general_cache")->GetSubgroup("cache_name", "portions_metadata")->GetSubgroup("signals_owner", "manager");
    auto columnDataCache = counters->GetSubgroup("module_id", "general_cache")->GetSubgroup("cache_name", "column_data")->GetSubgroup("signals_owner", "manager");
    auto blobCache = counters->GetSubgroup("type", "BLOB_CACHE");

    auto checkMemoryLimits = [&]() {
        UNIT_ASSERT_DOUBLES_EQUAL(
            static_cast<double>(currentHardMemoryLimit * ColumnTablesPortionsMetaDataCacheFraction * sharedCacheMaxPercent / 100.0 * ColumnTablesCachesPercentFromShared / 100.0),
            static_cast<double>(NKikimr::NOlap::NStorageOptimizer::IOptimizerPlanner::GetPortionsCacheLimit()),
            1_KB);

        UNIT_ASSERT_DOUBLES_EQUAL(
            static_cast<double>(currentHardMemoryLimit * ColumnTablesColumnTablesDataAccessorCacheFraction * sharedCacheMaxPercent / 100.0 * ColumnTablesCachesPercentFromShared / 100.0),
            static_cast<double>(dataAccessorCache->GetCounter("Value/Cache/SizeLimit/Bytes")->Val()),
            1_KB);

        UNIT_ASSERT_DOUBLES_EQUAL(
            static_cast<double>(currentHardMemoryLimit * ColumnTablesColumnDataCacheFraction * sharedCacheMaxPercent / 100.0 * ColumnTablesCachesPercentFromShared / 100.0),
            static_cast<double>(columnDataCache->GetCounter("Value/Cache/SizeLimit/Bytes")->Val()),
            1_KB);

        UNIT_ASSERT_DOUBLES_EQUAL(
            static_cast<double>(currentHardMemoryLimit * ColumnTablesBlobCacheFraction * sharedCacheMaxPercent / 100.0 * ColumnTablesCachesPercentFromShared / 100.0),
            static_cast<double>(blobCache->GetCounter("MaxSizeBytes")->Val()),
            1_KB);
    };

    runtime.SimulateSleep(TDuration::Seconds(2));
    checkMemoryLimits();

    // Check memory decrease
    currentHardMemoryLimit = 500_MB;
    server->ProcessMemoryInfo->CGroupLimit = currentHardMemoryLimit;
    runtime.SimulateSleep(TDuration::Seconds(2));
    checkMemoryLimits();

    // Check memory increase
    currentHardMemoryLimit = 2000_MB;
    server->ProcessMemoryInfo->CGroupLimit = currentHardMemoryLimit;
    runtime.SimulateSleep(TDuration::Seconds(2));
    checkMemoryLimits();
}

Y_UNIT_TEST(MemTableCompactionContinuesWhileItsIncreaseWaits) {
    auto config = MakeBudgetConfig(200_MB);
    config.SetMemTableMinBytes(10_MB);
    config.SetMemTableMaxBytes(20_MB);
    config.SetSharedCacheMinBytes(0);
    config.SetSharedCacheMaxBytes(80_MB);
    TControllerFixture fixture(config);
    fixture.Provider->ProcessMemoryInfo.CGroupLimit = 15_MB;
    const auto cache = fixture.Runtime.AllocateEdgeActor();
    const auto owner = fixture.Runtime.AllocateEdgeActor();
    auto cacheConsumer = fixture.Register(cache, EMemoryConsumerKind::SharedCache);
    fixture.Runtime.Send(new IEventHandle(fixture.MemoryController, owner, new TEvMemTableRegister(7)));
    auto memTable = fixture.Runtime.GrabEdgeEvent<TEvMemTableRegistered>(owner)->Get()->Consumer;
    fixture.Tick();
    const auto previousLimit = fixture.Counter("Consumer/MemTable/Limit");
    UNIT_ASSERT(previousLimit > 0 && previousLimit < i64(10_MB));

    bool compactionRequested = false;
    auto observer = fixture.Runtime.AddObserver<TEvMemTableCompact>([&](TEvMemTableCompact::TPtr& ev) {
        if (ev->Recipient == owner) {
            UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Table, 7);
            UNIT_ASSERT_VALUES_EQUAL(ev->Get()->ExpectedSize, 9_MB);
            compactionRequested = true;
        }
    });
    // The 9 MiB memtable exceeds its retained grant. Its 10 MiB minimum still needs
    // new capacity while the cache holds 104 MiB and fixed grants remain reserved.
    fixture.Provider->ProcessMemoryInfo.CGroupLimit = 120_MB;
    cacheConsumer->SetConsumption(104_MB);
    memTable->SetConsumption(9_MB);
    fixture.Tick();
    UNIT_ASSERT_VALUES_EQUAL(fixture.Counter("Consumer/MemTable/Limit"), previousLimit);
    UNIT_ASSERT_GT(fixture.Counter("Stats/ConsumersBudgetDeficit"), 0);
    UNIT_ASSERT(compactionRequested);
}

Y_UNIT_TEST(ClientDesiredWaitsForFullGrantThenReplacesConfiguredTarget) {
    auto config = MakeCacheAndQueryConfig(20_MB, 60_MB, 40_MB); // scan default is 20 MB
    config.SetSoftLimitBytes(80_MB);
    TControllerFixture fixture(config);
    const auto cache = fixture.Runtime.AllocateEdgeActor();
    const auto scan = fixture.Runtime.AllocateEdgeActor();
    auto cacheConsumer = fixture.Register(cache, EMemoryConsumerKind::SharedCache);
    fixture.Register(scan, EMemoryConsumerKind::ColumnTablesScanGroupedMemory);
    cacheConsumer->SetConsumption(60_MB);
    fixture.Tick();
    UNIT_ASSERT_VALUES_EQUAL(fixture.Counter("Consumer/ColumnTablesScanGroupedMemory/Limit"), 20_MB);
    TVector<ui64> scanLimits;
    auto observer = fixture.Runtime.AddObserver<TEvConsumerLimit>([&](TEvConsumerLimit::TPtr& ev) {
        if (ev->Recipient == scan) {
            scanLimits.push_back(ev->Get()->LimitBytes);
        }
    });

    fixture.RequestLimit(scan, EMemoryConsumerKind::ColumnTablesScanGroupedMemory, 100_MB);
    fixture.Tick();
    UNIT_ASSERT_VALUES_EQUAL(fixture.Counter("Consumer/ColumnTablesScanGroupedMemory/Limit"), 20_MB);
    UNIT_ASSERT_GE(fixture.Counter("Consumer/SharedCache/Limit"), i64(20_MB));
    UNIT_ASSERT(scanLimits.empty());
    fixture.RequestLimit(scan, EMemoryConsumerKind::ColumnTablesScanGroupedMemory, 60_MB);
    fixture.Tick();
    const ui64 cacheLimit = fixture.Counter("Consumer/SharedCache/Limit");
    UNIT_ASSERT(cacheLimit < 60_MB);
    UNIT_ASSERT_VALUES_EQUAL(fixture.Counter("Consumer/ColumnTablesScanGroupedMemory/Limit"), 20_MB);
    UNIT_ASSERT(scanLimits.empty());
    cacheConsumer->SetConsumption((60_MB + cacheLimit) / 2);
    fixture.Tick();
    UNIT_ASSERT(scanLimits.empty());
    cacheConsumer->SetConsumption(cacheLimit);
    fixture.Tick();
    UNIT_ASSERT(!scanLimits.empty());
    for (const auto limit : scanLimits) {
        UNIT_ASSERT_VALUES_EQUAL(limit, 60_MB);
    }
    UNIT_ASSERT_VALUES_EQUAL(fixture.Counter("Consumer/ColumnTablesScanGroupedMemory/Limit"), 60_MB);
    UNIT_ASSERT(fixture.Counter("Stats/ConsumersCommitted") <= i64(100_MB));

    fixture.RequestLimit(scan, EMemoryConsumerKind::ColumnTablesScanGroupedMemory, std::nullopt);
    fixture.Tick();
    UNIT_ASSERT_VALUES_EQUAL(fixture.Counter("Consumer/ColumnTablesScanGroupedMemory/Limit"), 20_MB);

    fixture.Runtime.Send(new IEventHandle(fixture.MemoryController, scan,
        new TEvConsumerUnregister(EMemoryConsumerKind::ColumnTablesScanGroupedMemory)));
    fixture.RequestLimit(cache, EMemoryConsumerKind::SharedCache, 60_MB);
    fixture.Tick();
    UNIT_ASSERT_VALUES_EQUAL(fixture.Counter("Consumer/SharedCache/Limit"), 60_MB);
    cacheConsumer->SetConsumption(60_MB);
    fixture.Provider->ProcessMemoryInfo.AllocatedMemory = 85_MB;
    fixture.Tick();
    UNIT_ASSERT_VALUES_EQUAL(fixture.Counter("Consumer/SharedCache/Limit"), 55_MB);
    UNIT_ASSERT_VALUES_EQUAL(fixture.Counter("Stats/ConsumersBudgetDeficit"), 0);
    fixture.Provider->ProcessMemoryInfo.AllocatedMemory = 60_MB;
    fixture.Tick();
    UNIT_ASSERT_VALUES_EQUAL(fixture.Counter("Consumer/SharedCache/Limit"), 60_MB);
    fixture.RequestLimit(cache, EMemoryConsumerKind::SharedCache, std::nullopt);
    fixture.Tick();
    UNIT_ASSERT_VALUES_EQUAL(fixture.Counter("Consumer/SharedCache/Consumption"), 60_MB);
}

Y_UNIT_TEST(ConsumerReportDegradedCoefficient) {
    // Min != Max for SharedCache, so the searched coefficient is what turns its limit
    NKikimrConfig::TMemoryControllerConfig config;
    config.SetHardLimitBytes(200_MB);
    config.SetSharedCacheMinBytes(20_MB);
    config.SetSharedCacheMaxBytes(60_MB);
    config.SetMemTableMinBytes(10_MB);
    config.SetMemTableMaxBytes(10_MB);
    config.SetQueryExecutionLimitBytes(50_MB);
    TControllerFixture fixture(config);

    const TActorId sender = fixture.Runtime.AllocateEdgeActor();
    auto sharedCacheConsumer = fixture.Register(sender, EMemoryConsumerKind::SharedCache);
    fixture.Runtime.Send(IEventHandle::Create(fixture.MemoryController, sender, NActors::NewEvent<TEvMemTableRegister>(1)));
    auto memTableConsumer = fixture.Runtime.GrabEdgeEvent<TEvMemTableRegistered>(sender)->Get()->Consumer;
    sharedCacheConsumer->SetConsumption(30_MB);
    memTableConsumer->SetConsumption(7_MB);

    // Nothing else allocated, so the whole elastic range fits
    fixture.Tick();
    UNIT_ASSERT_VALUES_EQUAL(fixture.Counter("Stats/Coefficient"), 1000000000);
    UNIT_ASSERT_VALUES_EQUAL(fixture.Counter("Consumer/SharedCache/Limit"), 60_MB);
    UNIT_ASSERT_VALUES_EQUAL(
        fixture.Runtime.GrabEdgeEvent<TEvConsumerLimit>(sender)->Get()->LimitBytes, 60_MB);
    UNIT_ASSERT_VALUES_EQUAL(fixture.Counter("Consumer/SharedCache/Reservation"), 30_MB);
    UNIT_ASSERT_VALUES_EQUAL(fixture.Counter("Consumer/MemTable/Limit"), 10_MB);

    // Foreign allocation leaves less than the minimums demand: the search bottoms out and the limit is the minimum
    fixture.Provider->ProcessMemoryInfo.AllocatedMemory = 120_MB;
    fixture.Tick();
    UNIT_ASSERT_VALUES_EQUAL(fixture.Counter("Stats/Coefficient"), 0);
    UNIT_ASSERT_VALUES_EQUAL(fixture.Counter("Consumer/SharedCache/Limit"), 20_MB);
    // The lower limit is recorded immediately; usage above it stays charged.
    UNIT_ASSERT_VALUES_EQUAL(fixture.Counter("Consumer/SharedCache/Reservation"), 0);
    UNIT_ASSERT_VALUES_EQUAL(fixture.Counter("Consumer/MemTable/Limit"), 10_MB);
    UNIT_ASSERT_VALUES_EQUAL(fixture.Counter("Consumer/MemTable/Reservation"), 3_MB);

    // Idle portions permissions count against Hard, not Target: 100 - 53 - 10 = 37 MB.
    fixture.Provider->ProcessMemoryInfo.AllocatedMemory = 90_MB;
    fixture.Tick();
    UNIT_ASSERT_DOUBLES_EQUAL(fixture.Counter("Stats/Coefficient") / 1e9, (37.0 - 20.0) / 40.0, 1e-5);
    UNIT_ASSERT_DOUBLES_EQUAL(fixture.Counter("Consumer/SharedCache/Limit") / double(1_MB), 37.0, 0.01);
    UNIT_ASSERT_DOUBLES_EQUAL(fixture.Counter("Consumer/SharedCache/Reservation") / double(1_MB), 7.0, 0.01);
    UNIT_ASSERT_VALUES_EQUAL(fixture.Counter("Consumer/MemTable/Limit"), 10_MB);
}

Y_UNIT_TEST_TWIN(OverLimitConsumptionConstrainsOtherConsumers, SharedCacheOverLimit) {
    NKikimrConfig::TMemoryControllerConfig config;
    config.SetHardLimitBytes(2_GB);
    config.SetTargetUtilizationBytes(1_GB);
    config.SetSharedCacheMinBytes(0);
    config.SetSharedCacheMaxBytes(256_MB);
    config.SetMemTableMinBytes(0);
    config.SetMemTableMaxBytes(256_MB);
    TControllerFixture fixture(config);
    const auto sender = fixture.Runtime.AllocateEdgeActor();
    auto cache = fixture.Register(sender, EMemoryConsumerKind::SharedCache);
    auto memTable = fixture.RegisterMemTable(sender, 1);
    auto& overLimit = SharedCacheOverLimit ? *cache : *memTable;
    const TString peerLimit =
        SharedCacheOverLimit ? "Consumer/MemTable/Limit" : "Consumer/SharedCache/Limit";

    // Lowering a limit does not immediately release the consumer's allocated memory
    overLimit.SetConsumption(960_MB);
    fixture.Provider->ProcessMemoryInfo.AllocatedMemory = 960_MB;
    fixture.Tick();
    UNIT_ASSERT_VALUES_EQUAL(fixture.Counter("Stats/OtherConsumption"), 0);
    UNIT_ASSERT_DOUBLES_EQUAL(fixture.Counter(peerLimit), static_cast<i64>(64_MB), static_cast<i64>(1_KB));
    fixture.Tick();
    UNIT_ASSERT_DOUBLES_EQUAL(fixture.Counter(peerLimit), static_cast<i64>(64_MB), static_cast<i64>(1_KB));

    // Other consumers regain their budget only after the actual footprint decreases
    overLimit.SetConsumption(128_MB);
    fixture.Provider->ProcessMemoryInfo.AllocatedMemory = 128_MB;
    fixture.Tick();
    UNIT_ASSERT_VALUES_EQUAL(fixture.Counter("Stats/OtherConsumption"), 0);
    UNIT_ASSERT_DOUBLES_EQUAL(fixture.Counter(peerLimit), static_cast<i64>(256_MB), static_cast<i64>(1_KB));
}

Y_UNIT_TEST(AllocatorPressureCapsGrowthUntilResidentMemoryFalls) {
    auto config = AllocatorPressureConfig();
    config.SetHardLimitBytes(20_GB);
    TControllerFixture fixture(config);
    const bool usesTcMalloc = TStringBuf(NMalloc::MallocInfo().Name).StartsWith("tc");
    const auto cacheActor = fixture.Runtime.AllocateEdgeActor();
    const auto cache = fixture.Register(cacheActor, EMemoryConsumerKind::SharedCache);
    cache->SetConsumption(6_GB);

    auto& memory = fixture.Provider->ProcessMemoryInfo;
    memory.AllocatedMemory = 7_GB;
    memory.AllocatorCachesMemory = 4_GB;
    memory.AnonRss = 10_GB;
    memory.Rss = 15_GB - 256_MB;

    const auto checkGrant = [&](ui64 reservation) {
        fixture.Tick();
        UNIT_ASSERT_VALUES_EQUAL(fixture.Counter("Stats/OtherConsumption"), 1_GB);
        const ui64 expected = usesTcMalloc ? reservation : 2_GB;
        UNIT_ASSERT_VALUES_EQUAL(fixture.Counter("Consumer/SharedCache/Reservation"), expected);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Counter("Consumer/SharedCache/Limit"), 6_GB + expected);
    };
    checkGrant(768_MB);

    memory.Rss = 15_GB;
    checkGrant(512_MB);
    auto& icb = fixture.Runtime.GetAppData().Icb;
    UNIT_ASSERT(icb);
    icb->CreateConfigControls(true);
    const auto target = icb->TCMallocControls.PageCacheTargetSize.AtomicLoad();
    UNIT_ASSERT(target);
    target->SetFromHtmlRequest(0);
    checkGrant(0);
    target->SetFromHtmlRequest(128_MB);
    checkGrant(128_MB);
    target->RestoreDefault();
    checkGrant(512_MB);
    memory.Rss = 16_GB;
    checkGrant(0);

    // The allocator reports less retained memory, but RSS is still high
    memory.AllocatorCachesMemory = 0;
    checkGrant(0);

    memory.Rss = 14_GB;
    checkGrant(1_GB);

    cache->SetReport(
        {
            .Used = 6_GB,
            .Demand = 6_GB,
            .IntentBytes = 1_GB,
        });
    checkGrant(0);

    cache->SetConsumption(6_GB);
    checkGrant(1_GB);
}

Y_UNIT_TEST(AllocatorPressureReservesMemTableGrowthBeforeSharedCache) {
    NKikimrConfig::TMemoryControllerConfig config;
    config.SetHardLimitBytes(2_GB);
    config.SetTargetUtilizationBytes(1_GB);
    config.SetSharedCacheMinBytes(0);
    config.SetSharedCacheMaxBytes(1_GB);
    config.SetMemTableMinBytes(0);
    config.SetMemTableMaxBytes(1_GB);
    TControllerFixture fixture(config);
    const bool usesTcMalloc = TStringBuf(NMalloc::MallocInfo().Name).StartsWith("tc");
    const auto cacheActor = fixture.Runtime.AllocateEdgeActor();
    auto cache = fixture.Register(cacheActor, EMemoryConsumerKind::SharedCache);
    cache->SetConsumption(256_MB);
    const auto memTableActor = fixture.Runtime.AllocateEdgeActor();
    fixture.RegisterMemTable(memTableActor, 1)->SetConsumption(128_MB);

    auto& memory = fixture.Provider->ProcessMemoryInfo;
    memory.AllocatedMemory = 384_MB;
    const auto checkGrants = [&](ui64 rss, ui64 memTableGrowth, ui64 cacheGrowth) {
        memory.Rss = rss;
        fixture.Tick();

        const ui64 expectedCacheGrowth = usesTcMalloc ? cacheGrowth : 640_MB - memTableGrowth;
        UNIT_ASSERT_VALUES_EQUAL(
            fixture.Counter("Consumer/MemTable/Limit"), 128_MB + memTableGrowth);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Counter("Consumer/MemTable/Reservation"), memTableGrowth);
        UNIT_ASSERT_VALUES_EQUAL(
            fixture.Counter("Consumer/SharedCache/Limit"), 256_MB + expectedCacheGrowth);
        UNIT_ASSERT_VALUES_EQUAL(
            fixture.Counter("Consumer/SharedCache/Reservation"), expectedCacheGrowth);
        UNIT_ASSERT_VALUES_EQUAL(
            fixture.Counter("Stats/ResultingConsumersConsumption"),
            384_MB + memTableGrowth + expectedCacheGrowth);
    };
    checkGrants(1536_MB, 384_MB, 0);
    checkGrants(1024_MB, 384_MB, 128_MB);
    checkGrants(896_MB, 384_MB, 256_MB);

    // Retained bytes can increase soft headroom. Pending reads still count against the MemTable ceiling.
    memory.AllocatorCachesMemory = 400_MB;
    cache->SetReport({ .Used = 256_MB, .Demand = 256_MB, .IntentBytes = 32_MB });
    constexpr ui64 MemTableRssLimit = 2_GB * 95 / 100;
    checkGrants(MemTableRssLimit - 96_MB, 64_MB, 0);
    checkGrants(MemTableRssLimit, 0, 0);
}

Y_UNIT_TEST(CompletedReadsStayReservedUntilNextRssSample) {
    NKikimrConfig::TMemoryControllerConfig config;
    config.SetHardLimitBytes(2_GB);
    config.SetTargetUtilizationBytes(1_GB);
    config.SetSharedCacheMinBytes(0);
    config.SetSharedCacheMaxBytes(1_GB);
    config.SetMemTableMinBytes(0);
    config.SetMemTableMaxBytes(1_GB);
    TControllerFixture fixture(config, false);
    const auto actor = fixture.Runtime.AllocateEdgeActor();
    auto cache = fixture.Register(actor, EMemoryConsumerKind::SharedCache);
    fixture.RegisterMemTable(fixture.Runtime.AllocateEdgeActor(), 1)->SetConsumption(128_MB);
    auto& memory = fixture.Provider->ProcessMemoryInfo;
    memory.AllocatedMemory = 384_MB;
    memory.Rss = 2_GB * 95 / 100 - 96_MB;
    const auto tick = [&] {
        fixture.Runtime.Send(
            new IEventHandle(fixture.MemoryController, actor, new TEvents::TEvWakeup()));
        fixture.Runtime.GrabEdgeEvent<TEvConsumerLimit>(actor);
        return fixture.Counter("Consumer/MemTable/Reservation");
    };
    cache->SetReport({ .Used = 256_MB, .Demand = 256_MB, .IntentBytes = 32_MB });
    fixture.Provider->AfterSample = [&] {
        cache->SetConsumption(256_MB);
    };
    UNIT_ASSERT_VALUES_EQUAL(tick(), 64_MB);
    fixture.Provider->AfterSample = {};
    UNIT_ASSERT_VALUES_EQUAL(tick(), 96_MB);
}

Y_UNIT_TEST_TWIN(MemTableMinimumGrowthReclaimsCacheWhenTargetHeadroomIsInsufficient, AtSoftLimit) {
    NKikimrConfig::TMemoryControllerConfig config;
    config.SetHardLimitBytes(2_GB);
    if (AtSoftLimit) {
        config.SetSoftLimitBytes(1_GB);
    }
    config.SetSharedCacheMinBytes(0);
    config.SetSharedCacheMaxBytes(1_GB);
    config.SetMemTableMinBytes(128_MB);
    config.SetMemTableMaxBytes(128_MB);
    TControllerFixture fixture(config);
    const auto cacheActor = fixture.Runtime.AllocateEdgeActor();
    auto cache = fixture.Register(cacheActor, EMemoryConsumerKind::SharedCache);
    cache->SetReport({ .Used = 512_MB, .Demand = 512_MB, .Reclaimable = 512_MB });
    const auto memTableActor = fixture.Runtime.AllocateEdgeActor();
    fixture.RegisterMemTable(memTableActor, 1)->SetConsumption(64_MB);

    const auto checkLimits = [&](ui64 memTableGrowth, ui64 cacheLimit) {
        fixture.Tick();
        UNIT_ASSERT_VALUES_EQUAL(
            fixture.Counter("Consumer/MemTable/Limit"), 64_MB + memTableGrowth);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Counter("Consumer/MemTable/Reservation"), memTableGrowth);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Counter("Consumer/SharedCache/Limit"), cacheLimit);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Counter("Consumer/SharedCache/Reservation"), 0);
        UNIT_ASSERT_VALUES_EQUAL(
            fixture.Counter("Stats/ResultingConsumersConsumption"), 576_MB + memTableGrowth);
    };

    auto& memory = fixture.Provider->ProcessMemoryInfo;
    memory.AllocatedMemory = 992_MB;
    checkLimits(64_MB, 480_MB);

    memory.AllocatedMemory = 1_GB;
    checkLimits(64_MB, 448_MB);

    constexpr ui64 MemTableRssLimit = 2_GB * 95 / 100;
    memory.Rss = MemTableRssLimit - 32_MB;
    checkLimits(32_MB, 480_MB);

    memory.Rss = MemTableRssLimit;
    checkLimits(0, 512_MB);
}

Y_UNIT_TEST(ZeroMemTableMinimumRespectsRssDuringBudgetSearch) {
    NKikimrConfig::TMemoryControllerConfig config;
    config.SetHardLimitBytes(2_GB);
    config.SetTargetUtilizationBytes(1_GB);
    config.SetSharedCacheMinBytes(0);
    config.SetSharedCacheMaxBytes(1_GB);
    config.SetMemTableMinBytes(0);
    config.SetMemTableMaxBytes(1_GB);
    TControllerFixture fixture(config);
    const auto cacheActor = fixture.Runtime.AllocateEdgeActor();
    auto cache = fixture.Register(cacheActor, EMemoryConsumerKind::SharedCache);
    cache->SetReport({ .Used = 512_MB, .Demand = 1_GB, .Reclaimable = 512_MB });
    const auto memTableActor = fixture.Runtime.AllocateEdgeActor();
    fixture.RegisterMemTable(memTableActor, 1)->SetConsumption(0);

    auto& memory = fixture.Provider->ProcessMemoryInfo;
    memory.AllocatorCachesMemory = 512_MB;
    memory.AllocatedMemory = 960_MB;
    memory.Rss = 2_GB * 95 / 100 - 32_MB;
    fixture.Tick();

    const bool usesTcMalloc = TStringBuf(NMalloc::MallocInfo().Name).StartsWith("tc");
    UNIT_ASSERT_VALUES_EQUAL(
        fixture.Counter("Consumer/SharedCache/Limit"), usesTcMalloc ? 512_MB : 544_MB);
    UNIT_ASSERT_VALUES_EQUAL(fixture.Counter("Consumer/MemTable/Reservation"), 32_MB);
    UNIT_ASSERT_VALUES_EQUAL(
        fixture.Counter("Consumer/SharedCache/Reservation"), usesTcMalloc ? 0 : 32_MB);
}

Y_UNIT_TEST_TWIN(PartiallyFundedMemTableMinimumLeavesCacheHeadroom, ElasticMemTable) {
    NKikimrConfig::TMemoryControllerConfig config;
    config.SetHardLimitBytes(2_GB);
    config.SetTargetUtilizationBytes(1_GB);
    config.SetSharedCacheMinBytes(0);
    config.SetSharedCacheMaxBytes(1_GB);
    config.SetMemTableMinBytes(64_MB);
    config.SetMemTableMaxBytes(ElasticMemTable ? 128_MB : 64_MB);
    TControllerFixture fixture(config);
    const auto cacheActor = fixture.Runtime.AllocateEdgeActor();
    auto cache = fixture.Register(cacheActor, EMemoryConsumerKind::SharedCache);
    cache->SetReport({ .Used = 512_MB, .Demand = 1_GB, .Reclaimable = 512_MB });
    const auto memTableActor = fixture.Runtime.AllocateEdgeActor();
    fixture.RegisterMemTable(memTableActor, 1)->SetConsumption(0);

    auto& memory = fixture.Provider->ProcessMemoryInfo;
    memory.AllocatorCachesMemory = 512_MB;
    const bool usesTcMalloc = TStringBuf(NMalloc::MallocInfo().Name).StartsWith("tc");
    const auto checkReservations = [&](ui64 allocated, ui64 headroom, ui64 memTableGrowth,
                                       ui64 cacheGrowth)
    {
        memory.AllocatedMemory = allocated;
        memory.Rss = 2_GB * 95 / 100 - headroom;
        fixture.Tick();
        UNIT_ASSERT_VALUES_EQUAL(fixture.Counter("Consumer/MemTable/Reservation"), memTableGrowth);
        const ui64 expectedCacheGrowth =
            usesTcMalloc ? Min(cacheGrowth, headroom - memTableGrowth) : cacheGrowth;
        UNIT_ASSERT_VALUES_EQUAL(
            fixture.Counter("Consumer/SharedCache/Reservation"), expectedCacheGrowth);
    };
    checkReservations(960_MB, 32_MB, 32_MB, 32_MB);
    checkReservations(961_MB, 32_MB, 32_MB, 31_MB);
    checkReservations(928_MB, 63_MB, 63_MB, 33_MB);
    checkReservations(928_MB, 64_MB, 64_MB, 32_MB);
    checkReservations(
        928_MB, 65_MB, ElasticMemTable ? 65_MB : 64_MB, ElasticMemTable ? 31_MB : 32_MB);

    cache->SetReport({ .Used = 512_MB, .Demand = 1_GB });
    checkReservations(993_MB, 32_MB, 32_MB, 0);
    UNIT_ASSERT_VALUES_EQUAL(fixture.Counter("Consumer/SharedCache/Limit"), 511_MB);
}

Y_UNIT_TEST(MemTableGrowthWithinTargetHeadroomDoesNotRelaxSoftLimit) {
    NKikimrConfig::TMemoryControllerConfig config;
    config.SetHardLimitBytes(2_GB);
    config.SetTargetUtilizationBytes(1_GB);
    config.SetSoftLimitBytes(976_MB);
    config.SetSharedCacheMinBytes(0);
    config.SetSharedCacheMaxBytes(768_MB);
    config.SetMemTableMinBytes(128_MB);
    config.SetMemTableMaxBytes(128_MB);
    TControllerFixture fixture(config);
    const auto cacheActor = fixture.Runtime.AllocateEdgeActor();
    auto cache = fixture.Register(cacheActor, EMemoryConsumerKind::SharedCache);
    cache->SetReport({ .Used = 512_MB, .Demand = 512_MB, .Reclaimable = 512_MB });
    const auto peerActor = fixture.Runtime.AllocateEdgeActor();
    auto peer = fixture.Register(peerActor, EMemoryConsumerKind::SharedCache, true);
    peer->SetReport({ .Demand = 512_MB });
    const auto memTableActor = fixture.Runtime.AllocateEdgeActor();
    fixture.RegisterMemTable(memTableActor, 1)->SetConsumption(64_MB);

    auto& memory = fixture.Provider->ProcessMemoryInfo;
    memory.AllocatedMemory = 976_MB;
    memory.AllocatorCachesMemory = 512_MB;
    memory.Rss = 2_GB * 95 / 100 - 32_MB;
    fixture.Tick();

    UNIT_ASSERT_VALUES_EQUAL(fixture.Counter("Consumer/MemTable/Reservation"), 32_MB);
    UNIT_ASSERT_VALUES_EQUAL(fixture.Counter("Consumer/SharedCache/Reservation"), 0);
    UNIT_ASSERT_VALUES_EQUAL(
        fixture.Runtime.GrabEdgeEvent<TEvConsumerLimit>(peerActor)->Get()->LimitBytes, 0);
}

Y_UNIT_TEST(AllocatorPressureCreditsMeasuredRssAndFallsBackToAllocatorFootprint) {
    auto config = AllocatorPressureConfig();
    config.SetHardLimitBytes(20_GB);
    config.SetSoftLimitBytes(12_GB);
    TProcessMemoryInfo memory{};
    memory.AllocatedMemory = 7_GB;
    memory.AllocatorCachesMemory = 8_GB - 256_MB;
    memory.AnonRss = 10_GB;
    memory.Rss = 11_GB;

    const auto checkHeadroom = [&](ui64 expectedHardLimit, ui64 expectedHeadroom) {
        bool hasMemTotalHardLimit = false;
        const ui64 hardLimit = GetHardLimitBytes(config, memory, hasMemTotalHardLimit);
        UNIT_ASSERT_VALUES_EQUAL(hardLimit, expectedHardLimit);
        const auto budget = GetResidentBudget(
            memory, 6_GB, /* intentBytes */ 0, hardLimit, hasMemTotalHardLimit,
            /* hasAllocatorRetentionStats */ true, 512_MB);
        UNIT_ASSERT_VALUES_EQUAL(budget.GrowthHeadroom, expectedHeadroom);
    };
    checkHeadroom(20_GB, 4_GB + 512_MB);

    memory.Rss.reset();
    memory.AnonRss = 15_GB - 128_MB;
    checkHeadroom(20_GB, 640_MB);

    memory.AnonRss.reset();
    checkHeadroom(20_GB, 256_MB);

    // The growth ceiling follows the effective hard limit even with an explicit soft limit
    memory.CGroupLimit = 10_GB;
    memory.Rss = 7_GB + 256_MB;
    memory.AllocatorCachesMemory = 128_MB;
    checkHeadroom(10_GB, 384_MB);
}

Y_UNIT_TEST(AllocatorPressureIgnoresCumulativeFreesWithoutRetentionStats) {
    TProcessMemoryInfo memory{};
    memory.AllocatedMemory = 7_GB;
    memory.AllocatorCachesMemory = 9_GB - 256_MB;
    memory.Rss = 17_GB;
    memory.MemTotal = 20_GB;
    memory.MemAvailable = 1_GB;
    const auto budget = GetResidentBudget(
        memory, 6_GB, /* intentBytes */ 0, 20_GB, /* hasMemTotalHardLimit */ true,
        /* hasAllocatorRetentionStats */ false, 0);
    UNIT_ASSERT_VALUES_EQUAL(budget.ExternalConsumption, 12_GB);
    UNIT_ASSERT_VALUES_EQUAL(budget.GrowthHeadroom, Max<ui64>());
}

Y_UNIT_TEST(AllocatorPressureHostBudgetDoesNotCountFileRssTwice) {
    TProcessMemoryInfo memory{};
    memory.AllocatedMemory = 7_GB;
    memory.AllocatorCachesMemory = 7_GB + 512_MB;
    memory.AnonRss = 10_GB - 256_MB;
    memory.Rss = 18_GB;
    memory.MemTotal = 20_GB;
    memory.MemAvailable = 10_GB;
    const auto budget = GetResidentBudget(
        memory, 6_GB, /* intentBytes */ 0, 20_GB, /* hasMemTotalHardLimit */ true,
        /* hasAllocatorRetentionStats */ true, 512_MB);
    UNIT_ASSERT_VALUES_EQUAL(budget.ExternalConsumption, 256_MB);
    UNIT_ASSERT_VALUES_EQUAL(budget.GrowthHeadroom, 5_GB + 512_MB);
}

Y_UNIT_TEST(ResidentBudgetUsesRssWhenAllocatorStatsAreEmpty) {
    TProcessMemoryInfo memory{};
    memory.Rss = 560_MB;
    const auto headroom = [&](ui64 inFlight) {
        return GetResidentBudget(memory, 400_MB, inFlight, 1000_MB, false, false, 0)
            .MemTableGrowthHeadroom;
    };
    UNIT_ASSERT_VALUES_EQUAL(headroom(0), 390_MB);
    UNIT_ASSERT_VALUES_EQUAL(headroom(32_MB), 358_MB);

    memory.AllocatorCachesMemory = 1_MB;
    UNIT_ASSERT_VALUES_EQUAL(headroom(0), 0);
    memory.AllocatorCachesMemory = 0;
    memory.AllocatedMemory = 300_MB;
    UNIT_ASSERT_VALUES_EQUAL(headroom(0), 290_MB);

    memory.AllocatedMemory = 0;
    memory.Rss = 350_MB;
    UNIT_ASSERT_VALUES_EQUAL(headroom(0), 550_MB);
    memory.Rss.reset();
    UNIT_ASSERT_VALUES_EQUAL(headroom(0), 550_MB);
}

Y_UNIT_TEST(HostBudgetUsesRssWhenAnonRssAndAllocatorStatsAreMissing) {
    TProcessMemoryInfo memory{};
    memory.MemTotal = 1000_MB;
    memory.MemAvailable = 400_MB;
    memory.Rss = 560_MB;
    const auto budget = [&](ui64 intentBytes) {
        return GetResidentBudget(memory, 400_MB, intentBytes, 1000_MB, true, false, 0);
    };
    UNIT_ASSERT_VALUES_EQUAL(budget(0).ExternalConsumption, 40_MB);
    UNIT_ASSERT_VALUES_EQUAL(budget(0).MemTableGrowthHeadroom, 350_MB);
    UNIT_ASSERT_VALUES_EQUAL(budget(32_MB).MemTableGrowthHeadroom, 318_MB);
}

Y_UNIT_TEST(HostBudgetChargesProcessRssOutsideConsumers) {
    NKikimrConfig::TMemoryControllerConfig config;
    config.SetTargetUtilizationBytes(500_MB);
    config.SetSharedCacheMinBytes(0);
    config.SetSharedCacheMaxBytes(512_MB);
    config.SetMemTableMinBytes(0);
    config.SetMemTableMaxBytes(0);
    TControllerFixture fixture(config, false);
    const auto actor = fixture.Runtime.AllocateEdgeActor();
    auto cache = fixture.Register(actor, EMemoryConsumerKind::SharedCache);
    cache->SetReport({ .Used = 300_MB, .Demand = 500_MB, .Reclaimable = 300_MB });
    auto& memory = fixture.Provider->ProcessMemoryInfo;
    memory.MemTotal = 1000_MB;
    memory.MemAvailable = 200_MB;
    memory.Rss = 700_MB;
    const auto tick = [&] {
        fixture.Runtime.Send(
            new IEventHandle(fixture.MemoryController, actor, new TEvents::TEvWakeup()));
        return fixture.Runtime.GrabEdgeEvent<TEvConsumerLimit>(actor)->Get()->LimitBytes;
    };
    UNIT_ASSERT_VALUES_EQUAL(tick(), 0);
    UNIT_ASSERT_VALUES_EQUAL(fixture.Counter("Stats/AllocatedMemory"), 0);
    UNIT_ASSERT_VALUES_EQUAL(fixture.Counter("Stats/ExternalConsumption"), 100_MB);
    UNIT_ASSERT_VALUES_EQUAL(fixture.Counter("Stats/OtherConsumption"), 400_MB);
    UNIT_ASSERT_VALUES_EQUAL(fixture.Counter("Stats/TargetConsumersConsumption"), 0);
    UNIT_ASSERT_VALUES_EQUAL(fixture.Counter("Consumer/SharedCache/Reservation"), 0);

    memory.MemAvailable = 600_MB;
    memory.AnonRss = 350_MB;
    UNIT_ASSERT_VALUES_EQUAL(tick(), 400_MB);
    UNIT_ASSERT_VALUES_EQUAL(fixture.Counter("Stats/ExternalConsumption"), 50_MB);
    UNIT_ASSERT_VALUES_EQUAL(fixture.Counter("Stats/OtherConsumption"), 50_MB);
    UNIT_ASSERT_VALUES_EQUAL(fixture.Counter("Consumer/SharedCache/Reservation"), 100_MB);
}

Y_UNIT_TEST(AllocatorPressureHostBudgetUsesAllocatorFootprintWhenRssIsMissing) {
    TProcessMemoryInfo memory{};
    memory.AllocatedMemory = 7_GB;
    memory.AllocatorCachesMemory = 1_GB;
    memory.MemTotal = 20_GB;
    memory.MemAvailable = 1_GB;
    const auto budget = GetResidentBudget(
        memory, 6_GB, /* intentBytes */ 0, 20_GB, /* hasMemTotalHardLimit */ true,
        /* hasAllocatorRetentionStats */ true, 512_MB);
    UNIT_ASSERT_VALUES_EQUAL(budget.ExternalConsumption, 11_GB);
    UNIT_ASSERT_VALUES_EQUAL(budget.GrowthHeadroom, 0);
}

Y_UNIT_TEST(LargePageCacheTargetCapsSharedCacheGrowthAtRssCeiling) {
    NKikimrConfig::TMemoryControllerConfig config;
    config.SetHardLimitBytes(4_GB);
    config.SetTargetUtilizationBytes(2_GB);
    config.SetSharedCacheMinBytes(0);
    config.SetSharedCacheMaxBytes(2_GB);
    config.SetMemTableMinBytes(0);
    config.SetMemTableMaxBytes(0);
    TControllerFixture fixture(config);
    auto& icb = fixture.Runtime.GetAppData().Icb;
    UNIT_ASSERT(icb);
    icb->CreateConfigControls(true);
    const auto target = icb->TCMallocControls.PageCacheTargetSize.AtomicLoad();
    UNIT_ASSERT(target);
    target->SetFromHtmlRequest(1536_MB);
    const auto cacheActor = fixture.Runtime.AllocateEdgeActor();
    auto cache = fixture.Register(cacheActor, EMemoryConsumerKind::SharedCache);
    cache->SetReport({ .Used = 1_GB, .Demand = 2_GB, .Reclaimable = 1_GB });
    auto& memory = fixture.Provider->ProcessMemoryInfo;
    memory.AllocatedMemory = 1536_MB;
    memory.AllocatorCachesMemory = 1536_MB;
    const bool usesTcMalloc = TStringBuf(NMalloc::MallocInfo().Name).StartsWith("tc");
    const auto checkGrant = [&](ui64 rss, ui64 headroom) {
        memory.Rss = rss;
        fixture.Tick();
        UNIT_ASSERT_VALUES_EQUAL(
            fixture.Counter("Consumer/SharedCache/Reservation"), usesTcMalloc ? headroom : 512_MB);
    };
    checkGrant(4_GB - 64_MB, 0);
    checkGrant(4_GB * 95 / 100 - 128_MB, 128_MB);
    target->RestoreDefault();
}

Y_UNIT_TEST(AllocatorGrowthAccountsForOutstandingConsumerUsage) {
    TProcessMemoryInfo memory{};
    memory.AllocatedMemory = 250_MB;
    memory.AllocatorCachesMemory = 400_MB;
    memory.Rss = 650_MB;

    const auto headroom = [&](ui64 consumersConsumption, ui64 intentBytes = 0) {
        return GetResidentBudget(
                   memory, consumersConsumption, intentBytes, 1000_MB,
                   /* hasMemTotalHardLimit */ false,
                   /* hasAllocatorRetentionStats */ true, 512_MB)
            .GrowthHeadroom;
    };
    // The 95% RSS ceiling leaves 300 MiB before pending usage
    UNIT_ASSERT_VALUES_EQUAL(headroom(350_MB), 200_MB);
    UNIT_ASSERT_VALUES_EQUAL(headroom(325_MB), 225_MB);
    UNIT_ASSERT_VALUES_EQUAL(headroom(325_MB, 50_MB), 225_MB);

    memory.Rss = 700_MB;
    UNIT_ASSERT_VALUES_EQUAL(headroom(325_MB), 175_MB);

    // Process allocations include unrelated memory and exceed the SharedCache report
    memory.AllocatedMemory = 700_MB;
    memory.AllocatorCachesMemory = 0;
    UNIT_ASSERT_VALUES_EQUAL(headroom(600_MB), 50_MB);
    UNIT_ASSERT_VALUES_EQUAL(headroom(600_MB, 200_MB), 0);
}

Y_UNIT_TEST(AllocatorPressureGrowthLimitIsIndependentOfLiveSoftLimit) {
    auto config = AllocatorPressureConfig();
    config.SetHardLimitBytes(20_GB);
    config.SetSoftLimitBytes(12_GB);
    TProcessMemoryInfo memory{};
    memory.AllocatedMemory = 7_GB;
    memory.AllocatorCachesMemory = 4_GB;
    memory.AnonRss = 10_GB;

    bool hasMemTotalHardLimit = false;
    const ui64 hardLimit = GetHardLimitBytes(config, memory, hasMemTotalHardLimit);
    UNIT_ASSERT_VALUES_EQUAL(GetSoftLimitBytes(config, hardLimit), 12_GB);
    const auto checkHeadroom = [&](ui64 rss, ui64 expected, ui64 target) {
        memory.Rss = rss;
        const auto budget = GetResidentBudget(
            memory, 6_GB, /* intentBytes */ 0, hardLimit, hasMemTotalHardLimit,
            /* hasAllocatorRetentionStats */ true, target);
        UNIT_ASSERT_VALUES_EQUAL(budget.GrowthHeadroom, expected);
    };
    checkHeadroom(14_GB - 256_MB, 1_GB + 768_MB, 512_MB);
    checkHeadroom(14_GB, 1_GB + 512_MB, 512_MB);
    checkHeadroom(15_GB - 256_MB, 768_MB, 512_MB);
    checkHeadroom(15_GB, 512_MB, 512_MB);
    checkHeadroom(15_GB, 0, 0);
    checkHeadroom(15_GB, 128_MB, 128_MB);
    checkHeadroom(15_GB + 512_MB, 0, 512_MB);
}

Y_UNIT_TEST(OverTargetConsumptionLimitsElasticConsumers) {
    NKikimrConfig::TMemoryControllerConfig config;
    config.SetHardLimitBytes(2_GB);
    config.SetSoftLimitBytes(1536_MB);
    config.SetTargetUtilizationBytes(1_GB);
    config.SetSharedCacheMinBytes(0);
    config.SetSharedCacheMaxBytes(1_GB);
    config.SetMemTableMinBytes(0);
    config.SetMemTableMaxBytes(1_GB);
    TControllerFixture fixture(config);
    const auto sender = fixture.Runtime.AllocateEdgeActor();
    auto cache = fixture.Register(sender, EMemoryConsumerKind::SharedCache);
    auto memTable = fixture.RegisterMemTable(sender, 1);

    cache->SetReport({ .Used = 513_MB, .Demand = 513_MB, .Reclaimable = 513_MB });
    memTable->SetConsumption(512_MB);
    fixture.Provider->ProcessMemoryInfo.AllocatedMemory = 1025_MB;
    fixture.Tick();
    UNIT_ASSERT_VALUES_EQUAL(fixture.Counter("Stats/ResultingConsumersConsumption"), 1025_MB);
    UNIT_ASSERT_DOUBLES_EQUAL(
        static_cast<i64>(512_MB), fixture.Counter("Consumer/SharedCache/Limit"),
        static_cast<i64>(1_KB));
    UNIT_ASSERT_DOUBLES_EQUAL(
        static_cast<i64>(512_MB), fixture.Counter("Consumer/MemTable/Limit"),
        static_cast<i64>(1_KB));

    cache->SetReport({ .Used = 1025_MB, .Demand = 1025_MB, .Reclaimable = 1025_MB });
    memTable->SetConsumption(0);
    fixture.Tick();
    UNIT_ASSERT_VALUES_EQUAL(fixture.Counter("Stats/ResultingConsumersConsumption"), 1025_MB);
    UNIT_ASSERT_DOUBLES_EQUAL(
        static_cast<i64>(1_GB), fixture.Counter("Consumer/SharedCache/Limit"),
        static_cast<i64>(1_KB));
    UNIT_ASSERT_VALUES_EQUAL(fixture.Counter("Consumer/MemTable/Limit"), 0);

    auto checkRecovery = [&](ui64 cacheConsumption, ui64 memTableLimit) {
        cache->SetConsumption(cacheConsumption);
        fixture.Provider->ProcessMemoryInfo.AllocatedMemory = cacheConsumption;
        fixture.Tick();
        UNIT_ASSERT_VALUES_EQUAL(fixture.Counter("Stats/ResultingConsumersConsumption"), 1_GB);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Counter("Consumer/SharedCache/Limit"), 512_MB);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Counter("Consumer/MemTable/Limit"), memTableLimit);
    };
    checkRecovery(1024_MB, 0);
    checkRecovery(1023_MB, 1_MB);
    checkRecovery(512_MB, 512_MB);
}

Y_UNIT_TEST(PinnedCacheConsumptionConstrainsMemTableReclaim) {
    NKikimrConfig::TMemoryControllerConfig config;
    config.SetHardLimitBytes(2_GB);
    config.SetSoftLimitBytes(1536_MB);
    config.SetTargetUtilizationBytes(1_GB);
    config.SetSharedCacheMinBytes(0);
    config.SetSharedCacheMaxBytes(1_GB);
    config.SetMemTableMinBytes(0);
    config.SetMemTableMaxBytes(1_GB);
    TControllerFixture fixture(config);
    const auto sender = fixture.Runtime.AllocateEdgeActor();
    auto cache = fixture.Register(sender, EMemoryConsumerKind::SharedCache);
    auto memTable = fixture.RegisterMemTable(sender, 1);

    cache->SetConsumption(1000_MB);
    memTable->SetConsumption(100_MB);
    fixture.Provider->ProcessMemoryInfo.AllocatedMemory = 1100_MB;
    fixture.Tick();
    UNIT_ASSERT_VALUES_EQUAL(fixture.Counter("Stats/ResultingConsumersConsumption"), 1100_MB);
    UNIT_ASSERT_VALUES_EQUAL(fixture.Counter("Consumer/SharedCache/Limit"), 24_MB);
    UNIT_ASSERT_VALUES_EQUAL(fixture.Counter("Consumer/MemTable/Limit"), 24_MB);
}

Y_UNIT_TEST(ReclaimUsesRealSharedCachePassiveBytesOnNextTick) {
    const TString body(64_KB, 'x');
    NPageCollection::TRecord record(0);
    record.Push(TLogoBlobID(1, 1, 1, 1, body.size(), 0));
    record.Push(ui32(NTable::NPage::EPage::DataPage), body);
    auto raw = record.Finish();
    const NPageCollection::TLargeGlobId id(0, TLogoBlobID(1, 1, 10, 1, raw.size(), 0), raw.size());
    const auto collection =
        MakeIntrusiveConst<NPageCollection::TPageCollection>(id, std::move(raw));
    const auto location = collection->GetLocation(0);
    const ui64 pageBytes = sizeof(TPage) + location.Size;
    const ui64 cacheUsed = pageBytes + collection->GetMetadataMemoryUsage();

    NKikimrConfig::TMemoryControllerConfig config;
    config.SetHardLimitBytes(512_KB);
    config.SetSoftLimitBytes(512_KB);
    config.SetTargetUtilizationBytes(cacheUsed + 16_KB);
    config.SetSharedCacheMinBytes(32_KB);
    config.SetSharedCacheMaxBytes(32_KB);
    config.SetMemTableMinBytes(0);
    config.SetMemTableMaxBytes(32_KB);
    TControllerFixture fixture(config, false);
    auto& runtime = fixture.Runtime;
    runtime.RegisterService(MakeMemoryControllerId(), fixture.MemoryController);

    const auto timeout = TDuration::Seconds(5);
    TSharedCacheConfig cacheConfig;
    cacheConfig.SetMemoryLimit(128_KB);
    cacheConfig.SetActivePagesReservationPercent(0);
    cacheConfig.SetMaxLimitDecreaseStepBytes(0);
    NActors::TWaitForFirstEvent<TEvConsumerRegistered> registered(runtime);
    const auto cacheActor =
        runtime.Register(CreateSharedPageCache(cacheConfig, fixture.CountersRoot));
    registered.Wait(timeout);
    const TSharedPageCacheCounters counters(
        GetServiceCounters(fixture.CountersRoot, "tablets")->GetSubgroup("type", "S_CACHE"));

    const auto reader = runtime.AllocateEdgeActor();
    auto saved = NActors::MakeEventUnique<TEvSaveCompactedPages>(collection);
    auto page = MakeIntrusive<TPage>(
        location.Offset, location.Size, location.Type, location.Crc32, nullptr);
    page->ProvideBody(TSharedData::Copy(body.data(), body.size()));
    saved->Pages.push_back(std::move(page));
    runtime.Send(IEventHandle::Create(cacheActor, reader, saved.release()));
    runtime.Send(IEventHandle::Create(
        cacheActor, reader,
        NActors::NewEvent<TEvRequest>(NTabletFlatExecutor::NBlockIO::EPriority::Fast, collection, TVector<NKikimr::NTable::NPage::TPageLocation>{ location })));
    // Keep the reply alive across both ticks so eviction leaves the body in the passive tier.
    const auto reply = runtime.GrabEdgeEvent<TEvResult>(reader, timeout);
    UNIT_ASSERT(reply);
    UNIT_ASSERT_VALUES_EQUAL(reply->Get()->Status, NKikimrProto::OK);
    UNIT_ASSERT_VALUES_EQUAL(reply->Get()->Pages.size(), 1);
    UNIT_ASSERT_VALUES_EQUAL(counters.ActiveBytes->Val(), pageBytes);
    UNIT_ASSERT_VALUES_EQUAL(counters.UsedBytes->Val(), cacheUsed);

    const auto peerActor = runtime.AllocateEdgeActor();
    runtime.Send(IEventHandle::Create(
        fixture.MemoryController, peerActor,
        NActors::NewEvent<TEvConsumerRegister>(EMemoryConsumerKind::SharedCache, 0, Max<ui64>(), true)));
    const auto peerRegistered = runtime.GrabEdgeEvent<TEvConsumerRegistered>(peerActor, timeout);
    UNIT_ASSERT(peerRegistered);
    peerRegistered->Get()->Consumer->SetReport({ .Demand = cacheUsed });
    const auto memTableOwner = runtime.AllocateEdgeActor();
    runtime.Send(
        IEventHandle::Create(fixture.MemoryController, memTableOwner, NActors::NewEvent<TEvMemTableRegister>(1)));
    const auto memTableRegistered =
        runtime.GrabEdgeEvent<TEvMemTableRegistered>(memTableOwner, timeout);
    UNIT_ASSERT(memTableRegistered);
    memTableRegistered->Get()->Consumer->SetConsumption(32_KB);
    fixture.Provider->ProcessMemoryInfo.AllocatedMemory = cacheUsed + 32_KB;
    const auto wakeController = [&] {
        runtime.Send(IEventHandle::Create(fixture.MemoryController, reader, NActors::NewEvent<TEvents::TEvWakeup>()));
    };

    wakeController();
    runtime.WaitFor(
        "cache page becomes passive",
        [&] {
            return counters.ActiveBytes->Val() == 0
                && counters.PassiveBytes->Val() == static_cast<i64>(pageBytes);
        },
        timeout);
    UNIT_ASSERT_VALUES_EQUAL(counters.UsedBytes->Val(), cacheUsed);
    UNIT_ASSERT_VALUES_EQUAL(fixture.Counter("Consumer/MemTable/Limit"), 32_KB);
    UNIT_ASSERT_VALUES_EQUAL(fixture.Counter("Consumer/SharedCache/Reclaimable"), pageBytes);
    UNIT_ASSERT_VALUES_EQUAL(fixture.Counter("Consumer/SharedCache/Reservation"), 0);
    const auto peerLimit = runtime.GrabEdgeEvent<TEvConsumerLimit>(peerActor, timeout);
    UNIT_ASSERT(peerLimit);
    UNIT_ASSERT_VALUES_EQUAL(peerLimit->Get()->LimitBytes, 0);

    wakeController();
    const auto compact = runtime.GrabEdgeEvent<TEvMemTableCompact>(memTableOwner, timeout);
    UNIT_ASSERT(compact);
    UNIT_ASSERT_VALUES_EQUAL(compact->Get()->Table, 1u);
    UNIT_ASSERT_VALUES_EQUAL(fixture.Counter("Consumer/MemTable/Limit"), 16_KB);
    UNIT_ASSERT_VALUES_EQUAL(fixture.Counter("Consumer/SharedCache/Reclaimable"), 0);
    UNIT_ASSERT_VALUES_EQUAL(fixture.Counter("Consumer/SharedCache/Reservation"), 0);
    UNIT_ASSERT_VALUES_EQUAL(fixture.Counter("Consumer/MemTable/Reservation"), 0);
    UNIT_ASSERT_VALUES_EQUAL(
        fixture.Counter("Stats/ResultingConsumersConsumption"), cacheUsed + 32_KB);
    UNIT_ASSERT_VALUES_EQUAL(counters.UsedBytes->Val(), cacheUsed);
}

Y_UNIT_TEST(ReclaimFallsBackToNominalLimitsWhenForecastCannotFit) {
    NKikimrConfig::TMemoryControllerConfig config;
    config.SetHardLimitBytes(1000_MB);
    TControllerFixture fixture(config);
    const auto cacheActor = fixture.Runtime.AllocateEdgeActor();
    auto cache = fixture.Register(cacheActor, EMemoryConsumerKind::SharedCache);
    cache->SetReport(
        {
            .Used = 400_MB,
            .Demand = 400_MB,
            .Reclaimable = 50_MB,
            .MetadataBytes = 350_MB,
            .ActivePagesReservationPercent = 50,
        });
    const auto memTableActor = fixture.Runtime.AllocateEdgeActor();
    fixture.RegisterMemTable(memTableActor, 1)->SetConsumption(20_MB);
    fixture.Provider->ProcessMemoryInfo.AllocatedMemory = 620_MB;

    fixture.Tick();
    const auto cacheLimit =
        fixture.Runtime.GrabEdgeEvent<TEvConsumerLimit>(cacheActor)->Get()->LimitBytes;
    UNIT_ASSERT_VALUES_EQUAL(cacheLimit, 284_MB + 384_KB);
    UNIT_ASSERT_VALUES_EQUAL(fixture.Counter("Consumer/MemTable/Limit"), 15_MB + 640_KB);
    UNIT_ASSERT_VALUES_EQUAL(fixture.Counter("Consumer/SharedCache/Reservation"), 0);
    UNIT_ASSERT_VALUES_EQUAL(fixture.Counter("Consumer/MemTable/Reservation"), 0);
    UNIT_ASSERT_VALUES_EQUAL(fixture.Counter("Stats/ResultingConsumersConsumption"), 420_MB);
}

Y_UNIT_TEST_TWIN(ReclaimAccountsForCacheReservationAtDeliveredLimit, WithDemandOnlyConsumer) {
    NKikimrConfig::TMemoryControllerConfig config;
    config.SetHardLimitBytes(2_GB);
    config.SetSoftLimitBytes(2_GB);
    config.SetTargetUtilizationBytes(WithDemandOnlyConsumer ? 2024_MB : 1_GB);
    config.SetSharedCacheMinBytes(0);
    config.SetSharedCacheMaxBytes(2_GB);
    config.SetMemTableMinBytes(0);
    config.SetMemTableMaxBytes(2_GB);
    TControllerFixture fixture(config);
    const auto cacheActor = fixture.Runtime.AllocateEdgeActor();
    auto cache = fixture.Register(cacheActor, EMemoryConsumerKind::SharedCache);
    cache->SetReport(
        {
            .Used = 1000_MB,
            .Demand = 1000_MB,
            .Reclaimable = 400_MB,
            .ActivePagesReservationPercent = 50,
        });
    if (WithDemandOnlyConsumer) {
        const auto demandOnlyActor = fixture.Runtime.AllocateEdgeActor();
        auto demandOnly = fixture.Register(demandOnlyActor, EMemoryConsumerKind::SharedCache, true);
        demandOnly->SetConsumption(1000_MB);
    }
    const auto memTableActor = fixture.Runtime.AllocateEdgeActor();
    auto memTable = fixture.RegisterMemTable(memTableActor, 1);
    memTable->SetConsumption(28_MB);
    const ui64 allocatedMemory = WithDemandOnlyConsumer ? 2028_MB : 1028_MB;
    fixture.Provider->ProcessMemoryInfo.AllocatedMemory = allocatedMemory;

    fixture.Tick();
    UNIT_ASSERT_VALUES_EQUAL(
        fixture.Counter("Stats/ResultingConsumersConsumption"), allocatedMemory);
    UNIT_ASSERT_VALUES_EQUAL(
        fixture.Counter("Consumer/SharedCache/Limit"), WithDemandOnlyConsumer ? 1408_MB : 792_MB);
    UNIT_ASSERT_VALUES_EQUAL(fixture.Counter("Consumer/MemTable/Limit"), 28_MB);
    auto cacheLimit = fixture.Runtime.GrabEdgeEvent<TEvConsumerLimit>(cacheActor);
    UNIT_ASSERT_VALUES_EQUAL(cacheLimit->Get()->LimitBytes, 792_MB);
}

Y_UNIT_TEST(GrowthRedistributesCappedCacheShareAtMaximumLimit) {
    NKikimrConfig::TMemoryControllerConfig config;
    config.SetHardLimitBytes(2_GB);
    config.SetSoftLimitBytes(2_GB);
    config.SetTargetUtilizationBytes(1_GB);
    config.SetSharedCacheMinBytes(0);
    config.SetSharedCacheMaxBytes(1_GB);
    config.SetMemTableMinBytes(0);
    config.SetMemTableMaxBytes(0);
    TControllerFixture fixture(config);
    const auto cacheActor = fixture.Runtime.AllocateEdgeActor();
    auto cache = fixture.Register(cacheActor, EMemoryConsumerKind::SharedCache);
    cache->SetReport({ .Used = 64_MB, .Demand = 64_MB, .LimitCap = 64_MB });

    const auto peerActor = fixture.Runtime.AllocateEdgeActor();
    auto peer = fixture.Register(peerActor, EMemoryConsumerKind::SharedCache, true);
    peer->SetReport({ .Demand = 960_MB });
    fixture.Provider->ProcessMemoryInfo.AllocatedMemory = 64_MB;

    fixture.Tick();
    UNIT_ASSERT_VALUES_EQUAL(fixture.Counter("Stats/ResultingConsumersConsumption"), 1_GB);
    UNIT_ASSERT_VALUES_EQUAL(
        fixture.Runtime.GrabEdgeEvent<TEvConsumerLimit>(cacheActor)->Get()->LimitBytes, 64_MB);
    UNIT_ASSERT_VALUES_EQUAL(
        fixture.Runtime.GrabEdgeEvent<TEvConsumerLimit>(peerActor)->Get()->LimitBytes, 960_MB);
}

Y_UNIT_TEST(MaximumCacheLimitFitsBudget) {
    NKikimrConfig::TMemoryControllerConfig config;
    config.SetHardLimitBytes(2_GB);
    config.SetSoftLimitBytes(2_GB);
    config.SetTargetUtilizationBytes(1_GB);
    config.SetSharedCacheMinBytes(0);
    config.SetSharedCacheMaxBytes(2_GB);
    config.SetMemTableMinBytes(0);
    config.SetMemTableMaxBytes(64_MB);
    TControllerFixture fixture(config);
    fixture.Provider->ProcessMemoryInfo.AllocatedMemory = 1_GB - 1_KB;
    const auto cacheActor = fixture.Runtime.AllocateEdgeActor();
    fixture.Register(cacheActor, EMemoryConsumerKind::SharedCache);

    fixture.Tick();
    auto cacheLimit = fixture.Runtime.GrabEdgeEvent<TEvConsumerLimit>(cacheActor);
    UNIT_ASSERT_GE(cacheLimit->Get()->LimitBytes, ui64{ 960 });
    UNIT_ASSERT_LE(cacheLimit->Get()->LimitBytes, 1_KB);
    UNIT_ASSERT_LE(fixture.Counter("Stats/ResultingConsumersConsumption"), static_cast<i64>(1_KB));
}

Y_UNIT_TEST_TWIN(GrowthHonorsCacheLimitCap, MemTableAlreadyUsesBudget) {
    NKikimrConfig::TMemoryControllerConfig config;
    config.SetHardLimitBytes(2_GB);
    config.SetSoftLimitBytes(2_GB);
    config.SetTargetUtilizationBytes(1_GB);
    config.SetSharedCacheMinBytes(0);
    config.SetSharedCacheMaxBytes(1_GB);
    config.SetMemTableMinBytes(0);
    config.SetMemTableMaxBytes(1_GB);
    TControllerFixture fixture(config);
    const auto cacheActor = fixture.Runtime.AllocateEdgeActor();
    auto cache = fixture.Register(cacheActor, EMemoryConsumerKind::SharedCache);
    const ui64 cacheBytes = MemTableAlreadyUsesBudget ? 0 : 128_MB;
    cache->SetReport({ .Used = cacheBytes, .Demand = cacheBytes, .LimitCap = 128_MB });

    const auto memTableActor = fixture.Runtime.AllocateEdgeActor();
    auto memTable = fixture.RegisterMemTable(memTableActor, 1);
    const ui64 memTableBytes = MemTableAlreadyUsesBudget ? 1000_MB : 0;
    memTable->SetConsumption(memTableBytes);
    fixture.Provider->ProcessMemoryInfo.AllocatedMemory = cacheBytes + memTableBytes;

    fixture.Tick();
    UNIT_ASSERT_VALUES_EQUAL(fixture.Counter("Stats/ResultingConsumersConsumption"), 1_GB);
    const ui64 cacheLimit = MemTableAlreadyUsesBudget ? 24_MB : 128_MB;
    UNIT_ASSERT_VALUES_EQUAL(fixture.Counter("Consumer/SharedCache/Limit"), cacheLimit);
    UNIT_ASSERT_VALUES_EQUAL(
        fixture.Counter("Consumer/SharedCache/Reservation"), cacheLimit - cacheBytes);
    UNIT_ASSERT_VALUES_EQUAL(fixture.Counter("Consumer/MemTable/Limit"), 896_MB);
    UNIT_ASSERT_VALUES_EQUAL(
        fixture.Runtime.GrabEdgeEvent<TEvConsumerLimit>(cacheActor)->Get()->LimitBytes, cacheLimit);
}

Y_UNIT_TEST(GrowthRetainsCacheUsageWithoutGrantingPeerHeadroom) {
    NKikimrConfig::TMemoryControllerConfig config;
    config.SetHardLimitBytes(2_GB);
    config.SetSoftLimitBytes(1536_MB);
    config.SetTargetUtilizationBytes(1_GB);
    config.SetSharedCacheMinBytes(0);
    config.SetSharedCacheMaxBytes(1_GB);
    config.SetMemTableMinBytes(0);
    config.SetMemTableMaxBytes(1_GB);
    TControllerFixture fixture(config);
    const auto cacheActor = fixture.Runtime.AllocateEdgeActor();
    auto cache = fixture.Register(cacheActor, EMemoryConsumerKind::SharedCache);
    cache->SetConsumption(1000_MB);

    const auto peerActor = fixture.Runtime.AllocateEdgeActor();
    auto peer = fixture.Register(peerActor, EMemoryConsumerKind::SharedCache, true);
    peer->SetReport({ .Demand = 1000_MB });

    const auto memTableActor = fixture.Runtime.AllocateEdgeActor();
    auto memTable = fixture.RegisterMemTable(memTableActor, 1);
    memTable->SetConsumption(24_MB);
    fixture.Provider->ProcessMemoryInfo.AllocatedMemory = 1_GB;

    fixture.Tick();
    UNIT_ASSERT_VALUES_EQUAL(fixture.Counter("Stats/ResultingConsumersConsumption"), 1_GB);
    UNIT_ASSERT_VALUES_EQUAL(fixture.Counter("Consumer/SharedCache/Limit"), 288_MB);
    UNIT_ASSERT_VALUES_EQUAL(fixture.Counter("Consumer/SharedCache/Reservation"), 0);
    UNIT_ASSERT_VALUES_EQUAL(fixture.Counter("Consumer/MemTable/Limit"), 24_MB);
    UNIT_ASSERT_VALUES_EQUAL(
        fixture.Runtime.GrabEdgeEvent<TEvConsumerLimit>(cacheActor)->Get()->LimitBytes, 288_MB);
    UNIT_ASSERT_VALUES_EQUAL(
        fixture.Runtime.GrabEdgeEvent<TEvConsumerLimit>(peerActor)->Get()->LimitBytes, 0);
}

Y_UNIT_TEST(GrowthRetainsDemandOnlyUsageWithUnevenDemands) {
    NKikimrConfig::TMemoryControllerConfig config;
    config.SetHardLimitBytes(20_GB);
    TControllerFixture fixture(config);
    const auto cacheActor = fixture.Runtime.AllocateEdgeActor();
    auto cache = fixture.Register(cacheActor, EMemoryConsumerKind::SharedCache);
    cache->SetConsumption(2_GB);
    const auto peerActor = fixture.Runtime.AllocateEdgeActor();
    auto peer = fixture.Register(peerActor, EMemoryConsumerKind::SharedCache, true);
    const ui64 peerUsed = 6_GB + 768_MB;
    peer->SetReport({ .Used = peerUsed, .Demand = 20_GB });
    fixture.Provider->ProcessMemoryInfo.AllocatedMemory = 9_GB + 256_MB;

    fixture.Tick();
    const auto cacheLimit =
        fixture.Runtime.GrabEdgeEvent<TEvConsumerLimit>(cacheActor)->Get()->LimitBytes;
    const auto peerLimit =
        fixture.Runtime.GrabEdgeEvent<TEvConsumerLimit>(peerActor)->Get()->LimitBytes;
    UNIT_ASSERT_GE(peerLimit, peerUsed);
    const ui64 projectedUsage = 512_MB
        + Max(cacheLimit, 2_GB)
        + peerLimit
        + static_cast<ui64>(fixture.Counter("Consumer/MemTable/Limit"));
    UNIT_ASSERT_LE(projectedUsage, 10_GB);
}

Y_UNIT_TEST(ReclaimKeepsResidentShareWithIdlePeer) {
    NKikimrConfig::TMemoryControllerConfig config;
    config.SetHardLimitBytes(4_GB);
    config.SetSoftLimitBytes(2_GB);
    config.SetTargetUtilizationBytes(1_GB);
    config.SetSharedCacheMinBytes(0);
    config.SetSharedCacheMaxBytes(2_GB);
    config.SetMemTableMinBytes(0);
    config.SetMemTableMaxBytes(2_GB);
    TControllerFixture fixture(config);
    const auto cacheActor = fixture.Runtime.AllocateEdgeActor();
    auto cache = fixture.Register(cacheActor, EMemoryConsumerKind::SharedCache);
    cache->SetReport({ .Used = 900_MB, .Demand = 900_MB, .Reclaimable = 900_MB });
    const auto peerActor = fixture.Runtime.AllocateEdgeActor();
    fixture.Register(peerActor, EMemoryConsumerKind::SharedCache, true)
        ->SetReport({ .Demand = 900_MB });
    const auto memTableActor = fixture.Runtime.AllocateEdgeActor();
    fixture.RegisterMemTable(memTableActor, 1)->SetConsumption(125_MB);
    fixture.Provider->ProcessMemoryInfo.AllocatedMemory = 1025_MB;

    fixture.Tick();
    const auto cacheLimit =
        fixture.Runtime.GrabEdgeEvent<TEvConsumerLimit>(cacheActor)->Get()->LimitBytes;
    UNIT_ASSERT_DOUBLES_EQUAL(
        static_cast<i64>(cacheLimit), static_cast<i64>(899_MB), static_cast<i64>(1_KB));
    UNIT_ASSERT_VALUES_EQUAL(fixture.Counter("Consumer/MemTable/Limit"), 125_MB);
    UNIT_ASSERT_VALUES_EQUAL(fixture.Counter("Consumer/SharedCache/Reservation"), 0);
    UNIT_ASSERT_VALUES_EQUAL(
        fixture.Runtime.GrabEdgeEvent<TEvConsumerLimit>(peerActor)->Get()->LimitBytes, 0);
}

Y_UNIT_TEST(ReclaimMinimumDoesNotFundIdleRegistrantsFromPinnedUsage) {
    NKikimrConfig::TMemoryControllerConfig config;
    config.SetHardLimitBytes(2_GB);
    config.SetTargetUtilizationBytes(1_GB);
    TControllerFixture fixture(config);
    const auto cacheActor = fixture.Runtime.AllocateEdgeActor();
    auto cache = fixture.Register(cacheActor, EMemoryConsumerKind::SharedCache);
    cache->SetConsumption(1000_MB);

    const auto peerActor = fixture.Runtime.AllocateEdgeActor();
    auto peer = fixture.Register(peerActor, EMemoryConsumerKind::SharedCache, true);
    peer->SetReport({ .Demand = 1000_MB });

    const auto memTableActor = fixture.Runtime.AllocateEdgeActor();
    auto memTable = fixture.RegisterMemTable(memTableActor, 1);
    memTable->SetConsumption(24_MB);
    fixture.Provider->ProcessMemoryInfo.AllocatedMemory = 1_GB;

    fixture.Tick();
    UNIT_ASSERT_VALUES_EQUAL(fixture.Counter("Stats/ResultingConsumersConsumption"), 1_GB);
    UNIT_ASSERT_DOUBLES_EQUAL(
        fixture.Counter("Consumer/SharedCache/Limit") / double(1_MB), 543.6, 0.001);
    UNIT_ASSERT_VALUES_EQUAL(fixture.Counter("Consumer/SharedCache/Reservation"), 0);
    UNIT_ASSERT_VALUES_EQUAL(fixture.Counter("Consumer/MemTable/Limit"), 24_MB);
    UNIT_ASSERT_DOUBLES_EQUAL(
        fixture.Runtime.GrabEdgeEvent<TEvConsumerLimit>(cacheActor)->Get()->LimitBytes
            / double(1_MB),
        543.6, 0.001);
    UNIT_ASSERT_VALUES_EQUAL(
        fixture.Runtime.GrabEdgeEvent<TEvConsumerLimit>(peerActor)->Get()->LimitBytes, 0);
}

Y_UNIT_TEST(SoftLimitReductionUsesExactProjectedUsage) {
    NKikimrConfig::TMemoryControllerConfig config;
    config.SetHardLimitBytes(1000);
    config.SetSoftLimitBytes(500);
    config.SetTargetUtilizationBytes(700);
    config.SetMemTableMinBytes(10);
    config.SetMemTableMaxBytes(10);
    config.SetSharedCacheMinBytes(600);
    config.SetSharedCacheMaxBytes(600);
    TControllerFixture fixture(config);
    const auto cacheActor = fixture.Runtime.AllocateEdgeActor();
    fixture.Register(cacheActor, EMemoryConsumerKind::SharedCache);

    fixture.Tick();
    UNIT_ASSERT_VALUES_EQUAL(fixture.Counter("Consumer/MemTable/Limit"), 10);
    UNIT_ASSERT_VALUES_EQUAL(fixture.Counter("Consumer/SharedCache/Limit"), 490);
    UNIT_ASSERT_VALUES_EQUAL(fixture.Counter("Stats/ResultingConsumersConsumption"), 500);
    UNIT_ASSERT_VALUES_EQUAL(
        fixture.Runtime.GrabEdgeEvent<TEvConsumerLimit>(cacheActor)->Get()->LimitBytes, 490);
}

Y_UNIT_TEST_TWIN(SoftLimitReductionTrimsGrowthBesidePinnedCache, HasHeadroom) {
    NKikimrConfig::TMemoryControllerConfig config;
    config.SetHardLimitBytes(600_MB);
    config.SetSoftLimitBytes(384_MB);
    config.SetTargetUtilizationBytes(448_MB);
    config.SetMemTableMinBytes(0);
    config.SetMemTableMaxBytes(0);
    config.SetSharedCacheMinBytes(128_MB);
    config.SetSharedCacheMaxBytes(128_MB);
    TControllerFixture fixture(config);
    const auto cacheActor = fixture.Runtime.AllocateEdgeActor();
    auto cache = fixture.Register(cacheActor, EMemoryConsumerKind::SharedCache);
    cache->SetConsumption(96_MB);
    const auto peerActor = fixture.Runtime.AllocateEdgeActor();
    auto peer = fixture.Register(peerActor, EMemoryConsumerKind::SharedCache, true);
    peer->SetReport({ .Demand = 96_MB });
    fixture.Provider->ProcessMemoryInfo.AllocatedMemory = HasHeadroom ? 380_MB : 384_MB;

    fixture.Tick();
    const ui64 expected = HasHeadroom ? 4_MB : 0;
    UNIT_ASSERT_VALUES_EQUAL(fixture.Counter("Consumer/SharedCache/Reservation"), expected);
    UNIT_ASSERT_VALUES_EQUAL(
        fixture.Runtime.GrabEdgeEvent<TEvConsumerLimit>(peerActor)->Get()->LimitBytes, expected);
}

Y_UNIT_TEST_TWIN(SoftLimitReductionTrimsGrowthBeforeResidentGrants, HasHeadroom) {
    NKikimrConfig::TMemoryControllerConfig config;
    config.SetHardLimitBytes(100_GB);
    config.SetSoftLimitBytes(70_GB);
    config.SetTargetUtilizationBytes(75_GB);
    config.SetMemTableMinBytes(1_GB);
    config.SetMemTableMaxBytes(1_GB);
    TControllerFixture fixture(config);
    const auto cacheActor = fixture.Runtime.AllocateEdgeActor();
    auto cache = fixture.Register(cacheActor, EMemoryConsumerKind::SharedCache);
    cache->SetReport({ .LimitCap = HasHeadroom ? 4_GB : Max<ui64>() });
    const auto peerActor = fixture.Runtime.AllocateEdgeActor();
    auto peer = fixture.Register(peerActor, EMemoryConsumerKind::SharedCache, true);
    peer->SetReport({ .Used = 5_GB, .Demand = 5_GB + 640_MB });
    const auto memTableActor = fixture.Runtime.AllocateEdgeActor();
    fixture.RegisterMemTable(memTableActor, 1)->SetConsumption(1_GB);
    fixture.Provider->ProcessMemoryInfo.AllocatedMemory = HasHeadroom ? 69_GB : 70_GB;

    fixture.Tick();
    const auto cacheLimit =
        fixture.Runtime.GrabEdgeEvent<TEvConsumerLimit>(cacheActor)->Get()->LimitBytes;
    const auto peerLimit =
        fixture.Runtime.GrabEdgeEvent<TEvConsumerLimit>(peerActor)->Get()->LimitBytes;
    UNIT_ASSERT_GE(peerLimit, 5_GB);
    const ui64 growthBudget = HasHeadroom ? 1_GB : 0;
    UNIT_ASSERT_GE(cacheLimit + peerLimit, 5_GB + growthBudget - 1);
    UNIT_ASSERT_LE(cacheLimit + peerLimit, 5_GB + growthBudget);
    UNIT_ASSERT_LE(
        fixture.Counter("Consumer/SharedCache/Reservation"), static_cast<i64>(growthBudget));
}

Y_UNIT_TEST(SoftLimitReductionUsesProratedGrowthExactly) {
    NKikimrConfig::TMemoryControllerConfig config;
    config.SetHardLimitBytes(100_GB);
    config.SetSoftLimitBytes(70_GB);
    config.SetTargetUtilizationBytes(75_GB);
    TControllerFixture fixture(config);
    const auto cacheActor = fixture.Runtime.AllocateEdgeActor();
    fixture.Register(cacheActor, EMemoryConsumerKind::SharedCache)->SetReport({ .LimitCap = 9_GB });
    const auto peerActor = fixture.Runtime.AllocateEdgeActor();
    fixture.Register(peerActor, EMemoryConsumerKind::SharedCache, true)
        ->SetReport({ .Used = 5_GB, .Demand = 5_GB + 640_MB });
    const auto memTableActor = fixture.Runtime.AllocateEdgeActor();
    const ui64 memTableUsed = 1_GB - 1;
    fixture.RegisterMemTable(memTableActor, 1)->SetConsumption(memTableUsed);
    fixture.Provider->ProcessMemoryInfo.AllocatedMemory = 70_GB;

    fixture.Tick();
    UNIT_ASSERT_VALUES_EQUAL(fixture.Counter("Consumer/MemTable/Limit"), 1_GB);
    UNIT_ASSERT_VALUES_EQUAL(fixture.Counter("Consumer/MemTable/Reservation"), 1);
    UNIT_ASSERT_VALUES_EQUAL(fixture.Counter("Consumer/SharedCache/Reservation"), 0);
    UNIT_ASSERT_VALUES_EQUAL(
        fixture.Runtime.GrabEdgeEvent<TEvConsumerLimit>(peerActor)->Get()->LimitBytes, 5_GB - 1);
}

Y_UNIT_TEST(MinimumLimitGrowthUsesExactProjectedUsage) {
    constexpr ui64 Limit = 1_GB;
    constexpr ui64 Target = Limit - Limit / 8;
    constexpr ui64 Used = Limit / 2;
    NKikimrConfig::TMemoryControllerConfig config;
    config.SetHardLimitBytes(2 * Limit);
    config.SetSoftLimitBytes(Limit);
    config.SetTargetUtilizationBytes(Target);
    config.SetMemTableMinBytes(0);
    config.SetMemTableMaxBytes(0);
    config.SetSharedCacheMinBytes(Limit);
    config.SetSharedCacheMaxBytes(Limit);
    TControllerFixture fixture(config);
    const auto cacheActor = fixture.Runtime.AllocateEdgeActor();
    auto cache = fixture.Register(cacheActor, EMemoryConsumerKind::SharedCache);
    cache->SetConsumption(Used);

    const auto peerActor = fixture.Runtime.AllocateEdgeActor();
    auto peer = fixture.Register(peerActor, EMemoryConsumerKind::SharedCache, true);
    peer->SetReport({ .Demand = Limit });
    fixture.Provider->ProcessMemoryInfo.AllocatedMemory = Used;

    fixture.Tick();
    const auto cacheLimit =
        fixture.Runtime.GrabEdgeEvent<TEvConsumerLimit>(cacheActor)->Get()->LimitBytes;
    const auto peerLimit =
        fixture.Runtime.GrabEdgeEvent<TEvConsumerLimit>(peerActor)->Get()->LimitBytes;
    UNIT_ASSERT_VALUES_EQUAL(peerLimit, Target - Used);
    UNIT_ASSERT_VALUES_EQUAL(Max(Used, cacheLimit), Target - peerLimit);
}

Y_UNIT_TEST(MinimumLimitGrowthWaitsForObservedHeadroom) {
    NKikimrConfig::TMemoryControllerConfig config;
    config.SetHardLimitBytes(1000_MB);
    TControllerFixture fixture(config);
    const auto cacheActor = fixture.Runtime.AllocateEdgeActor();
    auto cache = fixture.Register(cacheActor, EMemoryConsumerKind::SharedCache);
    cache->SetConsumption(150_MB);
    const auto memTableActor = fixture.Runtime.AllocateEdgeActor();
    auto memTable = fixture.RegisterMemTable(memTableActor, 1);
    memTable->SetConsumption(95_MB);
    fixture.Provider->ProcessMemoryInfo.AllocatedMemory = 495_MB;

    fixture.Tick();
    UNIT_ASSERT_VALUES_EQUAL(fixture.Counter("Consumer/SharedCache/Reservation"), 5_MB);
    UNIT_ASSERT_VALUES_EQUAL(fixture.Counter("Consumer/MemTable/Limit"), 12_MB + 512_KB);
    UNIT_ASSERT_VALUES_EQUAL(fixture.Counter("Stats/ResultingConsumersConsumption"), 250_MB);
    UNIT_ASSERT_VALUES_EQUAL(
        fixture.Runtime.GrabEdgeEvent<TEvConsumerLimit>(cacheActor)->Get()->LimitBytes, 155_MB);

    memTable->SetConsumption(20_MB);
    fixture.Provider->ProcessMemoryInfo.AllocatedMemory = 420_MB;
    fixture.Tick();
    UNIT_ASSERT_GE(fixture.Counter("Consumer/SharedCache/Limit"), static_cast<i64>(200_MB));
    UNIT_ASSERT_LE(
        fixture.Counter("Stats/ResultingConsumersConsumption"), static_cast<i64>(250_MB));
}

Y_UNIT_TEST(MinimumLimitGrowthUsesAvailableHeadroom) {
    NKikimrConfig::TMemoryControllerConfig config;
    config.SetHardLimitBytes(2_GB);
    config.SetTargetUtilizationBytes(1_GB);
    TControllerFixture fixture(config);
    const auto cacheActor = fixture.Runtime.AllocateEdgeActor();
    auto cache = fixture.Register(cacheActor, EMemoryConsumerKind::SharedCache);
    cache->SetConsumption(900_MB);

    const auto peerActor = fixture.Runtime.AllocateEdgeActor();
    auto peer = fixture.Register(peerActor, EMemoryConsumerKind::SharedCache, true);
    peer->SetReport({ .Demand = 1000_MB });

    const auto memTableActor = fixture.Runtime.AllocateEdgeActor();
    auto memTable = fixture.RegisterMemTable(memTableActor, 1);
    memTable->SetConsumption(24_MB);
    fixture.Provider->ProcessMemoryInfo.AllocatedMemory = 924_MB;

    fixture.Tick();
    const auto peerLimit =
        fixture.Runtime.GrabEdgeEvent<TEvConsumerLimit>(peerActor)->Get()->LimitBytes;
    const auto memTableLimit = static_cast<ui64>(fixture.Counter("Consumer/MemTable/Limit"));
    UNIT_ASSERT_GT(peerLimit, ui64{ 0 });
    UNIT_ASSERT_GT(memTableLimit, 24_MB);
    UNIT_ASSERT_VALUES_EQUAL(fixture.Counter("Consumer/SharedCache/Reservation"), peerLimit);
    UNIT_ASSERT_GE(peerLimit + memTableLimit, 124_MB - 1);
    UNIT_ASSERT_LE(peerLimit + memTableLimit, 124_MB);
}

Y_UNIT_TEST(ConsumerReportClamp) {
    NKikimrConfig::TMemoryControllerConfig config;
    config.SetHardLimitBytes(200_MB);
    TControllerFixture fixture(config);
    auto consumer = fixture.Register(fixture.Runtime.AllocateEdgeActor(), EMemoryConsumerKind::ColumnTablesBlobCache);

    // An invalid report that breaks both invariants is clamped where MC reads it
    consumer->SetReport({.Used = 100_MB, .Demand = 10_MB, .Reclaimable = 500_MB});
    fixture.Tick();
    UNIT_ASSERT_VALUES_EQUAL(fixture.Counter("Consumer/ColumnTablesBlobCache/Consumption"), 100_MB);
    UNIT_ASSERT_VALUES_EQUAL(fixture.Counter("Consumer/ColumnTablesBlobCache/Demand"), 100_MB);
    UNIT_ASSERT_VALUES_EQUAL(fixture.Counter("Consumer/ColumnTablesBlobCache/Reclaimable"), 100_MB);
}

Y_UNIT_TEST(SetConsumptionForwardsDegradedReport) {
    struct TRecorder : public IMemoryConsumer {
        TConsumerReport Last;

        void SetReport(TConsumerReport report) override {
            Last = report;
        }
    };

    auto recorder = MakeIntrusive<TRecorder>();
    recorder->SetConsumption(42);
    UNIT_ASSERT_VALUES_EQUAL(recorder->Last.Used, 42);
    UNIT_ASSERT_VALUES_EQUAL(recorder->Last.Demand, 42);
    UNIT_ASSERT_VALUES_EQUAL(recorder->Last.Reclaimable, 0);
}

Y_UNIT_TEST(ConsumerKindSumsRegistrants) {
    NKikimrConfig::TMemoryControllerConfig config;
    config.SetHardLimitBytes(200_MB);
    // Min == Max pins the kind limit to 60 MB, so the shares are exact regardless of the coefficient
    config.SetSharedCacheMinBytes(60_MB);
    config.SetSharedCacheMaxBytes(60_MB);
    TControllerFixture fixture(config);

    const TActorId first = fixture.Runtime.AllocateEdgeActor();
    const TActorId second = fixture.Runtime.AllocateEdgeActor();
    auto firstConsumer = fixture.Register(first, EMemoryConsumerKind::SharedCache);
    auto secondConsumer = fixture.Register(second, EMemoryConsumerKind::SharedCache);
    UNIT_ASSERT(firstConsumer.Get() != secondConsumer.Get());

    firstConsumer->SetReport({.Used = 10_MB, .Demand = 30_MB, .Reclaimable = 5_MB});
    secondConsumer->SetConsumption(20_MB);
    fixture.Tick();
    UNIT_ASSERT_VALUES_EQUAL(fixture.Counter("Consumer/SharedCache/Consumption"), 30_MB);
    UNIT_ASSERT_VALUES_EQUAL(fixture.Counter("Consumer/SharedCache/Demand"), 50_MB);
    UNIT_ASSERT_VALUES_EQUAL(fixture.Counter("Consumer/SharedCache/Reclaimable"), 5_MB);

    // Demand fits the 60 MB limit: each registrant gets its demand plus half of the 10 MB left over
    UNIT_ASSERT_VALUES_EQUAL(fixture.Runtime.GrabEdgeEvent<TEvConsumerLimit>(first)->Get()->LimitBytes, 35_MB);
    UNIT_ASSERT_VALUES_EQUAL(fixture.Runtime.GrabEdgeEvent<TEvConsumerLimit>(second)->Get()->LimitBytes, 25_MB);

    // The unregistered entry leaves the sum and the survivor gets the whole limit back
    fixture.Runtime.Send(IEventHandle::Create(fixture.MemoryController, second, NActors::NewEvent<TEvConsumerUnregister>(EMemoryConsumerKind::SharedCache)));
    fixture.Tick();
    UNIT_ASSERT_VALUES_EQUAL(fixture.Counter("Consumer/SharedCache/Consumption"), 10_MB);
    // Skip the queued pre-unregister limits; every tick keeps producing one, so the drain must be bounded
    ui64 lastLimit = 0;
    for (size_t attempt = 0; attempt < 5 && lastLimit != 60_MB; ++attempt) {
        lastLimit = fixture.Runtime.GrabEdgeEvent<TEvConsumerLimit>(first)->Get()->LimitBytes;
    }
    UNIT_ASSERT_VALUES_EQUAL(lastLimit, 60_MB);
}

Y_UNIT_TEST(DeadRegistrantLeavesTheSum) {
    NKikimrConfig::TMemoryControllerConfig config;
    config.SetHardLimitBytes(200_MB);
    TControllerFixture fixture(config);

    TIntrusivePtr<IMemoryConsumer> doomedConsumer, waiterConsumer;
    const TActorId doomed = fixture.Runtime.Register(new TStubRegistrant(fixture.MemoryController, EMemoryConsumerKind::SharedCache, &doomedConsumer));
    const auto waiter = fixture.Runtime.Register(new TStubRegistrant(fixture.MemoryController, EMemoryConsumerKind::SharedCache, &waiterConsumer));
    auto survivorConsumer = fixture.Register(fixture.Runtime.AllocateEdgeActor(), EMemoryConsumerKind::SharedCache);
    fixture.Runtime.SimulateSleep(TDuration::MilliSeconds(100));
    UNIT_ASSERT(doomedConsumer && waiterConsumer);
    bool waiterGotLimit = false;
    auto observer = fixture.Runtime.AddObserver<TEvConsumerLimit>([&](TEvConsumerLimit::TPtr& ev) {
        waiterGotLimit |= ev->Recipient == waiter;
    });
    fixture.RequestLimit(waiter, EMemoryConsumerKind::SharedCache, 1000_MB);

    doomedConsumer->SetConsumption(25_MB);
    survivorConsumer->SetConsumption(5_MB);
    fixture.Tick();
    UNIT_ASSERT_VALUES_EQUAL(fixture.Counter("Consumer/SharedCache/Consumption"), 30_MB);

    // Detect both an active registrant and a waiter that receives no limit events.
    fixture.Runtime.Send(new IEventHandle(doomed, TActorId(), new TEvents::TEvPoison));
    fixture.Runtime.Send(new IEventHandle(waiter, TActorId(), new TEvents::TEvPoison));
    fixture.Runtime.SimulateSleep(TDuration::Seconds(3));
    UNIT_ASSERT_VALUES_EQUAL(fixture.Counter("Stats/ConsumerRegistrantDeaths", true), 2);
    UNIT_ASSERT_VALUES_EQUAL(fixture.Counter("Consumer/SharedCache/Consumption"), 5_MB);
    UNIT_ASSERT(!waiterGotLimit);
}

Y_UNIT_TEST_TWIN(ConsumerUnregisterDropsAccounting, RetainUntilUnused) {
    NKikimrConfig::TMemoryControllerConfig config;
    config.SetHardLimitBytes(200_MB);
    TControllerFixture fixture(config);

    const TActorId owner = fixture.Runtime.AllocateEdgeActor();
    auto consumer = fixture.Register(owner, EMemoryConsumerKind::SharedCache);
    consumer->SetReport({.Used = 30_MB, .Demand = 40_MB, .Reclaimable = 10_MB});
    fixture.Tick();
    UNIT_ASSERT_VALUES_EQUAL(fixture.Counter("Stats/ConsumersConsumption"), 30_MB);
    UNIT_ASSERT_VALUES_EQUAL(fixture.Counter("Consumer/SharedCache/Demand"), 40_MB);
    UNIT_ASSERT_VALUES_EQUAL(fixture.Counter("Consumer/SharedCache/Reclaimable"), 10_MB);

    // A stale unregister from an actor that no longer owns the kind changes nothing
    const TActorId stranger = fixture.Runtime.AllocateEdgeActor();
    fixture.Runtime.Send(IEventHandle::Create(fixture.MemoryController, stranger, NActors::NewEvent<TEvConsumerUnregister>(EMemoryConsumerKind::SharedCache)));
    fixture.Tick();
    UNIT_ASSERT_VALUES_EQUAL(fixture.Counter("Stats/ConsumersConsumption"), 30_MB);

    // The owner's unregister takes its bytes out of the accounting and zeroes the gauges of the removed kind
    fixture.Runtime.Send(IEventHandle::Create(fixture.MemoryController, owner, NActors::NewEvent<TEvConsumerUnregister>(EMemoryConsumerKind::SharedCache, RetainUntilUnused)));
    fixture.Tick();
    if constexpr (RetainUntilUnused) {
        UNIT_ASSERT_VALUES_EQUAL(fixture.Counter("Stats/ConsumersConsumption"), 30_MB);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Counter("Consumer/SharedCache/Demand"), 30_MB);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Counter("Consumer/SharedCache/Limit"), 0);
        UNIT_ASSERT_GE(fixture.Counter("Stats/ConsumersCommitted"), i64(30_MB));
        consumer->SetReport({});
        fixture.Tick();
    }
    UNIT_ASSERT_VALUES_EQUAL(fixture.Counter("Stats/ConsumersConsumption"), 0);
    UNIT_ASSERT_VALUES_EQUAL(fixture.Counter("Consumer/SharedCache/Consumption"), 0);
    UNIT_ASSERT_VALUES_EQUAL(fixture.Counter("Consumer/SharedCache/Demand"), 0);
    UNIT_ASSERT_VALUES_EQUAL(fixture.Counter("Consumer/SharedCache/Reclaimable"), 0);
    UNIT_ASSERT_VALUES_EQUAL(fixture.Counter("Consumer/SharedCache/Limit"), 0);

    // Writes through the unregistered object no longer reach MC
    consumer->SetConsumption(5_MB);
    fixture.Tick();
    UNIT_ASSERT_VALUES_EQUAL(fixture.Counter("Stats/ConsumersConsumption"), 0);
    UNIT_ASSERT_VALUES_EQUAL(fixture.Counter("Consumer/SharedCache/Consumption"), 0);
}

Y_UNIT_TEST(QueryExecutionConsumer) {
    NKikimrConfig::TMemoryControllerConfig config;
    config.SetHardLimitBytes(200_MB);
    config.SetSharedCacheMinBytes(20_MB);
    config.SetSharedCacheMaxBytes(60_MB);
    config.SetMemTableMinBytes(10_MB);
    config.SetMemTableMaxBytes(10_MB);
    config.SetQueryExecutionLimitBytes(50_MB);
    TControllerFixture fixture(config);

    // The allocated memory includes 30 MB of the shared cache and 20 MB of the queries
    auto sharedCacheConsumer = fixture.Register(fixture.Runtime.AllocateEdgeActor(), EMemoryConsumerKind::SharedCache);
    sharedCacheConsumer->SetConsumption(30_MB);
    fixture.Provider->ProcessMemoryInfo.AllocatedMemory = 90_MB;
    fixture.Tick();
    const auto sharedCacheLimit = fixture.Counter("Consumer/SharedCache/Limit");
    UNIT_ASSERT_VALUES_EQUAL(fixture.Counter("Stats/ConsumersConsumption"), 30_MB);

    const TActorId queries = fixture.Runtime.AllocateEdgeActor();
    auto queriesConsumer = fixture.Register(queries, EMemoryConsumerKind::QueryExecution);
    queriesConsumer->SetConsumption(20_MB);
    fixture.Tick();

    // The unused query grant fits within Hard without reducing the Target allocation.
    UNIT_ASSERT_VALUES_EQUAL(fixture.Counter("Stats/ConsumersConsumption"), 50_MB);
    UNIT_ASSERT_VALUES_EQUAL(fixture.Counter("Consumer/QueryExecution/Reservation"), 30_MB);
    UNIT_ASSERT_VALUES_EQUAL(fixture.Counter("Consumer/SharedCache/Limit"), sharedCacheLimit);
    UNIT_ASSERT_DOUBLES_EQUAL(sharedCacheLimit, i64(30_MB), i64(1_KB));

    // The reported consumption replaces the global page pool estimation, the limit stays fixed
    UNIT_ASSERT_VALUES_EQUAL(fixture.Counter("Consumer/QueryExecution/Consumption"), 20_MB);
    UNIT_ASSERT_VALUES_EQUAL(fixture.Counter("Consumer/QueryExecution/Limit"), 50_MB);
    UNIT_ASSERT_VALUES_EQUAL(fixture.Runtime.GrabEdgeEvent<TEvConsumerLimit>(queries)->Get()->LimitBytes, 50_MB);
}
}

}
