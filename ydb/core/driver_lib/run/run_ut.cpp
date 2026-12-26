#include "run.h"
#include "config_helpers.h"

#include <ydb/core/cms/console/validators/registry.h>
#include <ydb/core/driver_lib/columnshard/init/initializers.h>
#include <ydb/core/kqp/runtime/kqp_arrow_memory_pool.h>
#include <ydb/core/mind/local.h>
#include <ydb/core/protos/alloc.pb.h>
#include <ydb/library/actors/core/actorsystem.h>
#include <ydb/library/actors/util/affinity.h>
#include <yql/essentials/minikql/mkql_alloc.h>

#include <library/cpp/testing/common/scope.h>
#include <library/cpp/testing/unittest/registar.h>
#include <util/generic/scope.h>

Y_UNIT_TEST_SUITE(TStartupArrowAllocator) {
    class TRunner : public NKikimr::TKikimrRunner {
    public:
        using TKikimrRunner::InitializeAllocator;
    };

    SIMPLE_UNIT_FORKED_TEST(QuotedPoolOverridesDefault) {
        NKikimrConfig::TAppConfig config;
        auto* allocator = config.MutableAllocatorConfig();
        allocator->SetEnableDefaultAllocator(true);
        allocator->SetEnableArrowQuotedAllocator(true);
        TRunner().InitializeAllocator(NKikimr::TKikimrRunConfig(config));
        UNIT_ASSERT(NKikimr::GetArrowAllocator() == NKikimr::NMiniKQL::GetQuotedArrowMemoryPool());
    }

    SIMPLE_UNIT_FORKED_TEST(QuotedPoolWithoutDefault) {
        NKikimrConfig::TAppConfig config;
        config.MutableAllocatorConfig()->SetEnableArrowQuotedAllocator(true);
        TRunner().InitializeAllocator(NKikimr::TKikimrRunConfig(config));
        UNIT_ASSERT(NKikimr::GetArrowAllocator() == NKikimr::NMiniKQL::GetQuotedArrowMemoryPool());
    }

    SIMPLE_UNIT_FORKED_TEST(QuotedPoolWhenAllocatorConfigIsAbsent) {
        NKikimrConfig::TAppConfig config;
        TRunner().InitializeAllocator(NKikimr::TKikimrRunConfig(config));
        UNIT_ASSERT(NKikimr::GetArrowAllocator() == NKikimr::NMiniKQL::GetQuotedArrowMemoryPool());
    }

    SIMPLE_UNIT_FORKED_TEST(ExplicitFalsePreservesDefaultAllocatorSelection) {
        NKikimrConfig::TAppConfig config;
        auto* allocator = config.MutableAllocatorConfig();
        allocator->SetEnableArrowQuotedAllocator(false);
        allocator->SetEnableDefaultAllocator(true);
        TRunner().InitializeAllocator(NKikimr::TKikimrRunConfig(config));
#if defined(ALLOW_DEFAULT_ALLOCATOR)
        UNIT_ASSERT(NKikimr::GetArrowAllocator() == arrow::default_memory_pool());
#else
        UNIT_ASSERT(!NKikimr::GetArrowAllocator());
#endif
    }
}

Y_UNIT_TEST_SUITE(XdsBootstrapConfigInitializer) {

using namespace NKikimr;

class TTestKikimrRunner : public TKikimrRunner {
    TTestKikimrRunner() = default;

    void InitializeXdsBootstrapConfig(NKikimrConfig::TAppConfig& appConfig) {
        TKikimrRunner::InitializeXdsBootstrapConfig(TKikimrRunConfig(appConfig));
    }

public:
    static void InitXdsBootstrapConfig(NKikimrConfig::TAppConfig& appConfig) {
        TTestKikimrRunner runner;
        runner.InitializeXdsBootstrapConfig(appConfig);
    }
};

const TString XDS_BOOTSTRAP_ENV = "GRPC_XDS_BOOTSTRAP";
const TString XDS_BOOTSTRAP_CONFIG_ENV = "GRPC_XDS_BOOTSTRAP_CONFIG";

struct TXdsBootstrapConfigFixture : public NUnitTest::TBaseFixture {
    NTesting::TScopedEnvironment XdsEnv{{
        {XDS_BOOTSTRAP_ENV, ""},
        {XDS_BOOTSTRAP_CONFIG_ENV, ""},
    }};
};

Y_UNIT_TEST_F(CanNotSetEnvIfXdsBootstrapConfigIsAbsent, TXdsBootstrapConfigFixture) {
    NKikimrConfig::TAppConfig appConfig;
    TTestKikimrRunner::InitXdsBootstrapConfig(appConfig);
    TString jsonXdsBootstrapConfig = GetEnv(XDS_BOOTSTRAP_CONFIG_ENV);
    UNIT_ASSERT_STRINGS_EQUAL_C(jsonXdsBootstrapConfig, "", "The checked value: " + jsonXdsBootstrapConfig);
}

Y_UNIT_TEST_F(CanSetGrpcXdsBootstrapConfigEnv, TXdsBootstrapConfigFixture) {
    NKikimrConfig::TAppConfig appConfig;
    auto* xdsBootstrapConfig = appConfig.MutableGRpcConfig()->MutableXdsBootstrap();
    auto* xdsServers = xdsBootstrapConfig->AddXdsServers();
    xdsServers->SetServerUri("xds-provider.bootstrap.my-company.net:18000");
    *xdsServers->AddServerFeatures() = "xds_v3";
    auto* channelCreds = xdsServers->AddChannelCreds();
    channelCreds->SetType("insecure");
    channelCreds->SetConfig("{\"k1\": \"v1\", \"k2\": \"v2\"}");
    auto* node = xdsBootstrapConfig->MutableNode();
    node->SetId("dc-000-host");
    node->SetCluster("testing");
    node->SetMeta("{\"service\": \"ydb\"}");
    node->MutableLocality()->SetZone("test-zone");

    TTestKikimrRunner::InitXdsBootstrapConfig(appConfig);
    const TString expectedJson = R"({"node":{"cluster":"testing","locality":{"zone":"test-zone"},"metadata":{"service":"ydb"},"id":"dc-000-host"},"xds_servers":[{"channel_creds":[{"config":{"k2":"v2","k1":"v1"},"type":"insecure"}],"server_uri":"xds-provider.bootstrap.my-company.net:18000","server_features":["xds_v3"]}]})";
    TString jsonXdsBootstrapConfig = GetEnv(XDS_BOOTSTRAP_CONFIG_ENV);
    UNIT_ASSERT_STRINGS_EQUAL_C(jsonXdsBootstrapConfig, expectedJson, "The checked value: " + jsonXdsBootstrapConfig);
}

Y_UNIT_TEST_F(CanSetGrpcXdsBootstrapConfigEnvWithSomeNumberOfXdsServers, TXdsBootstrapConfigFixture) {
    NKikimrConfig::TAppConfig appConfig;
    auto* xdsBootstrapConfig = appConfig.MutableGRpcConfig()->MutableXdsBootstrap();
    {
        auto* xdsServers = xdsBootstrapConfig->AddXdsServers();
        xdsServers->SetServerUri("xds-provider-000.bootstrap.my-company.net:18000");
        *xdsServers->AddServerFeatures() = "xds_v3";
        auto* channelCreds = xdsServers->AddChannelCreds();
        channelCreds->SetType("insecure");
        channelCreds->SetConfig("{\"k1\": \"v1\", \"k2\": \"v2\"}");
    }
    {
        auto* xdsServers = xdsBootstrapConfig->AddXdsServers();
        xdsServers->SetServerUri("xds-provider-001.bootstrap.my-company.net:18000");
        *xdsServers->AddServerFeatures() = "xds_v3";
        auto* channelCreds = xdsServers->AddChannelCreds();
        channelCreds->SetType("secure");
        channelCreds->SetConfig("{\"k1\": \"v11\", \"k2\": \"v21\"}");
    }
    auto* node = xdsBootstrapConfig->MutableNode();
    node->SetId("dc-000-host");
    node->SetCluster("testing");
    node->SetMeta("{\"service\": \"ydb\"}");
    node->MutableLocality()->SetZone("test-zone");

    TTestKikimrRunner::InitXdsBootstrapConfig(appConfig);
    const TString expectedJson = R"({"node":{"cluster":"testing","locality":{"zone":"test-zone"},"metadata":{"service":"ydb"},"id":"dc-000-host"},"xds_servers":[{"channel_creds":[{"config":{"k2":"v2","k1":"v1"},"type":"insecure"}],"server_uri":"xds-provider-000.bootstrap.my-company.net:18000","server_features":["xds_v3"]},{"channel_creds":[{"config":{"k2":"v21","k1":"v11"},"type":"secure"}],"server_uri":"xds-provider-001.bootstrap.my-company.net:18000","server_features":["xds_v3"]}]})";
    TString jsonXdsBootstrapConfig = GetEnv(XDS_BOOTSTRAP_CONFIG_ENV);
    UNIT_ASSERT_STRINGS_EQUAL_C(jsonXdsBootstrapConfig, expectedJson, "The checked value: " + jsonXdsBootstrapConfig);
}

Y_UNIT_TEST_F(CanNotSetGrpcXdsBootstrapConfigEnvIfVariableAlreadySet, TXdsBootstrapConfigFixture) {
    NKikimrConfig::TAppConfig appConfig;
    auto* xdsBootstrapConfig = appConfig.MutableGRpcConfig()->MutableXdsBootstrap();
    auto* xdsServers = xdsBootstrapConfig->AddXdsServers();
    xdsServers->SetServerUri("xds-provider.bootstrap.my-company.net:18000");
    *xdsServers->AddServerFeatures() = "xds_v3";
    auto* channelCreds = xdsServers->AddChannelCreds();
    channelCreds->SetType("insecure");
    channelCreds->SetConfig("{\"k1\": \"v1\", \"k2\": \"v2\"}");
    auto* node = xdsBootstrapConfig->MutableNode();
    node->SetId("dc-000-host");
    node->SetCluster("testing");
    node->SetMeta("{\"service\": \"ydb\"}");
    node->MutableLocality()->SetZone("test-zone");

    SetEnv(XDS_BOOTSTRAP_CONFIG_ENV, "{xds bootstrap config already set}");

    TTestKikimrRunner::InitXdsBootstrapConfig(appConfig);
    TString jsonXdsBootstrapConfig = GetEnv(XDS_BOOTSTRAP_CONFIG_ENV);
    UNIT_ASSERT_STRINGS_EQUAL_C(jsonXdsBootstrapConfig, "{xds bootstrap config already set}", "The checked value: " + jsonXdsBootstrapConfig);
}

} // XdsBootstrapConfigInitializer

Y_UNIT_TEST_SUITE(ActorSystemConfigHelpers) {

using namespace NKikimr;
using TExecutorConfig = NKikimrConfig::TActorSystemConfig::TExecutor;

TExecutorConfig* AddExecutor(NKikimrConfig::TActorSystemConfig& config, TExecutorConfig::EType type,
        const TString& name = {}) {
    auto* executor = config.AddExecutor();
    executor->SetType(type);
    if (!name.empty()) {
        executor->SetName(name);
    }
    return executor;
}

void AssertCpuMask(const TCpuMask& actual, const TString& expectedCpuList) {
    const TCpuMask expected(expectedCpuList);
    UNIT_ASSERT_C((actual - expected).IsEmpty(), "actual affinity contains unexpected CPUs");
    UNIT_ASSERT_C((expected - actual).IsEmpty(), "actual affinity is missing expected CPUs");
}

void AssertCpuMasksEqual(const TCpuMask& actual, const TCpuMask& expected) {
    UNIT_ASSERT_C((actual - expected).IsEmpty(), "actual affinity contains unexpected CPUs");
    UNIT_ASSERT_C((expected - actual).IsEmpty(), "actual affinity is missing expected CPUs");
}

const NActors::TBasicExecutorPoolConfig* FindBasicPool(
        const NActors::TCpuManagerConfig& config, ui32 poolId) {
    for (const auto& pool : config.Basic) {
        if (pool.PoolId == poolId) {
            return &pool;
        }
    }
    return nullptr;
}

Y_UNIT_TEST(HarmonizerNeedyCpuWindow) {
    NKikimrConfig::TActorSystemConfig systemConfig;

    auto* defaultExecutor = AddExecutor(systemConfig, TExecutorConfig::BASIC, "System");
    defaultExecutor->SetThreads(1);
    defaultExecutor->SetMaxThreads(2);

    auto* configuredExecutor = AddExecutor(systemConfig, TExecutorConfig::BASIC, "User");
    configuredExecutor->SetThreads(1);
    configuredExecutor->SetMaxThreads(2);
    configuredExecutor->SetHarmonizerNeedyCpuWindowSeconds(30);

    NActors::TCpuManagerConfig cpuManager;
    NActorSystemConfigHelpers::AddExecutorPools(cpuManager, systemConfig, nullptr);

    UNIT_ASSERT_VALUES_EQUAL(cpuManager.Basic.size(), 2);
    UNIT_ASSERT_VALUES_EQUAL(cpuManager.Basic[0].HarmonizerNeedyCpuWindowSeconds, 1);
    UNIT_ASSERT_VALUES_EQUAL(cpuManager.Basic[1].HarmonizerNeedyCpuWindowSeconds, 30);
}

Y_UNIT_TEST(BasicAndIoExecutorsWithoutPlacementUseCurrentAffinity) {
    NKikimrConfig::TActorSystemConfig systemConfig;

    auto* basic = AddExecutor(systemConfig, TExecutorConfig::BASIC, "System");
    basic->SetThreads(1);

    auto* io = AddExecutor(systemConfig, TExecutorConfig::IO, "IO");
    io->SetThreads(1);

    TAffinity currentAffinity;
    currentAffinity.Current();
    const TCpuMask expectedAffinity = currentAffinity;

    NActors::TCpuManagerConfig cpuManager;
    NActorSystemConfigHelpers::AddExecutorPools(cpuManager, systemConfig, nullptr);

    UNIT_ASSERT_VALUES_EQUAL(cpuManager.Basic.size(), 1);
    AssertCpuMasksEqual(cpuManager.Basic.front().Affinity, expectedAffinity);
    UNIT_ASSERT_VALUES_EQUAL(cpuManager.IO.size(), 1);
    AssertCpuMasksEqual(cpuManager.IO.front().Affinity, expectedAffinity);
}

Y_UNIT_TEST(BlobStorageAndInterconnectSessionExecutorsReferencePoolLists) {
    NKikimrConfig::TActorSystemConfig systemConfig;

    for (const TString& name : {"System", "BS0", "BS1", "ICSession"}) {
        auto* executor = AddExecutor(systemConfig, TExecutorConfig::BASIC, name);
        executor->SetThreads(1);
    }

    systemConfig.AddBlobStorageExecutor(1);
    systemConfig.AddBlobStorageExecutor(2);
    systemConfig.AddInterconnectSessionExecutor(3);
    systemConfig.AddInterconnectSessionExecutor(2);

    UNIT_ASSERT_VALUES_EQUAL(
        NActorSystemConfigHelpers::GetBlobStorageExecutorPoolIds(systemConfig),
        (TVector<ui32>{1, 2}));
    UNIT_ASSERT_VALUES_EQUAL(
        NActorSystemConfigHelpers::GetInterconnectSessionExecutorPoolIds(systemConfig),
        (TVector<ui32>{3, 2}));
}

Y_UNIT_TEST(ExecutorPoolListsAreEmptyByDefault) {
    NKikimrConfig::TActorSystemConfig systemConfig;

    auto* system = AddExecutor(systemConfig, TExecutorConfig::BASIC, "System");
    system->SetThreads(1);

    UNIT_ASSERT(NActorSystemConfigHelpers::GetBlobStorageExecutorPoolIds(systemConfig).empty());
    UNIT_ASSERT(NActorSystemConfigHelpers::GetInterconnectSessionExecutorPoolIds(systemConfig).empty());
}

Y_UNIT_TEST(BasicExecutorsUsePlacementAffinityWithoutAffectingOtherPools) {
    NKikimrConfig::TActorSystemConfig systemConfig;

    auto* system = AddExecutor(systemConfig, TExecutorConfig::BASIC, "System");
    system->SetThreads(2);

    auto* firstBlobStorage = AddExecutor(systemConfig, TExecutorConfig::BASIC, "BS0");
    firstBlobStorage->SetThreads(3);
    firstBlobStorage->SetPlacement(0);

    auto* secondBlobStorage = AddExecutor(systemConfig, TExecutorConfig::BASIC, "BS1");
    secondBlobStorage->SetThreads(3);
    secondBlobStorage->SetPlacement(1);

    auto* io = AddExecutor(systemConfig, TExecutorConfig::IO, "IO");
    io->SetThreads(1);

    systemConfig.AddBlobStorageExecutor(1);
    systemConfig.AddBlobStorageExecutor(2);

    TCpuTopology cpuTopology;
    cpuTopology.AllCpus = TCpuMask(TString("0-7"));
    cpuTopology.PlacementGroups = {
        {.Id = 10, .Cpus = TCpuMask(TString("0-1"))},
        {.Id = 20, .Cpus = TCpuMask(TString("2-3"))},
    };

    TAffinity currentAffinity;
    currentAffinity.Current();
    const TCpuMask expectedRegularPoolAffinity = currentAffinity;

    NActors::TCpuManagerConfig cpuManager;
    NActorSystemConfigHelpers::AddExecutorPools(cpuManager, systemConfig, nullptr, cpuTopology);

    UNIT_ASSERT_VALUES_EQUAL(cpuManager.GetExecutorsCount(), 4);
    UNIT_ASSERT_VALUES_EQUAL(cpuManager.PingInfoByPool.size(), 4);

    const auto* systemPool = FindBasicPool(cpuManager, 0);
    UNIT_ASSERT(systemPool);
    AssertCpuMasksEqual(systemPool->Affinity, expectedRegularPoolAffinity);

    const auto* firstBlobStoragePool = FindBasicPool(cpuManager, 1);
    UNIT_ASSERT(firstBlobStoragePool);
    UNIT_ASSERT_VALUES_EQUAL(firstBlobStoragePool->PoolName, "BS0");
    UNIT_ASSERT_VALUES_EQUAL(firstBlobStoragePool->Threads, 3);
    AssertCpuMask(firstBlobStoragePool->Affinity, "0-1");

    const auto* secondBlobStoragePool = FindBasicPool(cpuManager, 2);
    UNIT_ASSERT(secondBlobStoragePool);
    UNIT_ASSERT_VALUES_EQUAL(secondBlobStoragePool->PoolName, "BS1");
    UNIT_ASSERT_VALUES_EQUAL(secondBlobStoragePool->Threads, 3);
    AssertCpuMask(secondBlobStoragePool->Affinity, "2-3");

    UNIT_ASSERT_VALUES_EQUAL(cpuManager.IO.size(), 1);
    UNIT_ASSERT_VALUES_EQUAL(cpuManager.IO[0].PoolId, 3);
    AssertCpuMasksEqual(cpuManager.IO[0].Affinity, expectedRegularPoolAffinity);
}

Y_UNIT_TEST(MultipleBasicExecutorsCanSharePlacement) {
    NKikimrConfig::TActorSystemConfig systemConfig;

    auto* blobStorage = AddExecutor(systemConfig, TExecutorConfig::BASIC, "BS");
    blobStorage->SetThreads(1);
    blobStorage->SetPlacement(1);

    auto* interconnectSession = AddExecutor(systemConfig, TExecutorConfig::BASIC, "ICSession");
    interconnectSession->SetThreads(1);
    interconnectSession->SetPlacement(1);

    TCpuTopology cpuTopology;
    cpuTopology.AllCpus = TCpuMask(TString("0-3"));
    cpuTopology.PlacementGroups = {
        {.Id = 0, .Cpus = TCpuMask(TString("0-1"))},
        {.Id = 1, .Cpus = TCpuMask(TString("2-3"))},
    };

    NActors::TCpuManagerConfig cpuManager;
    NActorSystemConfigHelpers::AddExecutorPools(cpuManager, systemConfig, nullptr, cpuTopology);

    const auto* blobStoragePool = FindBasicPool(cpuManager, 0);
    const auto* interconnectSessionPool = FindBasicPool(cpuManager, 1);
    UNIT_ASSERT(blobStoragePool);
    UNIT_ASSERT(interconnectSessionPool);
    AssertCpuMask(blobStoragePool->Affinity, "2-3");
    AssertCpuMask(interconnectSessionPool->Affinity, "2-3");
}

} // ActorSystemConfigHelpers

Y_UNIT_TEST_SUITE(GrpcConfigurationInitializer) {
    class TTestKikimrRunner : public NKikimr::TKikimrRunner {
    public:
        using TKikimrRunner::InitializeGRpc;

        bool IsGrpcEnabled() const {
            return EnabledGrpcService;
        }
    };

    Y_UNIT_TEST(EnabledBeforeFactoryRuns) {
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableGRpcConfig()->SetStartGRpcProxy(true);
        TTestKikimrRunner runner;
        runner.InitializeGRpc(NKikimr::TKikimrRunConfig(appConfig));
        UNIT_ASSERT(runner.IsGrpcEnabled());
    }

    Y_UNIT_TEST(DisabledWithoutGrpcConfig) {
        NKikimrConfig::TAppConfig appConfig;
        TTestKikimrRunner runner;
        runner.InitializeGRpc(NKikimr::TKikimrRunConfig(appConfig));
        UNIT_ASSERT(!runner.IsGrpcEnabled());
    }

    Y_UNIT_TEST(DisabledByGrpcConfig) {
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableGRpcConfig()->SetStartGRpcProxy(false);
        TTestKikimrRunner runner;
        runner.InitializeGRpc(NKikimr::TKikimrRunConfig(appConfig));
        UNIT_ASSERT(!runner.IsGrpcEnabled());
    }
}

Y_UNIT_TEST_SUITE(ServiceInitializerFactories) {
    using namespace NKikimr;

    class TRunner : public TKikimrRunner {
    public:
        explicit TRunner(std::shared_ptr<TModuleFactories> factories)
            : TKikimrRunner(std::move(factories))
        {
            AppData.Reset(new TAppData(0, 0, 0, 0, {}, nullptr, nullptr, nullptr, nullptr));
            AppData->Counters = Counters;
        }

        using TKikimrRunner::CreateServiceInitializersList;
        using TKikimrRunner::InitializeAppData;

        const TAppData& GetAppData() const {
            return *AppData;
        }
    };

    Y_UNIT_TEST(TabletAvailabilityAppliesAfterColumnShardRegistration) {
        class TCaptureLocalConfig : public IServiceInitializer {
        public:
            TLocalConfig::TPtr Config;

            void RegisterTablets(TLocalConfig* localConfig, const TAppData*) override {
                Config = localConfig;
            }

            void InitializeServices(NActors::TActorSystemSetup*, const TAppData*) override {}
        };

        for (bool withAvailability : {false, true}) {
            NConsole::TValidatorsRegistry::DropInstance();
            Y_DEFER {
                NConsole::TValidatorsRegistry::DropInstance();
            };

            NKikimrConfig::TAppConfig config;
            if (withAvailability) {
                auto* availability = config.MutableDynamicNodeConfig()->AddTabletAvailability();
                availability->SetType(TTabletTypes::ColumnShard);
                availability->SetMaxCount(0);
                availability->SetPriority(-5);
            }
            TKikimrRunConfig runConfig(config);
            runConfig.ServicesMask.DisableAll();
            runConfig.ServicesMask.EnableLocalService = true;

            auto capture = MakeIntrusive<TCaptureLocalConfig>();
            auto factories = std::make_shared<TModuleFactories>();
            factories->ServiceInitializerFactories = {
                CreateColumnShardServiceInitializer,
                [capture](const TServiceInitializerContext&) -> TIntrusivePtr<IServiceInitializer> {
                    return capture;
                },
            };
            TRunner runner(factories);
            auto initializers = runner.CreateServiceInitializersList(runConfig, runConfig.ServicesMask);
            NActors::TActorSystemSetup setup;
            initializers->InitializeServices(&setup, &runner.GetAppData());

            // Inspect the same config passed to the tenant pool, after the runner applies availability.
            UNIT_ASSERT(capture->Config);
            const auto& columnShard = capture->Config->TabletClassInfo.at(TTabletTypes::ColumnShard);
            UNIT_ASSERT(columnShard.SetupInfo);
            UNIT_ASSERT_VALUES_EQUAL(columnShard.MaxCount.has_value(), withAvailability);
            if (withAvailability) {
                UNIT_ASSERT_VALUES_EQUAL(*columnShard.MaxCount, 0);
            }
            UNIT_ASSERT_VALUES_EQUAL(columnShard.Priority, withAvailability ? -5 : 0);
        }
    }

    Y_UNIT_TEST(LegacyDefaultsPrepareWorkloadManagerGateway) {
        for (bool withFactories : {false, true}) {
            TRunner runner(withFactories ? std::make_shared<TModuleFactories>() : nullptr);
            NKikimrConfig::TAppConfig config;
            TKikimrRunConfig runConfig(config);
            runConfig.ServicesMask.DisableAll();
            auto initializers = runner.CreateServiceInitializersList(runConfig, runConfig.ServicesMask);
            UNIT_ASSERT(runner.GetAppData().WorkloadManagerGateway);
        }
    }

    Y_UNIT_TEST(ExplicitFactoriesReplaceDefaultsAndKeepOrder) {
        auto factories = std::make_shared<TModuleFactories>();
        TVector<ui32> calls;
        auto makeFactory = [&](ui32 id) {
            return [&, id](const TServiceInitializerContext& context) -> TIntrusivePtr<IServiceInitializer> {
                UNIT_ASSERT_VALUES_EQUAL(context.NodeId, 42);
                UNIT_ASSERT(context.ActorSystemInfo);
                UNIT_ASSERT(context.GrpcServersManagerId);
                calls.push_back(id);
                return nullptr;
            };
        };
        factories->ServiceInitializerFactories = {makeFactory(1), makeFactory(2)};
        TRunner runner(factories);
        NKikimrConfig::TAppConfig config;
        TKikimrRunConfig runConfig(config, 42);
        runConfig.ServicesMask.DisableAll();
        auto initializers = runner.CreateServiceInitializersList(runConfig, runConfig.ServicesMask);
        UNIT_ASSERT_VALUES_EQUAL(calls, (TVector<ui32>{1, 2}));
        UNIT_ASSERT(!runner.GetAppData().WorkloadManagerGateway);
    }

    Y_UNIT_TEST(LegacyAppDataDefaultsPrepareKqpScheduler) {
        for (bool withFactories : {false, true}) {
            TRunner runner(withFactories ? std::make_shared<TModuleFactories>() : nullptr);
            NKikimrConfig::TAppConfig config;
            TKikimrRunConfig runConfig(config);
            runConfig.ServicesMask.DisableAll();
            runner.InitializeAppData(runConfig);
            UNIT_ASSERT(runner.GetAppData().KqpComputeScheduler);
        }
    }

    Y_UNIT_TEST(ExplicitAppDataFactoriesReplaceDefaultsAndKeepOrder) {
        class TInitializer : public IAppDataInitializer {
            TVector<ui32>& Calls;
            const ui32 Id;

        public:
            TInitializer(TVector<ui32>& calls, ui32 id)
                : Calls(calls)
                , Id(id)
            {}

            void Initialize(TAppData* appData) override {
                UNIT_ASSERT(appData->Counters);
                Calls.push_back(10 + Id);
            }
        };
        auto factories = std::make_shared<TModuleFactories>();
        NKikimrConfig::TAppConfig config;
        TVector<ui32> calls;
        auto makeFactory = [&](ui32 id) {
            return [&, id](const TAppDataInitializerContext& context) -> TIntrusivePtr<IAppDataInitializer> {
                UNIT_ASSERT(&context.AppConfig == &config);
                calls.push_back(id);
                if (id == 2) {
                    return nullptr;
                }
                return MakeIntrusive<TInitializer>(calls, id);
            };
        };
        factories->AppDataInitializerFactories = {makeFactory(1), makeFactory(2), makeFactory(3)};
        TRunner runner(factories);
        runner.InitializeAppData(TKikimrRunConfig(config));
        UNIT_ASSERT_VALUES_EQUAL(calls, (TVector<ui32>{1, 11, 2, 3, 13}));
        UNIT_ASSERT(!runner.GetAppData().KqpComputeScheduler);
    }
}
