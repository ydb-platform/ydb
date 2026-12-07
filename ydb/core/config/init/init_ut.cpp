#include "init_impl.h"
#include "mock.h"

#include <library/cpp/testing/unittest/registar.h>
#include <util/folder/tempdir.h>
#include <util/system/tempfile.h>
#include <util/stream/output.h>
#include <ydb/core/config/init/init.h>
#include <ydb/core/config/validation/validators.h>
#include <ydb/core/protos/replication.pb.h>
#include <ydb/public/lib/ydb_cli/common/common.h>

using namespace NKikimr;
using namespace NKikimr::NConfig;
using NYdb::NConsoleClient::TInitializationException;

Y_UNIT_TEST_SUITE(Init) {
    Y_UNIT_TEST(TWithDefaultParser) {
        {
            NLastGetopt::TOpts opts = NLastGetopt::TOpts::Default();
            TCommonAppOptions commonOpts;
            commonOpts.RegisterCliOptions(opts);
            TVector<const char*> args = {"ydbd"};
            NLastGetopt::TOptsParseResult res(&opts, args.size(), args.data());

            UNIT_ASSERT(!commonOpts.ClusterName);
            UNIT_ASSERT_VALUES_EQUAL(*commonOpts.ClusterName, "unknown");

            UNIT_ASSERT(!commonOpts.LogSamplingLevel);
            UNIT_ASSERT_VALUES_EQUAL(*commonOpts.LogSamplingLevel, NActors::NLog::PRI_DEBUG);
        }

        {
            NLastGetopt::TOpts opts = NLastGetopt::TOpts::Default();
            TCommonAppOptions commonOpts;
            commonOpts.RegisterCliOptions(opts);
            TVector<const char*> args = {"ydbd", "--cluster-name", "unknown", "--log-sampling-level", "7"};
            NLastGetopt::TOptsParseResult res(&opts, args.size(), args.data());

            UNIT_ASSERT(commonOpts.ClusterName);
            UNIT_ASSERT_VALUES_EQUAL(*commonOpts.ClusterName, "unknown");

            UNIT_ASSERT(commonOpts.LogSamplingLevel);
            UNIT_ASSERT_VALUES_EQUAL(*commonOpts.LogSamplingLevel, NActors::NLog::PRI_DEBUG);
        }

        {
            NLastGetopt::TOpts opts = NLastGetopt::TOpts::Default();
            TCommonAppOptions commonOpts;
            commonOpts.RegisterCliOptions(opts);
            TVector<const char*> args = {"ydbd", "--log-sampling-level", "string"};

            auto parse = [&]() {
                NLastGetopt::TOptsParseResultException res(&opts, args.size(), args.data());
            };

            UNIT_ASSERT_EXCEPTION(parse(), NLastGetopt::TUsageException);
        }
    }

    Y_UNIT_TEST(DefaultErrorCollectorPreservesStructuredErrorCode) {
        auto errorCollector = MakeDefaultErrorCollector();

        try {
            errorCollector->Fatal("Failed to parse protobuf file: broken.pb", "YDBE-10024");
            UNIT_FAIL("Expected exception");
        } catch (const TInitializationException& e) {
            UNIT_ASSERT_C(e.HasErrorCode(), "error code missing");
            UNIT_ASSERT_VALUES_EQUAL(*e.GetErrorCode(), "YDBE-10024");
            UNIT_ASSERT_VALUES_EQUAL(TString(e.what()), "Failed to parse protobuf file: broken.pb");
        }
    }

    Y_UNIT_TEST(LoadBootstrapConfigReportsStructuredParseError) {
        TProtoConfigFileProviderMock protoConfigFileProvider;
        protoConfigFileProvider.SavedFiles["broken.pb"] = "not a protobuf";
        auto errorCollector = MakeDefaultErrorCollector();
        NKikimrConfig::TAppConfig appConfig;

        try {
            LoadBootstrapConfig(protoConfigFileProvider, *errorCollector, {"broken.pb"}, appConfig);
            UNIT_FAIL("Expected exception");
        } catch (const TInitializationException& e) {
            UNIT_ASSERT_C(e.HasErrorCode(), "error code missing");
            UNIT_ASSERT_VALUES_EQUAL(*e.GetErrorCode(), "YDBE-10024");
            TString msg = e.what();
            UNIT_ASSERT_C(msg.StartsWith("Failed to parse protobuf file \"broken.pb\": "), msg);
            UNIT_ASSERT_C(msg.Contains("line 1, column 5"), msg);
            UNIT_ASSERT_C(msg.Contains("has no field named \"not\""), msg);
        }
    }

    Y_UNIT_TEST(LoadBootstrapConfigReportsMissingFileError) {
        auto protoConfigFileProvider = MakeDefaultProtoConfigFileProvider();
        auto errorCollector = MakeDefaultErrorCollector();
        NKikimrConfig::TAppConfig appConfig;
        const TString missingPath = "/tmp/ydb_init_ut_missing.pb";

        try {
            LoadBootstrapConfig(*protoConfigFileProvider, *errorCollector, {missingPath}, appConfig);
            UNIT_FAIL("Expected exception");
        } catch (const TInitializationException& e) {
            UNIT_ASSERT_C(e.HasErrorCode(), "error code missing");
            UNIT_ASSERT_VALUES_EQUAL(*e.GetErrorCode(), "YDBE-10025");
            UNIT_ASSERT_VALUES_EQUAL(TString(e.what()), "File /tmp/ydb_init_ut_missing.pb does not exist");
        }
    }
}

namespace {

TTempFileHandle CreateConfigFile(const TString& config) {
    TTempFileHandle tempFile = TTempFileHandle::InCurrentDir("test_config", ".yaml");
    TUnbufferedFileOutput fileOutput(tempFile.Name());
    fileOutput.Write(config);
    fileOutput.Finish();
    return tempFile;
}

void PreFillArgs(std::vector<TString>& args, const TString& configPath) {
    args.push_back("server");

    args.push_back("--node");
    args.push_back("static");

    args.push_back("--ic-port");
    args.push_back("9001");

    args.push_back("--grpc-port");
    args.push_back("2135");

    args.push_back("--mon-port");
    args.push_back("8765");

    args.push_back("--yaml-config");
    args.push_back(configPath);
}

struct TRegistrationResult : INodeRegistrationResult {
    NKikimrConfig::TStaticNameserviceConfig Nameservice;

    void Apply(NKikimrConfig::TAppConfig& appConfig, ui32& nodeId, TKikimrScopeId&, TString&) const override {
        nodeId = 50005;
        appConfig.MutableDynamicNodeConfig()->MutableNodeInfo()->SetNodeId(nodeId);
        appConfig.MutableNameserviceConfig()->MutableNode()->CopyFrom(Nameservice.GetNode());
    }
};

struct TConsoleResult : IConfigurationResult {
    NKikimrConfig::TAppConfig Config;
    std::optional<TString> MainYaml;

    const NKikimrConfig::TAppConfig& GetConfig() const override { return Config; }
    const std::optional<TString>& GetMainYamlConfig() const override { return MainYaml; }
    TMap<ui64, TString> GetVolatileYamlConfigs() const override { return {}; }
    bool HasDatabaseYamlConfig() const override { return false; }
    const TString& GetDatabaseYamlConfig() const override { return Default<TString>(); }
};

NKikimrConfig::TAppConfig RunConfigurator(const std::vector<TString>& args, NConfig::IEnv& env,
        NConfig::INodeBrokerClient& nodeBrokerClient, NConfig::IDynConfigClient& dynConfigClient,
        NConfig::TConfigsDispatcherInitInfo& configsDispatcherInitInfo, TConfigClientMock seedNodes = {}) {
    auto errorCollector = NConfig::MakeDefaultErrorCollector();
    auto protoConfigFileProvider = NConfig::MakeDefaultProtoConfigFileProvider();
    auto configUpdateTracer = NConfig::MakeDefaultConfigUpdateTracer();
    auto memLogInit = NConfig::MakeNoopMemLogInitializer();
    auto logger = NConfig::MakeNoopInitLogger();

    NConfig::TInitialConfiguratorDependencies deps{
        *errorCollector,
        *protoConfigFileProvider,
        *configUpdateTracer,
        *memLogInit,
        nodeBrokerClient,
        dynConfigClient,
        seedNodes,
        env,
        *logger,
    };
    auto initCfg = NConfig::MakeDefaultInitialConfigurator(deps);

    std::vector<const char*> argv;

    for (const auto& arg : args) {
        argv.push_back(arg.data());
    }

    NLastGetopt::TOpts opts;
    initCfg->RegisterCliOptions(opts);
    protoConfigFileProvider->RegisterCliOptions(opts);

    NLastGetopt::TOptsParseResult parseResult(&opts, argv.size(), argv.data());

    initCfg->ValidateOptions(opts, parseResult);
    initCfg->Parse(parseResult.GetFreeArgs(), nullptr);

    NKikimrConfig::TAppConfig appConfig;
    ui32 nodeId;
    TKikimrScopeId scopeId;
    TString tenantName;
    TBasicKikimrServicesMask servicesMask;
    bool tinyMode;
    TString clusterName;

    initCfg->Apply(
        appConfig,
        nodeId,
        scopeId,
        tenantName,
        servicesMask,
        tinyMode,
        clusterName,
        configsDispatcherInitInfo);

    return appConfig;
}

NKikimrConfig::TAppConfig TransformConfig(const std::vector<TString>& args, std::unique_ptr<NConfig::IEnv> envMock) {
    TNodeBrokerClientMock nodeBroker;
    TDynConfigClientMock console;
    TConfigsDispatcherInitInfo dispatcher;
    return RunConfigurator(args, *envMock, nodeBroker, console, dispatcher);
}

std::unique_ptr<NConfig::IEnv> GetEnvMock(const TString& hostName = "localhost", const TString& fqdnHostName = "localhost") {
    auto envMock = std::make_unique<NConfig::TEnvMock>();
    envMock->SavedHostName = hostName;
    envMock->SavedFQDNHostName = fqdnHostName;
    return envMock;
}

} // namespace

Y_UNIT_TEST_SUITE(IamStartupConfig) {
    const TString PositionalConfig = R"(
        DomainsConfig { Domain { DomainId: 1 Name: "Root" } }
        ChannelProfileConfig {}
        IamConfig {
            ServiceControlEndpoint: "iam.example:4283"
            SystemTokenName: "system-account"
        }
        ReplicationConfig {
            RetentionPeriodSeconds: 609
            IamServiceControl {
                Endpoint: "token.example:443"
                ServiceId: "ydb"
                MicroserviceId: "data-plane"
                ResourceType: "resource-manager.cloud"
                EnableSsl: false
            }
        }
    )";

    Y_UNIT_TEST(LoadsIamConfigFromPositionalFile) {
        auto proto = CreateConfigFile(PositionalConfig);
        const auto config = TransformConfig({"server", "--node", "1", proto.Name()}, GetEnvMock());
        UNIT_ASSERT_VALUES_EQUAL(config.GetIamConfig().GetServiceControlEndpoint(), "iam.example:4283");
        UNIT_ASSERT_VALUES_EQUAL(config.GetIamConfig().GetSystemTokenName(), "system-account");
        UNIT_ASSERT_VALUES_EQUAL(config.GetIamConfig().GetServiceId(), "ydb");
        UNIT_ASSERT_VALUES_EQUAL(config.GetIamConfig().GetMicroserviceId(), "data-plane");
        UNIT_ASSERT_VALUES_EQUAL(config.GetIamConfig().GetResourceType(), "resource-manager.cloud");
        UNIT_ASSERT_VALUES_EQUAL(config.GetIamConfig().GetTokenServiceEndpoint(), "token.example:443");
        UNIT_ASSERT(config.GetIamConfig().GetEnableSsl());
        UNIT_ASSERT(!config.HasReplicationConfig());
    }

    Y_UNIT_TEST(YamlIamConfigTakesPrecedenceOverPositionalFile) {
        auto proto = CreateConfigFile(PositionalConfig);
        auto yaml = CreateConfigFile(R"(
metadata: {kind: MainConfig, cluster: test, version: 1}
config:
  domains_config:
    domain: [{domain_id: 1, name: Root}]
  iam_config: {system_token_name: yaml-account, service_id: yaml-service}
)");
        const auto config = TransformConfig({"server", "--node", "1", "--yaml-config", yaml.Name(), proto.Name()}, GetEnvMock());
        UNIT_ASSERT_VALUES_EQUAL(config.GetIamConfig().GetSystemTokenName(), "yaml-account");
        UNIT_ASSERT_VALUES_EQUAL(config.GetIamConfig().GetServiceId(), "yaml-service");
        UNIT_ASSERT_VALUES_EQUAL(config.GetIamConfig().GetMicroserviceId(), "data-plane");
        UNIT_ASSERT(!config.GetIamConfig().HasServiceControlEndpoint());
    }

    Y_UNIT_TEST(YamlReplicationSectionTakesPrecedenceOverPositionalFallback) {
        auto proto = CreateConfigFile(PositionalConfig);
        auto yaml = CreateConfigFile(R"(
metadata: {kind: MainConfig, cluster: test, version: 1}
config:
  domains_config:
    domain: [{domain_id: 1, name: Root}]
  replication_config:
    iam_service_control: {service_id: yaml-service}
)");
        const auto config = TransformConfig({"server", "--node", "1", "--yaml-config", yaml.Name(), proto.Name()}, GetEnvMock());
        UNIT_ASSERT(!config.GetIamConfig().HasServiceId());
        UNIT_ASSERT(!config.GetIamConfig().HasMicroserviceId());
        UNIT_ASSERT_VALUES_EQUAL(config.GetReplicationConfig().GetIamServiceControl().GetServiceId(), "yaml-service");
        UNIT_ASSERT(!config.GetReplicationConfig().GetIamServiceControl().HasMicroserviceId());
    }

    Y_UNIT_TEST(TracesPositionalIamDefaultsOnlyWhenInherited) {
        auto proto = CreateConfigFile(PositionalConfig);
        for (const bool yamlProvidesServiceId : {true, false}) {
            auto yaml = CreateConfigFile(TStringBuilder() << R"(
metadata: {kind: MainConfig, cluster: test, version: 1}
config:
  domains_config:
    domain: [{domain_id: 1, name: Root}]
  iam_config:
    token_service_endpoint: yaml-token
    microservice_id: yaml-microservice
    resource_type: yaml-resource
)" << (yamlProvidesServiceId ? "    service_id: yaml-service\n" : ""));
            TNodeBrokerClientMock nodeBroker;
            TDynConfigClientMock console;
            TConfigsDispatcherInitInfo dispatcher;
            const auto config = RunConfigurator({"server", "--node", "1", "--yaml-config", yaml.Name(), proto.Name()},
                *GetEnvMock(), nodeBroker, console, dispatcher);
            UNIT_ASSERT_VALUES_EQUAL(config.GetIamConfig().GetServiceId(), yamlProvidesServiceId ? "yaml-service" : "ydb");
            UNIT_ASSERT(!config.GetIamConfig().HasEnableSsl());
            UNIT_ASSERT(dispatcher.DebugInfo);
            const auto* info = dispatcher.DebugInfo->InitInfo.FindPtr(NKikimrConfig::TAppConfig::kIamConfigFieldNumber);
            UNIT_ASSERT_C(info && !info->Updates.empty(), "Startup YAML must record the IAM protobuf field number");
            UNIT_ASSERT(info->Updates.front().Kind == TConfigItemInfo::EUpdateKind::LoadYamlConfigFromFile);
            const bool inherited = AnyOf(info->Updates, [](const auto& update) {
                return update.Kind == TConfigItemInfo::EUpdateKind::MutableConfigPartFromBaseConfig;
            });
            UNIT_ASSERT_VALUES_EQUAL(inherited, !yamlProvidesServiceId);
        }
    }

    Y_UNIT_TEST(TracesIamConfigIntroducedByAStaticNodeSelector) {
        auto yaml = CreateConfigFile(R"(
metadata: {kind: MainConfig, cluster: test, version: 1}
config:
  domains_config:
    domain: [{domain_id: 1, name: Root}]
  channel_profile_config: {}
selector_config:
  - description: "IAM for static nodes"
    selector: {node_kind: static}
    config:
      iam_config: {service_id: selector-service}
)");
        TNodeBrokerClientMock nodeBroker;
        TDynConfigClientMock console;
        TConfigsDispatcherInitInfo dispatcher;
        const auto config = RunConfigurator({"server", "--node", "1", "--yaml-config", yaml.Name()},
            *GetEnvMock(), nodeBroker, console, dispatcher);
        UNIT_ASSERT_VALUES_EQUAL(config.GetIamConfig().GetServiceId(), "selector-service");
        UNIT_ASSERT(dispatcher.DebugInfo);
        const auto* info = dispatcher.DebugInfo->InitInfo.FindPtr(NKikimrConfig::TAppConfig::kIamConfigFieldNumber);
        UNIT_ASSERT(info);
        UNIT_ASSERT_VALUES_EQUAL(info->Updates.size(), 1);
        UNIT_ASSERT(info->Updates.front().Kind == TConfigItemInfo::EUpdateKind::LoadYamlConfigFromFile);
    }

    Y_UNIT_TEST(TracesDynamicIamReplacementsAndLocalFallback) {
        struct TSeedResult : IStorageConfigResult {
            std::optional<TString> MainYaml;

            bool IsSuccess() const override { return true; }
            bool IsTransportError() const override { return false; }
            const TString& GetEndpoint() const override { return Default<TString>(); }
            const TString& GetPrimaryIssueMessage() const override { return Default<TString>(); }
            const TString& GetIssuesText() const override { return Default<TString>(); }
            const std::optional<TString>& GetMainYamlConfig() const override { return MainYaml; }
            const std::optional<TString>& GetStorageYamlConfig() const override { return Default<std::optional<TString>>(); }
            const TString& GetSourceAddress() const override { return Default<TString>(); }
            bool IsTransient() const override { return true; }
        };
        const auto yamlWithId = [](TStringBuf id) {
            TString yaml = R"(
metadata: {kind: MainConfig, cluster: test, version: 1}
config:
  domains_config:
    domain: [{domain_id: 1, name: Root}]
  channel_profile_config: {}
)";
            if (id) {
                yaml += TStringBuilder() << "  iam_config: {service_id: " << id << "}\n";
            }
            return yaml;
        };
        using EKind = TConfigItemInfo::EUpdateKind;
        const auto local = EKind::LoadYamlConfigFromFile;
        auto seedsFile = CreateConfigFile("[seed:2135]");
        TNodeBrokerClientMock broker;
        broker.SavedResult = std::make_shared<TRegistrationResult>();
        for (auto source : {EKind::ReplaceConfigWithConsoleYaml, EKind::ReplaceConfigWithConsoleProto, EKind::ReplaceConfigWithSeedNodes}) {
            struct TCase {
                TStringBuf LocalId;
                TStringBuf RemoteId;
                TVector<EKind> History;
            };
            for (const TCase& c : {TCase{"", "remote", {source}}, TCase{"local", "remote", {local, source}},
                    TCase{"local", "", {local, source, local}}, TCase{"", "", {}}}) {
                auto yaml = CreateConfigFile(yamlWithId(c.LocalId));
                auto response = std::make_shared<TConsoleResult>();
                TDynConfigClientMock console;
                console.SavedResult = response;
                TConfigClientMock seeds;
                TVector<TString> args = {"server", "--yaml-config", yaml.Name(), "--node-broker", "seed:2135",
                    "--ic-port", "19002", "--tenant", "/Root/db"};
                if (source == EKind::ReplaceConfigWithSeedNodes) {
                    auto seed = std::make_shared<TSeedResult>();
                    seed->MainYaml = yamlWithId(c.RemoteId);
                    seeds.SavedResult = seed;
                    args.push_back("--seed-nodes");
                    args.push_back(seedsFile.Name());
                } else if (source == EKind::ReplaceConfigWithConsoleYaml) {
                    response->MainYaml = yamlWithId(c.RemoteId);
                    response->Config.MutableIamConfig()->SetServiceId("ignored-protobuf");
                } else if (c.RemoteId) {
                    response->Config.MutableIamConfig()->SetServiceId(TString(c.RemoteId));
                }
                TConfigsDispatcherInitInfo dispatcher;
                const auto config = RunConfigurator(args, *GetEnvMock(), broker, console, dispatcher, seeds);
                UNIT_ASSERT_VALUES_EQUAL(config.HasIamConfig(), c.LocalId || c.RemoteId);
                UNIT_ASSERT_VALUES_EQUAL(config.GetIamConfig().GetServiceId(), c.RemoteId ? c.RemoteId : c.LocalId);
                UNIT_ASSERT(dispatcher.DebugInfo);
                const auto* info = dispatcher.DebugInfo->InitInfo.FindPtr(NKikimrConfig::TAppConfig::kIamConfigFieldNumber);
                TVector<EKind> actual;
                if (info) {
                    for (const auto& update : info->Updates) {
                        actual.push_back(update.Kind);
                    }
                }
                UNIT_ASSERT_C(actual == c.History, "Unexpected IAM startup history for source " << static_cast<int>(source)
                    << ", local '" << c.LocalId << "', remote '" << c.RemoteId << "'");
            }
        }
    }

}

Y_UNIT_TEST_SUITE(InitStructuredErrors) {
    Y_UNIT_TEST(ParseSeedNodesReportsMissingFileError) {
        TTempFileHandle configFile = CreateConfigFile("this content is never parsed");
        const TString missingSeedNodesPath = configFile.Name() + ".missing";
        TVector<TString> args;
        PreFillArgs(args, configFile.Name());
        args.push_back("--seed-nodes");
        args.push_back(missingSeedNodesPath);

        try {
            Y_UNUSED(TransformConfig(args, GetEnvMock()));
            UNIT_FAIL("Expected exception");
        } catch (const TInitializationException& e) {
            UNIT_ASSERT_C(e.HasErrorCode(), "error code missing");
            UNIT_ASSERT_VALUES_EQUAL(*e.GetErrorCode(), "YDBE-10018");
            UNIT_ASSERT_VALUES_EQUAL(TString(e.what()), TStringBuilder() << "Seed nodes file not found: " << missingSeedNodesPath);
        }
    }
}

Y_UNIT_TEST_SUITE(DynamicNodeNameservice) {
    Y_UNIT_TEST(StorageYamlBridgeUsesRegisteredNodesAtStartup) {
        auto registration = std::make_shared<TRegistrationResult>();
        UNIT_ASSERT(ParsePBFromString(R"(
            Node { NodeId: 1 InterconnectHost: "static-1" Port: 19001 Location { BridgePileName: "original" } }
            Node { NodeId: 2 InterconnectHost: "static-2" Port: 19001 Location { BridgePileName: "added" } }
        )", &registration->Nameservice));
        TNodeBrokerClientMock nodeBroker;
        nodeBroker.SavedResult = registration;
        auto response = std::make_shared<TConsoleResult>();
        UNIT_ASSERT(ParsePBFromString(R"(
            ClusterUUID: "cluster-uuid"
            Node { NodeId: 1 WalleLocation { DataCenter: "BRO" } }
        )", response->Config.MutableNameserviceConfig()));
        response->MainYaml = R"(
metadata: {kind: MainConfig, cluster: test, version: 1}
config: {}
)";
        TDynConfigClientMock console;
        console.SavedResult = response;

        TTempDir configDir;
        TFileOutput((configDir.Path() / CONFIG_NAME).GetPath()).Write(*response->MainYaml);
        TFileOutput((configDir.Path() / STORAGE_CONFIG_NAME).GetPath()).Write(R"(
metadata: {kind: StorageConfig, cluster: test, version: 1}
config:
  bridge_config:
    piles: [{name: original}, {name: added}]
  hosts:
    - host: bootstrap-host
      location: {bridge_pile_name: original}
  host_configs:
    - nvme: [/dev/disk1]
)");
        TConfigsDispatcherInitInfo dispatcher;
        const auto config = RunConfigurator({
            "server", "--config-dir", configDir.Name(), "--node-broker", "static-1:2135",
            "--ic-port", "19002", "--tenant", "/Root/db", "--bridge-pile-name", "added",
        }, *GetEnvMock(), nodeBroker, console, dispatcher);

        auto expected = registration->Nameservice;
        expected.SetClusterUUID(response->Config.GetNameserviceConfig().GetClusterUUID());
        UNIT_ASSERT_VALUES_EQUAL(config.GetBridgeConfig().PilesSize(), 2);
        UNIT_ASSERT_NO_DIFF(expected.DebugString(), config.GetNameserviceConfig().DebugString());
        UNIT_ASSERT(dispatcher.DebugInfo);
        const auto& updates = dispatcher.DebugInfo->InitInfo.at(NKikimrConsole::TConfigItem::NameserviceConfigItem).Updates;
        const auto hasUpdate = [&](TConfigItemInfo::EUpdateKind kind) {
            return AnyOf(updates, [kind](const auto& update) { return update.Kind == kind; });
        };
        UNIT_ASSERT(hasUpdate(TConfigItemInfo::EUpdateKind::ReplaceConfigWithConsoleProto));
        UNIT_ASSERT(hasUpdate(TConfigItemInfo::EUpdateKind::NameserviceNodesFromNodeRegistration));
    }

    Y_UNIT_TEST(YamlNameserviceWithoutConsoleItemIsTracedAsYaml) {
        NKikimrConfig::TAppConfig yaml;
        yaml.SetYamlConfigEnabled(true);
        yaml.MutableNameserviceConfig()->AddNode()->SetNodeId(1);
        auto tracer = MakeDefaultConfigUpdateTracer();
        GetActualDynConfig(yaml, {}, *tracer);

        const auto trace = tracer->Dump();
        const auto& updates = trace.at(NKikimrConsole::TConfigItem::NameserviceConfigItem).Updates;
        UNIT_ASSERT_VALUES_EQUAL(updates.size(), 1);
        UNIT_ASSERT(updates.front().Kind == TConfigItemInfo::EUpdateKind::ReplaceConfigWithConsoleYaml);
    }
}


Y_UNIT_TEST_SUITE(StaticNodeSelectorsInit) {

    TString config = R"(
metadata:
  kind: MainConfig
  version: 0
  cluster: test_cluster
config:
  default_disk_type: NVME
  self_management_config:
    enabled: true

  actor_system_config:
    use_auto_config: true
    node_type: COMPUTE
    cpu_count: 10

  host_configs:
  - nvme:
    - disk1
    - disk2
  hosts:
    - host: localhost
      port: 9001

  log_config:
    default_level: 5
    entry:
    - component: BS_CONTROLLER
      level: 7

allowed_labels:
  test:
    type: string

selector_config:
  - description: "Selector for static nodes"
    selector:
      test: abc
    config:
      actor_system_config:
        use_auto_config: true
        node_type: STORAGE
        cpu_count: 100
      log_config: !inherit
        entry: !append
        - component: CONSOLE_HANDSHAKE
          level: 6
  - description: "Selector by node_id"
    selector:
      node_id: 1
      test: node_id
    config:
      actor_system_config:
        use_auto_config: true
        node_type: STORAGE
        cpu_count: 1
  - description: "Selector by node_host"
    selector:
      node_host: localhost
      test: node_host
    config:
      actor_system_config:
        use_auto_config: true
        node_type: STORAGE
        cpu_count: 50
  - description: "Selector by node_kind"
    selector:
      node_kind: static
      test: node_kind
    config:
      actor_system_config:
        use_auto_config: true
        node_type: STORAGE
        cpu_count: 42
)";

    Y_UNIT_TEST(TestStaticNodeSelectorForActorSystem) {
        TTempFileHandle configFile = CreateConfigFile(config);
        TVector<TString> args;
        PreFillArgs(args, configFile.Name());
        args.push_back("--label");
        args.push_back("test=abc");
        NKikimrConfig::TAppConfig appConfig = TransformConfig(args, GetEnvMock());

        UNIT_ASSERT(appConfig.HasActorSystemConfig());
        const auto& actorConfig = appConfig.GetActorSystemConfig();
        UNIT_ASSERT_EQUAL(actorConfig.GetCpuCount(), 100);
    }

    Y_UNIT_TEST(TestStaticNodeSelectorWithAnotherLabel) {
        TTempFileHandle configFile = CreateConfigFile(config);
        TVector<TString> args;
        PreFillArgs(args, configFile.Name());
        args.push_back("--label");
        args.push_back("test=abd");
        NKikimrConfig::TAppConfig appConfig = TransformConfig(args, GetEnvMock());

        UNIT_ASSERT(appConfig.HasActorSystemConfig());
        const auto& actorConfig = appConfig.GetActorSystemConfig();
        UNIT_ASSERT_VALUES_EQUAL(actorConfig.GetCpuCount(), 10);

    }

    Y_UNIT_TEST(TestStaticNodeSelectorInheritance) {
        TTempFileHandle configFile = CreateConfigFile(config);
        TVector<TString> args;
        PreFillArgs(args, configFile.Name());
        args.push_back("--label");
        args.push_back("test=abc");
        NKikimrConfig::TAppConfig appConfig = TransformConfig(args, GetEnvMock());

        UNIT_ASSERT(appConfig.HasLogConfig());
        const auto& logConfig = appConfig.GetLogConfig();
        UNIT_ASSERT_EQUAL(logConfig.GetDefaultLevel(), 5);
        UNIT_ASSERT_EQUAL(logConfig.GetEntry(0).GetLevel(), 7);
        UNIT_ASSERT_EQUAL(logConfig.GetEntry(1).GetLevel(), 6);
    }

    Y_UNIT_TEST(TestStaticNodeSelectorByNodeId) {
        TTempFileHandle configFile = CreateConfigFile(config);
        TVector<TString> args;
        PreFillArgs(args, configFile.Name());
        args.push_back("--label");
        args.push_back("test=node_id");
        NKikimrConfig::TAppConfig appConfig = TransformConfig(args, GetEnvMock());

        UNIT_ASSERT(appConfig.HasActorSystemConfig());
        const auto& actorConfig = appConfig.GetActorSystemConfig();
        UNIT_ASSERT_EQUAL(actorConfig.GetCpuCount(), 1);
    }

    Y_UNIT_TEST(TestStaticNodeSelectorByNodeHost) {
        TTempFileHandle configFile = CreateConfigFile(config);
        TVector<TString> args;
        PreFillArgs(args, configFile.Name());
        args.push_back("--label");
        args.push_back("test=node_host");

        NKikimrConfig::TAppConfig appConfig = TransformConfig(args, GetEnvMock());

        UNIT_ASSERT(appConfig.HasActorSystemConfig());
        const auto& actorConfig = appConfig.GetActorSystemConfig();
        UNIT_ASSERT_EQUAL(actorConfig.GetCpuCount(), 50);
    }

    Y_UNIT_TEST(TestStaticNodeSelectorByNodeKind) {
        TTempFileHandle configFile = CreateConfigFile(config);
        TVector<TString> args;
        PreFillArgs(args, configFile.Name());
        args.push_back("--label");
        args.push_back("test=node_kind");
        NKikimrConfig::TAppConfig appConfig = TransformConfig(args, GetEnvMock());

        UNIT_ASSERT(appConfig.HasActorSystemConfig());
        const auto& actorConfig = appConfig.GetActorSystemConfig();
        UNIT_ASSERT_EQUAL(actorConfig.GetCpuCount(), 42);
    }
}

Y_UNIT_TEST_SUITE(XdsBootstrapConfig) {
  TString config = R"(
metadata:
  kind: MainConfig
  version: 0
  cluster: test_cluster
config:
  default_disk_type: NVME
  self_management_config:
    enabled: false

  channel_profile_config:
    profile:
    - channel:
      - erasure_species: mirror-3-dc
        pdisk_category: 1
        storage_pool_kind: ssdencrypted
        vdisk_category: Default
      - erasure_species: mirror-3-dc
        pdisk_category: 1
        storage_pool_kind: ssdencrypted
        vdisk_category: Default
      - erasure_species: mirror-3-dc
        pdisk_category: 1
        storage_pool_kind: ssdencrypted
        vdisk_category: Default
      profile_id: 0

  actor_system_config:
    use_auto_config: true
    node_type: COMPUTE
    cpu_count: 10

  domains_config:
    disable_builtin_security: true
    domain:
    - domain_id: 1
      name: testing
      plan_resolution: '10'
      scheme_root: '72057594046678944'
      ssid:
      - 1
      storage_pool_types:
      - kind: ssd
        pool_config:
          box_id: '1'
          erasure_species: mirror-3-dc
          kind: ssd
          pdisk_filter:
          - property:
            - type: SSD
          vdisk_kind: Default

  host_configs:
  - nvme:
    - disk1
    - disk2
  hosts:
    - host: sas-000-localhost
      port: 9001
      node_id: 1
      walle_location:
        body: 102526684
        data_center: SAS
        rack: SAS-12#12.1.02
    - host: vla-000-localhost
      port: 9001
      node_id: 2
      walle_location:
        body: 102526684
        data_center: VLA
        rack: VLA-12#12.1.02
    - host: klg-000-localhost
      port: 9001
      node_id: 3
      walle_location:
        body: 102526684
        data_center: KLG
        rack: KLG-12#12.1.02

  log_config:
    default_level: 5
    entry:
    - component: BS_CONTROLLER
      level: 7
)";

    Y_UNIT_TEST(CanSetHostnameAndDataCenterFromYdbNode) {
        TString tmpConfig(config);
        tmpConfig.append(R"(
  grpc_config:
    xds_bootstrap:
      xds_servers:
      - server_uri: "xds-provider.bootstrap.cloud-testing.yandex.net:18000"
        server_features:
        - "xds_v3"
        channel_creds:
        - type: "insecure"
          config: {"k1": "v1", "k2": "v2"}
      node:
        # id: Do not set id. Try set id from ydb node instance
        cluster: "testing"
        meta: {"service": "ydb"}
        #locality:
          #zone: Try set zone as data center of ydb node instance
)");
        TTempFileHandle configFile = CreateConfigFile(tmpConfig);
        TVector<TString> args;
        PreFillArgs(args, configFile.Name());
        NKikimrConfig::TAppConfig appConfig = TransformConfig(args, GetEnvMock(/*hostname*/"vla-000-localhost", /*fqdnHostName*/"vla-000-localhost"));

        UNIT_ASSERT(appConfig.HasGRpcConfig());
        UNIT_ASSERT(appConfig.GetGRpcConfig().HasXdsBootstrap());
        const auto& xdsBootstrap = appConfig.GetGRpcConfig().GetXdsBootstrap();
        UNIT_ASSERT_EQUAL(xdsBootstrap.GetNode().GetId(), "vla-000-localhost");
        UNIT_ASSERT_EQUAL(xdsBootstrap.GetNode().GetLocality().GetZone(), "vla");
    }

    Y_UNIT_TEST(CanSetDataCenterFromYdbNodeArgument) {
      TString tmpConfig(config);
      tmpConfig.append(R"(
  grpc_config:
    xds_bootstrap:
      xds_servers:
      - server_uri: "xds-provider.bootstrap.cloud-testing.yandex.net:18000"
        server_features:
        - "xds_v3"
        channel_creds:
        - type: "insecure"
          config: {"k1": "v1", "k2": "v2"}
      node:
        # id: Do not set id. Try set id from ydb node instance
        cluster: "testing"
        meta: {"service": "ydb"}
        #locality:
          #zone: Try set zone as data center of ydb node instance
)");
        TTempFileHandle configFile = CreateConfigFile(tmpConfig);
        TVector<TString> args;
        PreFillArgs(args, configFile.Name());
        args.push_back("--data-center");
        args.push_back("dc-klg");
        NKikimrConfig::TAppConfig appConfig = TransformConfig(args, GetEnvMock(/*hostname*/"klg-000-localhost", /*fqdnHostName*/"klg-000-localhost"));

        UNIT_ASSERT(appConfig.HasGRpcConfig());
        UNIT_ASSERT(appConfig.GetGRpcConfig().HasXdsBootstrap());
        const auto& xdsBootstrap = appConfig.GetGRpcConfig().GetXdsBootstrap();
        UNIT_ASSERT_EQUAL(xdsBootstrap.GetNode().GetId(), "klg-000-localhost");
        UNIT_ASSERT_EQUAL(xdsBootstrap.GetNode().GetLocality().GetZone(), "dc-klg");
    }

    Y_UNIT_TEST(CanCheckThatXdsBootstrapIsAbsent) {
        TString tmpConfig(config);
        tmpConfig.append(R"(
  grpc_config:
    port: 2135
)");
        TTempFileHandle configFile = CreateConfigFile(tmpConfig);
        TVector<TString> args;
        PreFillArgs(args, configFile.Name());
        args.push_back("--data-center");
        args.push_back("dc-klg");
        NKikimrConfig::TAppConfig appConfig = TransformConfig(args, GetEnvMock(/*hostname*/"klg-000-localhost", /*fqdnHostName*/"klg-000-localhost"));

        UNIT_ASSERT(appConfig.HasGRpcConfig());
        UNIT_ASSERT(!appConfig.GetGRpcConfig().HasXdsBootstrap());
    }

    Y_UNIT_TEST(CanUseNodeIdFromYamlConfig) {
      TString tmpConfig(config);
      tmpConfig.append(R"(
  grpc_config:
    xds_bootstrap:
      xds_servers:
      - server_uri: "xds-provider.bootstrap.cloud-testing.yandex.net:18000"
        server_features:
        - "xds_v3"
        channel_creds:
        - type: "insecure"
          config: {"k1": "v1", "k2": "v2"}
      node:
        id: "test-node-id"
        cluster: "testing"
        meta: {"service": "ydb"}
        #locality:
          #zone: Try set zone as data center of ydb node instance
)");
        TTempFileHandle configFile = CreateConfigFile(tmpConfig);
        TVector<TString> args;
        PreFillArgs(args, configFile.Name());
        args.push_back("--data-center");
        args.push_back("dc-klg");
        NKikimrConfig::TAppConfig appConfig = TransformConfig(args, GetEnvMock(/*hostname*/"klg-000-localhost", /*fqdnHostName*/"klg-000-localhost"));

        UNIT_ASSERT(appConfig.HasGRpcConfig());
        UNIT_ASSERT(appConfig.GetGRpcConfig().HasXdsBootstrap());
        const auto& xdsBootstrap = appConfig.GetGRpcConfig().GetXdsBootstrap();
        UNIT_ASSERT_EQUAL(xdsBootstrap.GetNode().GetId(), "test-node-id");
        UNIT_ASSERT_EQUAL(xdsBootstrap.GetNode().GetLocality().GetZone(), "dc-klg");
    }
}
