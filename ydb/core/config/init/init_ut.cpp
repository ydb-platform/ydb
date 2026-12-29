#include "init_impl.h"
#include "mock.h"

#include <library/cpp/testing/unittest/registar.h>
#include <util/folder/tempdir.h>
#include <util/system/tempfile.h>
#include <util/stream/output.h>
#include <ydb/core/config/init/init.h>
#include <ydb/core/config/validation/validators.h>
#include <ydb/public/lib/ydb_cli/common/common.h>
#include <ydb/public/api/grpc/ydb_config_v1.grpc.pb.h>
#include <ydb/public/api/grpc/ydb_discovery_v1.grpc.pb.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/resources/ydb_resources.h>

// Inspect the SDK's effective TLS settings without opening a network connection.
#define INCLUDE_YDB_INTERNAL_H
#include <ydb/public/sdk/cpp/src/client/impl/internal/grpc_connections/grpc_connections.h>
#undef INCLUDE_YDB_INTERNAL_H

#include <grpcpp/server.h>
#include <grpcpp/server_builder.h>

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

NKikimrConfig::TAppConfig RunConfigurator(const std::vector<TString>& args, NConfig::IEnv& env,
        NConfig::INodeBrokerClient& nodeBrokerClient, NConfig::IDynConfigClient& dynConfigClient,
        NConfig::TConfigsDispatcherInitInfo& configsDispatcherInitInfo,
        std::unique_ptr<NConfig::IConfigClient> configClient = NConfig::MakeNoopConfigClient(),
        NYamlConfig::IConfigSwissKnife* validator = nullptr) {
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
        *configClient,
        env,
        *logger,
    };
    auto initCfg = NConfig::MakeDefaultInitialConfigurator(deps);

    std::vector<const char*> argv;

    for (const auto& arg : args) {
        argv.push_back(arg.data());
    }

    NLastGetopt::TOpts opts;
    NConfig::AddProtoConfigOptions(*protoConfigFileProvider);
    initCfg->RegisterCliOptions(opts);
    protoConfigFileProvider->RegisterCliOptions(opts);

    NLastGetopt::TOptsParseResult parseResult(&opts, argv.size(), argv.data());

    initCfg->ValidateOptions(opts, parseResult);
    initCfg->Parse(parseResult.GetFreeArgs(), validator);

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

struct TRegistrationResult : INodeRegistrationResult {
    NKikimrConfig::TStaticNameserviceConfig Nameservice;

    void Apply(NKikimrConfig::TAppConfig& appConfig, ui32& nodeId, TKikimrScopeId&, TString&) const override {
        nodeId = 50005;
        appConfig.MutableDynamicNodeConfig()->MutableNodeInfo()->SetNodeId(nodeId);
        appConfig.MutableNameserviceConfig()->MutableNode()->CopyFrom(Nameservice.GetNode());
    }
};

NKikimrConfig::TAppConfig TransformConfig(const std::vector<TString>& args, std::unique_ptr<NConfig::IEnv> envMock,
        std::unique_ptr<NConfig::IConfigClient> configClient = NConfig::MakeNoopConfigClient(),
        std::shared_ptr<INodeRegistrationResult> registration = nullptr) {
    TNodeBrokerClientMock nodeBroker;
    nodeBroker.SavedResult = std::move(registration);
    TDynConfigClientMock console;
    TConfigsDispatcherInitInfo dispatcher;
    return RunConfigurator(args, *envMock, nodeBroker, console, dispatcher, std::move(configClient));
}

std::unique_ptr<NConfig::IEnv> GetEnvMock(const TString& hostName = "localhost", const TString& fqdnHostName = "localhost") {
    auto envMock = std::make_unique<NConfig::TEnvMock>();
    envMock->SavedHostName = hostName;
    envMock->SavedFQDNHostName = fqdnHostName;
    return envMock;
}

} // namespace

Y_UNIT_TEST_SUITE(IamDelegationConfig) {
    Y_UNIT_TEST(BootstrapConfigFillsMissingIamSettingsFromReplication) {
        auto proto = CreateConfigFile(R"(
            DomainsConfig { Domain { DomainId: 1 Name: "Root" } }
            ChannelProfileConfig {}
            AuthConfig { TokenManager { IamDelegation {
                ServiceControlEndpoint: "control:443"
                ServiceId: "explicit-service"
                SystemTokenName: "system-token"
            } } }
            ReplicationConfig { IamServiceControl {
                Endpoint: "mint:443"
                ServiceId: "replication-service"
                MicroserviceId: "replication-microservice"
                ResourceType: "resource-manager.cloud"
                EnableSsl: false
            } }
        )");
        const auto config = TransformConfig({"server", "--node", "1", proto.Name()}, GetEnvMock());
        const auto& iam = config.GetAuthConfig().GetTokenManager().GetIamDelegation();
        UNIT_ASSERT_VALUES_EQUAL(iam.GetServiceId(), "explicit-service");
        UNIT_ASSERT_VALUES_EQUAL(iam.GetMicroserviceId(), "replication-microservice");
        UNIT_ASSERT_VALUES_EQUAL(iam.GetResourceType(), "resource-manager.cloud");
        UNIT_ASSERT_VALUES_EQUAL(iam.GetTokenServiceEndpoint(), "mint:443");
        UNIT_ASSERT_VALUES_EQUAL(iam.GetServiceControlEndpoint(), "control:443");
        UNIT_ASSERT_VALUES_EQUAL(iam.GetSystemTokenName(), "system-token");
        UNIT_ASSERT(iam.GetEnableSsl());
        UNIT_ASSERT(!config.HasReplicationConfig());
    }

    Y_UNIT_TEST(BootstrapIamFallbackRespectsEffectiveReplicationSettings) {
        auto proto = CreateConfigFile(R"(
            ReplicationConfig { IamServiceControl { ServiceId: "bootstrap-service" } }
        )");
        const auto configure = [&](const TString& replication) {
            auto yaml = CreateConfigFile(TStringBuilder() << R"(
metadata: {kind: MainConfig, cluster: test, version: 1}
config:
  hosts: [{host: localhost}]
  host_configs: [{nvme: [/dev/disk1]}]
  auth_config:
    token_manager:
      iam_delegation: {microservice_id: explicit-microservice}
  replication_config:
    retention_period_seconds: 42
)" << replication);
            return TransformConfig({"server", "--node", "1", "--yaml-config", yaml.Name(), proto.Name()}, GetEnvMock());
        };

        const auto unrelated = configure("");
        const auto& iam = unrelated.GetAuthConfig().GetTokenManager().GetIamDelegation();
        UNIT_ASSERT_VALUES_EQUAL(unrelated.GetReplicationConfig().GetRetentionPeriodSeconds(), 42);
        UNIT_ASSERT_VALUES_EQUAL(iam.GetServiceId(), "bootstrap-service");
        UNIT_ASSERT_VALUES_EQUAL(iam.GetMicroserviceId(), "explicit-microservice");

        const auto effective = configure("    iam_service_control: {service_id: effective-service}\n");
        UNIT_ASSERT_VALUES_EQUAL(effective.GetReplicationConfig().GetIamServiceControl().GetServiceId(), "effective-service");
        UNIT_ASSERT(!effective.GetAuthConfig().GetTokenManager().GetIamDelegation().HasServiceId());
    }
}

Y_UNIT_TEST_SUITE(InitStructuredErrors) {
    Y_UNIT_TEST(StartupWithLegacyPDiskSchedulerWeight) {
        TTempDir dir;
        TFileOutput((dir.Path() / CONFIG_NAME).GetPath()).Write(R"(
metadata: {kind: MainConfig, cluster: test, version: 1}
config:
  self_management_config: {enabled: true}
  host_configs:
    - drive:
        - path: disk1
          type: SSD
          pdisk_config: {low_read_weight: 0}
  hosts: [{host: localhost, port: 9001}]
)");
        auto validator = NYamlConfig::CreateDefaultConfigSwissKnife();
        TNodeBrokerClientMock nodeBroker;
        TDynConfigClientMock console;
        TConfigsDispatcherInitInfo dispatcher;
        const auto config = RunConfigurator({"server", "--node", "static", "--ic-port", "9001",
            "--config-dir", dir.Name()}, *GetEnvMock(), nodeBroker, console, dispatcher,
            MakeNoopConfigClient(), validator.get());
        const auto& drive = config.GetBlobStorageConfig().GetDefineHostConfig(0).GetDrive(0);
        UNIT_ASSERT(drive.GetPDiskConfig().HasLowReadWeight());
        UNIT_ASSERT_VALUES_EQUAL(drive.GetPDiskConfig().GetLowReadWeight(), 0);

        std::vector<TString> messages;
        UNIT_ASSERT_EQUAL(validator->ValidateStartupConfig(config, messages), NYamlConfig::EValidationResult::Warn);
        UNIT_ASSERT_STRING_CONTAINS(messages.front(), "LowReadWeight");
        messages.clear();
        UNIT_ASSERT_EQUAL(validator->ValidateConfig(config, messages), NYamlConfig::EValidationResult::Error);
        UNIT_ASSERT_STRING_CONTAINS(messages.front(), "LowReadWeight");
    }

    Y_UNIT_TEST(RejectDedicatedStorageConfig) {
        TTempDir configDir;
        const auto main = (configDir.Path() / CONFIG_NAME).GetPath();
        const auto storage = (configDir.Path() / STORAGE_CONFIG_NAME).GetPath();
        const TString mainYaml = "metadata: {kind: MainConfig, cluster: test, version: 1}\nconfig: {}\n";
        const TString storageYaml = "metadata: {kind: StorageConfig, cluster: test, version: 1}\nconfig: {}\n";
        TFileOutput(main).Write(mainYaml);
        TFileOutput(storage).Write(storageYaml);

        try {
            Y_UNUSED(TransformConfig({"server", "--node", "static", "--config-dir", configDir.Name()}, GetEnvMock()));
            UNIT_FAIL("Expected an error for a split configuration");
        } catch (const TInitializationException& e) {
            UNIT_ASSERT(e.HasErrorCode());
            UNIT_ASSERT_VALUES_EQUAL(*e.GetErrorCode(), "YDBE-10027");
            UNIT_ASSERT_STRING_CONTAINS(e.what(), "storage.yaml");
            UNIT_ASSERT_STRING_CONTAINS(e.what(), "single config.yaml");
        }
        UNIT_ASSERT_VALUES_EQUAL(TFileInput(main).ReadAll(), mainYaml);
        UNIT_ASSERT_VALUES_EQUAL(TFileInput(storage).ReadAll(), storageYaml);
    }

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

Y_UNIT_TEST_SUITE(SeedNodeBootstrap) {
    Y_UNIT_TEST(GrpcsUsesTlsWithoutExplicitCa) {
        TEnvMock env;
        auto config = CreateDriverConfig({}, "grpcs://localhost:2135", env, {}, "node@builtin");
        config.SetDiscoveryMode(NYdb::EDiscoveryMode::Off);
        NYdb::TDriver driver(config);
        const auto state = CreateInternalInterface(driver)->GetDriverState({}, {}, {}, {}, {});
        UNIT_ASSERT(state->SslCredentials.IsEnabled);
        UNIT_ASSERT(state->SslCredentials.CaCert.empty());
    }

    struct TDiscoveryService : Ydb::Discovery::V1::DiscoveryService::Service {
        int Port = 0;

        grpc::Status ListEndpoints(grpc::ServerContext*, const Ydb::Discovery::ListEndpointsRequest*,
                Ydb::Discovery::ListEndpointsResponse* response) override {
            Ydb::Discovery::ListEndpointsResult result;
            auto* endpoint = result.add_endpoints();
            endpoint->set_address("127.0.0.1");
            endpoint->set_port(Port);
            auto* op = response->mutable_operation();
            op->set_ready(true);
            op->set_status(Ydb::StatusIds::SUCCESS);
            op->mutable_result()->PackFrom(result);
            return grpc::Status::OK;
        }
    };

    struct TConfigService : Ydb::Config::V1::ConfigService::Service {
        std::optional<TString> ExpectedToken;
        bool ExpectDynamicNode = false;

        grpc::Status FetchConfig(grpc::ServerContext* ctx, const Ydb::Config::FetchConfigRequest* request,
                Ydb::Config::FetchConfigResponse* response) override {
            const auto& metadata = ctx->client_metadata();
            std::optional<TString> token;
            if (auto it = metadata.find(NYdb::YDB_AUTH_TICKET_HEADER); it != metadata.end()) {
                token.emplace(it->second.data(), it->second.size());
            }
            if (token != ExpectedToken) {
                return grpc::Status(grpc::StatusCode::UNAUTHENTICATED, "Unexpected seed node credentials");
            }
            if (!request->has_seed_node_fetch_requestor()) {
                return grpc::Status(grpc::StatusCode::INVALID_ARGUMENT, "Missing seed node requestor");
            }
            const auto& requestor = request->seed_node_fetch_requestor();
            if (ExpectDynamicNode) {
                if (requestor.host_size() != 0 || requestor.port() != 0) {
                    return grpc::Status(grpc::StatusCode::INVALID_ARGUMENT, "Expected an empty dynamic node requestor");
                }
            } else if (requestor.port() != 9001) {
                return grpc::Status(grpc::StatusCode::INVALID_ARGUMENT, "Unexpected static node port");
            }
            Ydb::Config::FetchConfigResult result;
            auto* entry = result.add_config();
            entry->mutable_identity()->mutable_main();
            entry->set_config(R"(
metadata: {kind: MainConfig, cluster: test, version: 1}
config:
  self_management_config: {enabled: true}
  host_configs: [{nvme: [disk1]}]
  hosts: [{host: localhost, port: 9001}]
  auth_config: {enable_login_authentication: false}
)");
            auto* op = response->mutable_operation();
            op->set_ready(true);
            op->set_status(Ydb::StatusIds::SUCCESS);
            op->mutable_result()->PackFrom(result);
            return grpc::Status::OK;
        }
    };

    NKikimrConfig::TAppConfig Bootstrap(std::vector<TString> args, std::optional<TString> expectedRpcToken,
            std::shared_ptr<INodeRegistrationResult> registration = nullptr) {
        TDiscoveryService discovery;
        TConfigService service;
        service.ExpectedToken = std::move(expectedRpcToken);
        service.ExpectDynamicNode = registration != nullptr;
        grpc::ServerBuilder builder;
        builder.AddListeningPort("127.0.0.1:0", grpc::InsecureServerCredentials(), &discovery.Port);
        builder.RegisterService(&discovery);
        builder.RegisterService(&service);
        auto server = builder.BuildAndStart();
        UNIT_ASSERT(server);

        TTempDir configDir;
        auto seeds = CreateConfigFile(TStringBuilder() << "- grpc://127.0.0.1:" << discovery.Port);
        args.insert(args.begin(), {"server", "--ic-port", "9001",
            "--config-dir", configDir.Name(), "--seed-nodes", seeds.Name()});
        if (registration) {
            args.insert(args.end(), {"--node-broker", "localhost:2135", "--tenant", "/Root/db"});
        } else {
            args.insert(args.end(), {"--node", "static"});
        }
        auto config = TransformConfig(args, GetEnvMock(), MakeDefaultConfigClient(), std::move(registration));
        // A dynamic node can continue after a failed fetch. Only the seed YAML sets this field.
        UNIT_ASSERT(config.GetAuthConfig().HasEnableLoginAuthentication());
        UNIT_ASSERT(!config.GetAuthConfig().GetEnableLoginAuthentication());
        return config;
    }

    Y_UNIT_TEST(DynamicNodeFetchesConfigWithRegistrationToken) {
        // Keep the node bootable even when the seed rejects FetchConfig.
        auto base = CreateConfigFile("DomainsConfig {} ChannelProfileConfig {}");
        auto file = CreateConfigFile(R"(NodeRegistrationToken: "node@builtin")");
        const auto config = Bootstrap({"--auth-token-file=" + file.Name(), base.Name()}, "node@builtin",
            std::make_shared<TRegistrationResult>());
        UNIT_ASSERT_VALUES_EQUAL(config.GetDynamicNodeConfig().GetNodeInfo().GetNodeId(), 50005);
    }

    Y_UNIT_TEST(StaticNodeUsesTokenFileBeforeFetchingConfig) {
        auto file = CreateConfigFile(R"(NodeRegistrationToken: "node@builtin")");
        const auto config = Bootstrap({"--auth-token-file=" + file.Name()}, "node@builtin");
        UNIT_ASSERT_VALUES_EQUAL(config.GetAuthConfig().GetNodeRegistrationToken(), "node@builtin");
    }

    Y_UNIT_TEST(StaticNodeDoesNotSendDefaultToken) {
        Bootstrap({}, std::nullopt);
    }

    Y_UNIT_TEST(StaticNodeUsesAuthFileForFetch) {
        auto auth = CreateConfigFile(R"(NodeRegistrationToken: "node@builtin")");
        Bootstrap({"--auth-file=" + auth.Name()}, "node@builtin");
    }

    Y_UNIT_TEST(StaffTokenDoesNotOverrideRegistrationToken) {
        auto auth = CreateConfigFile(R"(NodeRegistrationToken: "node@builtin")");
        auto tokens = CreateConfigFile(R"(StaffApiUserToken: "staff@builtin")");
        const auto config = Bootstrap({"--auth-file=" + auth.Name(), "--auth-token-file=" + tokens.Name()}, "node@builtin");
        UNIT_ASSERT_VALUES_EQUAL(config.GetAuthConfig().GetStaffApiUserToken(), "staff@builtin");
    }

    Y_UNIT_TEST(RegistrationTokenOverridesAuthFile) {
        auto auth = CreateConfigFile(R"(NodeRegistrationToken: "node@builtin")");
        auto tokens = CreateConfigFile(R"(NodeRegistrationToken: "other@builtin")");
        const auto config = Bootstrap({"--auth-file=" + auth.Name(), "--auth-token-file=" + tokens.Name()}, "other@builtin");
        UNIT_ASSERT_VALUES_EQUAL(config.GetAuthConfig().GetNodeRegistrationToken(), "other@builtin");
    }

    Y_UNIT_TEST(ExplicitEmptyTokenOverridesAuthFile) {
        auto auth = CreateConfigFile(R"(NodeRegistrationToken: "node@builtin")");
        auto tokens = CreateConfigFile(R"(NodeRegistrationToken: "")");
        const auto config = Bootstrap({"--auth-file=" + auth.Name(), "--auth-token-file=" + tokens.Name()}, std::nullopt);
        UNIT_ASSERT(config.GetAuthConfig().HasNodeRegistrationToken());
        UNIT_ASSERT(config.GetAuthConfig().GetNodeRegistrationToken().empty());
    }
}

Y_UNIT_TEST_SUITE(DynamicNodeNameservice) {
    struct TConsoleResult : IConfigurationResult {
        NKikimrConfig::TAppConfig Config;
        std::optional<TString> MainYaml;

        const NKikimrConfig::TAppConfig& GetConfig() const override { return Config; }
        const std::optional<TString>& GetMainYamlConfig() const override { return MainYaml; }
        TMap<ui64, TString> GetVolatileYamlConfigs() const override { return {}; }
        bool HasDatabaseYamlConfig() const override { return false; }
        const TString& GetDatabaseYamlConfig() const override { return Default<TString>(); }
    };

    Y_UNIT_TEST(BridgeUsesRegisteredNodesAtStartup) {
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
        TFileOutput((configDir.Path() / CONFIG_NAME).GetPath()).Write(R"(
metadata: {kind: MainConfig, cluster: test, version: 1}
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
