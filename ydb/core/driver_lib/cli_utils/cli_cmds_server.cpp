#include "cli_cmds_server.h"

#include <library/cpp/json/json_reader.h>
#include <library/cpp/string_utils/base64/base64.h>

#include <util/folder/path.h>
#include <util/generic/yexception.h>
#include <util/generic/ylimits.h>
#include <util/stream/file.h>
#include <util/stream/output.h>
#include <util/string/cast.h>
#include <util/system/file.h>
#include <util/system/fs.h>

namespace NKikimr::NDriverClient {

TClientCommandServer::TClientCommandServer(std::shared_ptr<TModuleFactories> factories)
    : TClientCommand("server", {}, "Execute YDB server")
    , Factories(std::move(factories))
    , ErrorCollector(NConfig::MakeDefaultErrorCollector())
    , ProtoConfigFileProvider(NConfig::MakeDefaultProtoConfigFileProvider())
    , ConfigUpdateTracer(NConfig::MakeDefaultConfigUpdateTracer())
    , MemLogInit(NConfig::MakeDefaultMemLogInitializer())
    , NodeBrokerClient(NConfig::MakeDefaultNodeBrokerClient())
    , DynConfigClient(NConfig::MakeDefaultDynConfigClient())
    , ConfigClient(NConfig::MakeDefaultConfigClient())
    , Env(NConfig::MakeDefaultEnv())
    , Logger(NConfig::MakeDefaultInitLogger())
    , DepsRecorder(NConfig::MakeDefaultInitialConfiguratorDepsRecorder({
        *ErrorCollector,
        *ProtoConfigFileProvider,
        *ConfigUpdateTracer,
        *MemLogInit,
        *NodeBrokerClient,
        *DynConfigClient,
        *ConfigClient,
        *Env,
        *Logger
    }))
    , InitCfg(DepsRecorder->GetDeps())
    , RunConfig(AppConfig)
{}

int TClientCommandServer::Run(TConfig& config) {
    InitCfg.Apply(
        AppConfig,
        RunConfig.NodeId,
        RunConfig.ScopeId,
        RunConfig.TenantName,
        RunConfig.ServicesMask,
        RunConfig.TinyMode,
        RunConfig.ClusterName,
        RunConfig.ConfigsDispatcherInitInfo);

    if (RunConfig.BridgeFailoverOnStartup && NFs::Exists(BridgeFailoverAttemptFile)) {
        Logger->Err() << "Startup bridge failover skipped. Attempt file already exists at "
            << BridgeFailoverAttemptFile << Endl;
        RunConfig.BridgeFailoverOnStartup.reset();
    }

    if (RunConfig.ReplaceConfigOnStartup && (!RunConfig.ServicesMask.EnableBSNodeWarden ||
            RunConfig.NodeId > AppConfig.GetDynamicNameserviceConfig().GetMaxStaticNodeId() ||
            AppConfig.GetFeatureFlags().GetForceDistconfDisable())) {
        throw NYdb::NConsoleClient::TMisuseException() << "--replace-config-on-startup requires a static storage node with distconf";
    }

    if (RunConfig.BridgeFailoverOnStartup) {
        if (!RunConfig.ServicesMask.EnableBSNodeWarden ||
                RunConfig.NodeId > AppConfig.GetDynamicNameserviceConfig().GetMaxStaticNodeId()) {
            throw NYdb::NConsoleClient::TMisuseException() << "Startup bridge failover requires a static storage node";
        }
        if (!AppConfig.HasBridgeConfig() || AppConfig.GetFeatureFlags().GetForceDistconfDisable()) {
            throw NYdb::NConsoleClient::TMisuseException() << "Startup bridge failover requires bridge configuration and distconf";
        }
    }

    RunConfig.ConfigsDispatcherInitInfo.RecordedInitialConfiguratorDeps =
        std::make_shared<NConfig::TRecordedInitialConfiguratorDeps>(DepsRecorder->GetRecordedDeps());

    for (int i = 0; i < config.ArgC; ++i) {
        RunConfig.ConfigsDispatcherInitInfo.Args.push_back(config.ArgV[i]);
    }

    Y_ABORT_UNLESS(RunConfig.NodeId);
    if (RunConfig.BridgeFailoverOnStartup) {
        try {
            TFile marker(BridgeFailoverAttemptFile, CreateNew | WrOnly | ARUser | AWUser);
            marker.Flush();
            TFile(TFsPath(BridgeFailoverAttemptFile).RealPath().Parent(), RdOnly).Flush();
        } catch (const TFileError& error) {
            Logger->Err() << "Startup bridge failover skipped. Could not persist the attempt file. "
                << error.what() << Endl;
            RunConfig.BridgeFailoverOnStartup.reset();
        }
    }
    return MainRun(RunConfig, Factories);
}

void TClientCommandServer::Config(TConfig& config) {
    TClientCommand::Config(config);
    for (auto plugin: RunConfig.Plugins) {
        plugin->SetupOpts(config.Opts->GetOpts());
    }
    NConfig::AddProtoConfigOptions(DepsRecorder->GetDeps().ProtoConfigFileProvider);
    InitCfg.RegisterCliOptions(config.Opts->GetOpts());
    ProtoConfigFileProvider->RegisterCliOptions(config.Opts->GetOpts());
    config.SetFreeArgsMin(0);

    config.Opts->GetOpts().AddHelpOption('h');
}

void TClientCommandServer::Parse(TConfig& config) {
    TClientCommand::Parse(config);
    const auto& args = config.ParseResult->GetCommandLineParseResult();
    InitCfg.ValidateOptions(config.Opts->GetOpts(), args);

    constexpr const char* absent = nullptr;
    if (const char* path = args.GetOrElse(TString("replace-config-on-startup"), absent)) {
        TUnbufferedFileInput input(path);
        auto replace = std::make_shared<NKikimrBlobStorage::TEvNodeConfigInvokeOnRoot::TReplaceStorageConfig>();
        try {
            const auto json = NJson::ReadJsonTree(&input, true);
            const auto& base = json["ExpectedBase"];
            Y_ENSURE(json.GetMapSafe().size() == 2 && base.GetMapSafe().size() == 2);
            replace->SetYAML(json["YAML"].GetStringSafe());
            const auto& generation = base["Generation"];
            auto* expected = replace->MutableExpectedBase();
            expected->SetGeneration(generation.IsString()
                ? FromString<ui64>(generation.GetString()) : generation.GetUIntegerSafe());
            expected->SetFingerprint(Base64StrictDecode(base["Fingerprint"].GetStringSafe()));
            Y_ENSURE(!replace->GetYAML().empty() && expected->GetGeneration() && !expected->GetFingerprint().empty());
        } catch (const yexception&) {
            throw NYdb::NConsoleClient::TMisuseException() << "--replace-config-on-startup expects JSON containing only "
                "YAML and ExpectedBase with a positive Generation and a base64 Fingerprint";
        }
        replace->SetForce(true);
        RunConfig.ReplaceConfigOnStartup = std::move(replace);
    }

    const char* failedPile = args.GetOrElse(TString("bridge-failover-pile"), absent);
    const char* newPrimary = args.GetOrElse(TString("bridge-failover-new-primary"), absent);
    const char* generation = args.GetOrElse(TString("bridge-failover-expected-generation"), absent);
    const char* attemptFile = args.GetOrElse(TString("bridge-failover-attempt-file"), absent);
    if (failedPile || newPrimary || generation || attemptFile) {
        if (!failedPile || !newPrimary || !generation || !attemptFile) {
            throw NYdb::NConsoleClient::TMisuseException() << "Specify --bridge-failover-pile, "
                "--bridge-failover-new-primary, --bridge-failover-expected-generation and "
                "--bridge-failover-attempt-file together";
        }
        TBridgeFailoverOnStartup failover{
            .FailedPile = failedPile,
            .NewPrimary = newPrimary,
            .ExpectedGeneration = 0,
        };
        if (failover.FailedPile == failover.NewPrimary) {
            throw NYdb::NConsoleClient::TMisuseException() << "The failed pile and the new primary must differ";
        }
        if (!TryFromString(generation, failover.ExpectedGeneration) ||
                failover.ExpectedGeneration == Max<ui64>()) {
            throw NYdb::NConsoleClient::TMisuseException() << "Invalid --bridge-failover-expected-generation";
        }
        if (!TFsPath(attemptFile).IsAbsolute()) {
            throw NYdb::NConsoleClient::TMisuseException() << "--bridge-failover-attempt-file requires an absolute path";
        }
        BridgeFailoverAttemptFile = attemptFile;
        RunConfig.BridgeFailoverOnStartup = std::move(failover);
    }

    InitCfg.Parse(config.ParseResult->GetFreeArgs(), Factories->ConfigSwissKnife.get());
}

void AddClientCommandServer(TClientCommandTree& parent, std::shared_ptr<TModuleFactories> factories) {
    parent.AddCommand(std::make_unique<TClientCommandServer>(factories));
}

} // namespace NKikimr::NDriverClient
