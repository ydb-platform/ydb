#pragma once

#include <ydb/core/driver_lib/service_initializer/service_mask.h>
#include <ydb/core/base/event_filter.h>
#include <ydb/core/util/source_location.h>
#include <ydb/core/protos/config.pb.h>
#include <ydb/library/actors/core/interconnect.h>
#include <ydb/library/yaml_config/yaml_config.h>

#include <library/cpp/getopt/small/last_getopt_opts.h>

#include <util/generic/hash.h>
#include <util/generic/vector.h>
#include <util/generic/string.h>
#include <util/datetime/base.h>

#include <functional>
#include <memory>
#include <optional>
#include <vector>

namespace NKikimr::NConfig {

struct TConfigItemInfo {
    enum class EUpdateKind {
        MutableConfigPartFromFile,
        MutableConfigPartFromBaseConfig,
        MutableConfigPartMergeFromFile,
        ReplaceConfigWithConsoleYaml,
        ReplaceConfigWithConsoleProto,
        ReplaceConfigWithBase,
        ReplaceConfigWithSeedNodes,
        LoadYamlConfigFromFile,
        SetExplicitly,
        UpdateExplicitly,
        NameserviceNodesFromConsoleYaml,
        NameserviceNodesFromNodeRegistration,
    };

    struct TUpdate {
        TString File;
        ui32 Line;
        EUpdateKind Kind;
    };

    TVector<TUpdate> Updates;
};

struct TCallContext {
    const char* File;
    ui32 Line;

    static TCallContext From(const NCompat::TSourceLocation& location) {
        return TCallContext{location.file_name(), static_cast<ui32>(location.line())};
    }
};

class IEnv {
public:
    virtual ~IEnv() {}
    virtual TString HostName() const = 0;
    virtual TString FQDNHostName() const = 0;
    virtual TString ReadFromFile(const TString& filePath, const TString& fileName, bool allowEmpty = true) const = 0;
    virtual void Sleep(const TDuration& dur) const = 0;
};

class IErrorCollector {
public:
    virtual ~IErrorCollector() {}
    // TODO(Enjection): CFG-UX-0 replace regular throw with just collecting
    virtual void Fatal(TString error, TStringBuf errorCode = {}) = 0;
};

class IProtoConfigFileProvider {
public:
    virtual ~IProtoConfigFileProvider() {}
    virtual void AddConfigFile(TString optName, TString description) = 0;
    virtual void RegisterCliOptions(NLastGetopt::TOpts& opts) const = 0;
    virtual TString GetProtoFromFile(const TString& path, IErrorCollector& errorCollector) const = 0;
    virtual bool Has(TString optName) = 0;
    virtual TString Get(TString optName) = 0;
};

class IConfigUpdateTracer {
public:
    virtual ~IConfigUpdateTracer() {}
    void AddUpdate(ui32 kind, TConfigItemInfo::EUpdateKind update, const NCompat::TSourceLocation location = NCompat::TSourceLocation::current()) {
        return this->Add(kind, TConfigItemInfo::TUpdate{NUtil::TrimSourceFileName(location.file_name()), location.line(), update});
    }
    void AddUpdate(ui32 kind, TConfigItemInfo::EUpdateKind update, TCallContext ctx) {
        return this->Add(kind, TConfigItemInfo::TUpdate{NUtil::TrimSourceFileName(ctx.File), ctx.Line, update});
    }
    virtual void Add(ui32 kind, TConfigItemInfo::TUpdate update) = 0;
    virtual THashMap<ui32, TConfigItemInfo> Dump() const = 0;
};

class IInitLogger {
public:
    virtual ~IInitLogger() {}
    virtual IOutputStream& Out() const noexcept = 0;
    virtual IOutputStream& Err() const noexcept = 0;
};

// ===

class IMemLogInitializer {
public:
    virtual ~IMemLogInitializer() {}
    virtual void Init(const NKikimrConfig::TMemoryLogConfig& mem) const = 0;
};

// ===

struct TGrpcSslSettings {
    TString PathToGrpcCertFile;
    TString PathToGrpcCaFile;
    TString PathToGrpcPrivateKeyFile;
};

struct TNodeRegistrationSettings {
    TString DomainName;
    TString NodeHost;
    TString NodeAddress;
    TString NodeResolveHost;
    TMaybe<TString> Path;
    bool FixedNodeID;
    ui32 InterconnectPort;
    NActors::TNodeLocation Location;
    TString NodeRegistrationToken;
};

class INodeRegistrationResult {
public:
    virtual ~INodeRegistrationResult() {}
    virtual void Apply(
        NKikimrConfig::TAppConfig& appConfig,
        ui32& nodeId,
        TKikimrScopeId& scopeId,
        TString& nodeName) const = 0;
};

class INodeBrokerClient {
public:
    virtual ~INodeBrokerClient() {}
    virtual std::shared_ptr<INodeRegistrationResult> RegisterDynamicNode(
        const TGrpcSslSettings& grpcSettings,
        const TVector<TString>& addrs,
        const TNodeRegistrationSettings& regSettings,
        const IEnv& env,
        IInitLogger& logger) const = 0;
};

// ===

struct TDynConfigSettings {
    ui32 NodeId;
    TString DomainName;
    TString TenantName;
    TString FQDNHostName;
    TString NodeType;
    TString StaffApiUserToken;
};

class IConfigurationResult {
public:
    virtual ~IConfigurationResult() {}
    virtual const NKikimrConfig::TAppConfig& GetConfig() const = 0;
    virtual const std::optional<TString>& GetMainYamlConfig() const = 0;
    virtual TMap<ui64, TString> GetVolatileYamlConfigs() const = 0;
    virtual bool HasDatabaseYamlConfig() const = 0;
    virtual const TString& GetDatabaseYamlConfig() const = 0;
};

class IDynConfigClient {
public:
    virtual ~IDynConfigClient() {}
    virtual std::shared_ptr<IConfigurationResult> GetConfig(
        const TGrpcSslSettings& gs,
        const TVector<TString>& addrs,
        const TDynConfigSettings& settings,
        const IEnv& env,
        IInitLogger& logger) const = 0;
};

// ===

class IStorageConfigResult {
public:
    virtual ~IStorageConfigResult() {}
    virtual bool IsSuccess() const = 0;
    virtual bool IsTransportError() const = 0;
    virtual const TString& GetEndpoint() const = 0;
    virtual const TString& GetPrimaryIssueMessage() const = 0;
    virtual const TString& GetIssuesText() const = 0;
    virtual const std::optional<TString>& GetMainYamlConfig() const = 0;
    virtual const std::optional<TString>& GetStorageYamlConfig() const = 0;
    virtual const TString& GetSourceAddress() const = 0;
    virtual bool IsTransient() const = 0;
};

struct TSeedNodeFetchSettings {
    std::vector<TString> HostOptions;
    ui32 InterconnectPort = 0;
    std::optional<TString> NodeRegistrationToken;
};

class IConfigClient {
public:
    virtual ~IConfigClient() {}
    virtual std::shared_ptr<IStorageConfigResult> FetchConfig(
        const TGrpcSslSettings& grpcSettings,
        const TVector<TString>& addrs,
        const IEnv& env,
        IInitLogger& logger,
        const TSeedNodeFetchSettings& settings) const = 0;
};

// ===

struct TInitialConfiguratorDependencies {
    NConfig::IErrorCollector& ErrorCollector;
    NConfig::IProtoConfigFileProvider& ProtoConfigFileProvider;
    NConfig::IConfigUpdateTracer& ConfigUpdateTracer;
    NConfig::IMemLogInitializer& MemLogInit;
    NConfig::INodeBrokerClient& NodeBrokerClient;
    NConfig::IDynConfigClient& DynConfigClient;
    NConfig::IConfigClient& ConfigClient;
    NConfig::IEnv& Env;
    NConfig::IInitLogger& Logger;
};

struct TRecordedInitialConfiguratorDeps {
    TInitialConfiguratorDependencies GetDeps() {
        return {
            *ErrorCollector,
            *ProtoConfigFileProvider,
            *ConfigUpdateTracer,
            *MemLogInit,
            *NodeBrokerClient,
            *DynConfigClient,
            *ConfigClient,
            *Env,
            *Logger
        };
    }

    std::unique_ptr<NConfig::IErrorCollector> ErrorCollector;
    std::unique_ptr<NConfig::IProtoConfigFileProvider> ProtoConfigFileProvider;
    std::unique_ptr<NConfig::IConfigUpdateTracer> ConfigUpdateTracer;
    std::unique_ptr<NConfig::IMemLogInitializer> MemLogInit;
    std::unique_ptr<NConfig::INodeBrokerClient> NodeBrokerClient;
    std::unique_ptr<NConfig::IDynConfigClient> DynConfigClient;
    std::unique_ptr<NConfig::IConfigClient> ConfigClient;
    std::unique_ptr<NConfig::IEnv> Env;
    std::unique_ptr<NConfig::IInitLogger> Logger;
};

struct TDenyList {
    std::set<ui32> Items;
};

struct TAllowList {
    std::set<ui32> Items;
};

struct TDebugInfo {
    NKikimrConfig::TAppConfig StaticConfig;
    NKikimrConfig::TAppConfig OldDynConfig;
    NKikimrConfig::TAppConfig NewDynConfig;
    THashMap<ui32, TConfigItemInfo> InitInfo;
};

// Opaque dynamic YAML config parser.
// Parses YAML config section marked with NMarkers.OpaqueConfig in TAppConfig
// into a message whose schema the configs dispatcher itself does not have.
// Provided by the end node, so the configs dispatcher stays schema-agnostic.
// The parsed message is attached to the node-local config notification
// (see TEvConfigNotificationRequest).
//
// Thrown exceptions are catched and processed by configs dispatcher.
//
// @param opaqueYamlConfig - string content of opaque config section in YAML config
// @return the parsed message, or nullptr to attach nothing.
using TOpaqueConfigParser = std::function<std::shared_ptr<const ::google::protobuf::Message>(const TString& opaqueYamlConfig)>;

struct TConfigsDispatcherInitInfo {
    NKikimrConfig::TAppConfig InitialConfig;
    TString StartupConfigYaml;
    TString StartupStorageYaml;
    TMap<TString, TString> Labels;
    std::variant<std::monostate, TDenyList, TAllowList> ItemsServeRules;
    std::optional<TDebugInfo> DebugInfo;
    std::shared_ptr<NConfig::TRecordedInitialConfiguratorDeps> RecordedInitialConfiguratorDeps = nullptr;
    std::vector<TString> Args;
    // Per-kind parsers for opaque config sections (kind == TAppConfig field
    // number). Node-local; empty by default. When set, the dispatcher parses the
    // section and attaches the result to the notification for that kind.
    THashMap<ui32, TOpaqueConfigParser> OpaqueConfigParsers;
};

class IInitialConfigurator {
public:
    virtual ~IInitialConfigurator() {};
    virtual void RegisterCliOptions(NLastGetopt::TOpts& opts) = 0;
    virtual void ValidateOptions(const NLastGetopt::TOpts& opts, const NLastGetopt::TOptsParseResult& parseResult) = 0;
    virtual void Parse(const TVector<TString>& freeArgs, NYamlConfig::IConfigSwissKnife* csk) = 0;
    virtual void Apply(
        NKikimrConfig::TAppConfig& appConfig,
        ui32& nodeId,
        TKikimrScopeId& scopeId,
        TString& tenantName,
        TBasicKikimrServicesMask& servicesMask,
        bool& tinyMode,
        TString& clusterName,
        NConfig::TConfigsDispatcherInitInfo& configsDispatcherInitInfo) const = 0;
};

std::unique_ptr<IConfigUpdateTracer> MakeDefaultConfigUpdateTracer();
std::unique_ptr<IProtoConfigFileProvider> MakeDefaultProtoConfigFileProvider();
std::unique_ptr<IEnv> MakeDefaultEnv();
std::unique_ptr<IErrorCollector> MakeDefaultErrorCollector();
std::unique_ptr<IMemLogInitializer> MakeDefaultMemLogInitializer();
std::unique_ptr<INodeBrokerClient> MakeDefaultNodeBrokerClient();
std::unique_ptr<IDynConfigClient> MakeDefaultDynConfigClient();
std::unique_ptr<IConfigClient> MakeDefaultConfigClient();
std::unique_ptr<IInitLogger> MakeDefaultInitLogger();

std::unique_ptr<IMemLogInitializer> MakeNoopMemLogInitializer();
std::unique_ptr<INodeBrokerClient> MakeNoopNodeBrokerClient();
std::unique_ptr<IDynConfigClient> MakeNoopDynConfigClient();
std::unique_ptr<IConfigClient> MakeNoopConfigClient();
std::unique_ptr<IInitLogger> MakeNoopInitLogger();

void AddProtoConfigOptions(IProtoConfigFileProvider& out);

std::unique_ptr<IInitialConfigurator> MakeDefaultInitialConfigurator(TInitialConfiguratorDependencies deps);

class IInitialConfiguratorDepsRecorder {
public:
    virtual ~IInitialConfiguratorDepsRecorder() {}

    virtual TInitialConfiguratorDependencies GetDeps() = 0;

    virtual TRecordedInitialConfiguratorDeps GetRecordedDeps() const = 0;
};

std::unique_ptr<IInitialConfiguratorDepsRecorder> MakeDefaultInitialConfiguratorDepsRecorder(TInitialConfiguratorDependencies deps);

class TInitialConfigurator {
public:
    TInitialConfigurator(TInitialConfiguratorDependencies deps)
        : Impl(MakeDefaultInitialConfigurator(deps))
    {}

    void RegisterCliOptions(NLastGetopt::TOpts& opts) {
        Impl->RegisterCliOptions(opts);
    }

    void ValidateOptions(const NLastGetopt::TOpts& opts, const NLastGetopt::TOptsParseResult& parseResult) {
        Impl->ValidateOptions(opts, parseResult);
    }

    void Parse(const TVector<TString>& freeArgs, NYamlConfig::IConfigSwissKnife* csk) {
        Impl->Parse(freeArgs, csk);
    }

    void Apply(
        NKikimrConfig::TAppConfig& appConfig,
        ui32& nodeId,
        TKikimrScopeId& scopeId,
        TString& tenantName,
        TBasicKikimrServicesMask& servicesMask,
        bool& tinyMode,
        TString& clusterName,
        TConfigsDispatcherInitInfo& configsDispatcherInitInfo) const
    {
        Impl->Apply(
            appConfig,
            nodeId,
            scopeId,
            tenantName,
            servicesMask,
            tinyMode,
            clusterName,
            configsDispatcherInitInfo);
    }

private:
    std::unique_ptr<IInitialConfigurator> Impl;
};

enum class EWorkload {
    Hybrid /* "hybrid" */,
    Analyitical /* "analytical" */,
    Operational /* "operational" */,
};

} // namespace NKikimr::NConfig
