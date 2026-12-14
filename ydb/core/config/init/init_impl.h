#pragma once

#include "init.h"

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/discovery/discovery.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/driver/driver.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/config/config.h>

#include <ydb/core/base/iam_config.h>
#include <ydb/core/base/location.h>
#include <ydb/core/base/path.h>
#include <ydb/core/driver_lib/run/config.h>
#include <ydb/core/driver_lib/cli_config_base/config_base.h>
#include <ydb/core/protos/config.pb.h>
#include <ydb/core/protos/feature_flags.pb.h>
#include <ydb/core/protos/node_broker.pb.h>
#include <ydb/core/protos/alloc.pb.h>
#include <ydb/core/protos/replication.pb.h>
#include <ydb/core/protos/resource_broker.pb.h>
#include <ydb/core/protos/http_config.pb.h>
#include <ydb/core/protos/local.pb.h>
#include <ydb/core/protos/tablet.pb.h>
#include <ydb/core/protos/tenant_pool.pb.h>
#include <ydb/core/protos/compile_service_config.pb.h>
#include <ydb/core/protos/cms.pb.h>
#include <ydb/core/config/validation/validators.h>
#include <ydb/library/aclib/aclib.h>
#include <ydb/library/actors/core/log_iface.h>
#include <ydb/library/yaml_config/yaml_config.h>
#include <ydb/library/yaml_config/yaml_config_parser.h>
#include <ydb/public/lib/deprecated/kicli/kicli.h>
#include <ydb/public/lib/ydb_cli/common/common.h>

#include <google/protobuf/text_format.h>
#include <contrib/libs/protobuf/src/google/protobuf/io/tokenizer.h>

#include <library/cpp/getopt/small/last_getopt_opts.h>

#include <util/system/hostname.h>
#include <util/stream/file.h>
#include <util/system/file.h>
#include <util/folder/path.h>
#include <util/generic/maybe.h>
#include <util/generic/map.h>
#include <util/generic/string.h>
#include <util/generic/strbuf.h>
#include <util/generic/ptr.h>

#include <filesystem>
#include <variant>

namespace fs = std::filesystem;

extern TAutoPtr<NKikimrConfig::TAllocatorConfig> DummyAllocatorConfig();

using namespace NYdb::NConsoleClient;
using namespace NKikimrTabletBase;

namespace NKikimr::NConfig {

constexpr TStringBuf NODE_KIND_YDB = "ydb";
constexpr TStringBuf NODE_KIND_YQ = "yq";
constexpr const char *CONFIG_NAME = "config.yaml";
constexpr const char *STORAGE_CONFIG_NAME = "storage.yaml";
constexpr const char *AUTH_FILE = "auth-file";
constexpr const char *AUTH_TOKEN_FILE = "auth-token-file";

constexpr static ui32 DefaultLogLevel = NActors::NLog::PRI_WARN; // log settings
constexpr static ui32 DefaultLogSamplingLevel = NActors::NLog::PRI_DEBUG; // log settings
constexpr static ui32 DefaultLogSamplingRate = 0; // log settings

template<typename T>
bool ParsePBFromString(const TString &content, T *pb, TString* error = nullptr, bool allowUnknown = false) {
    class TProtoParseErrorCollector : public ::google::protobuf::io::ErrorCollector {
    public:
        void RecordError(int line, ::google::protobuf::io::ColumnNumber column, y_absl::string_view message) override {
            if (Error.empty()) {
                Error = TStringBuilder() << "line " << line + 1 << ", column " << column + 1 << ": " << message;
            }
        }

        void RecordWarning(int, ::google::protobuf::io::ColumnNumber, y_absl::string_view) override {
        }

        const TString& GetError() const {
            return Error;
        }

    private:
        TString Error;
    };

    TProtoParseErrorCollector errorCollector;
    ::google::protobuf::TextFormat::Parser parser;
    parser.RecordErrorsTo(&errorCollector);
    if (allowUnknown) {
        parser.AllowUnknownField(true);
    }

    const bool ok = parser.ParseFromString(content, pb);
    if (!ok && error && errorCollector.GetError()) {
        *error = errorCollector.GetError();
    }
    return ok;
}

struct TConfigRefs {
    IConfigUpdateTracer& Tracer;
    IErrorCollector& ErrorCollector;
    IProtoConfigFileProvider& ProtoConfigFileProvider;
};

struct TFileConfigOptions {
    TString Description;
    TMaybe<TString> ParsedOption;
};

struct TYamlConfigs {
    std::optional<TString> Main;
    std::optional<TString> Storage;
    TString MainSource;
    std::optional<TString> StorageSource;
    bool LoadedFromStore = false;
    bool AllowUnknownFields = false;
};

inline TString DescribeFetchConfigFailure(TStringBuf context, const IStorageConfigResult& result) {
    TStringBuilder message;
    message << "Failed to fetch config " << context;
    if (const TString& endpoint = result.GetEndpoint(); endpoint) {
        message << " at " << endpoint.Quote();
    }
    if (result.IsTransportError()) {
        message << " (transport error)";
    }
    if (const TString& issue = result.GetPrimaryIssueMessage(); issue) {
        message << ": " << issue;
    } else if (const TString& issues = result.GetIssuesText(); issues) {
        message << ": " << issues;
    }
    return message;
}

template <class TProto>
using TAccessors = std::tuple<
        bool (NKikimrConfig::TAppConfig::*)() const,
        const TProto& (NKikimrConfig::TAppConfig::*)() const,
        TProto* (NKikimrConfig::TAppConfig::*)()
    >;

template <class TFieldTag>
auto MutableConfigPart(
        TConfigRefs refs,
        const char *optname,
        TFieldTag tag,
        NKikimrConfig::TAppConfig& baseConfig,
        NKikimrConfig::TAppConfig& appConfig,
        TCallContext callCtx) -> decltype((appConfig.*std::get<2>(NKikimrConfig::TAppConfig::GetFieldAccessorsByFieldTag(tag)))())
{
    auto [hasConfig, getConfig, mutableConfig] = NKikimrConfig::TAppConfig::GetFieldAccessorsByFieldTag(tag);
    ui32 kind = NKikimrConfig::TAppConfig::GetFieldIdByFieldTag(tag);

    auto& configUpdateTracer = refs.Tracer;
    auto& errorCollector = refs.ErrorCollector;
    auto& protoConfigFileProvider = refs.ProtoConfigFileProvider;

    if ((appConfig.*hasConfig)()) {
        return nullptr; // this field is already provided in AppConfig, so we don't overwrite it
    }

    if (optname && protoConfigFileProvider.Has(optname)) {
        auto *res = (appConfig.*mutableConfig)();

        TString path = protoConfigFileProvider.Get(optname);
        const TString protoString = protoConfigFileProvider.GetProtoFromFile(path, errorCollector);
        // TODO(Enjeciton): CFG-UX-0 handle error collector errors
        TString parseError;
        const bool result = ParsePBFromString(protoString, res, &parseError);
        if (!result) {
            TStringBuilder message;
            message << "Failed to parse protobuf file " << path.Quote();
            if (parseError) {
                message << ": " << parseError;
            }
            errorCollector.Fatal(message, "YDBE-10024");
            return nullptr;
        }

        configUpdateTracer.AddUpdate(kind, TConfigItemInfo::EUpdateKind::MutableConfigPartFromFile, callCtx);

        return res;
    } else if ((baseConfig.*hasConfig)()) {
        auto* res = (appConfig.*mutableConfig)();
        res->CopyFrom((baseConfig.*getConfig)());

        configUpdateTracer.AddUpdate(kind, TConfigItemInfo::EUpdateKind::MutableConfigPartFromBaseConfig, callCtx);

        return res;
    }

    return nullptr;
}

template<typename TFieldTag>
auto MutableConfigPartMerge(
    TConfigRefs refs,
    const char *optname,
    TFieldTag tag,
    NKikimrConfig::TAppConfig& appConfig,
    TCallContext callCtx) -> decltype((appConfig.*std::get<2>(NKikimrConfig::TAppConfig::GetFieldAccessorsByFieldTag(tag)))())
{
    auto mutableConfig = std::get<2>(NKikimrConfig::TAppConfig::GetFieldAccessorsByFieldTag(tag));
    ui32 kind = NKikimrConfig::TAppConfig::GetFieldIdByFieldTag(tag);

    auto& configUpdateTracer = refs.Tracer;
    auto& errorCollector = refs.ErrorCollector;
    auto& protoConfigFileProvider = refs.ProtoConfigFileProvider;

    if (protoConfigFileProvider.Has(optname)) {
        typename std::remove_reference<decltype(*(appConfig.*mutableConfig)())>::type cfg;

        TString path = protoConfigFileProvider.Get(optname);
        const TString protoString = protoConfigFileProvider.GetProtoFromFile(path, errorCollector);
        // TODO(Enjection): CFG-UX-0 handle error collector errors
        TString parseError;
        const bool result = ParsePBFromString(protoString, &cfg, &parseError);
        if (!result) {
            TStringBuilder message;
            message << "Failed to parse protobuf file " << path.Quote();
            if (parseError) {
                message << ": " << parseError;
            }
            errorCollector.Fatal(message, "YDBE-10024");
            return nullptr;
        }

        auto *res = (appConfig.*mutableConfig)();
        res->MergeFrom(cfg);

        configUpdateTracer.AddUpdate(kind, TConfigItemInfo::EUpdateKind::MutableConfigPartFromFile, callCtx);

        return res;
    }

    return nullptr;
}

void AddProtoConfigOptions(IProtoConfigFileProvider& out);
void LoadBootstrapConfig(IProtoConfigFileProvider& protoConfigFileProvider, IErrorCollector& errorCollector, TVector<TString> configFiles, NKikimrConfig::TAppConfig& out);
void ApplyMainYamlConfig(TConfigRefs refs, const TYamlConfigs& yamlConfigs, NKikimrConfig::TAppConfig& appConfig,
                         const NCompat::TSourceLocation location = NCompat::TSourceLocation::current());
void CopyNodeLocation(NActorsInterconnect::TNodeLocation* dst, const NYdb::NDiscovery::TNodeLocation& src);
void CopyNodeLocation(NYdb::NDiscovery::TNodeLocation* dst, const NActorsInterconnect::TNodeLocation& src);

template <class TType>
struct TWithDefault {
    using TWrappedType = TType;
    TType Value;
    bool Default = false;

    constexpr explicit operator bool() const {
        return !Default;
    }

    void EnsureDefined() const {
        if (Y_UNLIKELY(Default)) {
            throw TInitializationException("YDBE-10006") << "TWithDefault access through GetRef() assuming it is non-default";
        }
    }

    constexpr const TType& GetRef() const& {
        EnsureDefined();

        return Value;
    }

    constexpr TType& GetRef()& {
        EnsureDefined();

        return Value;
    }

    constexpr const TType&& GetRef() const&& {
        EnsureDefined();

        return std::move(Value);
    }

    constexpr const TType& operator*() const& {
        return Value;
    }

    constexpr TType& operator*() & {
        return Value;
    }
};

template <class TType>
class TWithDefaultOptHandler
  : public NLastGetopt::IOptHandler
{
public:
    TWithDefaultOptHandler(TType* target)
        : Target(target)
    {}

    void HandleOpt(const NLastGetopt::TOptsParser* parser) override {
        const auto* curOpt = parser->CurOpt();
        TStringBuf val(parser->CurValStr());
        try {
            if (!val.IsInited() || parser->CurVal() == curOpt->GetDefaultValue().data()) {
                Target->Value = FromString<typename TType::TWrappedType>(curOpt->GetDefaultValue());
                Target->Default = true;
                return;
            }
            Target->Value = FromString<typename TType::TWrappedType>(val);
        } catch (...) {
            ythrow NLastGetopt::TUsageException() << "failed to parse opt " << curOpt->ToShortString() << " value " << TString(val).Quote() << ": " << CurrentExceptionMessage();
        }
    }

private:
    TType* Target;
};

template <>
class TWithDefaultOptHandler<TWithDefault<TString>>
  : public NLastGetopt::IOptHandler
{
public:
    TWithDefaultOptHandler(TWithDefault<TString>* target)
        : Target(target)
    {}

    void HandleOpt(const NLastGetopt::TOptsParser* parser) override {
        const auto* curOpt = parser->CurOpt();
        TStringBuf val(parser->CurValStr());
        if (!val.IsInited() || parser->CurVal() == curOpt->GetDefaultValue().data()) {
            Target->Value = curOpt->GetDefaultValue();
            Target->Default = true;
            return;
        }
        Target->Value = val;
    }

private:
    TWithDefault<TString>* Target;
};

struct TCommonAppOptions {
    TWithDefault<ui32> LogLevel; // log settings
    TWithDefault<ui32> LogSamplingLevel; // log settings
    TWithDefault<ui32> LogSamplingRate; // log settings
    TWithDefault<TString> LogFormat;// log settings
    TMaybe<TString> SysLogServiceTag; // unique tags for sys logs
    TMaybe<TString> LogFileName; // log file name to initialize file log backend
    TWithDefault<TString> ClusterName; // log settings

    ui32 NodeId = 0;
    TMaybe<TString> NodeIdValue;
    ui32 DefaultInterconnectPort = 19001;
    ui32 MonitoringPort = 0;
    TString MonitoringAddress;
    ui32 MonitoringThreads = 10;
    ui32 MonitoringMaxRequestsPerSecond = 0;
    TString MonitoringCertificateFile;
    TString MonitoringPrivateKeyFile;
    TString MonitoringCaFile;
    TString RestartsCountFile = "";
    size_t CompileInflightLimit = 100000; // MiniKQLCompileService
    TString UDFsDir;
    TVector<TString> UDFsPaths;
    TMaybe<TString> TenantName;
    TVector<TString> NodeBrokerAddresses;
    ui32 NodeBrokerPort = 0;
    bool NodeBrokerUseTls = false;
    bool FixedNodeID = false;
    ui32 InterconnectPort = 0;
    bool TinyMode = false;
    TString NodeAddress;
    TString NodeHost;
    TString NodeResolveHost;
    TString NodeDomain;
    ui32 HttpProxyPort = 0;
    ui32 SqsHttpPort = 0;
    TString NodeKind = TString(NODE_KIND_YDB);
    TMaybe<TString> NodeType;
    TMaybe<TString> DataCenter;
    TMaybe<TString> Module;
    TString Rack = "";
    ui32 Body = 0;
    ui32 GRpcPort = 0;
    ui32 GRpcsPort = 0;
    TString GRpcPublicHost = "";
    ui32 GRpcPublicPort = 0;
    ui32 GRpcsPublicPort = 0;
    ui32 KafkaPort = 0;
    TString KafkaListenAddress = "";
    TVector<TString> GRpcPublicAddressesV4;
    TVector<TString> GRpcPublicAddressesV6;
    TString GRpcPublicTargetNameOverride = "";
    TGrpcSslSettings GrpcSslSettings;
    TString PathToInterconnectCertFile;
    TString PathToInterconnectPrivateKeyFile;
    TString PathToInterconnectCaFile;
    TString YamlConfigFile;
    TString ConfigDirPath;
    bool SysLogEnabled = false;
    bool TcpEnabled = false;
    bool SuppressVersionCheck = false;
    EWorkload Workload = EWorkload::Hybrid;
    TString BridgePileName;
    TString SeedNodesFile;
    TVector<TString> SeedNodes;
    bool ForceDatabaseLabels = false;

    void RegisterCliOptions(NLastGetopt::TOpts& opts) {
        opts.AddLongOption("cluster-name", "which cluster this node belongs to")
            .DefaultValue("unknown").OptionalArgument("STR")
            .Handler(new TWithDefaultOptHandler(&ClusterName));
        opts.AddLongOption("log-level", "default logging level").OptionalArgument("1-7")
            .DefaultValue(ToString(DefaultLogLevel))
            .Handler(new TWithDefaultOptHandler(&LogLevel));
        opts.AddLongOption("log-sampling-level", "sample logs equal to or above this level").OptionalArgument("1-7")
            .DefaultValue(ToString(DefaultLogSamplingLevel))
            .Handler(new TWithDefaultOptHandler(&LogSamplingLevel));
        opts.AddLongOption("log-sampling-rate",
                           "log only each Nth message with priority matching sampling level; 0 turns log sampling off")
            .OptionalArgument(Sprintf("0,%" PRIu32, Max<ui32>()))
            .DefaultValue(ToString(DefaultLogSamplingRate))
            .Handler(new TWithDefaultOptHandler(&LogSamplingRate));
        opts.AddLongOption("log-format", "log format to use; short skips the priority and timestamp")
            .DefaultValue("full").OptionalArgument("full|short|json")
            .Handler(new TWithDefaultOptHandler(&LogFormat));
        opts.AddLongOption("syslog", "send to syslog instead of stderr").NoArgument().SetFlag(&SysLogEnabled);
        opts.AddLongOption("syslog-service-tag", "unique tag for syslog").RequiredArgument("NAME").StoreResult(&SysLogServiceTag);
        opts.AddLongOption("log-file-name", "file name for log backend").RequiredArgument("NAME").StoreResult(&LogFileName);
        opts.AddLongOption("tcp", "start tcp interconnect").NoArgument().SetFlag(&TcpEnabled);
        opts.AddLongOption('n', "node", "Node ID or 'static' to auto-detect using naming file and ic-port.")
            .RequiredArgument("[NUM|static]").StoreResult(&NodeIdValue);
        opts.AddLongOption("node-broker", "node broker address host:port")
            .RequiredArgument("ADDR").AppendTo(&NodeBrokerAddresses);
        opts.AddLongOption("node-broker-port", "node broker port (hosts from naming file are used)")
            .RequiredArgument("PORT").StoreResult(&NodeBrokerPort);
        opts.AddLongOption("node-broker-use-tls", "use tls for node broker (hosts from naming file are used)")
            .RequiredArgument("PORT").StoreResult(&NodeBrokerUseTls);
        opts.AddLongOption("node-address", "address for dynamic node")
            .RequiredArgument("ADDR").StoreResult(&NodeAddress);
        opts.AddLongOption("bridge-pile-name", "pile name for bridged mode")
            .RequiredArgument("PILE").StoreResult(&BridgePileName);
        // The configs dispatcher replays the startup arguments when rebuilding its candidate configuration.
        // Only the server command acts on these options.
        opts.AddLongOption("bridge-failover-pile", "Disconnect this primary pile once at startup after it has been stopped or fenced")
            .RequiredArgument("PILE");
        opts.AddLongOption("bridge-failover-new-primary", "Make this synchronized pile the new primary by starting a node in it")
            .RequiredArgument("PILE");
        opts.AddLongOption("bridge-failover-expected-generation",
            "Latest committed bridge cluster-state generation. Independently verify the generation and that the new "
            "primary was SYNCHRONIZED in that state before attempting failover. The starting pile's local state can be stale")
            .RequiredArgument("GENERATION");
        opts.AddLongOption("bridge-failover-attempt-file",
            "Unused absolute path in a trusted directory on persistent local storage. The server creates this file "
            "before attempting startup failover. Keep the file and remove the startup failover options after the attempt")
            .RequiredArgument("PATH");
        opts.AddLongOption("node-host", "hostname for dynamic node")
            .RequiredArgument("NAME").StoreResult(&NodeHost);
        opts.AddLongOption("node-resolve-host", "resolve hostname for dynamic node")
            .RequiredArgument("NAME").StoreResult(&NodeResolveHost);
        opts.AddLongOption("node-domain", "domain for dynamic node to register in")
            .RequiredArgument("NAME").StoreResult(&NodeDomain);
        opts.AddLongOption("ic-port", "interconnect port")
            .RequiredArgument("NUM").StoreResult(&InterconnectPort);
        opts.AddLongOption("sqs-port", "sqs port")
            .RequiredArgument("NUM").StoreResult(&SqsHttpPort);
        opts.AddLongOption("http-proxy-port", "http proxy port")
            .RequiredArgument("NUM").StoreResult(&HttpProxyPort);
        opts.AddLongOption("tenant", "add binding for Local service to specified tenant, might be one of {'/<root>', '/<root>/<path_to_user>'}")
            .RequiredArgument("NAME").StoreResult(&TenantName);
        opts.AddLongOption("mon-port", "Monitoring port").OptionalArgument("NUM").StoreResult(&MonitoringPort);
        opts.AddLongOption("mon-address", "Monitoring address").OptionalArgument("ADDR").StoreResult(&MonitoringAddress);
        opts.AddLongOption("mon-cert", "Path to monitoring certificate file (https)").OptionalArgument("PATH").StoreResult(&MonitoringCertificateFile);
        opts.AddLongOption("mon-key", "Path to monitoring private key file (https)").OptionalArgument("PATH").StoreResult(&MonitoringPrivateKeyFile);
        opts.AddLongOption("mon-threads", "Monitoring http server threads").RequiredArgument("NUM").StoreResult(&MonitoringThreads);
        opts.AddLongOption("mon-ca", "Path to CA certificate file for verifying client certificates (mTLS)").OptionalArgument("PATH").StoreResult(&MonitoringCaFile);
        // Should be provided in yaml config: TStaticNameserviceConfig.SuppressVersionCheck
        opts.AddLongOption("suppress-version-check", "Suppress version compatibility checking via IC").NoArgument().Hidden().SetFlag(&SuppressVersionCheck);

        opts.AddLongOption("grpc-port", "enable gRPC server on port").RequiredArgument("PORT").StoreResult(&GRpcPort);
        opts.AddLongOption("grpcs-port", "enable gRPC SSL server on port").RequiredArgument("PORT").StoreResult(&GRpcsPort);
        opts.AddLongOption("grpc-public-host", "set public gRPC host for discovery").RequiredArgument("HOST").StoreResult(&GRpcPublicHost);
        opts.AddLongOption("grpc-public-port", "set public gRPC port for discovery").RequiredArgument("PORT").StoreResult(&GRpcPublicPort);
        opts.AddLongOption("grpcs-public-port", "set public gRPC SSL port for discovery").RequiredArgument("PORT").StoreResult(&GRpcsPublicPort);
        opts.AddLongOption("kafka-port", "enable kafka proxy to listen on port").OptionalArgument("PORT").StoreResult(&KafkaPort);
        opts.AddLongOption("kafka-address", "set kafka proxy listen address").RequiredArgument("ADDR").StoreResult(&KafkaListenAddress);
        // Should be provided in yaml config: TGRpcConfig.PublicAddressesV4
        opts.AddLongOption("grpc-public-address-v4", "set public ipv4 address for discovery").RequiredArgument("ADDR").Hidden().EmplaceTo(&GRpcPublicAddressesV4);
        // Should be provided in yaml config: TGRpcConfig.PublicAddressesV6
        opts.AddLongOption("grpc-public-address-v6", "set public ipv6 address for discovery").RequiredArgument("ADDR").Hidden().EmplaceTo(&GRpcPublicAddressesV6);
        // Should be provided in yaml config: TGRpcConfig.PublicTargetNameOverride
        opts.AddLongOption("grpc-public-target-name-override", "set public hostname override for TLS in discovery").RequiredArgument("HOST").Hidden().StoreResult(&GRpcPublicTargetNameOverride);
        // Should be provided in yaml config: TRestartsCountConfig.RestartsCountFile
        opts.AddLongOption('r', "restarts-count-file", "State for restarts monitoring counter,\nuse empty string to disable\n")
            .OptionalArgument("PATH").DefaultValue(RestartsCountFile)
            .Hidden().StoreResult(&RestartsCountFile);
        // Should be provided in yaml config: TCompileServiceConfig.InflightLimit
        opts.AddLongOption("compile-inflight-limit", "Limit on parallel programs compilation").OptionalArgument("NUM").Hidden().StoreResult(&CompileInflightLimit);
        opts.AddLongOption("udf", "Load shared library with UDF by given path").AppendTo(&UDFsPaths);
        opts.AddLongOption("udfs-dir", "Load all shared libraries with UDFs found in given directory").StoreResult(&UDFsDir);
        opts.AddLongOption("node-kind", Sprintf("Kind of the node (affects list of services activated allowed values are {'%s', '%s'} )", NODE_KIND_YDB.data(), NODE_KIND_YQ.data()))
            .RequiredArgument("NAME").StoreResult(&NodeKind);
        opts.AddLongOption("node-type", "Type of the node")
            .RequiredArgument("NAME").StoreResult(&NodeType);
        opts.AddLongOption("cert", "Path to client certificate file (PEM) for interconnect").RequiredArgument("PATH").StoreResult(&PathToInterconnectCertFile);
        opts.AddLongOption("grpc-cert", "Path to client certificate file (PEM) for grpc").RequiredArgument("PATH").StoreResult(&GrpcSslSettings.PathToGrpcCertFile);
        opts.AddLongOption("ic-cert", "Path to client certificate file (PEM) for interconnect").RequiredArgument("PATH").StoreResult(&PathToInterconnectCertFile);
        opts.AddLongOption("key", "Path to private key file (PEM) for interconnect").RequiredArgument("PATH").StoreResult(&PathToInterconnectPrivateKeyFile);
        opts.AddLongOption("grpc-key", "Path to private key file (PEM) for grpc").RequiredArgument("PATH").StoreResult(&GrpcSslSettings.PathToGrpcPrivateKeyFile);
        opts.AddLongOption("ic-key", "Path to private key file (PEM) for interconnect").RequiredArgument("PATH").StoreResult(&PathToInterconnectPrivateKeyFile);
        opts.AddLongOption("ca", "Path to certificate authority file (PEM) for interconnect").RequiredArgument("PATH").StoreResult(&PathToInterconnectCaFile);
        opts.AddLongOption("grpc-ca", "Path to certificate authority file (PEM) for grpc").RequiredArgument("PATH").StoreResult(&GrpcSslSettings.PathToGrpcCaFile);
        opts.AddLongOption("ic-ca", "Path to certificate authority file (PEM) for interconnect").RequiredArgument("PATH").StoreResult(&PathToInterconnectCaFile);
        opts.AddLongOption("data-center", "data center name (used to describe dynamic node location)")
            .RequiredArgument("NAME").StoreResult(&DataCenter);
        opts.AddLongOption("module", "module name (used to describe dynamic node location)")
            .RequiredArgument("NAME").StoreResult(&Module);
        opts.AddLongOption("rack", "rack name (used to describe dynamic node location)")
            .RequiredArgument("NAME").StoreResult(&Rack);
        opts.AddLongOption("body", "body name (used to describe dynamic node location)")
            .RequiredArgument("NUM").StoreResult(&Body);
        opts.AddLongOption("yaml-config", "Yaml config").OptionalArgument("PATH").StoreResult(&YamlConfigFile);
        opts.AddLongOption("config-dir", "Directory to store Yaml config").RequiredArgument("PATH").StoreResult(&ConfigDirPath);
        opts.AddLongOption("tiny-mode", "Start in a tiny mode")
            .NoArgument().SetFlag(&TinyMode);
        opts.AddLongOption("workload", Sprintf("Workload to be served by this node, allowed values are %s", GetEnumAllNames<EWorkload>().data()))
            .RequiredArgument("NAME").StoreResult(&Workload);
        opts.AddLongOption("seed-nodes", "Path to seed nodes configuration file")
            .RequiredArgument("PATH").StoreResult(&SeedNodesFile);
        // Should be provided in yaml config: TMonitoringConfig.ForceDatabaseLabels
        opts.AddLongOption("force-database-labels", "Forced reporting of a label with the name of the database (tenant/domain)")
            .NoArgument().Hidden().SetFlag(&ForceDatabaseLabels);
    }

    void ApplyFields(NKikimrConfig::TAppConfig& appConfig, IEnv& env, IConfigUpdateTracer& ConfigUpdateTracer) const {
        if (!appConfig.HasAllocatorConfig()) {
            appConfig.MutableAllocatorConfig()->CopyFrom(*DummyAllocatorConfig());
            ConfigUpdateTracer.AddUpdate(NKikimrConsole::TConfigItem::AllocatorConfigItem, TConfigItemInfo::EUpdateKind::UpdateExplicitly);
        }

        // apply certificates, if any
        if (!PathToInterconnectCertFile.empty()) {
            appConfig.MutableInterconnectConfig()->SetPathToCertificateFile(PathToInterconnectCertFile);
            ConfigUpdateTracer.AddUpdate(NKikimrConsole::TConfigItem::InterconnectConfigItem, TConfigItemInfo::EUpdateKind::UpdateExplicitly);
        }

        if (!PathToInterconnectPrivateKeyFile.empty()) {
            appConfig.MutableInterconnectConfig()->SetPathToPrivateKeyFile(PathToInterconnectPrivateKeyFile);
            ConfigUpdateTracer.AddUpdate(NKikimrConsole::TConfigItem::InterconnectConfigItem, TConfigItemInfo::EUpdateKind::UpdateExplicitly);
        }

        if (!PathToInterconnectCaFile.empty()) {
            appConfig.MutableInterconnectConfig()->SetPathToCaFile(PathToInterconnectCaFile);
            ConfigUpdateTracer.AddUpdate(NKikimrConsole::TConfigItem::InterconnectConfigItem, TConfigItemInfo::EUpdateKind::UpdateExplicitly);
        }

        if (appConfig.HasGRpcConfig()) {
            if (appConfig.GetGRpcConfig().HasCert()) {
                appConfig.MutableGRpcConfig()->SetPathToCertificateFile(appConfig.GetGRpcConfig().GetCert());
                ConfigUpdateTracer.AddUpdate(NKikimrConsole::TConfigItem::GRpcConfigItem, TConfigItemInfo::EUpdateKind::UpdateExplicitly);
            }
            if (appConfig.GetGRpcConfig().HasXdsBootstrap()) {
                auto* xdsBootstrapConfig = appConfig.MutableGRpcConfig()->MutableXdsBootstrap();
                if (xdsBootstrapConfig->GetNode().GetId().empty()) {
                    xdsBootstrapConfig->MutableNode()->SetId(env.FQDNHostName());
                    ConfigUpdateTracer.AddUpdate(NKikimrConsole::TConfigItem::GRpcConfigItem, TConfigItemInfo::EUpdateKind::UpdateExplicitly);
                }
                if (xdsBootstrapConfig->GetNode().GetLocality().GetZone().empty()) {
                    TString dataCenter;
                    if (DataCenter) {
                        dataCenter = to_lower(DataCenter.GetRef());
                    } else if (appConfig.HasNameserviceConfig()) {
                        for (const auto& node : appConfig.GetNameserviceConfig().GetNode()) {
                            if (node.GetNodeId() == NodeId) {
                                if (node.HasLocation()) {
                                    dataCenter = to_lower(node.GetLocation().GetDataCenter());
                                } else if (node.HasWalleLocation()) {
                                    dataCenter = to_lower(node.GetWalleLocation().GetDataCenter());
                                }
                                break;
                            }
                        }
                    }
                    if (!dataCenter.empty()) {
                        xdsBootstrapConfig->MutableNode()->MutableLocality()->SetZone(dataCenter);
                        ConfigUpdateTracer.AddUpdate(NKikimrConsole::TConfigItem::GRpcConfigItem, TConfigItemInfo::EUpdateKind::UpdateExplicitly);
                    }
                }
            }
        }

        if (!GrpcSslSettings.PathToGrpcCertFile.empty()) {
            appConfig.MutableGRpcConfig()->SetPathToCertificateFile(GrpcSslSettings.PathToGrpcCertFile);
            ConfigUpdateTracer.AddUpdate(NKikimrConsole::TConfigItem::GRpcConfigItem, TConfigItemInfo::EUpdateKind::UpdateExplicitly);
        }

        if (appConfig.HasGRpcConfig() && appConfig.GetGRpcConfig().HasKey()) {
            appConfig.MutableGRpcConfig()->SetPathToPrivateKeyFile(appConfig.GetGRpcConfig().GetKey());
            ConfigUpdateTracer.AddUpdate(NKikimrConsole::TConfigItem::GRpcConfigItem, TConfigItemInfo::EUpdateKind::UpdateExplicitly);
        }

        if (!GrpcSslSettings.PathToGrpcPrivateKeyFile.empty()) {
            appConfig.MutableGRpcConfig()->SetPathToPrivateKeyFile(GrpcSslSettings.PathToGrpcPrivateKeyFile);
            ConfigUpdateTracer.AddUpdate(NKikimrConsole::TConfigItem::GRpcConfigItem, TConfigItemInfo::EUpdateKind::UpdateExplicitly);
        }

        if (appConfig.HasGRpcConfig() && appConfig.GetGRpcConfig().HasCA()) {
            appConfig.MutableGRpcConfig()->SetPathToCaFile(appConfig.GetGRpcConfig().GetCA());
            ConfigUpdateTracer.AddUpdate(NKikimrConsole::TConfigItem::GRpcConfigItem, TConfigItemInfo::EUpdateKind::UpdateExplicitly);
        }

        if (!GrpcSslSettings.PathToGrpcCaFile.empty()) {
            appConfig.MutableGRpcConfig()->SetPathToCaFile(GrpcSslSettings.PathToGrpcCaFile);
            ConfigUpdateTracer.AddUpdate(NKikimrConsole::TConfigItem::GRpcConfigItem, TConfigItemInfo::EUpdateKind::UpdateExplicitly);
        }

        if (!appConfig.HasDomainsConfig()) {
            throw TInitializationException("YDBE-10007") << "DomainsConfig is not provided";
        }

        if (!appConfig.HasChannelProfileConfig()) {
            throw TInitializationException("YDBE-10008") << "ChannelProfileConfig is not provided";
        }

        if (NodeKind == NODE_KIND_YQ && InterconnectPort) {
            auto& fqConfig = *appConfig.MutableFederatedQueryConfig();
            auto& nmConfig = *fqConfig.MutableNodesManager();
            nmConfig.SetPort(InterconnectPort);
            nmConfig.SetHost(env.HostName());
        }

         // YQ-3253: derive Connector endpoint from YDB's Interconnect Port
        if (appConfig.GetQueryServiceConfig().GetGeneric().HasConnector() && InterconnectPort) {
            auto& connectorConfig = *appConfig.MutableQueryServiceConfig()->MutableGeneric()->MutableConnector();
            auto offset = connectorConfig.GetOffsetFromIcPort();
            if (offset) {
                connectorConfig.MutableEndpoint()->Setport(InterconnectPort + offset) ;

                // Assign default hostname 'localhost', because
                // connector is usually deployed to the same host as the dynamic node.
                if (connectorConfig.GetEndpoint().host().empty()) {
                    connectorConfig.MutableEndpoint()->Sethost("localhost");
                }
            }
        }

        if (SuppressVersionCheck) {
            if (appConfig.HasNameserviceConfig()) {
                appConfig.MutableNameserviceConfig()->SetSuppressVersionCheck(true);
                ConfigUpdateTracer.AddUpdate(NKikimrConsole::TConfigItem::NameserviceConfigItem, TConfigItemInfo::EUpdateKind::UpdateExplicitly);
            } else {
                throw TMisuseException() << "--suppress-version-check option is provided without static nameservice config";
            }
        }

        // apply options affecting UDF paths
        if (!appConfig.HasUDFsDir()) {
            appConfig.SetUDFsDir(UDFsDir);
        }

        if (!appConfig.UDFsPathsSize()) {
            for (const auto& path : UDFsPaths) {
                appConfig.AddUDFsPaths(path);
            }
        }

        if (!appConfig.HasMonitoringConfig()) {
            appConfig.MutableMonitoringConfig()->SetMonitoringThreads(MonitoringThreads);
            ConfigUpdateTracer.AddUpdate(NKikimrConsole::TConfigItem::MonitoringConfigItem, TConfigItemInfo::EUpdateKind::UpdateExplicitly);
        }
        if (!appConfig.HasRestartsCountConfig() && RestartsCountFile) {
            appConfig.MutableRestartsCountConfig()->SetRestartsCountFile(RestartsCountFile);
            ConfigUpdateTracer.AddUpdate(NKikimrConsole::TConfigItem::RestartsCountConfigItem, TConfigItemInfo::EUpdateKind::UpdateExplicitly);
        }

        // Ports and node type are always applied (even if config was loaded from CMS).
        if (MonitoringPort) {
            appConfig.MutableMonitoringConfig()->SetMonitoringPort(MonitoringPort);
            ConfigUpdateTracer.AddUpdate(NKikimrConsole::TConfigItem::MonitoringConfigItem, TConfigItemInfo::EUpdateKind::UpdateExplicitly);
        }
        if (MonitoringAddress) {
            appConfig.MutableMonitoringConfig()->SetMonitoringAddress(MonitoringAddress);
            ConfigUpdateTracer.AddUpdate(NKikimrConsole::TConfigItem::MonitoringConfigItem, TConfigItemInfo::EUpdateKind::UpdateExplicitly);
        }
        if (MonitoringCertificateFile) {
            appConfig.MutableMonitoringConfig()->SetMonitoringCertificateFile(MonitoringCertificateFile);
            ConfigUpdateTracer.AddUpdate(NKikimrConsole::TConfigItem::MonitoringConfigItem, TConfigItemInfo::EUpdateKind::UpdateExplicitly);
        }
        if (MonitoringPrivateKeyFile) {
            appConfig.MutableMonitoringConfig()->SetMonitoringPrivateKeyFile(MonitoringPrivateKeyFile);
            ConfigUpdateTracer.AddUpdate(NKikimrConsole::TConfigItem::MonitoringConfigItem, TConfigItemInfo::EUpdateKind::UpdateExplicitly);
        }
        if (MonitoringCaFile) {
            appConfig.MutableMonitoringConfig()->SetMonitoringCaFile(MonitoringCaFile);
            ConfigUpdateTracer.AddUpdate(NKikimrConsole::TConfigItem::MonitoringConfigItem, TConfigItemInfo::EUpdateKind::UpdateExplicitly);
        }
        if (SqsHttpPort) {
            appConfig.MutableSqsConfig()->MutableHttpServerConfig()->SetPort(SqsHttpPort);
            ConfigUpdateTracer.AddUpdate(NKikimrConsole::TConfigItem::SqsConfigItem, TConfigItemInfo::EUpdateKind::UpdateExplicitly);
        }
        if (GRpcPort) {
            auto& conf = *appConfig.MutableGRpcConfig();
            conf.SetStartGRpcProxy(true);
            conf.SetPort(GRpcPort);
            ConfigUpdateTracer.AddUpdate(NKikimrConsole::TConfigItem::GRpcConfigItem, TConfigItemInfo::EUpdateKind::UpdateExplicitly);
        }
        if (GRpcsPort) {
            auto& conf = *appConfig.MutableGRpcConfig();
            conf.SetStartGRpcProxy(true);
            conf.SetSslPort(GRpcsPort);
            ConfigUpdateTracer.AddUpdate(NKikimrConsole::TConfigItem::GRpcConfigItem, TConfigItemInfo::EUpdateKind::UpdateExplicitly);
        }
        if (GRpcPublicHost) {
            auto& conf = *appConfig.MutableGRpcConfig();
            conf.SetPublicHost(GRpcPublicHost);
            for (auto& ext : *conf.MutableExtEndpoints()) {
                if (!ext.HasPublicHost()) {
                    ext.SetPublicHost(GRpcPublicHost);
                }
            }
            ConfigUpdateTracer.AddUpdate(NKikimrConsole::TConfigItem::GRpcConfigItem, TConfigItemInfo::EUpdateKind::UpdateExplicitly);
        }
        if (GRpcPublicPort) {
            auto& conf = *appConfig.MutableGRpcConfig();
            conf.SetPublicPort(GRpcPublicPort);
            for (auto& ext : *conf.MutableExtEndpoints()) {
                if (!ext.HasPublicPort()) {
                    ext.SetPublicPort(GRpcPublicPort);
                }
            }
            ConfigUpdateTracer.AddUpdate(NKikimrConsole::TConfigItem::GRpcConfigItem, TConfigItemInfo::EUpdateKind::UpdateExplicitly);
        }
        if (GRpcsPublicPort) {
            auto& conf = *appConfig.MutableGRpcConfig();
            conf.SetPublicSslPort(GRpcsPublicPort);
            for (auto& ext : *conf.MutableExtEndpoints()) {
                if (!ext.HasPublicSslPort()) {
                    ext.SetPublicSslPort(GRpcsPublicPort);
                }
            }
            ConfigUpdateTracer.AddUpdate(NKikimrConsole::TConfigItem::GRpcConfigItem, TConfigItemInfo::EUpdateKind::UpdateExplicitly);
        }
	    if (KafkaPort) {
            auto& conf = *appConfig.MutableKafkaProxyConfig();
            conf.SetEnableKafkaProxy(true);
            conf.SetListeningPort(KafkaPort);
            ConfigUpdateTracer.AddUpdate(NKikimrConsole::TConfigItem::KafkaProxyConfigItem, TConfigItemInfo::EUpdateKind::UpdateExplicitly);
        }
        if (KafkaListenAddress) {
            auto& conf = *appConfig.MutableKafkaProxyConfig();
            conf.SetListeningAddress(KafkaListenAddress);
            ConfigUpdateTracer.AddUpdate(NKikimrConsole::TConfigItem::KafkaProxyConfigItem, TConfigItemInfo::EUpdateKind::UpdateExplicitly);
        }
        if (HttpProxyPort) {
            auto* httpProxyConfig = appConfig.MutableHttpProxyConfig();
            httpProxyConfig->SetEnabled(true);
            httpProxyConfig->SetPort(HttpProxyPort);
            ConfigUpdateTracer.AddUpdate(NKikimrConsole::TConfigItem::HttpProxyConfigItem, TConfigItemInfo::EUpdateKind::UpdateExplicitly);
        }
        for (const auto& addr : GRpcPublicAddressesV4) {
            appConfig.MutableGRpcConfig()->AddPublicAddressesV4(addr);
        }
        if (GRpcPublicAddressesV4.size()) {
            ConfigUpdateTracer.AddUpdate(NKikimrConsole::TConfigItem::GRpcConfigItem, TConfigItemInfo::EUpdateKind::UpdateExplicitly);
        }
        for (const auto& addr : GRpcPublicAddressesV6) {
            appConfig.MutableGRpcConfig()->AddPublicAddressesV6(addr);
        }
        if (GRpcPublicAddressesV6.size()) {
            ConfigUpdateTracer.AddUpdate(NKikimrConsole::TConfigItem::GRpcConfigItem, TConfigItemInfo::EUpdateKind::UpdateExplicitly);
        }
        if (GRpcPublicTargetNameOverride) {
            appConfig.MutableGRpcConfig()->SetPublicTargetNameOverride(GRpcPublicTargetNameOverride);
            ConfigUpdateTracer.AddUpdate(NKikimrConsole::TConfigItem::GRpcConfigItem, TConfigItemInfo::EUpdateKind::UpdateExplicitly);
        }
        if (NodeType) {
            appConfig.MutableTenantPoolConfig()->SetNodeType(NodeType.GetRef());
            ConfigUpdateTracer.AddUpdate(NKikimrConsole::TConfigItem::TenantPoolConfigItem, TConfigItemInfo::EUpdateKind::UpdateExplicitly);
        }

        if (TenantName) {
            if (appConfig.GetDynamicNodeConfig().GetNodeInfo().HasName()) {
                const TString& nodeName = appConfig.GetDynamicNodeConfig().GetNodeInfo().GetName();
                appConfig.MutableMonitoringConfig()->SetHostLabelOverride(nodeName);
                ConfigUpdateTracer.AddUpdate(NKikimrConsole::TConfigItem::MonitoringConfigItem, TConfigItemInfo::EUpdateKind::UpdateExplicitly);
            } else if (InterconnectPort != DefaultInterconnectPort) {
                appConfig.MutableMonitoringConfig()->SetHostLabelOverride(HostAndICPort(env));
                ConfigUpdateTracer.AddUpdate(NKikimrConsole::TConfigItem::MonitoringConfigItem, TConfigItemInfo::EUpdateKind::UpdateExplicitly);
            }
        }

        if (TenantName) {
            if (InterconnectPort == DefaultInterconnectPort) {
                appConfig.MutableMonitoringConfig()->SetProcessLocation(Host(env));
            } else {
                appConfig.MutableMonitoringConfig()->SetProcessLocation(HostAndICPort(env));
            }
            ConfigUpdateTracer.AddUpdate(NKikimrConsole::TConfigItem::MonitoringConfigItem, TConfigItemInfo::EUpdateKind::UpdateExplicitly);
        }

        if (DataCenter) {
            appConfig.MutableMonitoringConfig()->SetDataCenter(to_lower(DataCenter.GetRef()));
            ConfigUpdateTracer.AddUpdate(NKikimrConsole::TConfigItem::MonitoringConfigItem, TConfigItemInfo::EUpdateKind::UpdateExplicitly);

            if (appConfig.HasFederatedQueryConfig()) {
                appConfig.MutableFederatedQueryConfig()->MutableNodesManager()->SetDataCenter(to_lower(DataCenter.GetRef()));
                ConfigUpdateTracer.AddUpdate(NKikimrConsole::TConfigItem::FederatedQueryConfigItem, TConfigItemInfo::EUpdateKind::UpdateExplicitly);
            }
        }

        if (TenantName) {
            switch (Workload) {
                case EWorkload::Operational:
                    ApplyTabletDenyList(*appConfig.MutableDynamicNodeConfig(), { TTabletTypes::ColumnShard }, ConfigUpdateTracer);
                    break;
                case EWorkload::Analyitical:
                    ApplyTabletAllowList(*appConfig.MutableDynamicNodeConfig(), { TTabletTypes::ColumnShard }, ConfigUpdateTracer);
                    ApplyDontStartGrpcProxy(*appConfig.MutableGRpcConfig(), ConfigUpdateTracer);
                    break;
                case EWorkload::Hybrid:
                    // default, do nothing
                    break;
            }
        }

        if (ForceDatabaseLabels) {
            appConfig.MutableMonitoringConfig()->SetForceDatabaseLabels(ForceDatabaseLabels);
            ConfigUpdateTracer.AddUpdate(NKikimrConsole::TConfigItem::MonitoringConfigItem, TConfigItemInfo::EUpdateKind::UpdateExplicitly);
        }
    }

    void ApplyTabletAvailability(NKikimrConfig::TDynamicNodeConfig& config,
        const std::unordered_set<TTabletTypes::EType>& allowList,
        const std::unordered_set<TTabletTypes::EType>& denyList,
        IConfigUpdateTracer& configUpdateTracer) const
    {
        std::unordered_map<TTabletTypes::EType, NKikimrLocal::TTabletAvailability> tabletAvailabilities;
        for (const auto& availability : config.GetTabletAvailability()) {
            tabletAvailabilities.emplace(availability.GetType(), availability);
        }

        if (!allowList.empty()) {
            Y_ABORT_UNLESS(denyList.empty());

            for (int i = TTabletTypes::EType_MIN; i < TTabletTypes::EType_MAX; ++i) {
                const auto type = static_cast<TTabletTypes::EType>(i);
                tabletAvailabilities[type].SetType(type);
                if (allowList.contains(type)) {
                    tabletAvailabilities[type].ClearMaxCount(); // default is big enough
                    tabletAvailabilities[type].SetPriority(std::numeric_limits<i32>::max());
                } else {
                    tabletAvailabilities[type].SetMaxCount(0);
                }
            }
        } else if (!denyList.empty()) {
            Y_ABORT_UNLESS(allowList.empty());

            for (const auto type : denyList) {
                tabletAvailabilities[type].SetType(type);
                tabletAvailabilities[type].SetMaxCount(0);
            }
        }

        config.MutableTabletAvailability()->Clear();
        for (const auto& [_, tabletAvailability] : tabletAvailabilities) {
            config.MutableTabletAvailability()->Add()->CopyFrom(tabletAvailability);
        }

        configUpdateTracer.AddUpdate(NKikimrConsole::TConfigItem::DynamicNodeConfigItem, TConfigItemInfo::EUpdateKind::UpdateExplicitly);
    }

    void ApplyTabletAllowList(NKikimrConfig::TDynamicNodeConfig& config,
        const std::unordered_set<TTabletTypes::EType>& allowList,
        IConfigUpdateTracer& configUpdateTracer) const
    {
        ApplyTabletAvailability(config, allowList, {}, configUpdateTracer);
    }

    void ApplyTabletDenyList(NKikimrConfig::TDynamicNodeConfig& config,
        const std::unordered_set<TTabletTypes::EType>& denyList,
        IConfigUpdateTracer& configUpdateTracer) const
    {
        ApplyTabletAvailability(config, {}, denyList, configUpdateTracer);
    }

    void ApplyDontStartGrpcProxy(NKikimrConfig::TGRpcConfig& config, IConfigUpdateTracer& configUpdateTracer) const {
        config.SetStartGRpcProxy(false);
        configUpdateTracer.AddUpdate(NKikimrConsole::TConfigItem::GRpcConfigItem, TConfigItemInfo::EUpdateKind::UpdateExplicitly);
    }

    ui32 DeduceNodeId(const NKikimrConfig::TAppConfig& appConfig, IEnv& env) const {
        ui32 nodeId = 0;
        if (NodeIdValue) {
            if (NodeIdValue.GetRef() == "static") {
                if (!appConfig.HasNameserviceConfig() || !InterconnectPort) {
                    throw TMisuseException() << "'--node static' requires naming file and IC port to be specified";
                }

                try {
                    nodeId = FindStaticNodeId(appConfig, env);
                } catch(TSystemError& e) {
                    throw TInitializationException("YDBE-10009") << "cannot detect host name: " << e.what();
                }

                if (!nodeId) {
                    const TString hostname = env.HostName();
                    const TString fqdn = env.FQDNHostName();
                    TStringBuilder msg;
                    msg << "no static node entry for " << hostname << ":" << InterconnectPort;
                    if (fqdn != hostname) {
                        msg << " or " << fqdn << ":" << InterconnectPort;
                    }
                    msg << " in cluster configuration";
                    throw TInitializationException("YDBE-10010") << msg;
                }
                return nodeId;
            } else {
                if (!TryFromString(NodeIdValue.GetRef(), nodeId)) {
                    throw TMisuseException() << "wrong '--node' value (should be NUM, 'static')";
                }
            }
        }
        return nodeId;
    }

    NActors::TNodeLocation CreateNodeLocation() const {
        NActorsInterconnect::TNodeLocation location;
        if (BridgePileName) {
            location.SetBridgePileName(BridgePileName);
        }
        location.SetDataCenter(DataCenter ? DataCenter.GetRef() : TString(""));
        if (Module) {
            location.SetModule(Module.GetRef());
        }
        location.SetRack(Rack);
        location.SetUnit(ToString(Body));
        NActors::TNodeLocation loc(location);

        NActorsInterconnect::TNodeLocation legacy;
        legacy.SetDataCenterNum(DataCenterFromString(DataCenter ? DataCenter.GetRef() : TString("")));
        legacy.SetRoomNum(0);
        legacy.SetRackNum(RackFromString(Rack));
        legacy.SetBodyNum(Body);
        loc.InheritLegacyValue(TNodeLocation(legacy));
        return loc;
    }

    void ApplyLogSettings(NKikimrConfig::TAppConfig& appConfig, IConfigUpdateTracer& ConfigUpdateTracer) const {
        if (SysLogServiceTag && !appConfig.GetLogConfig().GetSysLogService()) {
            appConfig.MutableLogConfig()->SetSysLogService(SysLogServiceTag.GetRef());
            ConfigUpdateTracer.AddUpdate(NKikimrConsole::TConfigItem::LogConfigItem, TConfigItemInfo::EUpdateKind::UpdateExplicitly);
        }

        if (LogFileName) {
            appConfig.MutableLogConfig()->SetBackendFileName(LogFileName.GetRef());
            ConfigUpdateTracer.AddUpdate(NKikimrConsole::TConfigItem::LogConfigItem, TConfigItemInfo::EUpdateKind::UpdateExplicitly);
        }
    }

    ui32 FindStaticNodeId(const NKikimrConfig::TAppConfig& appConfig, IEnv& env) const {
        std::vector<TString> candidates = {env.HostName(), env.FQDNHostName()};
        for(auto& candidate: candidates) {
            candidate.to_lower();

            const NKikimrConfig::TStaticNameserviceConfig& nameserviceConfig = appConfig.GetNameserviceConfig();
            for (const auto& node : nameserviceConfig.GetNode()) {
                if (node.GetHost() == candidate && InterconnectPort == node.GetPort()) {
                    return node.GetNodeId();
                }
            }
        }

        return 0;
    }

    TString HostAndICPort(IEnv& env) const {
        auto hostname = Host(env);
        if (!hostname) {
            return "";
        }
        return TStringBuilder() << hostname << ":" << InterconnectPort;
    }

    TString Host(IEnv& env) const {
        try {
            auto hostname = to_lower(env.HostName());
            return hostname.substr(0, hostname.find('.'));
        } catch (TSystemError& error) {
            return "";
        }
    }

    void SetupLogConfigDefaults(NKikimrConfig::TLogConfig& logConfig, IConfigUpdateTracer& ConfigUpdateTracer) const {
        if (SysLogEnabled) {
            logConfig.SetSysLog(true);
        }
        if (LogLevel) {
            logConfig.SetDefaultLevel(LogLevel.GetRef());
        }
        if (LogSamplingLevel) {
            logConfig.SetDefaultSamplingLevel(LogSamplingLevel.GetRef());
        }
        if (LogSamplingRate) {
            logConfig.SetDefaultSamplingRate(LogSamplingRate.GetRef());
        }
        if (LogFormat) {
            logConfig.SetFormat(LogFormat.GetRef());
        }
        if (ClusterName) {
            logConfig.SetClusterName(ClusterName.GetRef());
        }
        ConfigUpdateTracer.AddUpdate(NKikimrConsole::TConfigItem::LogConfigItem, TConfigItemInfo::EUpdateKind::UpdateExplicitly);
    }

    void SetupBootstrapConfigDefaults(NKikimrConfig::TBootstrap& bootstrapConfig, IConfigUpdateTracer& ConfigUpdateTracer) const {
        bootstrapConfig.MutableCompileServiceConfig()->SetInflightLimit(CompileInflightLimit);
        ConfigUpdateTracer.AddUpdate(NKikimrConsole::TConfigItem::BootstrapConfigItem, TConfigItemInfo::EUpdateKind::UpdateExplicitly);
    };

    void SetupInterconnectConfigDefaults(NKikimrConfig::TInterconnectConfig& icConfig, IConfigUpdateTracer& ConfigUpdateTracer) const {
        if (TcpEnabled) {
            icConfig.SetStartTcp(true);
            ConfigUpdateTracer.AddUpdate(NKikimrConsole::TConfigItem::InterconnectConfigItem, TConfigItemInfo::EUpdateKind::UpdateExplicitly);
        }
    };

    void FillClusterEndpoints(const NKikimrConfig::TAppConfig& appConfig, TVector<TString> &addrs) const {
        const TVector<TString>& seedAddresses = NodeBrokerAddresses.empty() ? SeedNodes : NodeBrokerAddresses;
        if (!seedAddresses.empty()) {
            for (auto addr: seedAddresses) {
                addrs.push_back(addr);
            }
        } else {
            if (!NodeBrokerPort) {
                throw TInitializationException("YDBE-10011") << "NodeBrokerPort MUST be defined";
            }

            for (const auto &node : appConfig.GetNameserviceConfig().GetNode()) {
                addrs.emplace_back(TStringBuilder() << (NodeBrokerUseTls ? "grpcs://" : "") << node.GetHost() << ':' << NodeBrokerPort);
            }
        }
        ShuffleRange(addrs);
    }

    TMaybe<TString> GetSchemePath() const {
        if (TenantName && TenantName.GetRef().StartsWith('/')) {
            return TenantName.GetRef(); // TODO(alexvru): fix it
        }
        return {};
    }

    void ValidateTenant() const {
        if (TenantName) {
            if (!IsStartWithSlash(TenantName.GetRef())) { // ?
                throw TMisuseException() << "leading / in --tenant parameter is always required.";
            }
            if (NodeId && NodeKind != NODE_KIND_YQ) {
                throw TMisuseException() << "opt '--node' compatible only with '--tenant no', opt 'node' incompatible with any other values of opt '--tenant'";
            }
        }
    }

    void ApplyServicesMask(NKikimr::TBasicKikimrServicesMask& out) const {
        if (NodeKind == NODE_KIND_YDB) {
            if (TinyMode) {
                out.SetTinyMode();
            }
            // do nothing => default behaviour
        } else if (NodeKind == NODE_KIND_YQ) {
            out.DisableAll();
            out.EnableYQ();
        } else {
            throw TMisuseException() << "wrong '--node-kind' value '" << NodeKind << "', only '" << NODE_KIND_YDB << "' or '" << NODE_KIND_YQ << "' is allowed";
        }
    }

    bool IsStaticNode() const {
        return NodeBrokerAddresses.empty() && !NodeBrokerPort;
    }

    void ValidateStaticNodeConfig() const {
        if (!NodeId) {
            throw TMisuseException() << "Either --node [NUM|'static'] or --node-broker[-port] should be specified";
        }
    }
};

struct TMbusAppOptions {
    ui32 BusProxyPort = NMsgBusProxy::TProtocol::DefaultPort;
    NBus::TBusQueueConfig ProxyBusQueueConfig;
    NBus::TBusServerSessionConfig ProxyBusSessionConfig;
    TString TracePath;
    TVector<ui64> ProxyBindToProxy;
    bool Start = false;

    void RegisterCliOptions(NLastGetopt::TOpts& opts) {
        // MessageBus is deprecated
        opts.AddLongOption("mbus", "Start MessageBus proxy").NoArgument().Hidden().SetFlag(&Start);
        opts.AddLongOption("mbus-port", "MessageBus proxy port").RequiredArgument("PORT").Hidden().StoreResult(&BusProxyPort);
        opts.AddLongOption("mbus-trace-path", "Path for trace files").RequiredArgument("PATH").Hidden().StoreResult(&TracePath);
        opts.AddLongOption("proxy", "Bind to proxy(-ies)").RequiredArgument("ADDR").Hidden().AppendTo(&ProxyBindToProxy);
        SetMsgBusDefaults(ProxyBusSessionConfig, ProxyBusQueueConfig);
        ProxyBusSessionConfig.ConfigureLastGetopt(opts, "mbus-");
        ProxyBusQueueConfig.ConfigureLastGetopt(opts, "mbus-");
        for (auto& opt : opts.Opts_) {
            for (const TString& longName : opt->GetLongNames()) {
                if (longName.StartsWith("mbus-")) {
                    opt->Hidden_ = true;
                    break;
                }
            }
        }
    }

    void ValidateCliOptions(const NLastGetopt::TOpts& opts, const NLastGetopt::TOptsParseResult& parseResult) const {
         if (!Start) {
            for (const auto &option : opts.Opts_) {
                for (const TString &longName : option->GetLongNames()) {
                    if (longName.StartsWith("mbus-") && parseResult.Has(option.Get())) {
                        throw TMisuseException() << "option --" << longName << " is useless without --mbus option";
                    }
                }
            }
        }
    }

    void InitMessageBusConfig(NKikimrConfig::TAppConfig& appConfig) const {
        auto messageBusConfig = appConfig.MutableMessageBusConfig();
        messageBusConfig->SetStartBusProxy(Start);
        messageBusConfig->SetBusProxyPort(BusProxyPort);

        auto queueConfig = messageBusConfig->MutableProxyBusQueueConfig();
        queueConfig->SetName(ProxyBusQueueConfig.Name);
        queueConfig->SetNumWorkers(ProxyBusQueueConfig.NumWorkers);

        auto sessionConfig = messageBusConfig->MutableProxyBusSessionConfig();

        sessionConfig->SetName(ProxyBusSessionConfig.Name);
        sessionConfig->SetNumRetries(ProxyBusSessionConfig.NumRetries);
        sessionConfig->SetRetryInterval(ProxyBusSessionConfig.RetryInterval);
        sessionConfig->SetReconnectWhenIdle(ProxyBusSessionConfig.ReconnectWhenIdle);
        sessionConfig->SetMaxInFlight(ProxyBusSessionConfig.MaxInFlight);
        sessionConfig->SetPerConnectionMaxInFlight(ProxyBusSessionConfig.PerConnectionMaxInFlight);
        sessionConfig->SetPerConnectionMaxInFlightBySize(ProxyBusSessionConfig.PerConnectionMaxInFlightBySize);
        sessionConfig->SetMaxInFlightBySize(ProxyBusSessionConfig.MaxInFlightBySize);
        sessionConfig->SetTotalTimeout(ProxyBusSessionConfig.TotalTimeout);
        sessionConfig->SetSendTimeout(ProxyBusSessionConfig.SendTimeout);
        sessionConfig->SetConnectTimeout(ProxyBusSessionConfig.ConnectTimeout);
        sessionConfig->SetDefaultBufferSize(ProxyBusSessionConfig.DefaultBufferSize);
        sessionConfig->SetMaxBufferSize(ProxyBusSessionConfig.MaxBufferSize);
        sessionConfig->SetSocketRecvBufferSize(ProxyBusSessionConfig.SocketRecvBufferSize);
        sessionConfig->SetSocketSendBufferSize(ProxyBusSessionConfig.SocketSendBufferSize);
        sessionConfig->SetSocketToS(ProxyBusSessionConfig.SocketToS);
        sessionConfig->SetSendThreshold(ProxyBusSessionConfig.SendThreshold);
        sessionConfig->SetCork(ProxyBusSessionConfig.Cork.MilliSeconds());
        sessionConfig->SetMaxMessageSize(ProxyBusSessionConfig.MaxMessageSize);
        sessionConfig->SetTcpNoDelay(ProxyBusSessionConfig.TcpNoDelay);
        sessionConfig->SetTcpCork(ProxyBusSessionConfig.TcpCork);
        sessionConfig->SetExecuteOnMessageInWorkerPool(ProxyBusSessionConfig.ExecuteOnMessageInWorkerPool);
        sessionConfig->SetExecuteOnReplyInWorkerPool(ProxyBusSessionConfig.ExecuteOnReplyInWorkerPool);
        sessionConfig->SetListenPort(ProxyBusSessionConfig.ListenPort);

        for (auto proxy : ProxyBindToProxy) {
            messageBusConfig->AddProxyBindToProxy(proxy);
        }
        messageBusConfig->SetStartTracingBusProxy(!!TracePath);
        messageBusConfig->SetTracePath(TracePath);
    }
};

// =====

TString DeduceNodeDomain(const NConfig::TCommonAppOptions& cf, const NKikimrConfig::TAppConfig& appConfig);
ui32 NextValidKind(ui32 kind);
bool HasCorrespondingManagedKind(ui32 kind, const NKikimrConfig::TAppConfig& appConfig);
NClient::TKikimr GetKikimr(const TGrpcSslSettings& cf, const TString& addr, const IEnv& env);
NKikimrConfig::TAppConfig GetYamlConfigFromResult(const IConfigurationResult& result, const TMap<TString, TString>& labels);
NKikimrConfig::TAppConfig GetActualDynConfig(
    const NKikimrConfig::TAppConfig& yamlConfig,
    const NKikimrConfig::TAppConfig& regularConfig,
    IConfigUpdateTracer& ConfigUpdateTracer);
void UpdateConfigUpdateTracer(
    IConfigUpdateTracer& ConfigUpdateTracer);

NYdb::TDriverConfig CreateDriverConfig(const TGrpcSslSettings& settings, const TString& addrs, const IEnv& env, const std::string& database = "", const std::optional<TString>& authToken = std::nullopt);

// =====

struct TAppInitDebugInfo {
    NKikimrConfig::TAppConfig OldConfig;
    NKikimrConfig::TAppConfig YamlConfig;
    THashMap<ui32, TConfigItemInfo> ConfigTransformInfo;
};

class TInitialConfiguratorImpl
    : public IInitialConfigurator
    , private TInitialConfiguratorDependencies
{
    ui32 NodeId = 0;
    TBasicKikimrServicesMask ServicesMask;
    TKikimrScopeId ScopeId;
    TString TenantName;
    TString ClusterName;
    TString NodeName;

    TMap<TString, TString> Labels;

    NKikimrConfig::TAppConfig BaseConfig;
    NKikimrConfig::TAppConfig AppConfig;
    bool HasStaticConfig = false;

    NConfig::TCommonAppOptions CommonAppOptions;
    NConfig::TMbusAppOptions MbusAppOptions;

    TAppInitDebugInfo InitDebug;

public:
    TInitialConfiguratorImpl(TInitialConfiguratorDependencies deps)
        : TInitialConfiguratorDependencies(deps)
    {}

    void ValidateOptions(const NLastGetopt::TOpts& opts, const NLastGetopt::TOptsParseResult& parseResult) override {
        MbusAppOptions.ValidateCliOptions(opts, parseResult);
        if (parseResult.Has("bridge-failover-pile") && !CommonAppOptions.IsStaticNode()) {
            throw TMisuseException() << "Startup bridge failover requires a static storage node";
        }
    }

    void Parse(const TVector<TString>& freeArgs, NYamlConfig::IConfigSwissKnife* csk) override {
        using TCfg = NKikimrConfig::TAppConfig;

        NConfig::TConfigRefs refs{ConfigUpdateTracer, ErrorCollector, ProtoConfigFileProvider};

        Option(AUTH_FILE, TCfg::TAuthConfigFieldTag{});
        LoadBootstrapConfig(ProtoConfigFileProvider, ErrorCollector, freeArgs, BaseConfig);

        TYamlConfigs yamlConfigs;

        if (CommonAppOptions.ConfigDirPath) {
            AppConfig.SetConfigDirPath(CommonAppOptions.ConfigDirPath);

            auto dir = fs::path(CommonAppOptions.ConfigDirPath.c_str());

            if (auto path = dir / STORAGE_CONFIG_NAME; fs::is_regular_file(path)) {
                yamlConfigs.Storage.emplace(ProtoConfigFileProvider.GetProtoFromFile(path.string(), ErrorCollector));
                yamlConfigs.StorageSource = TStringBuilder() << "storage YAML config file " << TString(path.string()).Quote();
                if (csk) {
                    csk->VerifyStorageConfig(*yamlConfigs.Storage);
                }
            }

            if (auto path = dir / CONFIG_NAME; fs::is_regular_file(path)) {
                yamlConfigs.Main.emplace(ProtoConfigFileProvider.GetProtoFromFile(path.string(), ErrorCollector));
                yamlConfigs.MainSource = TStringBuilder() << "main YAML config file " << TString(path.string()).Quote();
                if (csk) {
                    csk->VerifyMainConfig(*yamlConfigs.Main);
                }
                yamlConfigs.LoadedFromStore = true;
                yamlConfigs.AllowUnknownFields = true;
            } else {
                yamlConfigs.Storage.reset();
                yamlConfigs.StorageSource.reset();
            }
        }

        if (!yamlConfigs.Main && CommonAppOptions.YamlConfigFile) {
            yamlConfigs.Main.emplace(ProtoConfigFileProvider.GetProtoFromFile(CommonAppOptions.YamlConfigFile, ErrorCollector));
            yamlConfigs.MainSource = TStringBuilder() << "YAML config file " << CommonAppOptions.YamlConfigFile.Quote();
            if (csk) {
                csk->VerifyMainConfig(*yamlConfigs.Main);
            }
        }

        if (CommonAppOptions.SeedNodesFile) {
            ParseSeedNodes(CommonAppOptions);
        }

        if (CommonAppOptions.IsStaticNode() && !yamlConfigs.Main && CommonAppOptions.NodeKind != NODE_KIND_YQ) {
            if (CommonAppOptions.SeedNodesFile) {
                InitConfigFromSeedNodes(yamlConfigs.Main.emplace(), yamlConfigs.Storage);
                Y_ABORT_UNLESS(yamlConfigs.Main);
                yamlConfigs.MainSource = "main YAML config fetched from seed nodes";
                yamlConfigs.AllowUnknownFields = true;
                if (yamlConfigs.Storage) {
                    yamlConfigs.StorageSource = "storage YAML config fetched from seed nodes";
                }
            } else if (CommonAppOptions.ConfigDirPath) {
                throw TInitializationException("YDBE-10012") << "YAML config is not provided for static node and no seed nodes given";
            }
        }

        HasStaticConfig = !freeArgs.empty() || yamlConfigs.Main.has_value();

        if (yamlConfigs.Main) {
            ApplyMainYamlConfig(refs, yamlConfigs, AppConfig);
        }

        OptionMerge(AUTH_TOKEN_FILE, TCfg::TAuthConfigFieldTag{});

        // start memorylog as soon as possible
        Option("memorylog-file", TCfg::TMemoryLogConfigFieldTag{}, &TInitialConfiguratorImpl::InitMemLog);
        Option("naming-file", TCfg::TNameserviceConfigFieldTag{});

        CommonAppOptions.NodeId = CommonAppOptions.DeduceNodeId(AppConfig, Env);
        Logger.Out() << "Determined node ID: " << CommonAppOptions.NodeId << Endl;

        CommonAppOptions.ValidateTenant();

        CommonAppOptions.ApplyServicesMask(ServicesMask);

        PreFillLabels(CommonAppOptions);

        if (CommonAppOptions.IsStaticNode()) {
            InitStaticNode();
        } else {
            InitDynamicNode();
        }

        if (yamlConfigs.Main) {
            ApplyMainYamlConfig(refs, yamlConfigs, AppConfig);
        }

        // disable as early as possible to properly propagate it everywhere
        if (CommonAppOptions.TinyMode) {
            if (!AppConfig.GetFeatureFlags().HasEnableBackgroundCompaction()) {
                AppConfig.MutableFeatureFlags()->SetEnableBackgroundCompaction(false);
            }
        }

        Option("sys-file", TCfg::TActorSystemConfigFieldTag{});

        Option("domains-file", TCfg::TDomainsConfigFieldTag{});
        Option("bs-file", TCfg::TBlobStorageConfigFieldTag{});
        Option("log-file", TCfg::TLogConfigFieldTag{}, &TInitialConfiguratorImpl::SetupLogConfigDefaults);

        // This flag is set per node and we prefer flag over CMS.
        CommonAppOptions.ApplyLogSettings(AppConfig, ConfigUpdateTracer);

        Option("ic-file", TCfg::TInterconnectConfigFieldTag{}, &TInitialConfiguratorImpl::SetupInterconnectConfigDefaults);
        Option("channels-file", TCfg::TChannelProfileConfigFieldTag{});
        Option("bootstrap-file", TCfg::TBootstrapConfigFieldTag{}, &TInitialConfiguratorImpl::SetupBootstrapConfigDefaults);
        Option("vdisk-file", TCfg::TVDiskConfigFieldTag{});
        Option("drivemodel-file", TCfg::TDriveModelConfigFieldTag{});
        Option("grpc-file", TCfg::TGRpcConfigFieldTag{});
        Option("dyn-nodes-file", TCfg::TDynamicNameserviceConfigFieldTag{});
        Option("cms-file", TCfg::TCmsConfigFieldTag{});
        Option("pq-file", TCfg::TPQConfigFieldTag{});
        Option("pqcd-file", TCfg::TPQClusterDiscoveryConfigFieldTag{});
        Option("netclassifier-file", TCfg::TNetClassifierConfigFieldTag{});
        Option(AUTH_FILE, TCfg::TAuthConfigFieldTag{});
        OptionMerge(AUTH_TOKEN_FILE, TCfg::TAuthConfigFieldTag{});
        Option("key-file", TCfg::TKeyConfigFieldTag{});
        Option("pdisk-key-file", TCfg::TPDiskKeyConfigFieldTag{});
        Option("sqs-file", TCfg::TSqsConfigFieldTag{});
        Option("http-proxy-file", TCfg::THttpProxyConfigFieldTag{});
        Option("public-http-file", TCfg::TPublicHttpConfigFieldTag{});
        Option("feature-flags-file", TCfg::TFeatureFlagsFieldTag{});
        Option("rb-file", TCfg::TResourceBrokerConfigFieldTag{});
        Option("metering-file", TCfg::TMeteringConfigFieldTag{});
        Option("audit-file", TCfg::TAuditConfigFieldTag{});
        Option("kqp-file", TCfg::TKQPConfigFieldTag{});
        Option("incrhuge-file", TCfg::TIncrHugeConfigFieldTag{});
        Option("alloc-file", TCfg::TAllocatorConfigFieldTag{});
        Option("fq-file", TCfg::TFederatedQueryConfigFieldTag{});
        if (AppConfig.GetAuthConfig().GetTokenManager().HasIamDelegation() &&
            !AppConfig.GetReplicationConfig().HasIamServiceControl() && BaseConfig.GetReplicationConfig().HasIamServiceControl())
        {
            NIamDelegation::FillMissingIamDelegationSettingsFromReplication(BaseConfig.GetReplicationConfig(),
                *AppConfig.MutableAuthConfig()->MutableTokenManager()->MutableIamDelegation());
        }
        Option(nullptr, TCfg::TTracingConfigFieldTag{});
        Option(nullptr, TCfg::TFailureInjectionConfigFieldTag{});

        ValidateCertPaths();
        CommonAppOptions.ApplyFields(AppConfig, Env, ConfigUpdateTracer);

       // MessageBus options.
        if (!AppConfig.HasMessageBusConfig()) {
            MbusAppOptions.InitMessageBusConfig(AppConfig);
            ConfigUpdateTracer.AddUpdate(NKikimrConsole::TConfigItem::MessageBusConfigItem, TConfigItemInfo::EUpdateKind::UpdateExplicitly);
        }

        TenantName = FillTenantPoolConfig(CommonAppOptions);

        FillData(CommonAppOptions);

        std::vector<TString> errors;
        if (csk && csk->ValidateConfig(AppConfig, errors) == NYamlConfig::EValidationResult::Error) {
            throw TInitializationException("YDBE-10013") << errors.front();
        }

        if (const auto it = Labels.find("empty_domain_during_node_registration"); it != Labels.end()) {
            AddLabelToAppConfig(it->first, it->second);
        }

        Logger.Out() << "Configured YDB server" << Endl;
    }

    void FillData(const NConfig::TCommonAppOptions& cf) {
        if (!cf.TenantName && ScopeId.IsEmpty()) {
            const TString myDomain = DeduceNodeDomain(cf, AppConfig);
            for (const auto& domain : AppConfig.GetDomainsConfig().GetDomain()) {
                if (domain.GetName() == myDomain) {
                    ScopeId = TKikimrScopeId(0, domain.GetDomainId());
                    break;
                }
            }
        }

        if (cf.NodeId) {
            NodeId = cf.NodeId;

            Labels["node_id"] = ToString(NodeId);
            AddLabelToAppConfig("node_id", Labels["node_id"]);
        }

        InitDebug.ConfigTransformInfo = ConfigUpdateTracer.Dump();
        ClusterName = AppConfig.GetNameserviceConfig().GetClusterUUID();
    }

    TString FillTenantPoolConfig(const NConfig::TCommonAppOptions& cf) {
        auto &slot = *AppConfig.MutableTenantPoolConfig()->AddSlots();
        slot.SetId("static-slot");
        slot.SetIsDynamic(false);
        TString tenantName = cf.TenantName ? cf.TenantName.GetRef() : CanonizePath(DeduceNodeDomain(cf, AppConfig));
        slot.SetTenantName(tenantName);
        return tenantName;
    }

    void SetupLogConfigDefaults(NKikimrConfig::TLogConfig& logConfig) {
        CommonAppOptions.SetupLogConfigDefaults(logConfig, ConfigUpdateTracer);
    }

    void AddLabelToAppConfig(const TString& name, const TString& value) {
        for (auto &label : *AppConfig.MutableLabels()) {
            if (label.GetName() == name) {
                label.SetValue(value);
                return;
            }
        }

        auto *label = AppConfig.AddLabels();
        label->SetName(name);
        label->SetValue(value);
    }

    void InitMemLog(const NKikimrConfig::TMemoryLogConfig& mem) const {
        MemLogInit.Init(mem);
    }

    template <class TTag>
    void Option(const char* optname, TTag tag, const NCompat::TSourceLocation location = NCompat::TSourceLocation::current()) {
        NConfig::TConfigRefs refs{ConfigUpdateTracer, ErrorCollector, ProtoConfigFileProvider};
        MutableConfigPart(refs, optname, tag, BaseConfig, AppConfig, TCallContext::From(location));
    }

    template <class TTag, class TContinuation>
    void Option(const char* optname, TTag tag, TContinuation continuation, const NCompat::TSourceLocation location = NCompat::TSourceLocation::current()) {
        NConfig::TConfigRefs refs{ConfigUpdateTracer, ErrorCollector, ProtoConfigFileProvider};
        if (auto* res = MutableConfigPart(refs, optname, tag, BaseConfig, AppConfig, TCallContext::From(location))) {
            (this->*continuation)(*res);
        }
    }

    template <class TTag>
    void OptionMerge(const char* optname, TTag tag, const NCompat::TSourceLocation location = NCompat::TSourceLocation::current()) {
        NConfig::TConfigRefs refs{ConfigUpdateTracer, ErrorCollector, ProtoConfigFileProvider};
        MutableConfigPartMerge(refs, optname, tag, AppConfig, TCallContext::From(location));
    }

    void PreFillLabels(const NConfig::TCommonAppOptions& cf) {
        Labels["node_id"] = ToString(cf.NodeId);
        Labels["node_host"] = Env.FQDNHostName();
        Labels["tenant"] = (cf.TenantName ? cf.TenantName.GetRef() : TString(""));
        Labels["node_type"] = (cf.NodeType ? cf.NodeType.GetRef() : TString(""));
        // will be replaced with proper version info
        Labels["branch"] = GetBranch();
        Labels["rev"] = GetProgramCommitId();
        Labels["dynamic"] = ToString(CommonAppOptions.IsStaticNode() ? "false" : "true");
        Labels["node_kind"] = CommonAppOptions.IsStaticNode() ? "static" : "dynamic";

        for (const auto& [name, value] : Labels) {
            auto *label = AppConfig.AddLabels();
            label->SetName(name);
            label->SetValue(value);
        }
    }

    void SetupBootstrapConfigDefaults(NKikimrConfig::TBootstrap& bootstrapConfig) {
        CommonAppOptions.SetupBootstrapConfigDefaults(bootstrapConfig, ConfigUpdateTracer);
    };

    void SetupInterconnectConfigDefaults(NKikimrConfig::TInterconnectConfig& icConfig) {
        CommonAppOptions.SetupInterconnectConfigDefaults(icConfig, ConfigUpdateTracer);
    };

    void RegisterDynamicNode(NConfig::TCommonAppOptions& cf) {
        TVector<TString> addrs;

        cf.FillClusterEndpoints(AppConfig, addrs);

        if (!cf.InterconnectPort) {
            throw TMisuseException() << "Either --node or --ic-port must be specified";
        }

        if (addrs.empty()) {
            throw TInitializationException("YDBE-10014") << "List of Node Broker end-points is empty";
        }

        TString domainName = DeduceNodeDomain(cf, AppConfig);

        Labels["empty_domain_during_node_registration"] = domainName.empty() ? "true" : "false";

        if (!cf.NodeHost) {
            cf.NodeHost = Env.FQDNHostName();
        }

        if (!cf.NodeResolveHost) {
            cf.NodeResolveHost = cf.NodeHost;
        }

        const auto& authConfig = AppConfig.GetAuthConfig();
        const bool useToken = HasStaticConfig || ProtoConfigFileProvider.Has(AUTH_FILE) || ProtoConfigFileProvider.Has(AUTH_TOKEN_FILE);
        const TNodeRegistrationSettings settings {
            domainName,
            cf.NodeHost,
            cf.NodeAddress,
            cf.NodeResolveHost,
            cf.GetSchemePath(),
            cf.FixedNodeID,
            cf.InterconnectPort,
            cf.CreateNodeLocation(),
            useToken ? authConfig.GetNodeRegistrationToken() : TString{},
        };

        auto result = NodeBrokerClient.RegisterDynamicNode(cf.GrpcSslSettings, addrs, settings, Env, Logger);

        result->Apply(AppConfig, NodeId, ScopeId, NodeName);
    }

    void ApplyConfigForNode(NKikimrConfig::TAppConfig &appConfig) {
        AppConfig.Swap(&appConfig);
        // Dynamic node config is defined by options and Node Broker response.
        AppConfig.MutableDynamicNodeConfig()->Swap(appConfig.MutableDynamicNodeConfig());
        // By now naming config should be loaded and probably replaced with
        // info from registration response. Don't lose it in case CMS has no
        // config for naming service.
        if (!AppConfig.HasNameserviceConfig()) {
            AppConfig.MutableNameserviceConfig()->Swap(appConfig.MutableNameserviceConfig());
            // FIXME(innokentii)
            // RunConfig.ConfigInitInfo[NKikimrConsole::TConfigItem::NameserviceConfigItem].Updates.pop_back();
        }
    }

    class TAppConfigFieldsPreserver {
    public:
        TAppConfigFieldsPreserver(NKikimrConfig::TAppConfig& appConfig)
            : AppConfig(appConfig)
            , ConfigDirPath(appConfig.HasConfigDirPath() ? std::make_optional(appConfig.GetConfigDirPath()) : std::nullopt)
            , StoredConfigYaml(appConfig.HasStoredConfigYaml() ? std::make_optional(appConfig.GetStoredConfigYaml()) : std::nullopt)
            , StartupConfigYaml(appConfig.HasStartupConfigYaml() ? std::make_optional(appConfig.GetStartupConfigYaml()) : std::nullopt)
            , StartupStorageYaml(appConfig.HasStartupStorageYaml() ? std::make_optional(appConfig.GetStartupStorageYaml()) : std::nullopt)
        {}

        ~TAppConfigFieldsPreserver() {
            if (ConfigDirPath) {
                AppConfig.SetConfigDirPath(*ConfigDirPath);
            }
            if (StoredConfigYaml) {
                AppConfig.MutableStoredConfigYaml()->CopyFrom(*StoredConfigYaml);
            }
            if (StartupConfigYaml) {
                AppConfig.SetStartupConfigYaml(*StartupConfigYaml);
            }
            if (StartupStorageYaml) {
                AppConfig.SetStartupStorageYaml(*StartupStorageYaml);
            }
        }

    private:
        NKikimrConfig::TAppConfig& AppConfig;
        std::optional<TString> ConfigDirPath;
        std::optional<NKikimrBlobStorage::TYamlConfig> StoredConfigYaml;
        std::optional<TString> StartupConfigYaml;
        std::optional<TString> StartupStorageYaml;
    };

    void InitStaticNode() {
        CommonAppOptions.ValidateStaticNodeConfig();
        Labels["node_kind"] = "static";
        Labels["dynamic"] = "false";

        if (!AppConfig.HasStartupConfigYaml()) {
            return;
        }

        TAppConfigFieldsPreserver preserver(AppConfig);

        NKikimrConfig::TAppConfig appConfig;
        NYamlConfig::ResolveAndParseYamlConfig(AppConfig.GetStartupConfigYaml(), {}, Labels, appConfig);
        ApplyConfigForNode(appConfig);
    }

    void InitDynamicNode() {
        Labels["dynamic"] = "true";
        Labels["node_kind"] = "dynamic";
        RegisterDynamicNode(CommonAppOptions);

        Labels["node_id"] = ToString(NodeId);
        AddLabelToAppConfig("node_id", Labels["node_id"]);

        if (!NodeName.empty()) {
            Labels["node_name"] = NodeName;
            AddLabelToAppConfig("node_name", Labels["node_name"]);
        }

        if (CommonAppOptions.SeedNodesFile) {
            return InitConfigFromSeedNodesDynamic();
        }

        TVector<TString> addrs;
        CommonAppOptions.FillClusterEndpoints(AppConfig, addrs);

        TDynConfigSettings settings {
            NodeId,
            DeduceNodeDomain(CommonAppOptions, AppConfig),
            CommonAppOptions.TenantName.GetRef(),
            Env.FQDNHostName(),
            (CommonAppOptions.NodeType ? CommonAppOptions.NodeType.GetRef() : TString("")),
            AppConfig.GetAuthConfig().GetStaffApiUserToken(),
        };

        auto result = DynConfigClient.GetConfig(CommonAppOptions.GrpcSslSettings, addrs, settings, Env, Logger);

        if (!result) {
            return;
        }

        NKikimrConfig::TAppConfig yamlConfig = GetYamlConfigFromResult(*result, Labels);
        const auto nodesOverride = NYamlConfig::ReplaceUnmanagedKinds(result->GetConfig(), yamlConfig, AppConfig);

        InitDebug.OldConfig.CopyFrom(result->GetConfig());
        ApplyActualDynConfigFromYaml(yamlConfig, result->GetConfig());
        using EUpdateKind = TConfigItemInfo::EUpdateKind;
        switch (nodesOverride) {
            case NYamlConfig::ENameserviceNodesOverride::Yaml:
                ConfigUpdateTracer.AddUpdate(NKikimrConsole::TConfigItem::NameserviceConfigItem, EUpdateKind::NameserviceNodesFromConsoleYaml);
                break;
            case NYamlConfig::ENameserviceNodesOverride::NodeRegistration:
                ConfigUpdateTracer.AddUpdate(NKikimrConsole::TConfigItem::NameserviceConfigItem, EUpdateKind::NameserviceNodesFromNodeRegistration);
                break;
            case NYamlConfig::ENameserviceNodesOverride::None:
                break;
        }
    }

    void RegisterCliOptions(NLastGetopt::TOpts& opts) override {
        CommonAppOptions.RegisterCliOptions(opts);
        MbusAppOptions.RegisterCliOptions(opts);
        opts.AddLongOption("label", "labels for this node")
            .Optional().RequiredArgument("KEY=VALUE")
            .KVHandler([&](TString key, TString val) {
                Labels[key] = val;
            });

        opts.SetFreeArgDefaultTitle("PATH", "path to protobuf file; files are merged in order in which they are enlisted");
    }

    void Apply(
        NKikimrConfig::TAppConfig& appConfig,
        ui32& nodeId,
        TKikimrScopeId& scopeId,
        TString& tenantName,
        TBasicKikimrServicesMask& servicesMask,
        bool& tinyMode,
        TString& clusterName,
        TConfigsDispatcherInitInfo& configsDispatcherInitInfo) const override
    {
        appConfig = AppConfig;
        nodeId = NodeId;
        scopeId = ScopeId;
        tenantName = TenantName;
        servicesMask = ServicesMask;
        tinyMode = CommonAppOptions.TinyMode;
        clusterName = ClusterName;
        configsDispatcherInitInfo.InitialConfig = appConfig;
        configsDispatcherInitInfo.StartupConfigYaml = appConfig.GetStartupConfigYaml();
        if (appConfig.HasStartupStorageYaml()) {
            configsDispatcherInitInfo.StartupStorageYaml = appConfig.GetStartupStorageYaml();
        }
        configsDispatcherInitInfo.ItemsServeRules = std::monostate{},
        configsDispatcherInitInfo.Labels = Labels;
        configsDispatcherInitInfo.DebugInfo = TDebugInfo {
            .InitInfo = InitDebug.ConfigTransformInfo,
        };
        auto& debugInfo = *configsDispatcherInitInfo.DebugInfo;
        debugInfo.StaticConfig.CopyFrom(appConfig); // FIXME it's not static config
        debugInfo.OldDynConfig.CopyFrom(InitDebug.OldConfig);
        debugInfo.NewDynConfig.CopyFrom(InitDebug.YamlConfig);
    }

    void ParseSeedNodes(TCommonAppOptions& cf) {
        if (auto path = fs::path(cf.SeedNodesFile.c_str()); fs::is_regular_file(path)) {
            try {
                TFileInput file(cf.SeedNodesFile);
                TString fileContent = file.ReadAll();
                auto doc = NFyaml::TDocument::Parse(fileContent);
                if (doc.Root().Type() == NFyaml::ENodeType::Sequence) {
                    for (const auto& item : doc.Root().Sequence()) {
                        if (item.Type() == NFyaml::ENodeType::Scalar) {
                            cf.SeedNodes.push_back(item.Scalar());
                        } else {
                            throw TInitializationException("YDBE-10015")
                                << "Invalid format in seed nodes file: expected a list of strings, but found non-scalar item at "
                                << item.Path();
                        }
                    }
                } else {
                    throw TInitializationException("YDBE-10016")
                        << "Invalid format in seed nodes file: expected a list of strings at root";
                }
            } catch (const std::exception& e) {
                throw TInitializationException("YDBE-10017") << "Failed to read or parse seed nodes file: " << e.what();
            }
        } else {
            throw TInitializationException("YDBE-10018") << "Seed nodes file not found: " << cf.SeedNodesFile;
        }
    }

    void InitConfigFromSeedNodes(TString& mainYamlConfigString, std::optional<TString>& storageYamlConfigString) {
        if (!AppConfig.GetConfigDirPath()) {
            throw TInitializationException("YDBE-10019") << "Seed nodes file provided, but config dir path is not set";
        }

        std::vector<TString> hostOptions = {
            // possible variants how host can be identified in config; they should be kept consistent with DeduceNodeId code
            Env.HostName(),
            Env.FQDNHostName(),
        };
        std::ranges::sort(hostOptions);
        auto [begin, end] = std::ranges::unique(hostOptions);
        hostOptions.erase(begin, end);
        auto result = ConfigClient.FetchConfig(CommonAppOptions.GrpcSslSettings, CommonAppOptions.SeedNodes, Env, Logger,
            hostOptions, CommonAppOptions.InterconnectPort);
        if (!result || !result->IsSuccess()) {
            throw TInitializationException("YDBE-10020")
                << (result
                    ? DescribeFetchConfigFailure("from seed nodes for static node", *result)
                    : TString("Failed to fetch config from seed nodes for static node"));
        }

        if (const auto& config = result->GetMainYamlConfig()) {
            mainYamlConfigString = *config;
        } else {
            throw TInitializationException("YDBE-10021")
                << "No main YAML config has been provided from seed nodes for static node";
        }

        storageYamlConfigString = result->GetStorageYamlConfig();

        if (result->IsTransient()) {
            // we do not want to save transient configs into filesystem
            return;
        }

        const fs::path configDirPath(AppConfig.GetConfigDirPath().c_str());

        auto saveConfig = [&](const TString& config, const TString& configName) {
            try {
                fs::path tempPath = configDirPath / (TStringBuilder() << configName << "."
                    << Sprintf("%08" PRIx32, RandomNumber<ui32>())).c_str();
                *std::make_unique<TFileOutput>(tempPath) << config;
                if (Chmod(tempPath.string().c_str(), S_IRUSR | S_IRGRP | S_IROTH) != 0) {
                    NFs::Remove(tempPath.string());
                    return false;
                }

                fs::path configPath = configDirPath / configName.c_str();
                if (!NFs::Rename(tempPath.string(), configPath.string())) {
                    NFs::Remove(tempPath.string());
                    return false;
                }

                return true;
            } catch (const std::exception& e) {
                return false;
            }
        };

        const bool mainError = !saveConfig(mainYamlConfigString, CONFIG_NAME);
        const bool storageError = storageYamlConfigString && !saveConfig(*storageYamlConfigString, STORAGE_CONFIG_NAME);

        if (mainError || storageError) {
            TStringBuilder errorMsg;
            errorMsg << "Failed to save configs: ";
            if (mainError) {
                errorMsg << "main config";
            }
            if (storageError) {
                if (mainError) {
                    errorMsg << ", ";
                }
                errorMsg << "storage config";
            }
            throw TInitializationException("YDBE-10022") << errorMsg;
        } else if (storageYamlConfigString) {
            Logger.Out() << "Initialized main and storage configs in " << configDirPath << "/"
                << CONFIG_NAME << " and " << STORAGE_CONFIG_NAME << Endl;
        } else {
            Logger.Out() << "Initialized config in " << configDirPath << "/" << CONFIG_NAME << Endl;
        }
    }

    void ApplyActualDynConfigFromYaml(const NKikimrConfig::TAppConfig& yamlConfig, const NKikimrConfig::TAppConfig& regularConfig) {
        InitDebug.YamlConfig.CopyFrom(yamlConfig);
        auto appConfig = GetActualDynConfig(yamlConfig, regularConfig, ConfigUpdateTracer);
        Logger.Out() << "Successfully applied dynamic config from "
            << (yamlConfig.GetYamlConfigEnabled() ? "YAML" : "Console protobuf") << Endl;
        ApplyConfigForNode(appConfig);
    }

    void InitConfigFromSeedNodesDynamic() {
        if (CommonAppOptions.SeedNodes.empty()) {
            throw TInitializationException("YDBE-10023") << "No seed nodes provided";
        }

        auto cfgResult = ConfigClient.FetchConfig(CommonAppOptions.GrpcSslSettings, CommonAppOptions.SeedNodes, Env, Logger, {}, 0);
        if (!cfgResult || !cfgResult->IsSuccess()) {
            Logger.Out() << (cfgResult
                ? DescribeFetchConfigFailure("from seed nodes", *cfgResult)
                : TString("Failed to fetch config from seed nodes")) << Endl;
            return;
        }

        const std::optional<TString>& mainYaml = cfgResult->GetMainYamlConfig();
        if (!mainYaml) {
            Logger.Out() << "No main config received from seed nodes" << Endl;
            return;
        }

        const TString& sourceAddress = cfgResult->GetSourceAddress();
        NKikimrConfig::TAppConfig yamlConfig;
        NYamlConfig::ResolveAndParseYamlConfig(*mainYaml, {}, Labels, yamlConfig);

        yamlConfig.SetYamlConfigEnabled(true);
        Labels["config_source"] = "seed_nodes";
        AddLabelToAppConfig("config_source", Labels["config_source"]);

        if (sourceAddress) {
            Labels["config_source_address"] = sourceAddress;
            AddLabelToAppConfig("config_source_address", Labels["config_source_address"]);
        }

        InitDebug.YamlConfig.CopyFrom(yamlConfig);
        UpdateConfigUpdateTracer(ConfigUpdateTracer);

        Logger.Out() << "Successfully applied dynamic config from seed nodes" << Endl;
        ApplyConfigForNode(yamlConfig);
    }

    void ValidateCertPaths() const {
        auto ensureFileExists = [](const TString& path, TStringBuf optName) {
            if (path.empty()) {
                return;
            }
            TFsPath fspath(path);
            TFileStat filestat;
            if (!fspath.Stat(filestat) || !filestat.IsFile()) {
                throw TMisuseException() << "File passed to --" << optName << " does not exist: " << path;
            }
        };

        ensureFileExists(CommonAppOptions.PathToInterconnectCertFile, "cert/ic-cert");
        ensureFileExists(CommonAppOptions.PathToInterconnectPrivateKeyFile, "key/ic-key");
        ensureFileExists(CommonAppOptions.PathToInterconnectCaFile, "ca/ic-ca");
        ensureFileExists(CommonAppOptions.GrpcSslSettings.PathToGrpcCertFile, "grpc-cert");
        ensureFileExists(CommonAppOptions.GrpcSslSettings.PathToGrpcPrivateKeyFile, "grpc-key");
        ensureFileExists(CommonAppOptions.GrpcSslSettings.PathToGrpcCaFile, "grpc-ca");
        ensureFileExists(CommonAppOptions.MonitoringCertificateFile, "mon-cert");
        ensureFileExists(CommonAppOptions.MonitoringPrivateKeyFile, "mon-key");
    }
};

std::unique_ptr<IInitialConfigurator> MakeDefaultInitialConfigurator(
        NConfig::IErrorCollector& errorCollector,
        NConfig::IProtoConfigFileProvider& protoConfigFileProvider,
        NConfig::IConfigUpdateTracer& configUpdateTracer,
        NConfig::IMemLogInitializer& memLogInit,
        NConfig::INodeBrokerClient& nodeBrokerClient,
        NConfig::IDynConfigClient& dynConfigClient,
        NConfig::IConfigClient& configClient,
        NConfig::IEnv& env);

} // namespace NKikimr::NConfig
