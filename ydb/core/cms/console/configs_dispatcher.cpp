#include "configs_dispatcher.h"
#include "config_helpers.h"
#include "console_configs_subscriber.h"
#include "console.h"
#include "http.h"
#include "util.h"

#include <ydb/core/base/counters.h>
#include <ydb/core/blobstorage/base/blobstorage_events.h>
#include <ydb/core/cms/console/util/config_index.h>
#include <ydb/core/mind/tenant_pool.h>
#include <ydb/core/mon/mon.h>
#include <ydb/core/path_aliasing/path_normalizer.h>
#include <ydb/core/config/init/init.h>
#include <ydb/core/config/init/mock.h>

#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/core/interconnect.h>
#include <ydb/library/actors/core/mon.h>
#include <ydb/library/actors/interconnect/interconnect.h>
#include <ydb/library/protobuf_printer/security_json_printer.h>
#include <ydb/library/protobuf_printer/security_printer.h>
#include <ydb/library/yaml_config/util.h>
#include <ydb/library/yaml_config/yaml_config.h>
#include <ydb/library/yaml_config/yaml_config_helpers.h>

#include <library/cpp/json/json_reader.h>
#include <library/cpp/json/json_writer.h>
#include <library/cpp/protobuf/json/proto2json.h>
#include <library/cpp/protobuf/json/util.h>

#include <google/protobuf/util/message_differencer.h>

#include <util/generic/algorithm.h>
#include <util/generic/bitmap.h>
#include <util/generic/ptr.h>
#include <util/string/join.h>
#include <util/string/subst.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::CONFIGS_DISPATCHER

namespace NKikimr::NConsole {

using namespace NConfig;

const THashSet<ui32> DYNAMIC_KINDS({
    (ui32)NKikimrConsole::TConfigItem::ActorSystemConfigItem,
    (ui32)NKikimrConsole::TConfigItem::BootstrapConfigItem,
    (ui32)NKikimrConsole::TConfigItem::CmsConfigItem,
    (ui32)NKikimrConsole::TConfigItem::CompactionConfigItem,
    (ui32)NKikimrConsole::TConfigItem::ConfigsDispatcherConfigItem,
    (ui32)NKikimrConsole::TConfigItem::FeatureFlagsItem,
    (ui32)NKikimrConsole::TConfigItem::HiveConfigItem,
    (ui32)NKikimrConsole::TConfigItem::ImmediateControlsConfigItem,
    (ui32)NKikimrConsole::TConfigItem::InterconnectConfigItem,
    (ui32)NKikimrConsole::TConfigItem::LogConfigItem,
    (ui32)NKikimrConsole::TConfigItem::MonitoringConfigItem,
    (ui32)NKikimrConsole::TConfigItem::NameserviceConfigItem,
    (ui32)NKikimrConsole::TConfigItem::NetClassifierDistributableConfigItem,
    (ui32)NKikimrConsole::TConfigItem::NodeBrokerConfigItem,
    (ui32)NKikimrConsole::TConfigItem::QueryServiceConfigItem,
    (ui32)NKikimrConsole::TConfigItem::SchemeShardConfigItem,
    (ui32)NKikimrConsole::TConfigItem::SharedCacheConfigItem,
    (ui32)NKikimrConsole::TConfigItem::TableProfilesConfigItem,
    (ui32)NKikimrConsole::TConfigItem::TableServiceConfigItem,
    (ui32)NKikimrConsole::TConfigItem::TenantPoolConfigItem,
    (ui32)NKikimrConsole::TConfigItem::TenantSlotBrokerConfigItem,
    (ui32)NKikimrConsole::TConfigItem::AllowEditYamlInUiItem,
    (ui32)NKikimrConsole::TConfigItem::BackgroundCleaningConfigItem,
    (ui32)NKikimrConsole::TConfigItem::TracingConfigItem,
    (ui32)NKikimrConsole::TConfigItem::BlobStorageConfigItem,
    (ui32)NKikimrConsole::TConfigItem::MetadataCacheConfigItem,
    (ui32)NKikimrConsole::TConfigItem::MemoryControllerConfigItem,
    (ui32)NKikimrConsole::TConfigItem::HealthCheckConfigItem,
    (ui32)NKikimrConsole::TConfigItem::WorkloadManagerConfigItem,
    (ui32)NKikimrConsole::TConfigItem::BlockstoreConfigItem,
    (ui32)NKikimrConsole::TConfigItem::StatisticsConfigItem,
    (ui32)NKikimrConsole::TConfigItem::TliConfigItem,
    (ui32)NKikimrConsole::TConfigItem::PrivateDatabaseConfigItem,
    (ui32)NKikimrConsole::TConfigItem::ColumnShardConfigItem,
    (ui32)NKikimrConsole::TConfigItem::UdfStoreConfigItem,
    (ui32)NKikimrConsole::TConfigItem::CompositeConveyorConfigItem,
    (ui32)NKikimrConsole::TConfigItem::ResourcePathPrefixMappingItem,
});

const THashSet<ui32> NON_YAML_KINDS({
    (ui32)NKikimrConsole::TConfigItem::NameserviceConfigItem,
    (ui32)NKikimrConsole::TConfigItem::NetClassifierDistributableConfigItem,
});

class TConfigsDispatcher : public TActorBootstrapped<TConfigsDispatcher> {
private:
    using TBase = TActorBootstrapped<TConfigsDispatcher>;

    struct TConfig {
        NKikimrConfig::TConfigVersion Version;
        NKikimrConfig::TAppConfig Config;
    };

    struct TYamlVersion {
        ui64 Version;
        TMap<ui64, ui64> VolatileVersions;
    };

    /**
     * Structure to describe configs subscription shared by multiple
     * dispatcher subscribers.
     */
    struct TSubscription : public TThrRefBase {
        using TPtr = TIntrusivePtr<TSubscription>;

        TDynBitMap Kinds;
        THashMap<TActorId, ui64> Subscribers;

        // Set to true for all yaml kinds.
        // Some 'legacy' kinds, which is usually managed by some automation e.g. NetClassifierDistributableConfigItem
        // Left this field false and consume old console configs
        bool Yaml = false;

        // Set to true if there were no config update notifications
        // Last config which was delivered to all subscribers.
        TConfig CurrentConfig;
        bool HideCurrentConfig = false;
        bool HidePendingConfig = false;

        // If any yaml config delivered to all subscribers and acknowleged by them
        // This field is set to version from this yaml config
        std::optional<TYamlVersion> YamlVersion;

        // Config update which is currently delivered to subscribers.
        THolder<TEvConsole::TEvConfigNotificationRequest> UpdateInProcess = nullptr;
        NKikimrConfig::TConfigVersion UpdateInProcessConfigVersion;
        ui64 UpdateInProcessCookie;
        std::optional<TYamlVersion> UpdateInProcessYamlVersion;

        // Subscribers who didn't respond yet to the latest config update.
        THashSet<TActorId> SubscribersToUpdate;

    };

    /**
     * Structure to describe subscribers. Subscriber can have multiple
     * subscriptions but we allow only single subscription per external
     * client. The only client who can have multiple subscriptions is
     * dispatcher itself.
     */
    struct TSubscriber : public TThrRefBase {
        using TPtr = TIntrusivePtr<TSubscriber>;

        TActorId Subscriber;
        THashSet<TSubscription::TPtr> Subscriptions;
        NKikimrConfig::TConfigVersion CurrentConfigVersion;
    };

public:
    static constexpr NKikimrServices::TActivity::EType ActorActivityType()
    {
        return NKikimrServices::TActivity::CONFIGS_DISPATCHER_ACTOR;
    }

    TConfigsDispatcher(const TConfigsDispatcherInitInfo& initInfo);

    void Bootstrap();

    void EnqueueEvent(TAutoPtr<IEventHandle> &ev);
    void ProcessEnqueuedEvents();

    void SendUpdateToSubscriber(TSubscription::TPtr subscription, TActorId subscriber);

    TSubscription::TPtr FindSubscription(const TActorId &subscriber);
    TSubscription::TPtr FindSubscription(const TDynBitMap &kinds);

    TSubscriber::TPtr FindSubscriber(TActorId aid);

    // Publish the current YAML config versions, using zero for disabled or unknown versions.
    void UpdateYamlConfigVersionMetrics();

    void UpdateYamlVersion(const TSubscription::TPtr &kinds) const;

    struct TCheckKindsResult {
        bool HasYamlKinds = false;
        bool HasNonYamlKinds = false;
    };

    TCheckKindsResult CheckKinds(const TVector<ui32>& kinds, const char* errorContext) const;

    NKikimrConfig::TAppConfig ParseYamlProtoConfig();

    TDynBitMap FilterKinds(const TDynBitMap& in);

    bool HideConfigDetails() const;
    void UpdateCandidateStartupConfig(TEvConsole::TEvConfigSubscriptionNotification::TPtr &ev);

    struct TParsedOpaqueConfig {
        // Raw YAML section text used for cheap equality between updates.
        // !empty() (empty strings aka "section present but empty" treated as absent config and not stored)
        TString RawYaml;
        // May be null in the cache (parser produced nothing), but null
        // never placed into an outgoing event — see PopulateWithOpaqueConfigs.
        std::shared_ptr<const ::google::protobuf::Message> Parsed;
    };

    THashMap<ui32, TParsedOpaqueConfig> ParseOpaqueConfigs() const;

    void PopulateWithOpaqueConfigs(TEvConsole::TEvConfigNotificationRequest& ev, const TDynBitMap& kinds) const;

    void Handle(NMon::TEvHttpInfo::TPtr &ev);
    void Handle(TEvInterconnect::TEvNodesInfo::TPtr &ev);
    void Handle(TEvConsole::TEvConfigSubscriptionNotification::TPtr &ev);
    void Handle(TEvConsole::TEvConfigSubscriptionError::TPtr &ev);
    void Handle(TEvConsole::TEvConfigNotificationResponse::TPtr &ev);
    void Handle(TEvConfigsDispatcher::TEvGetConfigRequest::TPtr &ev);
    void Handle(TEvConfigsDispatcher::TEvSetConfigSubscriptionRequest::TPtr &ev);
    void Handle(TEvConfigsDispatcher::TEvRemoveConfigSubscriptionRequest::TPtr &ev);
    void Handle(TEvConsole::TEvConfigNotificationRequest::TPtr &ev);
    void Handle(TEvConsole::TEvGetNodeLabelsRequest::TPtr &ev);
    void Handle(TEvConsole::TEvFetchStartupConfigRequest::TPtr &ev);
    void Handle(TEvConsole::TEvGetNodeConfigurationVersionRequest::TPtr &ev);
    void Handle(TEvConfigsDispatcher::TEvGetStateRequest::TPtr &ev);
    void Handle(TEvConfigsDispatcher::TEvGetStorageYamlRequest::TPtr &ev);
    void Handle(TEvNodeWardenStorageConfig::TPtr &ev);

    void ReplyMonJson(TActorId mailbox);

    EConfigSource DetermineConfigSource() const {
        if (auto it = Labels.find("config_source"); it != Labels.end()) {
            if (it->second == "seed_nodes") {
                return EConfigSource::SeedNodes;
            }
        }
        return EConfigSource::DynamicConfig;
    }

    void UpdateConfigurationVersion(TString version) {
        ConfigurationVersion = std::move(version);
        const bool isV1 = *ConfigurationVersion == "v1";
        *ConfigurationV1 = isV1 ? 1 : 0;
        *ConfigurationV2 = isV1 ? 0 : 1;
    }

    TConfigsDispatcherState GetState() const {
        TConfigsDispatcherState state;

        auto configSource = DetermineConfigSource();
        state.ConfigSource = configSource;

        if (auto it = Labels.find("config_source"); it != Labels.end()) {
            state.ConfigSourceLabel = it->second;
        }

        state.ConfigurationVersion = ConfigurationVersion.value_or("unknown");

        state.HasStorageYaml = !StartupStorageYaml.empty();
        state.StorageYamlSize = StartupStorageYaml.size();
        state.YamlConfigEnabled = YamlConfigEnabled;
        state.SubscriptionsCount = SubscriptionsByKinds.size();
        state.LastReplayUsedSeedNodesPath = LastReplayUsedSeedNodesPath;
        state.LastReplayUsedDynamicConfigPath = LastReplayUsedDynamicConfigPath;
        state.Labels = Labels;

        return state;
    }

    STATEFN(StateInit)
    {
        TRACE_EVENT(NKikimrServices::CONFIGS_DISPATCHER);
        switch (ev->GetTypeRewrite()) {
            // Monitoring page
            hFuncTraced(NMon::TEvHttpInfo, Handle);
            hFuncTraced(TEvInterconnect::TEvNodesInfo, Handle);
            // Updates from console
            hFuncTraced(TEvConsole::TEvConfigSubscriptionNotification, Handle);
            hFuncTraced(TEvConsole::TEvConfigSubscriptionError, Handle);
            // Events from clients
            hFuncTraced(TEvConfigsDispatcher::TEvGetConfigRequest, Handle);
            hFuncTraced(TEvConfigsDispatcher::TEvSetConfigSubscriptionRequest, Handle);
            hFuncTraced(TEvConfigsDispatcher::TEvRemoveConfigSubscriptionRequest, Handle);
            hFuncTraced(TEvConfigsDispatcher::TEvGetStateRequest, Handle);
            hFuncTraced(TEvConfigsDispatcher::TEvGetStorageYamlRequest, Handle);
            // Resolve
            hFunc(TEvConsole::TEvGetNodeLabelsRequest, Handle);
            hFunc(TEvConsole::TEvFetchStartupConfigRequest, Handle);
            hFunc(TEvNodeWardenStorageConfig, Handle);
        default:
            EnqueueEvent(ev);
            break;
        }
    }

    STATEFN(StateWork)
    {
        TRACE_EVENT(NKikimrServices::CONFIGS_DISPATCHER);
        switch (ev->GetTypeRewrite()) {
            // Monitoring page
            hFuncTraced(NMon::TEvHttpInfo, Handle);
            hFuncTraced(TEvInterconnect::TEvNodesInfo, Handle);
            // Updates from console
            hFuncTraced(TEvConsole::TEvConfigSubscriptionNotification, Handle);
            hFuncTraced(TEvConsole::TEvConfigSubscriptionError, Handle);
            // Events from clients
            hFuncTraced(TEvConfigsDispatcher::TEvGetConfigRequest, Handle);
            hFuncTraced(TEvConfigsDispatcher::TEvSetConfigSubscriptionRequest, Handle);
            hFuncTraced(TEvConfigsDispatcher::TEvRemoveConfigSubscriptionRequest, Handle);
            hFuncTraced(TEvConsole::TEvConfigNotificationResponse, Handle);
            IgnoreFunc(TEvConfigsDispatcher::TEvSetConfigSubscriptionResponse);
            hFuncTraced(TEvConfigsDispatcher::TEvGetStateRequest, Handle);
            hFuncTraced(TEvConfigsDispatcher::TEvGetStorageYamlRequest, Handle);
            // Resolve
            hFunc(TEvConsole::TEvGetNodeLabelsRequest, Handle);
            hFunc(TEvConsole::TEvFetchStartupConfigRequest, Handle);
            hFunc(TEvNodeWardenStorageConfig, Handle);
            // Ignore these console requests until we get rid of persistent subscriptions-related code
            IgnoreFunc(TEvConsole::TEvAddConfigSubscriptionResponse);
            IgnoreFunc(TEvConsole::TEvGetNodeConfigResponse);
            // Pretend we got this
            hFuncTraced(TEvConsole::TEvConfigNotificationRequest, Handle);
            hFuncTraced(TEvConsole::TEvGetNodeConfigurationVersionRequest, Handle);
        default:
            break;
        }
    }


private:
    const TMap<TString, TString> Labels;
    const std::variant<std::monostate, TDenyList, TAllowList> ItemsServeRules;
    const NKikimrConfig::TAppConfig BaseConfig;
    NKikimrConfig::TAppConfig CurrentConfig;
    TString PathAliasesConfig;
    std::shared_ptr<const NPathAliasing::TPathNormalizer> PathNormalizer;
    const TString StartupConfigYaml;
    const TString StartupStorageYaml;
    NKikimrConfig::TAppConfig CandidateStartupConfig;
    bool StartupConfigProcessError = false;
    bool StartupConfigProcessDiff = false;
    TString StartupConfigInfo;
    ::NMonitoring::TDynamicCounters::TCounterPtr StartupConfigChanged;
    ::NMonitoring::TDynamicCounters::TCounterPtr ConfigurationV1;
    ::NMonitoring::TDynamicCounters::TCounterPtr ConfigurationV2;
    // Main YAML version, or zero when YAML is disabled or the version is unknown; initialized during bootstrap.
    ::NMonitoring::TDynamicCounters::TCounterPtr MainYamlConfigVersion;
    // Database YAML version, or zero when YAML is disabled or the version is unknown; initialized during bootstrap.
    ::NMonitoring::TDynamicCounters::TCounterPtr DatabaseYamlConfigVersion;
    const std::optional<TDebugInfo> DebugInfo;
    std::shared_ptr<NConfig::TRecordedInitialConfiguratorDeps> RecordedInitialConfiguratorDeps;
    std::vector<TString> Args;
    ui64 NextRequestCookie;
    TVector<TActorId> HttpRequests;
    TActorId CommonSubscriptionClient;
    TDeque<TAutoPtr<IEventHandle>> EventsQueue;

    // Observability: Track which replay path was used
    bool LastReplayUsedSeedNodesPath = false;
    bool LastReplayUsedDynamicConfigPath = false;

    THashMap<TActorId, TSubscription::TPtr> SubscriptionsBySubscriber;
    THashMap<TDynBitMap, TSubscription::TPtr> SubscriptionsByKinds;
    THashMap<TActorId, TSubscriber::TPtr> Subscribers;

    TString MainYamlConfig;
    TMap<ui64, TString> VolatileYamlConfigs;
    TMap<ui64, size_t> VolatileYamlConfigHashes;
    std::optional<TString> DatabaseYamlConfig;
    TString ResolvedYamlConfig;
    TString ResolvedJsonConfig;
    bool HideResolvedConfig = false;
    const bool HideStartupConfig;
    NKikimrConfig::TAppConfig YamlProtoConfig;
    bool YamlConfigEnabled = false;
    // Unknown/deprecated fields detected in the resolved config (recomputed on each change).
    NKikimrConsole::TYamlConfigUnknownFields ResolvedConfigUnknownFields;
    std::optional<TString> ConfigurationVersion;

    // Per-kind parsers for opaque config sections, injected by a client that
    // reuses the dispatcher. The dispatcher has no schema for these sections; it
    // just calls the parser and attaches the result to the node-local notification.
    THashMap<ui32, TOpaqueConfigParser> OpaqueConfigParsers;

    // Parsed opaque-config view, refreshed on every console notification.
    // Used to detect opaque-only changes and to populate outgoing subscriber
    // notifications without re-parsing per subscriber.
    THashMap<ui32, TParsedOpaqueConfig> CurrentOpaqueConfigs;
};

TConfigsDispatcher::TConfigsDispatcher(const TConfigsDispatcherInitInfo& initInfo)
        : Labels(initInfo.Labels)
        , ItemsServeRules(initInfo.ItemsServeRules)
        , BaseConfig(initInfo.InitialConfig)
        , CurrentConfig(initInfo.InitialConfig)
        , PathAliasesConfig(initInfo.InitialConfig.GetResourcePathPrefixMapping().SerializeAsString())
        , StartupConfigYaml(initInfo.StartupConfigYaml)
        , StartupStorageYaml(initInfo.StartupStorageYaml)
        , CandidateStartupConfig(initInfo.InitialConfig)
        , DebugInfo(initInfo.DebugInfo)
        , RecordedInitialConfiguratorDeps(std::move(initInfo.RecordedInitialConfiguratorDeps))
        , Args(initInfo.Args)
        , NextRequestCookie(Now().GetValue())
        , HideStartupConfig((DebugInfo && DebugInfo->HideFetchedConfig) || NYaml::ConfigHasUnsafeReferences(StartupConfigYaml)
            || NYaml::ConfigHasUnsafeReferences(StartupStorageYaml)
            || NYaml::ConfigHasUnsafeReferences(BaseConfig.GetClusterYamlConfig()))
        , OpaqueConfigParsers(initInfo.OpaqueConfigParsers)
{}

void TConfigsDispatcher::Bootstrap()
{
    YDB_LOG_DEBUG("TConfigsDispatcher Bootstrap");

    PathNormalizer = AppData()->GetPathNormalizer();
    NActors::TMon *mon = AppData()->Mon;
    if (mon) {
        mon->UpdatePathNormalizer(PathNormalizer);
        NMonitoring::TIndexMonPage *actorsMonPage = mon->RegisterIndexPage("actors", "Actors");
        mon->RegisterActorPage(actorsMonPage, "configs_dispatcher", "Configs Dispatcher", false, TActivationContext::ActorSystem(), SelfId());
    }
    TIntrusivePtr<NMonitoring::TDynamicCounters> rootCounters = AppData()->Counters;
    TIntrusivePtr<NMonitoring::TDynamicCounters> authCounters = GetServiceCounters(rootCounters, "config");
    NMonitoring::TDynamicCounterPtr counters = authCounters->GetSubgroup("subsystem", "configs_dispatcher");
    StartupConfigChanged = counters->GetCounter("StartupConfigChanged", true);
    ConfigurationV1 = counters->GetCounter("ConfigurationV1", false);
    ConfigurationV2 = counters->GetCounter("ConfigurationV2", false);
    MainYamlConfigVersion = counters->GetCounter("MainYamlConfigVersion", false);
    DatabaseYamlConfigVersion = counters->GetCounter("DatabaseYamlConfigVersion", false);
    *MainYamlConfigVersion = 0;
    *DatabaseYamlConfigVersion = 0;

    Send(MakeBlobStorageNodeWardenID(SelfId().NodeId()), new TEvNodeWardenQueryStorageConfig(true));

    auto commonClient = CreateConfigsSubscriber(
        SelfId(),
        TVector<ui32>(DYNAMIC_KINDS.begin(), DYNAMIC_KINDS.end()),
        CurrentConfig,
        0,
        true,
        1,
        {},
        {},
        TNodeInfo{
            .Tenant = Labels.contains("tenant") ? Labels.at("tenant") : TString(""),
            .NodeType = Labels.contains("node_type") ? Labels.at("node_type") : TString(""),
        });
    CommonSubscriptionClient = RegisterWithSameMailbox(commonClient);

    Become(&TThis::StateInit);
}

void TConfigsDispatcher::EnqueueEvent(TAutoPtr<IEventHandle> &ev)
{
    YDB_LOG_DEBUG("Enqueue event",
        {"type", ev->GetTypeRewrite()});
    EventsQueue.push_back(ev);
}

void TConfigsDispatcher::ProcessEnqueuedEvents()
{
    while (!EventsQueue.empty()) {
        TAutoPtr<IEventHandle> &ev = EventsQueue.front();
        YDB_LOG_DEBUG("Dequeue event",
            {"type", ev->GetTypeRewrite()});
        TlsActivationContext->Send(ev.Release());
        EventsQueue.pop_front();
    }
}

void TConfigsDispatcher::SendUpdateToSubscriber(TSubscription::TPtr subscription, TActorId subscriber)
{
    Y_ABORT_UNLESS(subscription->UpdateInProcess);

    subscription->SubscribersToUpdate.insert(subscriber);

    auto notification = MakeHolder<TEvConsole::TEvConfigNotificationRequest>();
    notification->Record.CopyFrom(subscription->UpdateInProcess->Record);
    // Parsed once when UpdateInProcess was built; share the (read-only) result.
    notification->OpaqueConfigs = subscription->UpdateInProcess->OpaqueConfigs;
    notification->PathNormalizer = subscription->UpdateInProcess->PathNormalizer;

    YDB_LOG_TRACE("Send TEvConsole::TEvConfigNotificationRequest",
        {"subscriber", subscriber},
        {"kinds", KindsToString(subscription->Kinds)});

    Send(subscriber, notification.Release(), 0, subscription->UpdateInProcessCookie);
}

TConfigsDispatcher::TSubscription::TPtr TConfigsDispatcher::FindSubscription(const TDynBitMap &kinds)
{
    if (auto it = SubscriptionsByKinds.find(kinds); it != SubscriptionsByKinds.end())
        return it->second;

    return nullptr;
}

TConfigsDispatcher::TSubscription::TPtr TConfigsDispatcher::FindSubscription(const TActorId &id)
{
    if (auto it = SubscriptionsBySubscriber.find(id); it != SubscriptionsBySubscriber.end())
        return it->second;

    return nullptr;
}

TConfigsDispatcher::TSubscriber::TPtr TConfigsDispatcher::FindSubscriber(TActorId aid)
{
    if (auto it = Subscribers.find(aid); it != Subscribers.end())
        return it->second;

    return nullptr;
}

static NJson::TJsonValue UnknownFieldsToJsonArray(const NKikimrConsole::TYamlConfigUnknownFields& fields) {
    NProtobufJson::TProto2JsonConfig cfg;
    cfg.SetFieldNameMode(NProtobufJson::TProto2JsonConfig::FieldNameSnakeCaseDense);

    NJson::TJsonValue array(NJson::JSON_ARRAY);
    for (const auto& f : fields.GetFields()) {
        NJson::TJsonValue item;
        NProtobufJson::Proto2Json(f, item, cfg);
        array.AppendValue(std::move(item));
    }
    return array;
}

NKikimrConfig::TAppConfig TConfigsDispatcher::ParseYamlProtoConfig()
{
    NKikimrConfig::TAppConfig newYamlProtoConfig = {};

    ResolvedConfigUnknownFields.Clear();

    try {
        auto unknownFieldsCollector = MakeSimpleShared<NYamlConfig::TBasicUnknownFieldsCollector>();

        NYamlConfig::ResolveAndParseYamlConfig(
            MainYamlConfig,
            VolatileYamlConfigs,
            Labels,
            newYamlProtoConfig,
            DatabaseYamlConfig,
            &ResolvedYamlConfig,
            &ResolvedJsonConfig,
            unknownFieldsCollector);

        const auto& deprecatedPaths = NKikimrConfig::TAppConfig::GetReservedChildrenPaths();
        for (const auto& [path, info] : unknownFieldsCollector->GetUnknownKeys()) {
            auto *f = ResolvedConfigUnknownFields.AddFields();
            f->SetPath(path);
            f->SetName(info.first);
            f->SetProto(info.second);
            f->SetDeprecated(deprecatedPaths.contains(path));
        }
    } catch (const yexception& ex) {
        // Never deliver a partially-parsed config; fail loudly instead.
        // Check the source documents because resolving aliases can copy credentials into other fields.
        const auto canUseError = [&ex](const TString& config) {
            return NYaml::CanReportConfigError(config, &ex);
        };
        const bool includeError = canUseError(MainYamlConfig)
            && (!DatabaseYamlConfig || canUseError(*DatabaseYamlConfig))
            && AllOf(VolatileYamlConfigs, [&](const auto& entry) { return canUseError(entry.second); });
        Y_ABORT("Failed to parse resolved YAML config into proto: %s", includeError ? ex.what() : "details omitted");
    }

    return newYamlProtoConfig;
}

void TConfigsDispatcher::Handle(NMon::TEvHttpInfo::TPtr &ev)
{
    if (auto it = ev->Get()->Request.GetHeaders().FindHeader("Content-Type"); it && it->Value() == "application/json") {
        ReplyMonJson(ev->Sender);
        return;
    }

    if (HttpRequests.empty())
        Send(GetNameserviceActorId(), new TEvInterconnect::TEvListNodes);

    HttpRequests.push_back(ev->Sender);
}

bool TConfigsDispatcher::HideConfigDetails() const {
    // A subscription can still hold the previous config until its last subscriber acknowledges it.
    return HideStartupConfig || HideResolvedConfig || AnyOf(SubscriptionsByKinds, [](const auto& entry) {
        const auto& sub = *entry.second;
        return sub.HideCurrentConfig || (sub.UpdateInProcess && sub.HidePendingConfig);
    });
}

void TConfigsDispatcher::ReplyMonJson(TActorId mailbox) {
    TStringStream str;
    str << NMonitoring::HTTPOKJSON;

    NJson::TJsonValue response;
    response.SetType(NJson::EJsonValueType::JSON_MAP);

    auto& labels = response["labels"];
    labels.SetType(NJson::EJsonValueType::JSON_ARRAY);
    for (auto &[key, value] : Labels) {
        NJson::TJsonValue label;
        label.SetType(NJson::EJsonValueType::JSON_MAP);
        label.InsertValue("name", key);
        label.InsertValue("value", value);
        labels.AppendValue(std::move(label));
    }

    auto state = GetState();
    if (auto it = Labels.find("config_source"); it != Labels.end()) {
        response.InsertValue("config_source", it->second);
    }
    response.InsertValue("configuration_version", state.ConfigurationVersion);
    response.InsertValue("has_storage_yaml", state.HasStorageYaml);
    if (state.HasStorageYaml) {
        response.InsertValue("storage_yaml_size", static_cast<i64>(state.StorageYamlSize));
    }
    response.InsertValue("last_replay_seed_nodes", state.LastReplayUsedSeedNodesPath);
    response.InsertValue("last_replay_dynamic_config", state.LastReplayUsedDynamicConfigPath);

    if (HideConfigDetails()) {
        response.InsertValue("yaml_config", NYaml::RedactedConfig);
        response.InsertValue("resolved_json_config", "[REDACTED]");
    } else {
        response.InsertValue("yaml_config", NYaml::ConfigTextForDiagnostics(MainYamlConfig));
        response.InsertValue("resolved_json_config", NJson::ReadJsonFastTree(NYaml::ConfigTextForDiagnostics(ResolvedJsonConfig), true));

        response.InsertValue("unknown_fields", UnknownFieldsToJsonArray(ResolvedConfigUnknownFields));
        response.InsertValue("current_json_config", NJson::ReadJsonFastTree(SecureProto2JsonString(CurrentConfig, NYamlConfig::GetProto2JsonConfig()), true));
        if (DebugInfo) {
            response.InsertValue("initial_json_config", NJson::ReadJsonFastTree(SecureProto2JsonString(DebugInfo->StaticConfig, NYamlConfig::GetProto2JsonConfig()), true));
            response.InsertValue("initial_cms_json_config", NJson::ReadJsonFastTree(SecureProto2JsonString(DebugInfo->OldDynConfig, NYamlConfig::GetProto2JsonConfig()), true));
            response.InsertValue("initial_cms_yaml_json_config", NJson::ReadJsonFastTree(SecureProto2JsonString(DebugInfo->NewDynConfig, NYamlConfig::GetProto2JsonConfig()), true));
        }
    }

    NJson::WriteJson(&str, &response, {});

    Send(mailbox, new NMon::TEvHttpInfoRes(str.Str(), 0, NMon::IEvHttpInfoRes::EContentType::Custom));
}

void TConfigsDispatcher::Handle(TEvConsole::TEvConfigNotificationRequest::TPtr &ev)
{
    const auto &rec = ev->Get()->Record;
    auto resp = MakeHolder<TEvConsole::TEvConfigNotificationResponse>(rec);

    YDB_LOG_TRACE("Send",
        {"ev", resp->Record.ShortDebugString()});

    Send(ev->Sender, resp.Release(), 0, ev->Cookie);
}


TDynBitMap TConfigsDispatcher::FilterKinds(const TDynBitMap& in) {
    TDynBitMap out;

    if (const auto* denyList = std::get_if<TDenyList>(&ItemsServeRules)) {
        Y_FOR_EACH_BIT(kind, in) {
            if (!denyList->Items.contains(kind)) {
                out.Set(kind);
            }
        }
    } else if (const auto* allowList = std::get_if<TAllowList>(&ItemsServeRules)) {
        Y_FOR_EACH_BIT(kind, in) {
            if (allowList->Items.contains(kind)) {
                out.Set(kind);
            }
        }
    } else {
        out = in;
    }

    return out;
}

void TConfigsDispatcher::Handle(TEvInterconnect::TEvNodesInfo::TPtr &ev)
{
    Y_UNUSED(ev);
    TStringStream str;
    str << NMonitoring::HTTPOKHTML;
    if (HideConfigDetails()) {
        str << "<p>Configuration details are redacted.</p>";
        for (auto actor : HttpRequests) {
            Send(actor, new NMon::TEvHttpInfoRes(str.Str(), 0, NMon::IEvHttpInfoRes::EContentType::Custom));
        }
        HttpRequests.clear();
        return;
    }
    HTML(str) {
        HEAD() {
            str << "<link rel='stylesheet' href='../cms/ext/bootstrap.min.css'>" << Endl
                << "<script language='javascript' type='text/javascript' src='../cms/ext/jquery.min.js'></script>" << Endl
                << "<script language='javascript' type='text/javascript' src='../cms/ext/bootstrap.bundle.min.js'></script>" << Endl
                << "<script language='javascript' type='text/javascript'>" << Endl
                << "var nodeNames = [";

            for (auto &node: ev->Get()->Nodes) {
                str << "{'nodeName':'" << node.Host << "'}, ";
            }

            str << "];" << Endl;

            // path/name/proto come from user-uploaded YAML keys, so emitting them raw into a JS
            // string literal would allow breaking out of the string or injecting script. JSON
            // encoding escapes that; we additionally escape "</" so a value cannot terminate the
            // surrounding <script> block prematurely.
            {
                NJson::TJsonValue unknownFieldsJson = UnknownFieldsToJsonArray(ResolvedConfigUnknownFields);
                TStringStream unknownFieldsStream;
                NJson::WriteJson(&unknownFieldsStream, &unknownFieldsJson, {});
                TString unknownFieldsStr = unknownFieldsStream.Str();
                SubstGlobal(unknownFieldsStr, "</", "<\\/");
                str << "var unknownFields = " << unknownFieldsStr << ";" << Endl;
            }

            str << "</script>" << Endl
                << "<script src='../cms/ext/fuse.min.js'></script>" << Endl
                << "<script src='../cms/common.js'></script>" << Endl
                << "<script src='../cms/ext/fuzzycomplete.min.js'></script>" << Endl
                << "<link rel='stylesheet' href='../cms/ext/fuzzycomplete.min.css'>" << Endl
                << "<link rel='stylesheet' href='../cms/cms.css'>" << Endl
                << "<script data-main='../cms/configs_dispatcher_main' src='../cms/ext/require.min.js'></script>" << Endl;

        }
        NHttp::OutputStyles(str);

        DIV() {
            OL_CLASS("breadcrumb") {
                LI_CLASS("breadcrumb-item") {
                    str << "<a href='..' id='host-ref'>YDB Developer UI</a>" << Endl;
                }
                LI_CLASS("breadcrumb-item") {
                    str << "<a href='.'>Actors</a>" << Endl;
                }
                LI_CLASS("breadcrumb-item active") {
                    str << "Configs Dispatcher" << Endl;
                }
            }
        }

        DIV_CLASS("container") {
            DIV_CLASS("navbar navbar-expand-lg navbar-light bg-light") {
                str << "<style>.navbar { z-index: 1030; position: relative; }</style>" << Endl;
                DIV_CLASS("navbar-collapse") {
                    UL_CLASS("navbar-nav mr-auto") {
                        LI_CLASS("nav-item") {
                            str << "<a class='nav-link' href=\"../cms?#page=yaml-config\">Console</a>" << Endl;
                        }
                    }
                    FORM_CLASS("form-inline my-2 my-lg-0") {
                        str << "<input type='text' id='nodePicker' class='form-control mr-sm-2' name='nodes' placeholder='Nodes...'>" << Endl;
                        str << "<a type='button' class='btn btn-primary my-2 my-sm-0' id='nodesGo'>Go</a>" << Endl;
                    }
                }
            }

            DIV_CLASS("alert alert-info") {
                str << "<style>.alert-info { position: relative; z-index: 1020; }</style>" << Endl;
                str << "<strong>Configuration version: </strong>";
                str << ConfigurationVersion.value_or("unknown");
            }

            DIV_CLASS("tab-left") {
                COLLAPSED_REF_CONTENT("node-labels", "Node labels") {
                    PRE() {
                        for (auto &[key, value] : Labels) {
                            str << key << " = " << value << Endl;
                        }
                    }
                }
                str << "<br />" << Endl;
                COLLAPSED_REF_CONTENT("effective-config", "Effective config") {
                    str << "<div class=\"alert alert-primary tab-left\" role=\"alert\">" << Endl;
                    str << "It is assumed that all config items marked dynamic are consumed by corresponding components at runtime." << Endl;
                    str << "<br />" << Endl;
                    str << "If any component is unable to update some config at runtime check \"Effective startup config\" below to see actual config for this component." << Endl;
                    str << "<br />" << Endl;
                    str << "Coloring: \"<font color=\"red\">config not set</font>\","
                        << " \"<font color=\"green\">config set in dynamic config</font>\", \"<font color=\"#007bff\">config set in static config</font>\"" << Endl;
                    str << "</div>" << Endl;
                    NHttp::OutputRichConfigHTML(str, BaseConfig, YamlProtoConfig, CurrentConfig, DYNAMIC_KINDS, NON_YAML_KINDS, YamlConfigEnabled);
                }
                str << "<br />" << Endl;
                COLLAPSED_REF_CONTENT("effective-startup-config", "Effective startup config") {
                    str << "<div class=\"alert alert-primary tab-left\" role=\"alert\">" << Endl;
                    str << "Some of these configs may be overwritten by dynamic ones." << Endl;
                    str << "</div>" << Endl;
                    NHttp::OutputConfigHTML(str, BaseConfig);
                }
                str << "<br />" << Endl;
                COLLAPSED_REF_CONTENT("effective-dynamic-config", "Effective dynamic config") {
                    str << "<div class=\"alert alert-primary tab-left\" role=\"alert\">" << Endl;
                    str << "Some subscribers may get static configs if they exist even if dynamic one of corresponding kind is not present." << Endl;
                    str << "</div>" << Endl;
                    NKikimrConfig::TAppConfig trunc;
                    if (YamlConfigEnabled) {
                        ReplaceConfigItems(YamlProtoConfig, trunc, FilterKinds(KindsToBitMap(DYNAMIC_KINDS)), BaseConfig);
                        ReplaceConfigItems(CurrentConfig, trunc, FilterKinds(KindsToBitMap(NON_YAML_KINDS)), trunc, false);
                    } else {
                        ReplaceConfigItems(CurrentConfig, trunc, FilterKinds(KindsToBitMap(DYNAMIC_KINDS)), BaseConfig);
                    }
                    NHttp::OutputConfigHTML(str, trunc);
                }
                str << "<br />" << Endl;
                COLLAPSED_REF_CONTENT("debug-info", "Debug info") {
                    DIV_CLASS("tab-left") {
                        COLLAPSED_REF_CONTENT("args", "Startup process args") {
                            PRE() {
                                for (auto& arg : Args) {
                                    str << "\"" << arg << "\" ";
                                }
                            }
                        }
                        str << "<br />" << Endl;
                        COLLAPSED_REF_CONTENT("candidate-startup-config", "Candidate startup config") {
                            str << "<div class=\"alert alert-primary tab-left\" role=\"alert\">" << Endl;
                            if (StartupConfigProcessError) {
                                str << "<b>Error: </b>" << Endl;
                                PRE() {
                                    str << StartupConfigInfo;
                                }
                            } else if (StartupConfigProcessDiff) {
                                if (StartupConfigInfo.empty()) {
                                    google::protobuf::util::MessageDifferencer diff;
                                    diff.ReportDifferencesToString(&StartupConfigInfo);
                                    diff.Compare(NYaml::AppConfigForDiagnostics(BaseConfig), NYaml::AppConfigForDiagnostics(CandidateStartupConfig));
                                    if (StartupConfigInfo.empty()) {
                                        StartupConfigInfo = "Redacted config values differ.";
                                    }
                                }
                                str << "<b>Configs are different: </b>" << Endl;
                                PRE() {
                                    str << StartupConfigInfo;
                                }
                            } else {
                                str << "<b>Configs are same.</b>" << Endl;
                            }
                            str << "</div>" << Endl;
                            NHttp::OutputConfigHTML(str, CandidateStartupConfig);
                        }
                        str << "<br />" << Endl;
                        COLLAPSED_REF_CONTENT("effective-config-debug-info", "Effective config debug info") {
                            NHttp::OutputConfigDebugInfoHTML(
                                str,
                                BaseConfig,
                                YamlProtoConfig,
                                CurrentConfig,
                                {DebugInfo ? DebugInfo->InitInfo : THashMap<ui32, TConfigItemInfo>{}},
                                DYNAMIC_KINDS,
                                NON_YAML_KINDS,
                                YamlConfigEnabled);
                        }
                        str << "<br />" << Endl;
                        COLLAPSED_REF_CONTENT("state", "State") {
                            PRE() {
                                str << "SelfId: " << SelfId() << Endl;
                                auto s = CurrentStateFunc();
                                str << "State: " << ( s == &TThis::StateWork      ? "StateWork"
                                                    : s == &TThis::StateInit      ? "StateInit"
                                                                                  : "Unknown" ) << Endl;
                                str << "YamlConfigEnabled: " << YamlConfigEnabled << Endl;

                                str << Endl << "=== Configuration Source ===" << Endl;
                                auto state = GetState();
                                str << state.ToDebugString() << Endl;
                                if (LastReplayUsedSeedNodesPath) {
                                    str << "Last Replay Path: Seed Nodes (ConfigClient)" << Endl;
                                } else if (LastReplayUsedDynamicConfigPath) {
                                    str << "Last Replay Path: Dynamic Config (DynConfigClient)" << Endl;
                                } else {
                                    str << "Last Replay Path: Not yet executed" << Endl;
                                }
                                str << Endl;

                                str << "Subscriptions: " << Endl;
                                for (auto &[kinds, subscription] : SubscriptionsByKinds) {
                                    str << "- Kinds: " << KindsToString(kinds) << Endl
                                        << "  Subscription: " << Endl
                                        << "    Yaml: " << subscription->Yaml << Endl
                                        << "    Subscribers: " << Endl;
                                    for (auto &[id, updates] : subscription->Subscribers) {
                                        str << "    - Actor: " << id << Endl;
                                        str << "      UpdatesSent: " << updates << Endl;
                                    }
                                    if (subscription->YamlVersion) {
                                        str << "    YamlVersion: " << subscription->YamlVersion->Version << ".[";
                                        bool first = true;
                                        for (auto &[id, hash] : subscription->YamlVersion->VolatileVersions) {
                                            str << (first ? "" : ",") << id << "." << hash;
                                            first = false;
                                        }
                                        str << "]" << Endl;
                                    } else {
                                        str << "    CurrentConfigId: " << subscription->CurrentConfig.Version.ShortDebugString() << Endl;
                                    }
                                    str << "    CurrentConfig: " << SecureDebugString(subscription->CurrentConfig.Config) << Endl;
                                    if (subscription->UpdateInProcess) {
                                        str << "    UpdateInProcess: " << SecureDebugString(subscription->UpdateInProcess->Record) << Endl
                                            << "    SubscribersToUpdate:";
                                        for (auto &id : subscription->SubscribersToUpdate) {
                                            str << " " << id;
                                        }
                                        str << Endl;
                                        str << "    UpdateInProcessConfigVersion: " << subscription->UpdateInProcessConfigVersion.ShortDebugString() << Endl
                                            << "    UpdateInProcessCookie: " << subscription->UpdateInProcessCookie << Endl;
                                        if (subscription->UpdateInProcessYamlVersion) {
                                            str << "    UpdateInProcessYamlVersion: " << subscription->UpdateInProcessYamlVersion->Version << Endl;
                                        }
                                    }
                                }
                                str << "Subscribers:" << Endl;
                                for (auto &[subscriber, _] : SubscriptionsBySubscriber) {
                                    str << "- " << subscriber << Endl;
                                }
                            }
                        }
                        str << "<br />" << Endl;
                        COLLAPSED_REF_CONTENT("yaml-config", "YAML config") {
                            DIV() {
                                TAG(TH5) {
                                    str << "Persistent Config" << Endl;
                                }
                                TAG_CLASS_STYLE(TDiv, "configs-dispatcher", "padding: 0 12px;") {
                                    TAG_ATTRS(TDiv, {{"class", "yaml-sticky-btn-wrap fold-yaml-config yaml-btn-3"}, {"id", "fold-yaml-config"}, {"title", "fold"}}) {
                                        DIV_CLASS("yaml-sticky-btn") { }
                                    }
                                    TAG_ATTRS(TDiv, {{"class", "yaml-sticky-btn-wrap unfold-yaml-config yaml-btn-2"}, {"id", "unfold-yaml-config"}, {"title", "unfold"}}) {
                                        DIV_CLASS("yaml-sticky-btn") { }
                                    }
                                    TAG_ATTRS(TDiv, {{"class", "yaml-sticky-btn-wrap copy-yaml-config yaml-btn-1"}, {"id", "copy-yaml-config"}, {"title", "copy"}}) {
                                        DIV_CLASS("yaml-sticky-btn") { }
                                    }
                                    TAG_ATTRS(TDiv, {{"id", "yaml-config-item"}, {"name", "yaml-config-itemm"}}) {
                                        str << NYaml::ConfigTextForDiagnostics(MainYamlConfig);
                                    }
                                }
                                str << "<hr/>" << Endl;
                                TAG(TH5) {
                                    str << "Database Config" << Endl;
                                }
                                TAG_CLASS_STYLE(TDiv, "configs-dispatcher", "padding: 0 12px;") {
                                    TAG_ATTRS(TDiv, {{"class", "yaml-sticky-btn-wrap fold-yaml-config yaml-btn-3"}, {"title", "fold"}}) {
                                        DIV_CLASS("yaml-sticky-btn") { }
                                    }
                                    TAG_ATTRS(TDiv, {{"class", "yaml-sticky-btn-wrap unfold-yaml-config yaml-btn-2"}, {"title", "unfold"}}) {
                                        DIV_CLASS("yaml-sticky-btn") { }
                                    }
                                    TAG_ATTRS(TDiv, {{"class", "yaml-sticky-btn-wrap copy-yaml-config yaml-btn-1"}, {"title", "copy"}}) {
                                        DIV_CLASS("yaml-sticky-btn") { }
                                    }
                                    DIV_CLASS("yaml-config-item") {
                                        if (DatabaseYamlConfig) {
                                            str << NYaml::ConfigTextForDiagnostics(*DatabaseYamlConfig);
                                        }
                                    }
                                }
                                str << "<hr/>" << Endl;
                                for (auto &[id, config] : VolatileYamlConfigs) {
                                    DIV() {
                                        TAG(TH5) {
                                            str << "Volatile Config Id: " << id << Endl;
                                        }
                                        TAG_CLASS_STYLE(TDiv, "configs-dispatcher", "padding: 0 12px;") {
                                            TAG_ATTRS(TDiv, {{"class", "yaml-sticky-btn-wrap fold-yaml-config yaml-btn-3"}, {"title", "fold"}}) {
                                                DIV_CLASS("yaml-sticky-btn") { }
                                            }
                                            TAG_ATTRS(TDiv, {{"class", "yaml-sticky-btn-wrap unfold-yaml-config yaml-btn-2"}, {"title", "unfold"}}) {
                                                DIV_CLASS("yaml-sticky-btn") { }
                                            }
                                            TAG_ATTRS(TDiv, {{"class", "yaml-sticky-btn-wrap copy-yaml-config yaml-btn-1"}, {"title", "copy"}}) {
                                                DIV_CLASS("yaml-sticky-btn") { }
                                            }
                                            DIV_CLASS("yaml-config-item") {
                                                str << NYaml::ConfigTextForDiagnostics(config);
                                            }
                                        }
                                    }
                                }
                            }
                        }
                        str << "<br />" << Endl;
                        COLLAPSED_REF_CONTENT("storage-yaml-config", "Storage YAML Config (Seed Nodes)") {
                            if (!StartupStorageYaml.empty()) {
                                DIV() {
                                    TAG(TH5) {
                                        str << "Startup Storage Config (from seed nodes)" << Endl;
                                    }
                                    TAG_CLASS_STYLE(TDiv, "configs-dispatcher", "padding: 0 12px;") {
                                        TAG_ATTRS(TDiv, {{"class", "yaml-sticky-btn-wrap fold-yaml-config yaml-btn-3"}, {"title", "fold"}}) {
                                            DIV_CLASS("yaml-sticky-btn") { }
                                        }
                                        TAG_ATTRS(TDiv, {{"class", "yaml-sticky-btn-wrap unfold-yaml-config yaml-btn-2"}, {"title", "unfold"}}) {
                                            DIV_CLASS("yaml-sticky-btn") { }
                                        }
                                        TAG_ATTRS(TDiv, {{"class", "yaml-sticky-btn-wrap copy-yaml-config yaml-btn-1"}, {"title", "copy"}}) {
                                            DIV_CLASS("yaml-sticky-btn") { }
                                        }
                                        DIV_CLASS("yaml-config-item") {
                                            str << NYaml::ConfigTextForDiagnostics(StartupStorageYaml);
                                        }
                                    }
                                }
                            } else {
                                str << "<div class=\"alert alert-info\" role=\"alert\">" << Endl;
                                str << "No storage config available. This is normal for non-seed-nodes initialization." << Endl;
                                str << "</div>" << Endl;
                            }
                        }
                        str << "<br />" << Endl;
                        COLLAPSED_REF_CONTENT("resolved-unknown-fields", "Unknown fields") {
                            TAG_ATTRS(TDiv, {{"id", "resolved-unknown-fields-list"}, {"class", "unknown-fields-list"}}) { }
                        }
                        str << "<br />" << Endl;
                        COLLAPSED_REF_CONTENT("resolved-yaml-config", "Resolved YAML config") {
                            TAG_CLASS_STYLE(TDiv, "configs-dispatcher", "padding: 0 12px;") {
                                TAG_ATTRS(TDiv, {{"class", "yaml-sticky-btn-wrap fold-yaml-config yaml-btn-3"}, {"id", "fold-resolved-yaml-config"}, {"title", "fold"}}) {
                                    DIV_CLASS("yaml-sticky-btn") { }
                                }
                                TAG_ATTRS(TDiv, {{"class", "yaml-sticky-btn-wrap unfold-yaml-config yaml-btn-2"}, {"id", "unfold-resolved-yaml-config"}, {"title", "unfold"}}) {
                                    DIV_CLASS("yaml-sticky-btn") { }
                                }
                                TAG_ATTRS(TDiv, {{"class", "yaml-sticky-btn-wrap copy-yaml-config yaml-btn-1"}, {"id", "copy-resolved-yaml-config"}, {"title", "copy"}}) {
                                    DIV_CLASS("yaml-sticky-btn") { }
                                }
                                TAG_ATTRS(TDiv, {{"id", "resolved-yaml-config-item"}, {"name", "resolved-yaml-config-itemm"}}) {
                                    str << NYaml::ConfigTextForDiagnostics(ResolvedYamlConfig);
                                }
                            }
                        }
                        str << "<br />" << Endl;
                        COLLAPSED_REF_CONTENT("resolved-json-config", "Resolved JSON config") {
                            PRE() {
                                str << NYaml::ConfigTextForDiagnostics(ResolvedJsonConfig) << Endl;
                            }
                        }
                        str << "<br />" << Endl;
                        COLLAPSED_REF_CONTENT("yaml-proto-config", "YAML proto config") {
                            NHttp::OutputConfigHTML(str, YamlProtoConfig);
                        }
                        str << "<br />" << Endl;
                        COLLAPSED_REF_CONTENT("current-config", "Current config") {
                            NHttp::OutputConfigHTML(str, CurrentConfig);
                        }
                        str << "<br />" << Endl;
                        COLLAPSED_REF_CONTENT("initial-config", "Initial config") {
                            NHttp::OutputConfigHTML(str, BaseConfig);
                        }
                        if  (DebugInfo) {
                            str << "<br />" << Endl;
                            COLLAPSED_REF_CONTENT("initial-cms-config", "Initial CMS config") {
                                NHttp::OutputConfigHTML(str, DebugInfo->OldDynConfig);
                            }
                            str << "<br />" << Endl;
                            COLLAPSED_REF_CONTENT("initial-cms-yaml-config", "Initial CMS YAML config") {
                                NHttp::OutputConfigHTML(str, DebugInfo->NewDynConfig);
                            }
                        }
                    }
                }
            }
        }
    }

    for (auto &actor : HttpRequests) {
        Send(actor, new NMon::TEvHttpInfoRes(str.Str(), 0, NMon::IEvHttpInfoRes::EContentType::Custom));
    }

    HttpRequests.clear();
}

class TConfigurationResult
    : public IConfigurationResult
    , public IStorageConfigResult
{
public:
    bool IsSuccess() const override {
        return true;
    }

    bool IsTransportError() const override {
        return false;
    }

    const TString& GetEndpoint() const override {
        return Endpoint;
    }

    const TString& GetPrimaryIssueMessage() const override {
        return PrimaryIssueMessage;
    }

    const TString& GetIssuesText() const override {
        return IssuesText;
    }

    const NKikimrConfig::TAppConfig& GetConfig() const override {
        return Config;
    }

    TMap<ui64, TString> GetVolatileYamlConfigs() const override {
        return VolatileYamlConfigs;
    }

    bool HasDatabaseYamlConfig() const override {
        return !DatabaseYamlConfig.empty();
    }

    const TString& GetDatabaseYamlConfig() const override {
        return DatabaseYamlConfig;
    }

    const std::optional<TString>& GetStorageYamlConfig() const override {
        return StorageYamlConfig;
    }

    const TString& GetSourceAddress() const override {
        return SourceAddress;
    }

    const std::optional<TString>& GetMainYamlConfig() const override {
        return MainYamlConfig;
    }

    bool IsTransient() const override {
        return false;
    }

    NKikimrConfig::TAppConfig Config;
    std::optional<TString> MainYamlConfig;
    TMap<ui64, TString> VolatileYamlConfigs;
    TString DatabaseYamlConfig;
    std::optional<TString> StorageYamlConfig;
    TString SourceAddress;
    TString Endpoint;
    TString PrimaryIssueMessage;
    TString IssuesText;
};

void TConfigsDispatcher::UpdateCandidateStartupConfig(TEvConsole::TEvConfigSubscriptionNotification::TPtr &ev)
try {
    if (!RecordedInitialConfiguratorDeps) {
        CandidateStartupConfig = {};
        StartupConfigProcessError = true;
        StartupConfigProcessDiff = false;
        StartupConfigInfo = "Startup params not recorded. Corresponding functionality won't work.";
        *StartupConfigChanged = 0;
        return;
    }

    auto &rec = ev->Get()->Record;

    auto configs = std::make_shared<TConfigurationResult>();
    configs->Config = rec.GetRawConsoleConfig();
    configs->MainYamlConfig = rec.GetMainYamlConfig();
    if (rec.HasDatabaseYamlConfig()) {
        configs->DatabaseYamlConfig = rec.GetDatabaseYamlConfig();
    }
    // TODO volatile

    auto configSource = DetermineConfigSource();

    LastReplayUsedSeedNodesPath = false;
    LastReplayUsedDynamicConfigPath = false;

    switch (configSource) {
        case EConfigSource::SeedNodes:
            if (StartupStorageYaml) {
                configs->StorageYamlConfig = StartupStorageYaml;
            }
            {
                auto configClient = std::make_unique<TConfigClientMock>();
                configClient->SavedResult = configs;
                RecordedInitialConfiguratorDeps->ConfigClient = std::move(configClient);
            }
            LastReplayUsedSeedNodesPath = true;
            break;

        case EConfigSource::DynamicConfig:
        case EConfigSource::Unknown:
            {
                auto dcClient = std::make_unique<TDynConfigClientMock>();
                dcClient->SavedResult = configs;
                RecordedInitialConfiguratorDeps->DynConfigClient = std::move(dcClient);
            }
            LastReplayUsedDynamicConfigPath = true;
            break;
    }

    // Trace only this replay. Reusing the tracer accumulates update history
    // (including source file names) for the lifetime of the dispatcher.
    RecordedInitialConfiguratorDeps->ConfigUpdateTracer = MakeDefaultConfigUpdateTracer();
    auto deps = RecordedInitialConfiguratorDeps->GetDeps();
    NConfig::TInitialConfigurator initCfg(deps);

    std::vector<const char*> argv;

    for (const auto& arg : Args) {
        argv.push_back(arg.data());
    }

    NLastGetopt::TOpts opts;
    initCfg.RegisterCliOptions(opts);
    deps.ProtoConfigFileProvider.RegisterCliOptions(opts);

    NLastGetopt::TOptsParseResultException parseResult(&opts, argv.size(), argv.data());

    initCfg.ValidateOptions(opts, parseResult);
    initCfg.Parse(parseResult.GetFreeArgs(), nullptr);

    NKikimrConfig::TAppConfig appConfig;
    ui32 nodeId;
    TKikimrScopeId scopeId;
    TString tenantName;
    TBasicKikimrServicesMask servicesMask;
    bool tinyMode;
    TString clusterName;
    NConfig::TConfigsDispatcherInitInfo configsDispatcherInitInfo;

    initCfg.Apply(
        appConfig,
        nodeId,
        scopeId,
        tenantName,
        servicesMask,
        tinyMode,
        clusterName,
        configsDispatcherInitInfo);

    Y_UNUSED(tinyMode);

    CandidateStartupConfig = appConfig;
    StartupConfigProcessError = false;
    StartupConfigInfo.clear();
    StartupConfigProcessDiff = !google::protobuf::util::MessageDifferencer::Equals(BaseConfig, CandidateStartupConfig);
    *StartupConfigChanged = StartupConfigProcessDiff ? 1 : 0;
}
catch (...) {
    CandidateStartupConfig = {};
    StartupConfigProcessError = true;
    StartupConfigProcessDiff = false;
    StartupConfigInfo = "Got exception while processing candidate config.";
    *StartupConfigChanged = 1;
}

THashMap<ui32, TConfigsDispatcher::TParsedOpaqueConfig> TConfigsDispatcher::ParseOpaqueConfigs() const
{
    THashMap<ui32, TParsedOpaqueConfig> result;
    if (!YamlConfigEnabled || OpaqueConfigParsers.empty() || ResolvedYamlConfig.empty()) {
        return result;
    }

    try {
        // The opaque carrier proto is empty by design — its content lives in the
        // resolved YAML. Pull each kind's section out and pass it to the end-node
        // parser that owns the real schema.

        NFyaml::TDocument yamlDoc = NFyaml::TDocument::Parse(ResolvedYamlConfig);

        // ResolvedYamlConfig is the emitted 'config:' sub-tree (see
        // NYamlConfig::Resolve) — its root IS the config content.
        auto configSection = yamlDoc.Root();
        if (configSection.Empty() || configSection.Type() != NFyaml::ENodeType::Mapping) {
            return result;
        }

        auto configMap = configSection.Map();
        const auto* desc = NKikimrConfig::TAppConfig::descriptor();

        for (const auto& [kind, parser] : OpaqueConfigParsers) {

            const auto* field = desc->FindFieldByNumber(kind);
            if (!field) {
                continue;
            }

            TString name = field->name();
            NProtobufJson::ToSnakeCaseDense(&name);
            if (!configMap.Has(name)) {
                continue;   // section absent — no config
            }

            TStringStream sectionStream;
            sectionStream << configMap.at(name);
            TString sectionYaml = sectionStream.Str();

            TParsedOpaqueConfig entry;
            entry.RawYaml = std::move(sectionYaml);
            try {
                entry.Parsed = parser(entry.RawYaml);
                result.emplace(kind, std::move(entry));
            }
            catch (const std::exception& e) {
                YDB_LOG_ERROR("Error parsing opaque config",
                    {"kind", kind},
                    {"name", name},
                    {"error", e.what()});
            }
            catch (...) {
                YDB_LOG_ERROR("Error parsing opaque config",
                    {"kind", kind},
                    {"name", name},
                    {"error", "unknown exception"});
            }
        }
    } catch (const std::exception& e) {
        YDB_LOG_ERROR("Error parsing resolved YAML config",
            {"error", e.what()});
    }
    return result;
}

void TConfigsDispatcher::PopulateWithOpaqueConfigs(
    TEvConsole::TEvConfigNotificationRequest& ev,
    const TDynBitMap& kinds) const
{
    Y_FOR_EACH_BIT(kind, kinds) {
        auto it = CurrentOpaqueConfigs.find(kind);
        if (it == CurrentOpaqueConfigs.end() || !it->second.Parsed) {
            continue;   // absent OR empty/reset — never emit a null payload
        }
        ev.OpaqueConfigs[kind] = it->second.Parsed;
    }
}

void TConfigsDispatcher::Handle(TEvConsole::TEvConfigSubscriptionNotification::TPtr &ev)
{
    auto &rec = ev->Get()->Record;

    UpdateCandidateStartupConfig(ev);

    CurrentConfig = rec.GetConfig();

    auto newYamlConfig = rec.GetMainYamlConfig();

    bool isYamlChanged = newYamlConfig != MainYamlConfig;

    if (rec.HasDatabaseYamlConfig() && rec.GetDatabaseYamlConfig() != DatabaseYamlConfig.value_or("")) {
        DatabaseYamlConfig = rec.GetDatabaseYamlConfig();
        isYamlChanged = true;
    }

    if (rec.VolatileConfigsSize() != VolatileYamlConfigs.size()) {
        isYamlChanged = true;
    }

    for (auto &volatileConfig : rec.GetVolatileConfigs()) {
        if (auto it = VolatileYamlConfigHashes.find(volatileConfig.GetId());
            it == VolatileYamlConfigHashes.end() || it->second != THash<TString>()(volatileConfig.GetConfig())) {
            isYamlChanged = true;
        }
    }

    if (isYamlChanged) {
        MainYamlConfig = newYamlConfig;
        VolatileYamlConfigs.clear();
        VolatileYamlConfigHashes.clear();
        for (auto &volatileConfig : rec.GetVolatileConfigs()) {
            VolatileYamlConfigs[volatileConfig.GetId()] = volatileConfig.GetConfig();
            VolatileYamlConfigHashes[volatileConfig.GetId()] = THash<TString>()(volatileConfig.GetConfig());
        }
    }

    NKikimrConfig::TAppConfig newYamlProtoConfig = {};

    bool yamlConfigTurnedOff = false;

    if (isYamlChanged) {
        HideResolvedConfig = NYaml::ConfigHasUnsafeReferences(MainYamlConfig, DatabaseYamlConfig, VolatileYamlConfigs);
        if (MainYamlConfig.empty()) {
            ResolvedJsonConfig.clear();
            ResolvedYamlConfig.clear();
        }
    }

    if (!MainYamlConfig.empty() && isYamlChanged) {
        newYamlProtoConfig = ParseYamlProtoConfig();
        bool wasYamlConfigEnabled = YamlConfigEnabled;
        YamlConfigEnabled = newYamlProtoConfig.HasYamlConfigEnabled() && newYamlProtoConfig.GetYamlConfigEnabled();
        yamlConfigTurnedOff = wasYamlConfigEnabled && !YamlConfigEnabled;
    } else if (MainYamlConfig.empty()) {
        bool wasYamlConfigEnabled = YamlConfigEnabled;
        YamlConfigEnabled = false;
        yamlConfigTurnedOff = wasYamlConfigEnabled && !YamlConfigEnabled;
    } else {
        newYamlProtoConfig = YamlProtoConfig;
    }

    AppData()->YamlConfigEnabled = YamlConfigEnabled;

    std::swap(YamlProtoConfig, newYamlProtoConfig);

    const auto aliasKinds = FilterKinds(KindsToBitMap(TVector<ui32>{
        NKikimrConsole::TConfigItem::ResourcePathPrefixMappingItem}));
    if (!aliasKinds.Empty()) {
        const auto& source = YamlConfigEnabled ? YamlProtoConfig : CurrentConfig;
        const auto& aliases = source.HasResourcePathPrefixMapping()
            ? source.GetResourcePathPrefixMapping() : BaseConfig.GetResourcePathPrefixMapping();
        const TString serialized = aliases.SerializeAsString();
        if (serialized != PathAliasesConfig) {
            try {
                PathNormalizer = aliases.RulesSize()
                    ? std::make_shared<NPathAliasing::TPathNormalizer>(aliases, AppData()->Counters) : nullptr;
                PathAliasesConfig = serialized;
                AppData()->SetPathNormalizer(PathNormalizer);
                if (AppData()->Mon) {
                    AppData()->Mon->UpdatePathNormalizer(PathNormalizer);
                }
            } catch (const yexception& e) {
                YDB_LOG_ERROR("Invalid path aliases configuration", {"error", e.what()});
            }
        }
    }

    THashSet<ui32> affectedKinds;
    for (const auto& kind : ev->Get()->Record.GetAffectedKinds()) {
        affectedKinds.insert(kind);
    }

    // Re-parse opaque configs from the resolved JSON and fold any add /
    // remove / mutation / empty<->non-empty transition into affectedKinds.
    // Opaque sections are invisible to AffectedKinds and to the proto diff,
    // so without this an opaque-only update never reaches subscribers.
    THashSet<ui32> affectedOpaqueKinds;
    if (isYamlChanged) {
        auto newOpaqueConfigs = ParseOpaqueConfigs();
        for (const auto& [kind, parsed] : newOpaqueConfigs) {
            auto it = CurrentOpaqueConfigs.find(kind);
            if (it == CurrentOpaqueConfigs.end() || it->second.RawYaml != parsed.RawYaml) {
                // config was added or changed
                affectedOpaqueKinds.insert(kind);
            }
        }
        for (const auto& [kind, _] : CurrentOpaqueConfigs) {
            if (!newOpaqueConfigs.contains(kind)) {
                // config was removed
                affectedOpaqueKinds.insert(kind);
            }
        }
        CurrentOpaqueConfigs = std::move(newOpaqueConfigs);
    }

    for (auto &[kinds, subscription] : SubscriptionsByKinds) {
        NKikimrConfig::TAppConfig trunc;

        bool hasAffectedKinds = false;

        if (subscription->Yaml && YamlConfigEnabled) {
            Y_FOR_EACH_BIT(kind, FilterKinds(kinds)) {
                if (affectedOpaqueKinds.contains(kind)) {
                    hasAffectedKinds = true;
                    break;
                }
            }
            if (!isYamlChanged && !yamlConfigTurnedOff && CurrentStateFunc() != &TThis::StateInit) {
                continue;
            }
            if (subscription->UpdateInProcess) {
                subscription->UpdateInProcess = nullptr;
                subscription->SubscribersToUpdate.clear();
            }
            ReplaceConfigItems(YamlProtoConfig, trunc, FilterKinds(subscription->Kinds), BaseConfig);
        } else {
            Y_FOR_EACH_BIT(kind, FilterKinds(kinds)) {
                if (affectedKinds.contains(kind) || affectedOpaqueKinds.contains(kind)) {
                    hasAffectedKinds = true;
                    break;
                }
            }
            // we try resend all configs if yaml config was turned off
            if (!hasAffectedKinds && !yamlConfigTurnedOff && CurrentStateFunc() != &TThis::StateInit) {
                continue;
            }

            if (subscription->UpdateInProcess) {
                subscription->UpdateInProcess = nullptr;
                subscription->SubscribersToUpdate.clear();
            }
            ReplaceConfigItems(ev->Get()->Record.GetConfig(), trunc, FilterKinds(kinds), BaseConfig);
        }

        if (hasAffectedKinds || !CompareConfigs(subscription->CurrentConfig.Config, trunc, FilterKinds(kinds)) || CurrentStateFunc() == &TThis::StateInit) {
            subscription->HidePendingConfig = HideResolvedConfig;
            subscription->UpdateInProcess = MakeHolder<TEvConsole::TEvConfigNotificationRequest>();
            subscription->UpdateInProcess->Record.MutableConfig()->CopyFrom(trunc);
            subscription->UpdateInProcess->Record.SetLocal(true);
            Y_FOR_EACH_BIT(kind, FilterKinds(kinds)) {
                subscription->UpdateInProcess->Record.AddItemKinds(kind);
            }
            PopulateWithOpaqueConfigs(*subscription->UpdateInProcess, FilterKinds(kinds));
            subscription->UpdateInProcess->PathNormalizer = PathNormalizer;
            subscription->UpdateInProcessCookie = ++NextRequestCookie;
            subscription->UpdateInProcessConfigVersion = FilterVersion(ev->Get()->Record.GetConfig().GetVersion(), FilterKinds(kinds));

            if (YamlConfigEnabled) {
                UpdateYamlVersion(subscription);
            } else {
                subscription->UpdateInProcessYamlVersion = std::nullopt;
            }

            for (auto &[subscriber, updates] : subscription->Subscribers) {
                auto k = kinds;
                YDB_LOG_TRACE("Sending",
                    {"kinds", KindsToString(k)});
                SendUpdateToSubscriber(subscription, subscriber);
                ++updates;
            }
        } else if (YamlConfigEnabled && subscription->Yaml) {
            UpdateYamlVersion(subscription);
        } else if (!YamlConfigEnabled) {
            subscription->YamlVersion = std::nullopt;
        }
    }

    if (isYamlChanged) {
        UpdateYamlConfigVersionMetrics();
    }

    if (CurrentStateFunc() == &TThis::StateInit) {
        YDB_LOG_DEBUG("Handle TEvConfigSubscriptionNotification: transitioning to StateWork");
        Become(&TThis::StateWork);
        ProcessEnqueuedEvents();
    }
    YDB_LOG_DEBUG("Handle TEvConfigSubscriptionNotification: exit");
}

// Publish versions from the current documents independently of subscriber acknowledgements.
// Keep unavailable versions at zero and isolate metadata errors from config delivery.
void TConfigsDispatcher::UpdateYamlConfigVersionMetrics()
{
    // Read each source independently so one unreadable version does not hide the other.
    ui64 mainVersion = 0;
    ui64 databaseVersion = 0;
    if (YamlConfigEnabled) {
        try {
            mainVersion = NYamlConfig::GetMainMetadata(MainYamlConfig).Version.value_or(0);
        } catch (const yexception& ex) {
            YDB_LOG_WARN("Failed to read main YAML config version",
                {"error", ex.what()},
            );
        }
        if (DatabaseYamlConfig) {
            try {
                databaseVersion = NYamlConfig::GetDatabaseMetadata(*DatabaseYamlConfig).Version.value_or(0);
            } catch (const yexception& ex) {
                YDB_LOG_WARN("Failed to read database YAML config version",
                    {"error", ex.what()},
                );
            }
        }
    }

    // Assign the completed values without a transient zero during successful updates.
    *MainYamlConfigVersion = mainVersion;
    *DatabaseYamlConfigVersion = databaseVersion;
}

void TConfigsDispatcher::UpdateYamlVersion(const TSubscription::TPtr &subscription) const
{
    TYamlVersion yamlVersion;
    yamlVersion.Version = NYamlConfig::GetVersion(MainYamlConfig);
    for (auto &[id, hash] : VolatileYamlConfigHashes) {
        yamlVersion.VolatileVersions[id] = hash;
    }
    subscription->UpdateInProcessYamlVersion = yamlVersion;
}

void TConfigsDispatcher::Handle(TEvConsole::TEvConfigSubscriptionError::TPtr &ev)
{
    // The only reason we can get this response is ambiguous domain
    // So it is okay to fail here
    Y_ABORT("Can't start Configs Dispatcher: %s",
            ev->Get()->Record.GetReason().c_str());
}

void TConfigsDispatcher::Handle(TEvConfigsDispatcher::TEvGetConfigRequest::TPtr &ev)
{
    auto resp = MakeHolder<TEvConfigsDispatcher::TEvGetConfigResponse>();

    auto [yamlKinds, _] = CheckKinds(
        ev->Get()->ConfigItemKinds,
        "TEvGetConfigRequest handler");

    auto trunc = std::make_shared<NKikimrConfig::TAppConfig>();
    auto kinds = KindsToBitMap(ev->Get()->ConfigItemKinds);
    if (YamlConfigEnabled && yamlKinds) {
        ReplaceConfigItems(YamlProtoConfig, *trunc, FilterKinds(kinds), BaseConfig);
    } else {
        ReplaceConfigItems(CurrentConfig, *trunc, FilterKinds(kinds), BaseConfig);
    }
    resp->Config = trunc;

    YDB_LOG_TRACE("Send",
        {"sender", ev->Sender},
        {"kinds", KindsToString(kinds)});

    Send(ev->Sender, std::move(resp), 0, ev->Cookie);
}

TConfigsDispatcher::TCheckKindsResult TConfigsDispatcher::CheckKinds(const TVector<ui32>& kinds, const char* errorContext) const {
    bool yamlKinds = false;
    bool nonYamlKinds = false;
    for (auto kind : kinds) {
        if (!DYNAMIC_KINDS.contains(kind)) {
            TStringStream sstr;
            sstr << static_cast<NKikimrConsole::TConfigItem::EKind>(kind);
            Y_ABORT("unexpected kind in %s: %s", errorContext, sstr.Str().data());
        }

        if (NON_YAML_KINDS.contains(kind)) {
            nonYamlKinds = true;
        } else {
            yamlKinds = true;
        }
    }

    if (yamlKinds && nonYamlKinds) {
        Y_ABORT("both yaml and non yaml kinds in %s", errorContext);
    }

    return {yamlKinds, nonYamlKinds};
}

void TConfigsDispatcher::Handle(TEvConfigsDispatcher::TEvSetConfigSubscriptionRequest::TPtr &ev)
{
    auto [yamlKinds, nonYamlKinds] = CheckKinds(
        ev->Get()->ConfigItemKinds,
        "SetConfigSubscriptionRequest handler");
    Y_UNUSED(nonYamlKinds);
    auto kinds = KindsToBitMap(ev->Get()->ConfigItemKinds);

    auto truncKinds = FilterKinds(kinds);
    if (truncKinds.Empty() && !kinds.Empty()) {
        return;
    }

    auto subscriberActor = ev->Get()->Subscriber ? ev->Get()->Subscriber : ev->Sender;

    auto subscription = FindSubscription(kinds);
    if (!subscription) {
        subscription = new TSubscription;
        subscription->Kinds = kinds;
        subscription->Yaml = yamlKinds;

        SubscriptionsByKinds.emplace(kinds, subscription);
    }
    auto [subscriberIt, _] = subscription->Subscribers.emplace(subscriberActor, 0);
    SubscriptionsBySubscriber.emplace(subscriberActor, subscription);

    auto subscriber = FindSubscriber(subscriberActor);
    if (!subscriber) {
        subscriber = new TSubscriber;
        subscriber->Subscriber = subscriberActor;
        Subscribers.emplace(subscriberActor, subscriber);
    }
    subscriber->Subscriptions.insert(subscription);

    // We don't care about versions and kinds here
    Send(ev->Sender, new TEvConfigsDispatcher::TEvSetConfigSubscriptionResponse);

    if (CurrentStateFunc() != &TThis::StateInit) {
        // first time we send even empty config
        if (!subscription->UpdateInProcess) {
            subscription->HidePendingConfig = HideResolvedConfig;
            subscription->UpdateInProcess = MakeHolder<TEvConsole::TEvConfigNotificationRequest>();
            NKikimrConfig::TAppConfig trunc;
            if (subscription->Yaml && YamlConfigEnabled) {
                ReplaceConfigItems(YamlProtoConfig, trunc, FilterKinds(kinds), BaseConfig);
            } else {
                ReplaceConfigItems(CurrentConfig, trunc, FilterKinds(kinds), BaseConfig);
            }
            subscription->UpdateInProcess->Record.MutableConfig()->CopyFrom(trunc);
            subscription->UpdateInProcess->Record.SetLocal(true);
            Y_FOR_EACH_BIT(kind, kinds) {
                subscription->UpdateInProcess->Record.AddItemKinds(kind);
            }
            PopulateWithOpaqueConfigs(*subscription->UpdateInProcess, FilterKinds(kinds));
            subscription->UpdateInProcess->PathNormalizer = PathNormalizer;
            subscription->UpdateInProcessCookie = ++NextRequestCookie;
            subscription->UpdateInProcessConfigVersion = FilterVersion(CurrentConfig.GetVersion(), kinds);
        }
        YDB_LOG_TRACE("Sending",
            {"kinds", KindsToString(kinds)});
        SendUpdateToSubscriber(subscription, subscriber->Subscriber);
        ++(subscriberIt->second);
    }
}

void TConfigsDispatcher::Handle(TEvConfigsDispatcher::TEvRemoveConfigSubscriptionRequest::TPtr &ev)
{
    auto subscriberActor = ev->Get()->Subscriber ? ev->Get()->Subscriber : ev->Sender;
    auto subscriber = FindSubscriber(subscriberActor);
    if (!subscriber) {
        return;
    }

    for (auto &subscription : subscriber->Subscriptions) {
        subscription->SubscribersToUpdate.erase(subscriberActor);
        if (subscription->SubscribersToUpdate.empty()) {
            if (subscription->UpdateInProcess) {
                subscription->CurrentConfig.Version = subscription->UpdateInProcessConfigVersion;
                subscription->HideCurrentConfig = subscription->HidePendingConfig;
                subscription->CurrentConfig.Config = subscription->UpdateInProcess->Record.GetConfig();
            }
            subscription->YamlVersion = subscription->UpdateInProcessYamlVersion;
            subscription->UpdateInProcessYamlVersion = std::nullopt;
            subscription->UpdateInProcess = nullptr;
        }

        subscription->Subscribers.erase(subscriberActor);
        if (subscription->Subscribers.empty()) {
            SubscriptionsByKinds.erase(subscription->Kinds);
        }
    }

    Subscribers.erase(subscriberActor);
    SubscriptionsBySubscriber.erase(subscriberActor);

    Send(ev->Sender, new TEvConfigsDispatcher::TEvRemoveConfigSubscriptionResponse);
}


void TConfigsDispatcher::Handle(TEvConsole::TEvConfigNotificationResponse::TPtr &ev)
{
    auto rec = ev->Get()->Record;
    auto subscription = FindSubscription(ev->Sender);

    // Probably subscription was cleared up due to tenant's change.
    if (!subscription) {
        YDB_LOG_ERROR("Got notification response for unknown subscription",
            {"sender", ev->Sender});
        return;
    }

    if (!subscription->UpdateInProcess) {
        YDB_LOG_DEBUG("Notification was ignored for subscription",
            {"sender", ev->Sender});
        return;
    }

    if (ev->Cookie != subscription->UpdateInProcessCookie) {
        YDB_LOG_ERROR("Notification cookie mismatch for subscription",
            {"sender", ev->Sender},
            {"cookie", ev->Cookie},
            {"updateInProcessCookie", subscription->UpdateInProcessCookie});
        // TODO fix clients
        return;
    }

    if (!subscription->SubscribersToUpdate.contains(ev->Sender)) {
        YDB_LOG_ERROR("Notification from unexpected subscriber for subscription",
            {"sender", ev->Sender});
        return;
    }

    Subscribers.at(ev->Sender)->CurrentConfigVersion = subscription->UpdateInProcessConfigVersion;

    // If all subscribers responded then send response to CMS.
    subscription->SubscribersToUpdate.erase(ev->Sender);

    if (subscription->SubscribersToUpdate.empty()) {
        subscription->HideCurrentConfig = subscription->HidePendingConfig;
        subscription->CurrentConfig.Config = subscription->UpdateInProcess->Record.GetConfig();
        subscription->CurrentConfig.Version = subscription->UpdateInProcessConfigVersion;
        subscription->YamlVersion = subscription->UpdateInProcessYamlVersion;
        subscription->UpdateInProcessYamlVersion = std::nullopt;
        subscription->UpdateInProcess = nullptr;
    }
}


void TConfigsDispatcher::Handle(TEvConsole::TEvGetNodeLabelsRequest::TPtr &ev) {
    auto Response = MakeHolder<TEvConsole::TEvGetNodeLabelsResponse>();

    for (const auto& [label, value] : Labels) {
        auto *labelSer = Response->Record.MutableResponse()->add_labels();
        labelSer->set_label(label);
        labelSer->set_value(value);
    }

    Send(ev->Sender, Response.Release());
}

void TConfigsDispatcher::Handle(TEvConsole::TEvFetchStartupConfigRequest::TPtr &ev) {
    auto Response = MakeHolder<TEvConsole::TEvFetchStartupConfigResponse>();

    auto* resp = Response->Record.MutableResponse();
    resp->set_config(StartupConfigYaml);

    Send(ev->Sender, Response.Release());
}

void TConfigsDispatcher::Handle(TEvNodeWardenStorageConfig::TPtr &ev) {
    UpdateConfigurationVersion(ev->Get()->SelfManagementEnabled ? "v2" : "v1");
}

void TConfigsDispatcher::Handle(TEvConsole::TEvGetNodeConfigurationVersionRequest::TPtr &ev) {
    const TString versionString = ConfigurationVersion.value_or("unknown");

    auto response = std::make_unique<TEvConsole::TEvGetNodeConfigurationVersionResponse>();
    response->Record.MutableStatus()->SetCode(Ydb::StatusIds::SUCCESS);
    response->Record.SetVersion(versionString);

    Send(ev->Sender, response.release());
}

void TConfigsDispatcher::Handle(TEvConfigsDispatcher::TEvGetStateRequest::TPtr &ev) {
    auto state = GetState();
    Send(ev->Sender, new TEvConfigsDispatcher::TEvGetStateResponse(std::move(state)));
}

void TConfigsDispatcher::Handle(TEvConfigsDispatcher::TEvGetStorageYamlRequest::TPtr &ev) {
    Send(ev->Sender, new TEvConfigsDispatcher::TEvGetStorageYamlResponse(StartupStorageYaml));
}

IActor *CreateConfigsDispatcher(const TConfigsDispatcherInitInfo& initInfo) {
    return new TConfigsDispatcher(initInfo);
}

} // namespace NKikimr::NConsole
