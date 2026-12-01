#include "console_configs_manager.h"

#include "configs_dispatcher.h"
#include "console_audit.h"
#include "console_configs_provider.h"
#include "console_tenants_manager.h"
#include "console_impl.h"
#include "http.h"

#include <ydb/core/cms/console/validators/registry.h>
#include <ydb/core/config/validation/validators.h>
#include <ydb/core/base/feature_flags.h>
#include <ydb/public/api/protos/draft/ydb_dynamic_config.pb.h>

#include <ydb/library/protobuf_printer/security_printer.h>
#include <ydb/library/yaml_config/yaml_config.h>
#include <ydb/library/yaml_config/yaml_config_helpers.h>
#include <yql/essentials/public/issue/protos/issue_severity.pb.h>

#include <util/generic/bitmap.h>
#include <util/random/random.h>
#include <util/string/split.h>
#include <util/generic/overloaded.h>

#include "console_configuration_info_collector.h"

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::CMS_CONFIGS

namespace NKikimr::NConsole {

namespace {

TString ConfigErrorForDiagnostics(const TString& config, TStringBuf error, TStringBuf safeError,
        bool ignoreComments = false, const TString* mainConfig = nullptr) {
    if (NYaml::CanReportConfigError(config, ignoreComments)
            && (!mainConfig || NYaml::CanReportConfigError(*mainConfig, ignoreComments))) {
        return TString(error);
    }
    return TString(safeError);
}

} // anonymous

void TConfigsManager::ClearState()
{
    ConfigIndex.Clear();
}

void TConfigsManager::SetConfig(const NKikimrConsole::TConfigsConfig &config)
{
    Config.Parse(config);
    Send(ConfigsProvider, new TConfigsProvider::TEvPrivate::TEvSetConfig(Config));
}

bool TConfigsManager::CheckConfig(const NKikimrConsole::TConfigsConfig &config,
                                  Ydb::StatusIds::StatusCode &code,
                                  TString &error)
{
    if (!TConfigsConfig::Check(config, error)) {
        code = Ydb::StatusIds::BAD_REQUEST;
        return false;
    }

    TConfigsConfig newConfig;
    newConfig.Parse(config);
    for (auto &pr : ConfigIndex.GetConfigItems()) {
        if (!IsConfigItemScopeAllowed(pr.second, newConfig)) {
            code = Ydb::StatusIds::BAD_REQUEST;
            error = "config conflicts with usage scope of " + pr.second->ToString();
            return false;
        }
    }

    return true;
}

void TConfigsManager::PrepareMainConfig(const TString& config, bool bypassMetadataChecks, bool validate, TUpdateConfigOpContext& opCtx) {
    ReplaceMainConfigMetadata(config, bypassMetadataChecks, opCtx);
    if (!opCtx.Error && validate) {
        ValidateMainConfig(config, opCtx);
    }
}

void TConfigsManager::PrepareDatabaseConfig(const TString& config, bool force, TUpdateDatabaseConfigOpContext& opCtx) {
    ReplaceDatabaseConfigMetadata(config, force, opCtx);
    if (!opCtx.Error && !force) {
        ValidateDatabaseConfig(config, opCtx);
    }
}

void TConfigsManager::ReplaceMainConfigMetadata(const TString &config, bool force, TUpdateConfigOpContext& opCtx) {
    try {
        if (!force) {
            auto metadata = NYamlConfig::GetMainMetadata(config);
            opCtx.Cluster = metadata.Cluster.value_or(ClusterName);
            opCtx.Version = metadata.Version.value_or(0);
        } else {
            opCtx.Cluster = ClusterName;
            opCtx.Version = YamlVersion;
        }

        opCtx.UpdatedConfig = NYamlConfig::ReplaceMetadata(config, NYamlConfig::TMainMetadata{
                .Version = opCtx.Version + 1,
                .Cluster = opCtx.Cluster,
            });
    } catch (const yexception &e) {
        opCtx.Error = ConfigErrorForDiagnostics(config, e.what(), NYaml::InvalidMainConfigMetadata);
    }
}

void BuildYamlConfigUnknownFields(
    const TMap<TString, std::pair<TString, TString>>& unknownFields,
    const TMap<TString, std::pair<TString, TString>>& deprecatedFields,
    NKikimrConsole::TYamlConfigUnknownFields& out)
{
    out.Clear();
    for (const auto& [path, info] : unknownFields) {
        auto *f = out.AddFields();
        f->SetPath(path);
        f->SetName(info.first);
        f->SetProto(info.second);
        f->SetDeprecated(false);
    }
    for (const auto& [path, info] : deprecatedFields) {
        auto *f = out.AddFields();
        f->SetPath(path);
        f->SetName(info.first);
        f->SetProto(info.second);
        f->SetDeprecated(true);
    }
}

void TConfigsManager::ValidateMainConfig(const TString& config, TUpdateConfigOpContext& opCtx) {
    try {
        // Re-applying an unchanged body with the same version is silently accepted
        // (idempotent fast path)
        if (opCtx.UpdatedConfig != MainYamlConfig || YamlDropped) {
            if (ClusterName != opCtx.Cluster) {
                const TString expected = TStringBuilder() << "ClusterName mismatch expected " << ClusterName;
                opCtx.Error = ConfigErrorForDiagnostics(config, TStringBuilder() << expected << " but got " << opCtx.Cluster,
                    expected, /*ignoreComments=*/true);
                return;
            }

            if (opCtx.Version != YamlVersion) {
                opCtx.Error = TStringBuilder() << "Version mismatch"
                    << " expected " << YamlVersion
                    << " but got " << opCtx.Version;
                return;
            }

            auto tree = NFyaml::TDocument::Parse(opCtx.UpdatedConfig);

            // Collect unknown/deprecated fields per editable location so the UI can point at
            // (and tint the parents of) the exact place a field lives in the document, including
            // fields nested inside selector_config entries. Paths mirror the editable YAML:
            // "/config/..." for the base config and "/selector_config/<i>/config/..." for the
            // i-th selector. This is best-effort and must never reject a config -- acceptance is
            // decided solely by the resolved-doc validation below.
            const auto& deprecatedPaths = NKikimrConfig::TAppConfig::GetReservedChildrenPaths();
            auto collectBlock = [&](const NFyaml::TNodeRef& configNode, const TString& prefix) {
                auto collector = MakeSimpleShared<NYamlConfig::TBasicUnknownFieldsCollector>(prefix);
                try {
                    NYamlConfig::YamlToProto(configNode, true, true, collector);
                } catch (const std::exception&) {
                    // A partial selector fragment may not transform standalone; ignore.
                }
                for (const auto& [path, info] : collector->GetUnknownKeys()) {
                    // Reserved (deprecated) paths are config-content-relative; strip the
                    // location prefix ("/<prefix>") before matching.
                    const TString leafPath = path.substr(prefix.size() + 1);
                    if (deprecatedPaths.contains(leafPath)) {
                        opCtx.DeprecatedFields[path] = info;
                    } else {
                        opCtx.UnknownFields[path] = info;
                    }
                }
            };

            try {
                auto root = tree.Root().Map();
                if (root.Has("config")) {
                    collectBlock(root.at("config"), "config");
                }
                if (root.Has("selector_config")) {
                    auto selectors = root.at("selector_config").Sequence();
                    for (size_t i = 0; i < selectors.size(); ++i) {
                        auto item = selectors.at(static_cast<int>(i)).Map();
                        if (item.Has("config")) {
                            collectBlock(item.at("config"),
                                TStringBuilder() << "selector_config/" << i << "/config");
                        }
                    }
                }
            } catch (const std::exception&) {
                // Best-effort field collection; never blocks config acceptance.
            }

            const auto validator = NYamlConfig::CreateDefaultConfigSwissKnife();
            NYamlConfig::ValidateConfig(tree, validator.get());
        }
    } catch (const NYamlConfig::TUnsupportedLabelType& e) {
        opCtx.Error = ConfigErrorForDiagnostics(config, e.what(), NYaml::UnsupportedAllowedLabelType, /*ignoreComments=*/true);
    } catch (const std::exception& e) {
        // libfyaml diagnostics can quote the source. Validators see parsed nodes or protobufs.
        const bool ignoreComments = !dynamic_cast<const NFyaml::TFyamlEx*>(&e);
        opCtx.Error = ConfigErrorForDiagnostics(config, e.what(), NYaml::MainConfigValidationFailed, ignoreComments);
    }
}

void TConfigsManager::ReplaceDatabaseConfigMetadata(const TString &config, bool force, TUpdateDatabaseConfigOpContext& opCtx) {
    try {
        auto metadata = NYamlConfig::GetDatabaseMetadata(config);

        if (!metadata.Database) {
            opCtx.Error = "metadata.database is not present, unable to infer target database";
            return;
        }

        opCtx.TargetDatabase = *metadata.Database;

        if (!force) {
            opCtx.Version = metadata.Version.value_or(0);
        } else {
            ui32 currentVersion = 0;
            if (auto it = DatabaseYamlConfigs.find(opCtx.TargetDatabase); it != DatabaseYamlConfigs.end())
            {
                currentVersion = it->second.Version;
            }
            opCtx.Version = currentVersion;
        }

        opCtx.UpdatedConfig = NYamlConfig::ReplaceMetadata(config, NYamlConfig::TDatabaseMetadata{
                .Version = opCtx.Version + 1,
                .Database = opCtx.TargetDatabase,
            });
    } catch (const yexception &e) {
        opCtx.Error = ConfigErrorForDiagnostics(config, e.what(), "Invalid DatabaseConfig metadata");
    }
}

void TConfigsManager::ValidateDatabaseConfig(const TString& config, TUpdateDatabaseConfigOpContext& opCtx) {
    const TString* mainConfig = nullptr;
    try {
        TString currentConfig;
        ui32 currentVersion = 0;

        if (auto it = DatabaseYamlConfigs.find(opCtx.TargetDatabase); it != DatabaseYamlConfigs.end()) {
            currentConfig = it->second.Config;
            currentVersion = it->second.Version;
        }

        // Re-applying an unchanged body with the same version is silently accepted
        // (idempotent fast path)
        if (opCtx.UpdatedConfig != currentConfig) {
            if (opCtx.Version != currentVersion) {
                opCtx.Error = TStringBuilder() << "Version mismatch"
                    << " expected " << currentVersion
                    << " but got " << opCtx.Version;
                return;
            }

            auto databaseTree = NFyaml::TDocument::Parse(opCtx.UpdatedConfig);
            auto databaseConfig = NYamlConfig::ParseConfig(databaseTree);

            TSimpleSharedPtr<NYamlConfig::TBasicUnknownFieldsCollector> unknownFieldsCollector = new NYamlConfig::TBasicUnknownFieldsCollector;

            auto databaseCfg = NYamlConfig::YamlToProto(
                databaseConfig.Config,
                true,
                false,
                unknownFieldsCollector);

            if (!IsAllTypesInDatabaseConfigAllowed(opCtx.TargetDatabase)) {
                std::vector<TString> errors;
                NKikimr::NConfig::EValidationResult result =
                    NKikimr::NConfig::ValidateDatabaseConfig(databaseCfg, errors);
                if (result == NKikimr::NConfig::EValidationResult::Error) {
                    opCtx.Error = std::move(errors.front());
                    return;
                }

                // Check all declared selectors, including those that do not match current node labels.
                for (const auto& selector : databaseConfig.Selectors) {
                    const auto selectorCfg = NYamlConfig::YamlToProto(selector.Config, true, false);
                    errors.clear();
                    result = NKikimr::NConfig::ValidateDatabaseConfig(selectorCfg, errors);
                    if (result == NKikimr::NConfig::EValidationResult::Error) {
                        opCtx.Error = ConfigErrorForDiagnostics(config,
                            TStringBuilder() << errors.front() << " (for selector with description '" << selector.Description << "')",
                            errors.front(), /*ignoreComments=*/true);
                        return;
                    }
                }
            }

            if (!databaseConfig.Selectors.empty() || !databaseConfig.AllowedLabels.empty()) {
                if (!IsDatabaseConfigSelectorsAllowed(opCtx.TargetDatabase)) {
                    constexpr TStringBuf error = "Database config 'selector_config' and 'allowed_labels' are not allowed";
                    opCtx.Error = ConfigErrorForDiagnostics(config, TStringBuilder() << error << " for database '" << opCtx.TargetDatabase << "'",
                        error, /*ignoreComments=*/true);
                    return;
                }

                if (databaseConfig.AllowedLabels.contains("tenant")) {
                    opCtx.Error = "'tenant' label is forbidden (not applicable) for database configs";
                    return;
                }

                for (const auto& selector : databaseConfig.Selectors) {
                    if (selector.Selector.In.contains("tenant")
                        || selector.Selector.NotIn.contains("tenant"))
                    {
                        opCtx.Error = "'tenant' label is forbidden (not applicable) for database configs";
                        return;
                    }
                }
            }

            mainConfig = &MainYamlConfig;
            auto tree = NFyaml::TDocument::Parse(*mainConfig);
            NYamlConfig::AppendDatabaseConfig(tree, databaseTree);
            NYamlConfig::ValidateConfig(tree, AppData()->ConfigSwissKnife, unknownFieldsCollector);

            const auto& deprecatedPaths = NKikimrConfig::TAppConfig::GetReservedChildrenPaths();

            for (const auto& [path, info] : unknownFieldsCollector->GetUnknownKeys()) {
                if (deprecatedPaths.contains(path)) {
                    opCtx.DeprecatedFields[path] = info;
                } else {
                    opCtx.UnknownFields[path] = info;
                }
            }
        }
    } catch (const NYamlConfig::TUnsupportedLabelType& e) {
        opCtx.Error = ConfigErrorForDiagnostics(config, e.what(), NYaml::UnsupportedAllowedLabelType, /*ignoreComments=*/true, mainConfig);
    } catch (const yexception &e) {
        const bool ignoreComments = !dynamic_cast<const NFyaml::TFyamlEx*>(&e);
        opCtx.Error = ConfigErrorForDiagnostics(config, e.what(), "DatabaseConfig validation failed", ignoreComments, mainConfig);
    }
}

bool TConfigsManager::IsDatabaseConfigSelectorsAllowed(const TString& database) const
{
    return IsTenantBoolAttributeEnabled(database, TENANT_ATTR_ALLOW_DATABASE_CONFIG_SELECTORS);
}

bool TConfigsManager::IsAllTypesInDatabaseConfigAllowed(const TString& database) const
{
    return IsTenantBoolAttributeEnabled(database, TENANT_ATTR_ALLOW_ALL_TYPES_IN_DATABASE_CONFIG);
}

// Read the matching tenant attribute and return false if lookup or parsing fails.
bool TConfigsManager::IsTenantBoolAttributeEnabled(const TString& database, TStringBuf key) const
{
    auto* tm = Self.TenantsManager;
    auto tenant = tm ? tm->GetTenant(database) : nullptr;
    if (!tenant) {
        return false;
    }

    for (const auto& attr : tenant->Attributes.GetUserAttributes()) {
        if (attr.GetKey() == key) {
            bool value = false;
            return TryFromString<bool>(attr.GetValue(), value) && value;
        }
    }
    return false;
}

void TConfigsManager::Bootstrap(const TActorContext &ctx)
{
    YDB_LOG_DEBUG_CTX(ctx, "TConfigsManager::Bootstrap");
    Become(&TThis::StateWork);

    ClusterName = AppData(ctx)->ClusterName;
    DomainName = Self.GetDomainName();

    TxProcessor = Self.GetTxProcessor()->GetSubProcessor("configs",
                                                         ctx,
                                                         false,
                                                         NKikimrServices::CMS_CONFIGS);
    ConfigsProvider = ctx.Register(new TConfigsProvider(ctx.SelfID, Counters));

    ui32 item = (ui32)NKikimrConsole::TConfigItem::AllowEditYamlInUiItem;
    ctx.Send(MakeConfigsDispatcherID(SelfId().NodeId()),
             new TEvConfigsDispatcher::TEvSetConfigSubscriptionRequest(item));
}

void TConfigsManager::Handle(TEvConsole::TEvConfigNotificationRequest::TPtr &ev,
                                            const TActorContext &ctx)
{
    auto &rec = ev->Get()->Record;

    YamlReadOnly = !rec.GetConfig().GetAllowEditYamlInUi();

    auto resp = MakeHolder<TEvConsole::TEvConfigNotificationResponse>(rec);
    ctx.Send(ev->Sender, resp.Release(), 0, ev->Cookie);
}

void TConfigsManager::Detach()
{
    Send(ConfigsProvider, new TEvents::TEvPoisonPill);
    Send(CommitActor, new TEvents::TEvPoisonPill);
    PassAway();
}

void TConfigsManager::ApplyPendingConfigModifications(const TActorContext &ctx,
                                                      TAutoPtr<IEventHandle> ev)
{
    YDB_LOG_DEBUG_CTX(ctx, "Applying pending config modifications");

    for (auto &pr : PendingConfigModifications.RemovedItems)
        YDB_LOG_DEBUG_CTX(ctx, "Remove",
            {"item", ConfigIndex.GetItem(pr.first)->ToString()});
    for (auto &pr : PendingConfigModifications.ModifiedItems)
        YDB_LOG_DEBUG_CTX(ctx, "Remove modified",
            {"item", pr.second->ToString()});
    for (auto &pr : PendingConfigModifications.ModifiedItems)
        YDB_LOG_DEBUG_CTX(ctx, "Add modified",
            {"item", pr.second->ToString()});
    for (auto item : PendingConfigModifications.AddedItems)
        YDB_LOG_DEBUG_CTX(ctx, "Add new",
            {"item", item->ToString()});

    PendingConfigModifications.ApplyTo(ConfigIndex);

    YDB_LOG_TRACE_CTX(ctx, "Send configs update to configs provider");
    auto req = MakeHolder<TConfigsProvider::TEvPrivate::TEvUpdateConfigs>(PendingConfigModifications, ev);
    ctx.Send(ConfigsProvider, req.Release());

    PendingConfigModifications.Clear();
}

void TConfigsManager::ApplyPendingSubscriptionModifications(const TActorContext &ctx,
                                                            TAutoPtr<IEventHandle> ev)
{
    YDB_LOG_DEBUG_CTX(ctx, "Applying pending subscription midifications");

    for (auto &id : PendingSubscriptionModifications.RemovedSubscriptions) {
        YDB_LOG_DEBUG_CTX(ctx, "Remove subscription",
            {"subscription", SubscriptionIndex.GetSubscription(id)->ToString()});
        SubscriptionIndex.RemoveSubscription(id);
    }
    for (auto &subscription : PendingSubscriptionModifications.AddedSubscriptions) {
        YDB_LOG_DEBUG_CTX(ctx, "Add subscription",
            {"subscription", subscription->ToString()});
        SubscriptionIndex.AddSubscription(subscription);
    }
    for (auto &pr : PendingSubscriptionModifications.ModifiedLastProvided) {
        YDB_LOG_DEBUG_CTX(ctx, "Modify last provided config for subscription",
            {"subscriptionId", pr.first},
            {"lastProvidedConfig", pr.second});
        SubscriptionIndex.GetSubscription(pr.first)->LastProvidedConfig = pr.second;
    }
    for (auto &pr : PendingSubscriptionModifications.ModifiedCookies) {
        YDB_LOG_DEBUG_CTX(ctx, "Modify cookie for subscription",
            {"subscriptionId", pr.first},
            {"cookie", pr.second});
        SubscriptionIndex.GetSubscription(pr.first)->Cookie = pr.second;
    }

    YDB_LOG_TRACE_CTX(ctx, "Send subscriptions update to configs provider");
    auto req = MakeHolder<TConfigsProvider::TEvPrivate::TEvUpdateSubscriptions>(PendingSubscriptionModifications, ev);
    ctx.Send(ConfigsProvider, req.Release());

    PendingSubscriptionModifications.Clear();
}

bool TConfigsManager::MakeNewSubscriptionChecks(TSubscription::TPtr subscription,
                                                Ydb::StatusIds::StatusCode &code,
                                                TString &error)
{
    if (subscription->Id) {
        code = Ydb::StatusIds::BAD_REQUEST;
        error = "subscription id shouldn't be defined";
        return false;
    }

    if (!subscription->Subscriber.TabletId && !subscription->Subscriber.ServiceId) {
        code = Ydb::StatusIds::BAD_REQUEST;
        error = "no subscriber specified";
        return false;
    }

    if (subscription->Subscriber.ServiceId && !subscription->Subscriber.ServiceId.IsService()) {
        code = Ydb::StatusIds::BAD_REQUEST;
        error = "wrong service id";
        return false;
    }

    if (subscription->ItemKinds.empty()) {
        code = Ydb::StatusIds::BAD_REQUEST;
        error = "no item kinds specified";
        return false;
    }

    return true;
}

bool TConfigsManager::IsConfigItemScopeAllowed(TConfigItem::TPtr item)
{
    return IsConfigItemScopeAllowed(item, Config);
}

bool TConfigsManager::IsConfigItemScopeAllowed(TConfigItem::TPtr item,
                                               const TConfigsConfig &config)
{
    if (item->UsageScope.NodeIds.size())
        return config.AllowedNodeIdScopeKinds.contains(item->Kind);
    if (item->UsageScope.Hosts.size()) {
        for (auto &host : item->UsageScope.Hosts)
            if (host.find(' ') != TString::npos)
                return false;
        return config.AllowedHostScopeKinds.contains(item->Kind);
    }
    return !config.DisallowedDomainScopeKinds.contains(item->Kind);
}

bool TConfigsManager::IsSupportedMergeStrategy(ui32 value) const
{
    return NKikimrConsole::TConfigItem::EMergeStrategy_IsValid(value);
}

void TConfigsManager::DumpStateHTML(IOutputStream &os) const
{
    TSecurityTextFormatPrinter<NKikimrConfig::TAppConfig> configPrinter;
    TString configText;
    HTML(os) {
        PRE() {
            os << "Used config:" << Endl
               << Self.GetConfig().GetConfigsConfig().DebugString() << Endl;
        }
        COLLAPSED_REF_CONTENT("configs-items-div", "Config items by kind") {
            DIV_CLASS("tab-left") {
                TOrderedConfigItemsMap itemsByKind;
                TSet<ui32> kinds;
                for (auto &pr : ConfigIndex.GetConfigItems()) {
                    itemsByKind[pr.second->Kind].insert(pr.second);
                    kinds.insert(pr.second->Kind);
                }
                for (auto kind : kinds) {
                    auto &items = itemsByKind.at(kind);
                    TString id = TStringBuilder() << "configs-items-" << kind;
                    COLLAPSED_REF_CONTENT(id, TConfigItem::KindName(kind) + "s") {
                        DIV_CLASS("tab-left") {
                            for (auto item : items) {
                                PRE() {
                                    configPrinter.PrintToString(item->Config, &configText);
                                    os << "#" << item->Id << Endl
                                       << "Scope: " << item->UsageScope.ToString() << Endl
                                       << "Merge: " << item->MergeStrategyName() << Endl
                                       << "Cookie: " << item->Cookie << Endl
                                       << "Config: " << Endl
                                       << configText;
                                }
                            }
                        }
                    }
                    os << "<br/>" << Endl;
                }
            }
        }
        os << "<br/>" << Endl;
        COLLAPSED_REF_CONTENT("subscriptions-div", "Subscriptions") {
            DIV_CLASS("tab-left") {
                THashMap<TDynBitMap, TSubscriptionSet> subscriptionsByKind;
                for (auto &pr : SubscriptionIndex.GetSubscriptions()) {
                    TDynBitMap kinds;
                    for (auto &kind : pr.second->ItemKinds)
                        kinds.Set(kind);
                    subscriptionsByKind[kinds].insert(pr.second);
                }

                for (auto &pr : subscriptionsByKind) {
                    TString kinds;
                    bool first = true;
                    Y_FOR_EACH_BIT(kind, pr.first) {
                        kinds += (first ? TString() : TString(", ")) + TConfigItem::KindName(kind);
                        first = false;
                    }
                    TString id = TStringBuilder() << "subscriptions-" << (void*)&pr.second;
                    COLLAPSED_REF_CONTENT(id, kinds) {
                        DIV_CLASS("tab-left") {
                            for (auto subscription : pr.second) {
                                PRE() {
                                    configPrinter.PrintToString(subscription->CurrentConfig, &configText);
                                    os << "#" << subscription->Id << Endl
                                       << "Subscriber: ";
                                    if (subscription->Subscriber.TabletId)
                                        os << "tablet " << subscription->Subscriber.TabletId << Endl;
                                    else
                                        os << "service " << subscription->Subscriber.ServiceId << Endl;
                                    os << "Config node ID: " << subscription->NodeId << Endl
                                       << "Config host: " << subscription->Host << Endl
                                       << "Config tenant: " << subscription->Tenant << Endl
                                       << "Config node type: " << subscription->NodeType << Endl
                                       << "LastProvidedConfig: " << subscription->LastProvidedConfig.ToString() << Endl
                                       << "CurrentConfigId: " << subscription->CurrentConfigId.ToString() << Endl
                                       << "Worker: " << subscription->Worker << Endl
                                       << "Cookie: " << subscription->Cookie << Endl
                                       << "Current config:" << Endl
                                       << configText;
                                }
                            }
                        }
                    }
                    os << "<br/>" << Endl;
                }
            }
        }
        os << "<br/>" << Endl;
        os << "<a href='../actors/console_configs_provider'>Configs Provider</a>" << Endl;
    }
}

void TConfigsManager::DbApplyPendingConfigModifications(TTransactionContext &txc,
                                                        const TActorContext &ctx) const
{
    for (auto item : PendingConfigModifications.AddedItems)
        DbUpdateItem(item, txc, ctx);
    for (auto &pr : PendingConfigModifications.ModifiedItems)
        DbUpdateItem(pr.second, txc, ctx);
    for (auto &[id, _] : PendingConfigModifications.RemovedItems)
        DbRemoveItem(id, txc, ctx);
}

void TConfigsManager::DbApplyPendingSubscriptionModifications(TTransactionContext &txc,
                                                              const TActorContext &ctx) const
{
    for (auto &id : PendingSubscriptionModifications.RemovedSubscriptions)
        DbRemoveSubscription(id, txc, ctx);
    for (auto &subscription : PendingSubscriptionModifications.AddedSubscriptions)
        DbUpdateSubscription(subscription, txc, ctx);
    for (auto &pr : PendingSubscriptionModifications.ModifiedLastProvided)
        DbUpdateSubscriptionLastProvidedConfig(pr.first, pr.second, txc, ctx);
}

bool TConfigsManager::DbLoadState(TTransactionContext &txc,
                                  const TActorContext &ctx)
{
    YDB_LOG_DEBUG_CTX(ctx, "Loading configs state");

    NIceDb::TNiceDb db(txc.DB);
    auto nextConfigItemIdRow = db.Table<Schema::Config>().Key(TConsole::ConfigKeyNextConfigItemId).Select<Schema::Config::Value>();
    auto nextSubscriptionIdRow = db.Table<Schema::Config>().Key(TConsole::ConfigKeyNextSubscriptionId).Select<Schema::Config::Value>();
    auto nextLogItemIdRow = db.Table<Schema::Config>().Key(TConsole::ConfigKeyNextLogItemId).Select<Schema::Config::Value>();
    auto minLogItemIdRow = db.Table<Schema::Config>().Key(TConsole::ConfigKeyMinLogItemId).Select<Schema::Config::Value>();
    auto configItemRowset = db.Table<Schema::ConfigItems>().Range().Select<Schema::ConfigItems::TColumns>();
    auto subscriptionRowset = db.Table<Schema::ConfigSubscriptions>().Range().Select<Schema::ConfigSubscriptions::TColumns>();
    auto validatorsRowset = db.Table<Schema::DisabledValidators>().Range().Select<Schema::DisabledValidators::TColumns>();
    auto yamlConfigRowset = db.Table<Schema::YamlConfig>().Reverse().Select<Schema::YamlConfig::TColumns>();
    auto databaseYamlConfigRowset = db.Table<Schema::DatabaseYamlConfigs>().Select<Schema::DatabaseYamlConfigs::TColumns>();

    if (!configItemRowset.IsReady()
        || !nextConfigItemIdRow.IsReady()
        || !nextSubscriptionIdRow.IsReady()
        || !subscriptionRowset.IsReady()
        || !validatorsRowset.IsReady()
        || !yamlConfigRowset.IsReady()
        || !databaseYamlConfigRowset.IsReady())
    {
        return false;
    }

    if (nextConfigItemIdRow.IsValid()) {
        TString value = nextConfigItemIdRow.GetValue<Schema::Config::Value>();
        NextConfigItemId = FromString<ui64>(value);
    } else {
        NextConfigItemId = 1;
    }

    if (nextSubscriptionIdRow.IsValid()) {
        TString value = nextSubscriptionIdRow.GetValue<Schema::Config::Value>();
        NextSubscriptionId = FromString<ui64>(value);
    } else {
        NextSubscriptionId = 1;
    }

    if (nextLogItemIdRow.IsValid()) {
        TString value = nextLogItemIdRow.GetValue<Schema::Config::Value>();
        Logger.SetNextLogItemId(FromString<ui64>(value));
    }

    if (minLogItemIdRow.IsValid()) {
        TString value = minLogItemIdRow.GetValue<Schema::Config::Value>();
        Logger.SetMinLogItemId(FromString<ui64>(value));
    }

    if (!yamlConfigRowset.EndOfSet()) {
        YamlVersion = yamlConfigRowset.template GetValue<Schema::YamlConfig::Version>();
        MainYamlConfig = yamlConfigRowset.template GetValue<Schema::YamlConfig::Config>();
        // ignore this as deprecated
        // now used only for disabling new config layout for older console
        YamlDropped = false;

        // Restore the unknown-fields snapshot cached at upload time (no re-validation).
        MainYamlConfigUnknownFields.Clear();
        const TString serializedUnknownFields =
            yamlConfigRowset.template GetValueOrDefault<Schema::YamlConfig::UnknownFields>(TString());
        if (serializedUnknownFields) {
            Y_PROTOBUF_SUPPRESS_NODISCARD MainYamlConfigUnknownFields.ParseFromString(serializedUnknownFields);
        }
    }

    while (!databaseYamlConfigRowset.EndOfSet()) {
        TString tenant = databaseYamlConfigRowset.GetValue<Schema::DatabaseYamlConfigs::Path>();
        ui32 version = databaseYamlConfigRowset.GetValue<Schema::DatabaseYamlConfigs::Version>();
        TString config = databaseYamlConfigRowset.GetValue<Schema::DatabaseYamlConfigs::Config>();

        DatabaseYamlConfigs[tenant] = TDatabaseYamlConfig {
            .Config = config,
            .Version = version,
        };

        if (!databaseYamlConfigRowset.Next()) {
            return false;
        }
    }

    while (!configItemRowset.EndOfSet()) {
        ui64 id = configItemRowset.GetValue<Schema::ConfigItems::Id>();
        ui64 generation = configItemRowset.GetValue<Schema::ConfigItems::Generation>();
        ui32 kind = configItemRowset.GetValue<Schema::ConfigItems::Kind>();
        TVector<ui32> nodes = configItemRowset.GetValue<Schema::ConfigItems::NodeIds>();
        TString hostsVal = configItemRowset.GetValue<Schema::ConfigItems::Hosts>();
        TVector<TString> hosts = StringSplitter(hostsVal).Split(' ').SkipEmpty().ToList<TString>();
        TString tenant = configItemRowset.GetValue<Schema::ConfigItems::Tenant>();
        TString nodeType = configItemRowset.GetValue<Schema::ConfigItems::NodeType>();
        ui32 order = configItemRowset.GetValue<Schema::ConfigItems::Order>();
        ui32 merge = configItemRowset.GetValue<Schema::ConfigItems::Merge>();
        TString config = configItemRowset.GetValue<Schema::ConfigItems::Config>();
        TString cookie = configItemRowset.GetValue<Schema::ConfigItems::Cookie>();

        TConfigItem::TPtr item = new TConfigItem;
        item->Id = id;
        item->Generation = generation;
        item->Kind = kind;
        for (auto id : nodes)
            item->UsageScope.NodeIds.insert(id);
        for (auto &host : hosts)
            item->UsageScope.Hosts.insert(host);
        item->UsageScope.Tenant = tenant;
        item->UsageScope.NodeType = nodeType;
        item->UsageScope.Order = order;
        item->MergeStrategy = merge;
        Y_PROTOBUF_SUPPRESS_NODISCARD item->Config.ParseFromArray(config.data(), config.size());
        item->Cookie = cookie;
        ConfigIndex.AddItem(item);

        YDB_LOG_DEBUG_CTX(ctx, "Loaded",
            {"item", item->ToString()});

        if (!configItemRowset.Next())
            return false;
    }

    while (!subscriptionRowset.EndOfSet()) {
        ui64 id = subscriptionRowset.GetValue<Schema::ConfigSubscriptions::Id>();
        ui64 tabletId = subscriptionRowset.GetValue<Schema::ConfigSubscriptions::TabletId>();
        TActorId serviceId = subscriptionRowset.GetValue<Schema::ConfigSubscriptions::ServiceId>();
        ui32 nodeId = subscriptionRowset.GetValue<Schema::ConfigSubscriptions::NodeId>();
        TString host = subscriptionRowset.GetValue<Schema::ConfigSubscriptions::Host>();
        TString tenant = subscriptionRowset.GetValue<Schema::ConfigSubscriptions::Tenant>();
        TString nodeType = subscriptionRowset.GetValue<Schema::ConfigSubscriptions::NodeType>();
        TVector<ui32> kinds = subscriptionRowset.GetValue<Schema::ConfigSubscriptions::ItemKinds>();
        TVector<std::pair<ui64, ui64>> configId = subscriptionRowset.GetValue<Schema::ConfigSubscriptions::LastProvidedConfig>();

        TSubscription::TPtr subscription = new TSubscription;
        subscription->Id = id;
        subscription->Subscriber.TabletId = tabletId;
        subscription->Subscriber.ServiceId = serviceId;
        subscription->NodeId = nodeId;
        subscription->Host = host;
        subscription->Tenant = tenant;
        subscription->NodeType = nodeType;
        subscription->ItemKinds.insert(kinds.begin(), kinds.end());
        subscription->LastProvidedConfig.ItemIds = std::move(configId);
        subscription->Cookie = RandomNumber<ui64>();

        YDB_LOG_DEBUG_CTX(ctx, "Loaded",
            {"subscription", subscription->ToString()});

        SubscriptionIndex.AddSubscription(subscription);

        if (!subscriptionRowset.Next())
            return false;
    }

    auto registry = TValidatorsRegistry::Instance();
    registry->EnableValidators();
    DisabledValidators.clear();

    while (!validatorsRowset.EndOfSet()) {
        TString name = validatorsRowset.GetValue<Schema::DisabledValidators::Name>();

        DisabledValidators.insert(name);
        registry->DisableValidator(name);

        YDB_LOG_DEBUG_CTX(ctx, "Disable validator",
            {"name", name});

        if (!validatorsRowset.Next())
            return false;
    }

    return true;
}

void TConfigsManager::DbRemoveItem(ui64 id,
                                   TTransactionContext &txc,
                                   const TActorContext &ctx) const
{
    YDB_LOG_TRACE_CTX(ctx, "Database: removing config item",
        {"subscriptionId", id});

    NIceDb::TNiceDb db(txc.DB);
    db.Table<Schema::ConfigItems>().Key(id).Delete();
}

void TConfigsManager::DbRemoveSubscription(ui64 id,
                                           TTransactionContext &txc,
                                           const TActorContext &ctx) const
{
    YDB_LOG_TRACE_CTX(ctx, "Database: removing subscription",
        {"subscriptionId", id});

    NIceDb::TNiceDb db(txc.DB);
    db.Table<Schema::ConfigSubscriptions>().Key(id).Delete();
}

void TConfigsManager::DbUpdateItem(TConfigItem::TPtr item,
                                   TTransactionContext &txc,
                                   const TActorContext &ctx) const
{
    YDB_LOG_TRACE_CTX(ctx, TStringBuilder() << "Database " << (ConfigIndex.GetItem(item->Id) ? "updating" : "adding") << " item",
        {"item", item->ToString()});

    TString config;
    Y_PROTOBUF_SUPPRESS_NODISCARD item->Config.SerializeToString(&config);
    NIceDb::TNiceDb db(txc.DB);
    db.Table<Schema::ConfigItems>().Key(item->Id)
        .Update(NIceDb::TUpdate<Schema::ConfigItems::Generation>(item->Generation))
        .Update(NIceDb::TUpdate<Schema::ConfigItems::Kind>(item->Kind))
        .Update(NIceDb::TUpdate<Schema::ConfigItems::NodeIds>({item->UsageScope.NodeIds.begin(), item->UsageScope.NodeIds.end()}))
        .Update(NIceDb::TUpdate<Schema::ConfigItems::Hosts>(JoinSeq(" ", item->UsageScope.Hosts)))
        .Update(NIceDb::TUpdate<Schema::ConfigItems::Tenant>(item->UsageScope.Tenant))
        .Update(NIceDb::TUpdate<Schema::ConfigItems::NodeType>(item->UsageScope.NodeType))
        .Update(NIceDb::TUpdate<Schema::ConfigItems::Order>(item->UsageScope.Order))
        .Update(NIceDb::TUpdate<Schema::ConfigItems::Merge>(item->MergeStrategy))
        .Update(NIceDb::TUpdate<Schema::ConfigItems::Config>(config))
        .Update(NIceDb::TUpdate<Schema::ConfigItems::Cookie>(item->Cookie));
}

void TConfigsManager::DbUpdateNextConfigItemId(TTransactionContext &txc,
                                               const TActorContext &ctx) const
{
    YDB_LOG_TRACE_CTX(ctx, "Database: update",
        {"nextConfigItemId", NextConfigItemId});

    NIceDb::TNiceDb db(txc.DB);
    db.Table<Schema::Config>().Key(TConsole::ConfigKeyNextConfigItemId)
        .Update(NIceDb::TUpdate<Schema::Config::Value>(ToString(NextConfigItemId)));
}

void TConfigsManager::DbUpdateNextSubscriptionId(TTransactionContext &txc,
                                                 const TActorContext &ctx) const
{
    YDB_LOG_TRACE_CTX(ctx, "Database: update",
        {"nextSubscriptionId", NextSubscriptionId});

    NIceDb::TNiceDb db(txc.DB);
    db.Table<Schema::Config>().Key(TConsole::ConfigKeyNextSubscriptionId)
        .Update(NIceDb::TUpdate<Schema::Config::Value>(ToString(NextSubscriptionId)));
}

void TConfigsManager::DbUpdateSubscription(TSubscription::TPtr subscription,
                                           TTransactionContext &txc,
                                           const TActorContext &ctx) const
{
    YDB_LOG_TRACE_CTX(ctx, "Database: update",
        {"subscription", subscription->ToString()});

    TVector<ui32> kinds(subscription->ItemKinds.begin(), subscription->ItemKinds.end());
    NIceDb::TNiceDb db(txc.DB);
    db.Table<Schema::ConfigSubscriptions>().Key(subscription->Id)
        .Update(NIceDb::TUpdate<Schema::ConfigSubscriptions::TabletId>(subscription->Subscriber.TabletId))
        .Update(NIceDb::TUpdate<Schema::ConfigSubscriptions::ServiceId>(subscription->Subscriber.ServiceId))
        .Update(NIceDb::TUpdate<Schema::ConfigSubscriptions::NodeId>(subscription->NodeId))
        .Update(NIceDb::TUpdate<Schema::ConfigSubscriptions::Host>(subscription->Host))
        .Update(NIceDb::TUpdate<Schema::ConfigSubscriptions::Tenant>(subscription->Tenant))
        .Update(NIceDb::TUpdate<Schema::ConfigSubscriptions::NodeType>(subscription->NodeType))
        .Update(NIceDb::TUpdate<Schema::ConfigSubscriptions::ItemKinds>(kinds))
        .Update(NIceDb::TUpdate<Schema::ConfigSubscriptions::LastProvidedConfig>(subscription->LastProvidedConfig.ItemIds));
}

void TConfigsManager::DbUpdateSubscriptionLastProvidedConfig(ui64 id,
                                                             const TConfigId &configId,
                                                             TTransactionContext &txc,
                                                             const TActorContext &ctx) const
{
    YDB_LOG_TRACE_CTX(ctx, "Database: update last provided config for subscription",
        {"subscriptionId", id},
        {"lastProvidedConfig", configId});

    NIceDb::TNiceDb db(txc.DB);
    db.Table<Schema::ConfigSubscriptions>().Key(id)
        .Update(NIceDb::TUpdate<Schema::ConfigSubscriptions::LastProvidedConfig>(configId.ItemIds));
}

void TConfigsManager::Handle(TEvConsole::TEvGetLogTailRequest::TPtr &ev, const TActorContext &ctx)
{
    TxProcessor->ProcessTx(CreateTxGetLogTail(ev), ctx);
}

void TConfigsManager::Handle(TEvConsole::TEvAddConfigSubscriptionRequest::TPtr &ev, const TActorContext &ctx)
{
    TxProcessor->ProcessTx(CreateTxAddConfigSubscription(ev), ctx);
}

void TConfigsManager::Handle(TEvConsole::TEvConfigNotificationResponse::TPtr &ev, const TActorContext &ctx)
{
    TxProcessor->ProcessTx(CreateTxUpdateLastProvidedConfig(ev), ctx);
}

void TConfigsManager::Handle(TEvConsole::TEvConfigureRequest::TPtr &ev, const TActorContext &ctx)
{
    TxProcessor->ProcessTx(CreateTxConfigure(ev), ctx);
}

void TConfigsManager::Handle(TEvConsole::TEvListConfigValidatorsRequest::TPtr &ev, const TActorContext &ctx)
{
    auto response = MakeHolder<TEvConsole::TEvListConfigValidatorsResponse>();
    response->Record.MutableStatus()->SetCode(Ydb::StatusIds::SUCCESS);

    auto registry = TValidatorsRegistry::Instance();
    for (auto &pr : registry->GetValidators()) {
        auto &entry = *response->Record.AddValidators();
        entry.SetName(pr.first);
        entry.SetDescription(pr.second->GetDescription());
        for (auto kind : pr.second->GetCheckedConfigItemKinds())
            entry.AddCheckedItemKinds(kind);
        entry.SetEnabled(pr.second->IsEnabled());
    }

    YDB_LOG_TRACE_CTX(ctx, "Send",
        {"ev", response->Record.ShortDebugString()});

    ctx.Send(ev->Sender, response.Release(), 0, ev->Cookie);
}

void TConfigsManager::Handle(TEvConsole::TEvRemoveConfigSubscriptionRequest::TPtr &ev, const TActorContext &ctx)
{
    TxProcessor->ProcessTx(CreateTxRemoveConfigSubscription(ev), ctx);
}

void TConfigsManager::Handle(TEvConsole::TEvRemoveConfigSubscriptionsRequest::TPtr &ev, const TActorContext &ctx)
{
    TxProcessor->ProcessTx(CreateTxRemoveConfigSubscriptions(ev), ctx);
}

void TConfigsManager::Handle(TEvConsole::TEvReplaceConfigSubscriptionsRequest::TPtr &ev, const TActorContext &ctx)
{
    TxProcessor->ProcessTx(CreateTxReplaceConfigSubscriptions(ev), ctx);
}

void TConfigsManager::Handle(TEvConsole::TEvToggleConfigValidatorRequest::TPtr &ev, const TActorContext &ctx)
{
    TxProcessor->ProcessTx(CreateTxToggleConfigValidator(ev), ctx);
}

void TConfigsManager::Handle(TEvConsole::TEvReplaceYamlConfigRequest::TPtr &ev, const TActorContext &ctx)
{
    auto& request = ev->Get()->Record.GetRequest();
    auto metadata = NYamlConfig::GetGenericMetadata(request.config());

    std::visit(TOverloaded{
            [&](const NYamlConfig::TMainMetadata& /* value */) {
                TxProcessor->ProcessTx(CreateTxReplaceMainYamlConfig(ev), ctx);
            },
            [&](const NYamlConfig::TDatabaseMetadata&  value) {
                if (!value.Database || (!request.allow_absent_database() && !Self.HasTenant(*value.Database))) {
                    return FailReplaceConfig(ev->Sender, "Unknown database", ctx);
                }
                TxProcessor->ProcessTx(CreateTxReplaceDatabaseYamlConfig(ev), ctx);
            },
            [&](const NYamlConfig::TError& error) {
                NACLib::TUserToken token(ev->Get()->Record.GetUserToken());
                const auto reason = ConfigErrorForDiagnostics(request.config(), error.Error, "Invalid configuration metadata");
                AuditLogReplaceConfigTransaction(
                    /* peer = */ ev->Get()->Record.GetPeerName(),
                    /* userSID = */ token.GetUserSID(),
                    /* sanitizedToken = */ token.GetSanitizedToken(),
                    /* oldConfig = */ MainYamlConfig,
                    /* newConfig = */ ev->Get()->Record.GetRequest().config(),
                    /* reason = */ reason,
                    /* success = */ false);
                return FailReplaceConfig(ev->Sender, reason, ctx);
            }
        }, metadata);
}

void TConfigsManager::Handle(TEvConsole::TEvSetYamlConfigRequest::TPtr &ev, const TActorContext &ctx)
{
    auto& request = ev->Get()->Record.GetRequest();
    auto metadata = NYamlConfig::GetGenericMetadata(request.config());

    std::visit(TOverloaded{
            [&](const NYamlConfig::TMainMetadata& /* value */) {
                TxProcessor->ProcessTx(CreateTxSetMainYamlConfig(ev), ctx);
            },
            [&](const NYamlConfig::TDatabaseMetadata& value) {
                if (ev->Get()->ConsoleCommitContext) {
                    return FailReplaceConfig(ev->Sender, "Controller Console commits require a main config", ctx);
                }
                if (!value.Database || (!request.allow_absent_database() && !Self.HasTenant(*value.Database))) {
                    return FailReplaceConfig(ev->Sender, "Unknown database", ctx);
                }
                TxProcessor->ProcessTx(CreateTxSetDatabaseYamlConfig(ev), ctx);
            },
            [&](const NYamlConfig::TError& error) {
                NACLib::TUserToken token(ev->Get()->Record.GetUserToken());
                const auto reason = ConfigErrorForDiagnostics(request.config(), error.Error, "Invalid configuration metadata");
                AuditLogReplaceConfigTransaction(
                    /* peer = */ ev->Get()->Record.GetPeerName(),
                    /* userSID = */ token.GetUserSID(),
                    /* sanitizedToken = */ token.GetSanitizedToken(),
                    /* oldConfig = */ MainYamlConfig,
                    /* newConfig = */ ev->Get()->Record.GetRequest().config(),
                    /* reason = */ reason,
                    /* success = */ false);
                return FailReplaceConfig(ev->Sender, reason, ctx);
            }
        }, metadata);
}

void TConfigsManager::FailReplaceConfig(TActorId Sender, const TString& error, const TActorContext &ctx) {
    auto resp = MakeHolder<TEvConsole::TEvGenericError>();
    resp->Record.SetYdbStatus(Ydb::StatusIds::BAD_REQUEST);
    auto *issue = resp->Record.AddIssues();
    issue->set_severity(NYql::TSeverityIds::S_ERROR);
    issue->set_message(error);
    auto response = MakeHolder<NActors::IEventHandle>(Sender, ctx.SelfID, resp.Release());
    ctx.Send(response.Release());
}

void TConfigsManager::Handle(TEvConsole::TEvDropConfigRequest::TPtr &ev, const TActorContext &ctx)
{
    TxProcessor->ProcessTx(CreateTxDropYamlConfig(ev), ctx);
}

void TConfigsManager::Handle(TEvConsole::TEvIsYamlReadOnlyRequest::TPtr &ev, const TActorContext &ctx)
{
    auto response = MakeHolder<TEvConsole::TEvIsYamlReadOnlyResponse>();
    response->Record.SetReadOnly(YamlReadOnly);
    ctx.Send(ev->Sender, response.Release());
}

void TConfigsManager::Handle(TEvConsole::TEvGetAllConfigsRequest::TPtr &ev, const TActorContext &ctx)
{
    TxProcessor->ProcessTx(CreateTxGetYamlConfig(ev), ctx);
}

void TConfigsManager::Handle(TEvConsole::TEvGetNodeLabelsRequest::TPtr &ev, const TActorContext &ctx)
{
    if (!AppData()->FeatureFlags.GetEnableGetNodeLabels()) {
        auto response = MakeHolder<TEvConsole::TEvDisabled>();
        ctx.Send(ev->Sender, response.Release());
    } else {
        ctx.Send(ev->Forward(MakeConfigsDispatcherID(ev->Get()->Record.GetRequest().node_id())));
    }
}

void TConfigsManager::Handle(TEvConsole::TEvFetchStartupConfigRequest::TPtr &ev, const TActorContext &ctx)
{
    ctx.Send(ev->Forward(MakeConfigsDispatcherID(SelfId().NodeId())));
}

void TConfigsManager::Handle(TEvConsole::TEvGetConfigurationVersionRequest::TPtr &ev, const TActorContext &ctx)
{
    ctx.Register(CreateConfigurationInfoCollector(ev->Sender, ev->Get()->Record.GetRequest().list_nodes()));
}

void TConfigsManager::Handle(TEvConsole::TEvGetAllMetadataRequest::TPtr &ev, const TActorContext &ctx)
{
    TxProcessor->ProcessTx(CreateTxGetYamlMetadata(ev), ctx);
}

void TConfigsManager::Handle(TEvConsole::TEvResolveConfigRequest::TPtr &ev, const TActorContext &ctx)
{
    auto &rec = ev->Get()->Record.GetRequest();
    try {
        auto config = rec.config();
        auto tree = NFyaml::TDocument::Parse(config);

        for (auto &volatileConfig : rec.volatile_configs()) {
            auto str = volatileConfig.config();
            auto d = NFyaml::TDocument::Parse(str);
            if (d.Root().Type() != NFyaml::ENodeType::Sequence) {
                auto node = d.Root().Map().at("selector_config");
                NYamlConfig::AppendVolatileConfigs(tree, node);
            } else {
                NYamlConfig::AppendVolatileConfigs(tree, d);
            }
        }

        TSet<NYamlConfig::TNamedLabel> namedLabels;
        for (auto &label : rec.labels()) {
            namedLabels.insert(NYamlConfig::TNamedLabel{label.label(), label.value()});
        }

        auto resolved = NYamlConfig::Resolve(tree, namedLabels);

        auto response = MakeHolder<TEvConsole::TEvResolveConfigResponse>();

        TStringStream resolvedStr;
        resolvedStr << resolved.second;

        response->Record.MutableResponse()->set_config(resolvedStr.Str());

        ctx.Send(ev->Sender, response.Release());
    } catch (const yexception& ex) {
        auto response = MakeHolder<TEvConsole::TEvGenericError>();
        response->Record.SetYdbStatus(Ydb::StatusIds::BAD_REQUEST);
        auto *issue = response->Record.AddIssues();
        issue->set_severity(NYql::TSeverityIds::S_ERROR);
        issue->set_message(ex.what());
        ctx.Send(ev->Sender, response.Release());
    }
}

void TConfigsManager::Handle(TEvConsole::TEvResolveAllConfigRequest::TPtr &ev, const TActorContext &ctx)
{
    auto &rec = ev->Get()->Record.GetRequest();
    try {
        auto config = rec.config();
        auto tree = NFyaml::TDocument::Parse(config);

        for (auto &volatileConfig : rec.volatile_configs()) {
            auto str = volatileConfig.config();
            auto d = NFyaml::TDocument::Parse(str);
            if (d.Root().Type() != NFyaml::ENodeType::Sequence) {
                auto node = d.Root().Map().at("selector_config");
                NYamlConfig::AppendVolatileConfigs(tree, node);
            } else {
                NYamlConfig::AppendVolatileConfigs(tree, d);
            }
        }

        auto resolved = NYamlConfig::ResolveAll(tree);

        auto Response = MakeHolder<TEvConsole::TEvResolveAllConfigResponse>();

        auto convert = [] (const NYamlConfig::TLabel::EType& label) -> Ydb::DynamicConfig::YamlLabelExt::LabelType {
            switch(label) {
            case NYamlConfig::TLabel::EType::Negative:
                return Ydb::DynamicConfig::YamlLabelExt::NOT_SET;
            case NYamlConfig::TLabel::EType::Common:
                return Ydb::DynamicConfig::YamlLabelExt::COMMON;
            case NYamlConfig::TLabel::EType::Empty:
                return Ydb::DynamicConfig::YamlLabelExt::EMPTY;
            default:
                Y_ABORT("unexpected enum value");
            }
        };

        if (!rec.verbose_response()) {
            TStringStream resolvedStr;

            bool first = true;

            for (auto &[labelSets, config] : resolved.Configs) {
                if (!first) {
                    resolvedStr << "\n";
                }
                resolvedStr << "---\n";
                resolvedStr << "# applicable to: \n";
                for (auto &labelSet : labelSets) {
                    resolvedStr << "# [";
                    for (size_t i = 0; i < labelSet.size(); ++i) {
                        auto &label = labelSet[i];
                        resolvedStr << resolved.Labels[i] << ":" << (
                            label.Type == NYamlConfig::TLabel::EType::Common   ? label.Value.Quote() :
                            label.Type == NYamlConfig::TLabel::EType::Negative ? " - "               :
                                                                                 " _ "               )
                                << ", ";
                    }
                    resolvedStr << "] \n";
                }
                resolvedStr << config.second << Endl;
                first = false;
            }

            Response->Record.MutableResponse()->set_config(resolvedStr.Str());
        } else {
            for (auto &[labelSets, config] : resolved.Configs) {
                auto *serConfig = Response->Record.MutableResponse()->add_configs();
                for (auto &labelSet : labelSets) {
                    auto *serLabelSet = serConfig->add_label_sets();
                    for (size_t i = 0; i < labelSet.size(); ++i) {
                        auto &label = labelSet[i];
                        auto &name = resolved.Labels[i];
                        auto* serLabel = serLabelSet->add_labels();
                        serLabel->set_label(name);
                        serLabel->set_type(convert(label.Type));
                        serLabel->set_value(label.Value);
                    }
                }
                TStringStream configStr;
                configStr << config.second;
                serConfig->set_config(configStr.Str());
            }
        }

        ctx.Send(ev->Sender, Response.Release());
    } catch (const yexception& ex) {
        auto response = MakeHolder<TEvConsole::TEvGenericError>();
        response->Record.SetYdbStatus(Ydb::StatusIds::BAD_REQUEST);
        auto *issue = response->Record.AddIssues();
        issue->set_severity(NYql::TSeverityIds::S_ERROR);
        issue->set_message(ex.what());
        ctx.Send(ev->Sender, response.Release());
    }
}

void TConfigsManager::Handle(TEvConsole::TEvAddVolatileConfigRequest::TPtr &ev, const TActorContext &ctx)
{
    auto &rec = ev->Get()->Record.GetRequest();

    try {
        auto response = MakeHolder<TEvConsole::TEvAddVolatileConfigResponse>();
        auto cfg = rec.config();
        auto metadata = NYamlConfig::GetVolatileMetadata(cfg);

        if (!metadata.Id || !metadata.Cluster || !metadata.Version) {
            ythrow yexception() << "Invalid metadata";
        }

        cfg = NYamlConfig::ReplaceMetadata(cfg, metadata);

        auto clusterName = metadata.Cluster.value();
        auto id = metadata.Id.value();
        auto version = metadata.Version.value();

        auto doc = NFyaml::TDocument::Parse(cfg);
        NYamlConfig::ValidateVolatileConfig(doc);
        auto node = doc.Root().Map().at("selector_config");

        if (VolatileYamlConfigs.empty() || VolatileYamlConfigs.rbegin()->first + 1 == id) {
            auto config = MainYamlConfig;
            auto tree = NFyaml::TDocument::Parse(config);

            for (auto &[_, config] : VolatileYamlConfigs) {
                auto doc = NFyaml::TDocument::Parse(config);
                auto node = doc.Root().Map().at("selector_config");
                NYamlConfig::AppendVolatileConfigs(tree, node);
            }

            NYamlConfig::AppendVolatileConfigs(tree, node);

            auto resolved = NYamlConfig::ResolveAll(tree);

            for (auto &[_, config] : resolved.Configs) {
                auto cfg = NYamlConfig::YamlToProto(config.second, true);
            }

            if (ClusterName != clusterName) {
                ythrow yexception() << "ClusterName mismatch"
                    << " expected " << ClusterName
                    << " but got " << clusterName;
            }

            if (YamlVersion != version) {
                ythrow yexception() << "Version mismatch"
                    << " expected " << YamlVersion
                    << " but got " << version;
            }

            VolatileYamlConfigs.try_emplace(id, cfg);

            auto resp = MakeHolder<TConfigsProvider::TEvPrivate::TEvUpdateYamlConfig>(
                MainYamlConfig,
                VolatileYamlConfigs);
            ctx.Send(ConfigsProvider, resp.Release());
        } else if (auto it = VolatileYamlConfigs.find(id); it == VolatileYamlConfigs.end() || it->second != cfg) {
            ythrow yexception() << "Config already exists";
        }

        ctx.Send(ev->Sender, response.Release());
    } catch (const yexception& ex) {
        auto response = MakeHolder<TEvConsole::TEvGenericError>();
        response->Record.SetYdbStatus(Ydb::StatusIds::BAD_REQUEST);
        auto *issue = response->Record.AddIssues();
        issue->set_severity(NYql::TSeverityIds::S_ERROR);
        issue->set_message(ex.what());
        ctx.Send(ev->Sender, response.Release());
    }
}

void TConfigsManager::Handle(TEvConsole::TEvRemoveVolatileConfigRequest::TPtr &ev, const TActorContext &ctx)
{
    auto &rec = ev->Get()->Record.GetRequest();

    try {
        if (!rec.force()) {
            if (ClusterName != rec.identity().cluster()) {
                ythrow yexception() << "ClusterName mismatch"
                    << " expected " << ClusterName
                    << " but got " << rec.identity().cluster();
            }

            if (YamlVersion != rec.identity().version()) {
                ythrow yexception() << "Version mismatch"
                    << " expected " << YamlVersion
                    << " but got " << rec.identity().version();
            }
        }

        int toRemove = 0;

        for (auto &id : rec.ids().ids()) {
            toRemove += (VolatileYamlConfigs.find(id) != VolatileYamlConfigs.end()) ? 1 : 0;
        }

        if (rec.all()) {
            VolatileYamlConfigs.clear();
        } else if (rec.ids().ids_size() == toRemove) {
            for (auto &id : rec.ids().ids()) {
                VolatileYamlConfigs.erase(id);
            }
        } else {
            ythrow yexception() << "Incorrect id('s)";
        }

        auto resp = MakeHolder<TConfigsProvider::TEvPrivate::TEvUpdateYamlConfig>(
            MainYamlConfig,
            VolatileYamlConfigs);
        ctx.Send(ConfigsProvider, resp.Release());

        auto response = MakeHolder<TEvConsole::TEvRemoveVolatileConfigResponse>();
        ctx.Send(ev->Sender, response.Release());
    } catch (const yexception& ex) {
        auto response = MakeHolder<TEvConsole::TEvGenericError>();
        response->Record.SetYdbStatus(Ydb::StatusIds::BAD_REQUEST);
        auto *issue = response->Record.AddIssues();
        issue->set_severity(NYql::TSeverityIds::S_ERROR);
        issue->set_message(ex.what());
        ctx.Send(ev->Sender, response.Release());
    }
}

void TConfigsManager::Handle(TEvInterconnect::TEvNodesInfo::TPtr &ev, const TActorContext &ctx)
{
    TxProcessor->ProcessTx(CreateTxCleanupSubscriptions(ev), ctx);
}

void TConfigsManager::Handle(TEvPrivate::TEvStateLoaded::TPtr &/*ev*/, const TActorContext &ctx)
{
    ctx.Send(ConfigsProvider, new TConfigsProvider::TEvPrivate::TEvSetConfigs(ConfigIndex.GetConfigItems()));
    ctx.Send(ConfigsProvider, new TConfigsProvider::TEvPrivate::TEvSetSubscriptions(SubscriptionIndex.GetSubscriptions()));
    ctx.Send(GetNameserviceActorId(), new TEvInterconnect::TEvListNodes());
    if (!MainYamlConfig.empty()) {
        ctx.Send(ConfigsProvider, new TConfigsProvider::TEvPrivate::TEvUpdateYamlConfig(MainYamlConfig, DatabaseYamlConfigs, VolatileYamlConfigs));
    }
    ScheduleLogCleanup(ctx);
}

void TConfigsManager::Handle(TEvPrivate::TEvCleanupSubscriptions::TPtr &/*ev*/, const TActorContext &ctx)
{
    ctx.Send(GetNameserviceActorId(), new TEvInterconnect::TEvListNodes());
}

void TConfigsManager::ForwardToConfigsProvider(TAutoPtr<IEventHandle> &ev, const TActorContext &ctx)
{
    ctx.Forward(ev, ConfigsProvider);
}

void TConfigsManager::ScheduleSubscriptionsCleanup(const TActorContext &ctx)
{
    auto *event = new TConfigsManager::TEvPrivate::TEvCleanupSubscriptions;
    SubscriptionsCleanupTimerCookieHolder.Reset(ISchedulerCookie::Make2Way());
    CreateLongTimer(ctx, TDuration::Minutes(5),
                    new IEventHandle(SelfId(), SelfId(), event),
                    AppData(ctx)->SystemPoolId,
                    SubscriptionsCleanupTimerCookieHolder.Get());
}

void TConfigsManager::CleanupLog(const TActorContext &ctx)
{
    TxProcessor->ProcessTx(CreateTxLogCleanup(), ctx);
}

void TConfigsManager::ScheduleLogCleanup(const TActorContext &ctx)
{
    LogCleanupTimerCookieHolder.Reset(ISchedulerCookie::Make2Way());
    CreateLongTimer(ctx, TDuration::Minutes(15),
                    new IEventHandle(SelfId(), SelfId(), new TEvPrivate::TEvCleanupLog),
                    AppData(ctx)->SystemPoolId,
                    LogCleanupTimerCookieHolder.Get());
}

void TConfigsManager::HandleUnauthorized(TEvConsole::TEvReplaceYamlConfigRequest::TPtr &ev, const TActorContext &) {
    NACLib::TUserToken token(ev->Get()->Record.GetUserToken());
    AuditLogReplaceConfigTransaction(
        /* peer = */ ev->Get()->Record.GetPeerName(),
        /* userSID = */ token.GetUserSID(),
        /* sanitizedToken = */ token.GetSanitizedToken(),
        /* oldConfig = */ MainYamlConfig,
        /* newConfig = */ ev->Get()->Record.GetRequest().config(),
        /* reason = */ "Unauthorized.",
        /* success = */ false);
}

void TConfigsManager::HandleUnauthorized(TEvConsole::TEvSetYamlConfigRequest::TPtr &ev, const TActorContext &) {
    NACLib::TUserToken token(ev->Get()->Record.GetUserToken());
    AuditLogReplaceConfigTransaction(
        /* peer = */ ev->Get()->Record.GetPeerName(),
        /* userSID = */ token.GetUserSID(),
        /* sanitizedToken = */ token.GetSanitizedToken(),
        /* oldConfig = */ MainYamlConfig,
        /* newConfig = */ ev->Get()->Record.GetRequest().config(),
        /* reason = */ "Unauthorized.",
        /* success = */ false);
}

void TConfigsManager::SendInReply(const TActorId& sender, const TActorId& icSession, std::unique_ptr<IEventBase> ev, ui64 cookie) {
    auto h = std::make_unique<IEventHandle>(sender, SelfId(), ev.release(), 0, cookie);
    if (icSession) {
        h->Rewrite(TEvInterconnect::EvForward, icSession);
    }
    TActivationContext::Send(h.release());
}

} // namespace NKikimr::NConsole
