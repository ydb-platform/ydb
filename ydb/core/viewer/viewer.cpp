#include "viewer.h"
#include <ydb/core/base/http_database_param.h>
#include "counters_hosts.h"
#include "viewer_bridge_storage.h"
#include "viewer_healthcheck.h"
#include "json_handlers.h"
#include "log.h"
#include "viewer_request.h"
#include "viewer_tenantinfo_access.h"
#include <library/cpp/mime/types/mime.h>
#include <library/cpp/monlib/service/pages/templates.h>
#include <library/cpp/protobuf/json/proto2json.h>
#include <util/generic/algorithm.h>
#include <util/stream/file.h>
#include <util/system/fstat.h>
#include <util/string/join.h>
#include <util/string/split.h>
#include <ydb/core/base/appdata.h>
#include <ydb/core/base/auth.h>
#include <ydb/core/base/path.h>
#include <ydb/core/base/statestorage.h>
#include <ydb/core/base/tabletid.h>
#include <ydb/core/base/tablet_types.h>
#include <ydb/core/mon/mon.h>
#include <ydb/core/node_whiteboard/node_whiteboard.h>
#include <ydb/core/util/wildcard.h>
#include <ydb/library/aclib/aclib.h>
#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <util/system/hostname.h>
#include <ydb/library/actors/core/mon.h>
#include <yql/essentials/public/issue/yql_issue_message.h>
#include <ydb/public/api/protos/ydb_monitoring.pb.h>
#include <deque>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::VIEWER

template<>
void Out<std::vector<ui32>>(IOutputStream& o, const std::vector<ui32>& v) {
    for (size_t i = 0; i < v.size(); ++i) {
        if (i > 0) {
            o << ',';
        }
        o << v[i];
    }
}

namespace NKikimr::NViewer {

using namespace NNodeWhiteboard;

namespace {

bool IsPathParameter(TStringBuf name) {
    return name == "database" || name == "database_path" || name == "tenant" || name == "path" || name == "topic";
}

TString NormalizePathValue(TStringBuf key, TStringBuf value, const std::function<TString(TStringBuf)>& normalizer, bool pathList = false) {
    if (pathList && key == "path") {
        auto paths = StringSplitter(value).Split(',').ToList<TString>();
        for (auto& path : paths) {
            path = normalizer(path);
        }
        return JoinSeq(',', paths);
    }
    if (!value.empty() && (key == "database" || key == "database_path" || key == "tenant")) {
        TString database(value);
        if (AppData()->FeatureFlags.GetEnableRelativePaths()) {
            database = PrependDomainIfNeeded("/" + AppData()->DomainsInfo->GetDomain()->Name, database);
        }
        return normalizer(CanonizePath(database));
    }
    return normalizer(value);
}

enum class EViewerEndpointAccessType {
    Administration,
    Monitoring,
    Viewer,
    Database,
    Any
};

struct TEndpointAccessSettings {
    EViewerEndpointAccessType AccessType = EViewerEndpointAccessType::Database;
    bool RequireDatabaseParam = false;
};

struct TEndpointAccessRule {
    TStringBuf Path;
    TEndpointAccessSettings Settings;
};

// Returns the legacy /X/json/Y alias of the /X/Y path, or an empty string if the path has no such alias.
TString GetLegacyJsonPathAlias(TStringBuf path) {
    path.SkipPrefix("/");
    TStringBuf prefix;
    TStringBuf rest;
    if (!path.TrySplit('/', prefix, rest) || rest.StartsWith("json/")) {
        return {};
    }
    return TStringBuilder() << '/' << prefix << "/json/" << rest;
}

}

TCgiParameters NormalizePathParameters(TCgiParameters params, const std::shared_ptr<const std::function<TString(TStringBuf)>>& normalizer, bool pathList) {
    if (normalizer) {
        for (auto& [key, value] : params) {
            if (IsPathParameter(key)) {
                value = NormalizePathValue(key, value, *normalizer, pathList);
            }
        }
    }
    return params;
}

void NormalizePathParameters(NJson::TJsonValue& params, const std::shared_ptr<const std::function<TString(TStringBuf)>>& normalizer, bool pathList) {
    if (!params.IsMap() || !normalizer) {
        return;
    }
    for (auto& [key, value] : params.GetMapSafe()) {
        if (!IsPathParameter(key)) {
            continue;
        }
        if (value.IsString()) {
            value = NormalizePathValue(key, value.GetString(), *normalizer, pathList);
        } else if (value.IsArray()) {
            for (auto& item : value.GetArraySafe()) {
                if (item.IsString()) {
                    item = NormalizePathValue(key, item.GetString(), *normalizer);
                }
            }
        }
    }
}

extern void InitViewerJsonHandlers(TJsonHandlers& jsonHandlers);
extern void InitViewerBrowseJsonHandlers(TJsonHandlers& jsonHandlers);
extern void InitPDiskJsonHandlers(TJsonHandlers& jsonHandlers);
extern void InitVDiskJsonHandlers(TJsonHandlers& jsonHandlers);
extern void InitOperationJsonHandlers(TJsonHandlers& jsonHandlers);
extern void InitQueryJsonHandlers(TJsonHandlers& jsonHandlers);
extern void InitSchemeJsonHandlers(TJsonHandlers& jsonHandlers);

class TViewer : public TActorBootstrapped<TViewer>, public IViewer {
public:
    static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
        return NKikimrServices::TActivity::TABLET_MONITORING_PROXY;
    }

    TViewer(const TKikimrRunConfig& kikimrRunConfig)
        : KikimrRunConfig(kikimrRunConfig)
    {
        CurrentMonitoringPort = KikimrRunConfig.AppConfig.GetMonitoringConfig().GetMonitoringPort();
        CurrentWorkerName = TStringBuilder() << FQDNHostName() << ":" << CurrentMonitoringPort;
        Proto2JsonConfig
            .SetFormatOutput(false)
            .SetEnumMode(NProtobufJson::TProto2JsonConfig::EnumName);
    }

    void Bootstrap(const TActorContext& ctx) {
        Become(&TThis::StateWork);
        StorageStatsScheduler = Register(CreateStorageStatsScheduler());
        NActors::TMon* mon = AppData(ctx)->Mon;
        if (mon) {
            TVector<TString> databaseAllowedSIDs;
            TVector<TString> monitoringAllowedSIDs;
            TVector<TString> administrationAllowedSIDs;
            {
                const auto& protoAllowedSIDs = KikimrRunConfig.AppConfig.GetDomainsConfig().GetSecurityConfig().GetDatabaseAllowedSIDs();
                for (const auto& sid : protoAllowedSIDs) {
                    databaseAllowedSIDs.emplace_back(sid);
                }
            }
            {
                const auto& protoAllowedSIDs = KikimrRunConfig.AppConfig.GetDomainsConfig().GetSecurityConfig().GetViewerAllowedSIDs();
                for (const auto& sid : protoAllowedSIDs) {
                    databaseAllowedSIDs.emplace_back(sid);
                    ViewerAllowedSIDs.emplace_back(sid);
                }
            }
            {
                const auto& protoAllowedSIDs = KikimrRunConfig.AppConfig.GetDomainsConfig().GetSecurityConfig().GetMonitoringAllowedSIDs();
                for (const auto& sid : protoAllowedSIDs) {
                    databaseAllowedSIDs.emplace_back(sid);
                    ViewerAllowedSIDs.emplace_back(sid);
                    monitoringAllowedSIDs.emplace_back(sid);
                }
            }
            {
                const auto& protoAllowedSIDs = KikimrRunConfig.AppConfig.GetDomainsConfig().GetSecurityConfig().GetAdministrationAllowedSIDs();
                for (const auto& sid : protoAllowedSIDs) {
                    databaseAllowedSIDs.emplace_back(sid);
                    ViewerAllowedSIDs.emplace_back(sid);
                    monitoringAllowedSIDs.emplace_back(sid);
                    administrationAllowedSIDs.emplace_back(sid);
                }
            }
            mon->RegisterActorPage({
                .RelPath = "viewer",
                .ActorSystem = ctx.ActorSystem(),
                .ActorId = ctx.SelfID,
                .AuthMode = TMon::EAuthMode::Enforce,
                .AllowedSIDs = databaseAllowedSIDs,
            });
            mon->RegisterActorPage({
                .Title = "Viewer",
                .RelPath = "viewer/v2",
                .ActorSystem = ctx.ActorSystem(),
                .ActorId = ctx.SelfID,
            });
            mon->RegisterActorPage({
                .Title = "Monitoring",
                .RelPath = "monitoring",
                .ActorSystem = ctx.ActorSystem(),
                .ActorId = ctx.SelfID,
                .AuthMode = TMon::EAuthMode::Disabled,
            });
            const bool requireCountersAuth = KikimrRunConfig.AppConfig.GetMonitoringConfig().GetRequireCountersAuthentication();
            mon->RegisterActorPage({
                .RelPath = "counters/hosts",
                .ActorSystem = ctx.ActorSystem(),
                .ActorId = ctx.SelfID,
                .AuthMode = requireCountersAuth ? TMon::EAuthMode::Enforce : TMon::EAuthMode::Disabled,
                .AllowedSIDs = requireCountersAuth ? ViewerAllowedSIDs : TVector<TString>(),
            });
            // Healthcheck: extract user token for handler-side checks.
            // Do not enforce monitoring AllowedSIDs here.
            mon->RegisterActorHandler({
                .Path = "/healthcheck",
                .Handler = ctx.SelfID,
                .AuthMode = TMon::EAuthMode::Relaxed,
                // No AllowedSIDs: access is enforced in the handler when required.
            });
            mon->RegisterActorPage({
                .RelPath = "vdisk",
                .ActorSystem = ctx.ActorSystem(),
                .ActorId = ctx.SelfID,
                .AuthMode = TMon::EAuthMode::Enforce,
                .AllowedSIDs = ViewerAllowedSIDs,
            });
            mon->RegisterActorPage({
                .RelPath = "pdisk",
                .ActorSystem = ctx.ActorSystem(),
                .ActorId = ctx.SelfID,
                .AuthMode = TMon::EAuthMode::Enforce,
                .AllowedSIDs = ViewerAllowedSIDs,
            });
            mon->RegisterActorPage({
                .RelPath = "operation",
                .ActorSystem = ctx.ActorSystem(),
                .ActorId = ctx.SelfID,
                .AuthMode = TMon::EAuthMode::Enforce,
                .AllowedSIDs = databaseAllowedSIDs,
            });
            mon->RegisterActorPage({
                .RelPath = "query",
                .ActorSystem = ctx.ActorSystem(),
                .ActorId = ctx.SelfID,
                .AuthMode = TMon::EAuthMode::Enforce,
                .AllowedSIDs = databaseAllowedSIDs,
            });
            mon->RegisterActorPage({
                .RelPath = "scheme",
                .ActorSystem = ctx.ActorSystem(),
                .ActorId = ctx.SelfID,
                .AuthMode = TMon::EAuthMode::Enforce,
                .AllowedSIDs = databaseAllowedSIDs,
            });
            mon->RegisterActorPage({
                .RelPath = "storage",
                .ActorSystem = ctx.ActorSystem(),
                .ActorId = ctx.SelfID,
                .AuthMode = TMon::EAuthMode::Enforce,
                .AllowedSIDs = databaseAllowedSIDs,
            });
            if (!KikimrRunConfig.AppConfig.GetMonitoringConfig().GetHideHttpEndpoint()) {
                auto whiteboardServiceId = NNodeWhiteboard::MakeNodeWhiteboardServiceId(ctx.SelfID.NodeId());
                ctx.Send(whiteboardServiceId, new NNodeWhiteboard::TEvWhiteboard::TEvSystemStateAddEndpoint(
                    "http-mon", Sprintf(":%d", KikimrRunConfig.AppConfig.GetMonitoringConfig().GetMonitoringPort())));
            }

            AllowOrigin = KikimrRunConfig.AppConfig.GetMonitoringConfig().GetAllowOrigin();

            InitViewerJsonHandlers(JsonHandlers);
            InitPDiskJsonHandlers(JsonHandlers);
            InitVDiskJsonHandlers(JsonHandlers);
            InitOperationJsonHandlers(JsonHandlers);
            InitQueryJsonHandlers(JsonHandlers);
            InitSchemeJsonHandlers(JsonHandlers);
            InitViewerBrowseJsonHandlers(JsonHandlers);

            for (const auto& handler : JsonHandlers.JsonHandlersList) {
                // temporary handling of old paths
                const TString oldPath = GetLegacyJsonPathAlias(handler);
                Y_ENSURE(!oldPath.empty());
                JsonHandlers.JsonHandlersIndex[oldPath] = JsonHandlers.JsonHandlersIndex[handler];
            }

            auto applyAccessRule = [this](const TEndpointAccessRule& rule) {
                EndpointAccess[TString(rule.Path)] = rule.Settings;

                // The legacy alias of the endpoint has the same access settings.
                const TString oldPath = GetLegacyJsonPathAlias(rule.Path);
                Y_ENSURE(!oldPath.empty());
                EndpointAccess[oldPath] = rule.Settings;
            };

            auto applyAccessRules = [&](std::initializer_list<TEndpointAccessRule> rules) {
                for (const auto& rule : rules) {
                    applyAccessRule(rule);
                }
            };

            const bool enableExtraSidsControl = AppData()->FeatureFlags.GetEnableExtraSidsControlForHttpViewer();
            if (enableExtraSidsControl) {
                // Every endpoint must be registered with an explicit access level below,
                // see GetEndpointAccessType.
                applyAccessRules({
                    // /X/json/Y aliases are registered automatically for every /X/Y endpoint.

                    // Administration-level endpoints.
                    {"/viewer/bscontrollerinfo", {EViewerEndpointAccessType::Administration}},

                    // Monitoring-level endpoints.
                    // restart pdisk and evict vdisk endpoints below have some query-parameters,
                    // which require Administration-level access. This is checked in the handler.
                    // So the Monitoring-level access is not always enough for a successful call.
                    {"/pdisk/restart", {EViewerEndpointAccessType::Monitoring}},
                    {"/vdisk/evict", {EViewerEndpointAccessType::Monitoring}},

                    // Viewer-level endpoints
                    {"/pdisk/info", {EViewerEndpointAccessType::Viewer}},
                    {"/pdisk/status", {EViewerEndpointAccessType::Viewer}},
                    {"/vdisk/vdiskstat", {EViewerEndpointAccessType::Viewer}},
                    {"/vdisk/getblob", {EViewerEndpointAccessType::Viewer}},
                    {"/vdisk/blobindexstat", {EViewerEndpointAccessType::Viewer}},
                    {"/viewer/hiveinfo", {EViewerEndpointAccessType::Viewer}},
                    {"/viewer/hivestats", {EViewerEndpointAccessType::Viewer}},
                    {"/viewer/counters", {EViewerEndpointAccessType::Viewer}},
                    {"/viewer/graph", {EViewerEndpointAccessType::Viewer}},
                    {"/viewer/tenants", {EViewerEndpointAccessType::Viewer}},
                    {"/viewer/storage", {EViewerEndpointAccessType::Viewer}},
                    {"/viewer/peers", {EViewerEndpointAccessType::Viewer}},
                    {"/viewer/nodeinfo", {EViewerEndpointAccessType::Viewer}},
                    {"/viewer/pdiskinfo", {EViewerEndpointAccessType::Viewer}},
                    {"/viewer/vdiskinfo", {EViewerEndpointAccessType::Viewer}},
                    {"/viewer/bsgroupinfo", {EViewerEndpointAccessType::Viewer}},
                    {"/viewer/multipart_counter", {EViewerEndpointAccessType::Viewer}},
                    {"/viewer/simple_counter", {EViewerEndpointAccessType::Viewer}},
                    {"/viewer/sse_counter", {EViewerEndpointAccessType::Viewer}},
                    {"/viewer/groups", {EViewerEndpointAccessType::Viewer}},
                    {"/viewer/cluster", {EViewerEndpointAccessType::Viewer}},
                    {"/viewer/config", {EViewerEndpointAccessType::Viewer}},
                    {"/viewer/compute", {EViewerEndpointAccessType::Viewer}},
                    {"/viewer/netinfo", {EViewerEndpointAccessType::Viewer}},
                    {"/viewer/topicinfo", {EViewerEndpointAccessType::Viewer}},
                    {"/viewer/storage_usage", {EViewerEndpointAccessType::Viewer}},
                    {"/storage/nbs", {EViewerEndpointAccessType::Viewer}},
                    {"/viewer/pqconsumerinfo", {EViewerEndpointAccessType::Viewer}},
                    {"/viewer/tabletcounters", {EViewerEndpointAccessType::Viewer}},
                    {"/viewer/labeledcounters", {EViewerEndpointAccessType::Viewer}},
                    {"/viewer/metainfo", {EViewerEndpointAccessType::Viewer}},
                    {"/viewer/browse", {EViewerEndpointAccessType::Viewer}},
                    {"/viewer/content", {EViewerEndpointAccessType::Viewer}},
                    // `/viewer/render` is used by GraphShard metrics rendering.
                    // It may expose cluster-level metrics, so it's intentionally restricted to Viewer access.
                    // Before changing it back to Database access, ensure that only database-scoped metrics are returned.
                    {"/viewer/render", {EViewerEndpointAccessType::Viewer}},

                    // Database-level endpoints that require explicit database parameter for strict database tokens.
                    {"/storage/groups", {EViewerEndpointAccessType::Database, true}},
                    {"/operation/get", {EViewerEndpointAccessType::Database, true}},
                    {"/operation/list", {EViewerEndpointAccessType::Database, true}},
                    {"/operation/cancel", {EViewerEndpointAccessType::Database, true}},
                    {"/operation/forget", {EViewerEndpointAccessType::Database, true}},
                    {"/query/script/execute", {EViewerEndpointAccessType::Database, true}},
                    {"/query/script/fetch", {EViewerEndpointAccessType::Database, true}},
                    {"/scheme/directory", {EViewerEndpointAccessType::Database, true}},
                    {"/viewer/topic_data", {EViewerEndpointAccessType::Database, true}},
                    {"/viewer/feature_flags", {EViewerEndpointAccessType::Database, true}},
                    {"/viewer/sysinfo", {EViewerEndpointAccessType::Database, true}},
                    {"/viewer/autocomplete", {EViewerEndpointAccessType::Database, true}},
                    {"/viewer/nodelist", {EViewerEndpointAccessType::Database, true}},
                    {"/viewer/nodes", {EViewerEndpointAccessType::Database, true}},
                    {"/viewer/tabletinfo", {EViewerEndpointAccessType::Database, true}},
                    {"/viewer/describe", {EViewerEndpointAccessType::Database, true}},
                    {"/viewer/describe_replication", {EViewerEndpointAccessType::Database, true}},
                    {"/viewer/describe_transfer", {EViewerEndpointAccessType::Database, true}},
                    {"/viewer/describe_topic", {EViewerEndpointAccessType::Database, true}},
                    {"/viewer/describe_consumer", {EViewerEndpointAccessType::Database, true}},
                    {"/viewer/commit_offset", {EViewerEndpointAccessType::Database, true}},
                    {"/viewer/hotkeys", {EViewerEndpointAccessType::Database, true}},
                    {"/viewer/put_record", {EViewerEndpointAccessType::Database, true}},
                    {"/viewer/tenantinfo", {EViewerEndpointAccessType::Database, true}},
                    {"/viewer/whoami", {EViewerEndpointAccessType::Database, true}},
                    {"/viewer/query", {EViewerEndpointAccessType::Database, true}},
                    {"/viewer/acl", {EViewerEndpointAccessType::Database, true}},
                    {"/viewer/check_access", {EViewerEndpointAccessType::Database, true}},
                    {"/viewer/plan2svg", {EViewerEndpointAccessType::Database, true}},
                    {"/viewer/computation_graph", {EViewerEndpointAccessType::Database, true}},
                    {"/viewer/storage_stats", {EViewerEndpointAccessType::Database, true}},
                    {"/viewer/database_stats", {EViewerEndpointAccessType::Database, true}},
                    // The effective access level of healthcheck endpoint is checked in the handler:
                    // it requires the Monitoring level, except for the prometheus format,
                    // which is checked separately (see RequireHealthcheckAuthentication).
                    {"/viewer/healthcheck", {EViewerEndpointAccessType::Database, false}},
                });
            }
            // Endpoints which are intentionally available to anyone.
            // The capabilities handler is used to discover capabilities, including auth requirements,
            // so it must be always available without authentication, regardless of any feature flags.
            applyAccessRule({"/viewer/capabilities", {EViewerEndpointAccessType::Any, false}});

            auto addV2JsonAlias = [&](TStringBuf aliasPath, TStringBuf canonicalPath) {
                JsonHandlers.JsonHandlersIndex[TString(aliasPath)] = JsonHandlers.JsonHandlersIndex[TString(canonicalPath)];
                const auto it = EndpointAccess.find(canonicalPath);
                if (it != EndpointAccess.end()) {
                    EndpointAccess[TString(aliasPath)] = it->second;
                }
            };

            // TODO: redirect of very old paths
            addV2JsonAlias("/viewer/v2/json/config", "/viewer/config");
            addV2JsonAlias("/viewer/v2/json/sysinfo", "/viewer/sysinfo");
            addV2JsonAlias("/viewer/v2/json/pdiskinfo", "/viewer/pdiskinfo");
            addV2JsonAlias("/viewer/v2/json/vdiskinfo", "/viewer/vdiskinfo");
            addV2JsonAlias("/viewer/v2/json/storage", "/viewer/storage");
            addV2JsonAlias("/viewer/v2/json/nodelist", "/viewer/nodelist");
            addV2JsonAlias("/viewer/v2/json/tabletinfo", "/viewer/tabletinfo");
            addV2JsonAlias("/viewer/v2/json/nodeinfo", "/viewer/nodeinfo");

            struct TEndpointAuthSettings {
                const TMon::EAuthMode AuthMode;
                const TVector<TString>& AllowedSIDs;
            };
            auto resolveEndpointAuth = [&](const TString& path) -> TEndpointAuthSettings {
                switch (GetEndpointAccessType(path)) {
                    case EViewerEndpointAccessType::Administration:
                        return {TMon::EAuthMode::Enforce, administrationAllowedSIDs};
                    case EViewerEndpointAccessType::Monitoring:
                        return {TMon::EAuthMode::Enforce, monitoringAllowedSIDs};
                    case EViewerEndpointAccessType::Viewer:
                        return {TMon::EAuthMode::Enforce, ViewerAllowedSIDs};
                    case EViewerEndpointAccessType::Database:
                        return {TMon::EAuthMode::Enforce, databaseAllowedSIDs};
                    case EViewerEndpointAccessType::Any: {
                        static const TVector<TString> emptyAllowedSIDs; // empty list allows any SID to proceed
                        return {TMon::EAuthMode::Disabled, emptyAllowedSIDs};
                    }
                }
                // The switch above is exhaustive, so this code is unreachable.
                // It is still required, otherwise the compiler complains about a missing return.
                Y_ABORT("unknown access type of the endpoint %s", path.c_str());
            };

            for (const auto& [path, handler] : JsonHandlers.JsonHandlersIndex) {
                // temporary handling of new handlers
                if (handler->IsHttpEvent()) {
                    const auto auth = resolveEndpointAuth(path);
                    mon->RegisterActorHandler({
                        .Path = path,
                        .Handler = ctx.SelfID,
                        .AuthMode = auth.AuthMode,
                        .AllowedSIDs = auth.AllowedSIDs,
                        .ExtractDatabaseUserToken = path == "/viewer/capabilities",
                    });
                }

                if (enableExtraSidsControl) {
                    // Every handler path must have an explicit access level, so it has to be registered
                    // in the rules above. Check it at the start: a path without an explicit access level
                    // is reported as an error by GetEndpointAccessType.
                    GetEndpointAccessType(path);
                }
            }
        }
        Schedule(TDuration::Seconds(10), new TEvents::TEvWakeup());
    }

    const TKikimrRunConfig& GetKikimrRunConfig() const override {
        return KikimrRunConfig;
    }

    void FillCORS(TStringBuilder& stream, const TRequestState& request);
    void FillTraceId(TStringBuilder& stream, const TRequestState& request);
    TString GetHTTPOK(const TRequestState& request, TString type, TString response, TInstant lastModified) override;
    TString GetChunkedHTTPOK(const TRequestState& request, TString contentType = {}) override;
    TString GetHTTPGATEWAYTIMEOUT(const TRequestState& request, TString type, TString response) override;
    TString GetHTTPBADREQUEST(const TRequestState& request, TString type, TString response) override;
    TString GETHTTPACCESSDENIED(const TRequestState& request, TString type, TString response) override;
    TString GetHTTPNOTFOUND(const TRequestState& request) override;
    TString GetHTTPINTERNALERROR(const TRequestState& request, TString contentType = {}, TString response = {}) override;
    TString GetHTTPFORWARD(const TRequestState& request, const TString& location, const TString& candidates) override;

    bool CheckAccessAdministration(const TRequestState& request) override {
        const auto userTokenObject = request.GetUserTokenObject();
        return IsAdministrator(AppData(), userTokenObject);
    }

    bool CheckAccessMonitoring(const TRequestState& request) override {
        auto userTokenObject = request.GetUserTokenObject();
        return IsAdministrator(AppData(), userTokenObject)
            || IsTokenAllowed(userTokenObject, AppData()->DomainsConfig.GetSecurityConfig().GetMonitoringAllowedSIDs());
    }

    bool CheckAccessViewer(const TRequestState& request) override {
        auto userTokenObject = request.GetUserTokenObject();
        return IsAdministrator(AppData(), userTokenObject)
            || IsTokenAllowed(userTokenObject, AppData()->DomainsConfig.GetSecurityConfig().GetMonitoringAllowedSIDs())
            || IsTokenAllowed(userTokenObject, AppData()->DomainsConfig.GetSecurityConfig().GetViewerAllowedSIDs());
    }

    static bool IsStaticGroup(ui32 groupId) {
        return groupId & 0x80000000 == 0;
    }

    TString GetGroupList(const auto& groups) {
        std::vector<ui32> groupIds;
        for (auto group : groups) {
            groupIds.push_back(group);
        }
        std::sort(groupIds.begin(), groupIds.end());
        TStringBuilder result;
        if (groups.empty()) {
            return result << "something";
        }
        result << "at least " << groups.size();
        if (groups.size() > 1) {
            result << " groups (";
        } else {
            result << " group (";
        }
        auto was_groups = 0;
        auto max_groups = 3;
        for (auto group : groupIds) {
            if (was_groups > 0) {
                result << ", ";
            }
            if (was_groups >= max_groups) {
                result << "...";
                break;
            }
            if (IsStaticGroup(group)) {
                result << "static ";
            }
            result << group;
            ++was_groups;
        }
        result << ")";
        return result;
    }

    void BSCError2JSON(const NKikimrBlobStorage::TConfigResponse& response, const TRequestState& request, NJson::TJsonValue& json, bool forced) override {
        bool forceRetryPossible = false;
        TString bscError;
        if (response.GroupsGetDisintegratedSize()) {
            bscError = TStringBuilder() << "Running this operation will cause " << GetGroupList(response.GetGroupsGetDisintegrated()) << " to become unavailable";
            forceRetryPossible = CheckAccessAdministration(request);
        } else if (response.GroupsGetDegradedSize()) {
            bscError = TStringBuilder() << "Running this operation will cause " << GetGroupList(response.GetGroupsGetDegraded()) << " to enter a critical state, one step away from becoming unavailable";
            forceRetryPossible = CheckAccessMonitoring(request);
        } else if (response.StatusSize()) {
            const auto& lastStatus = response.GetStatus(response.StatusSize() - 1);
            TVector<ui32> groups;
            for (auto& failParam: lastStatus.GetFailParam()) {
                if (failParam.HasGroupId()) {
                    groups.emplace_back(failParam.GetGroupId());
                } else if (failParam.HasGroupMapperError()) {
                    const auto& gme = failParam.GetGroupMapperError();
                    NJson::TJsonValue gmeJson;
                    NProtobufJson::Proto2Json(gme, gmeJson, Proto2JsonConfig);
                    json["groupMapperError"] = std::move(gmeJson);
                }
            }
            if (lastStatus.GetFailReason() == NKikimrBlobStorage::TConfigResponse::TStatus::kMayGetDegraded) {
                bscError = TStringBuilder() << "Running this operation will cause " << GetGroupList(groups) << " to enter a critical state, one step away from becoming unavailable";
                forceRetryPossible = CheckAccessMonitoring(request);
            } else if (lastStatus.GetFailReason() == NKikimrBlobStorage::TConfigResponse::TStatus::kMayLoseData) {
                bscError = TStringBuilder() << "Running this operation will cause " << GetGroupList(groups) << " to become unavailable";
                forceRetryPossible = CheckAccessAdministration(request);
            } else if (lastStatus.GetErrorDescription().find("failed to allocate group: no group options") != TString::npos) {
                bscError = "Failed to allocate group";
            }
        }
        if (bscError.empty()) {
            bscError = response.GetErrorDescription();
        }
        json["error"] = bscError;
        if (forceRetryPossible && !forced) {
            json["forceRetryPossible"] = true;
        }
    }

    static TString GetAddressWithoutPort(const TString& address) {
        auto pos = address.rfind(':');
        if (pos != TString::npos) {
            return address.substr(0, pos);
        }
        return address;
    }

    TString MakeForward(const TRequestState& request, const std::vector<ui32>& nodes) override {
        if (nodes.empty()) {
            return GetHTTPBADREQUEST(request, "text/plain", "Couldn't resolve database nodes");
        }
        if (!request.GetHeader("X-Forwarded-From-Node").empty()) {
            return GetHTTPBADREQUEST(request, "text/plain", "Can't do double forward");
        }
        // we expect that nodes order is the same for all requests
        TString address = GetAddressWithoutPort(request.GetRemoteAddr());
        ui64 hash = std::hash<TString>()(address);
        auto it = std::next(nodes.begin(), hash % nodes.size());

        TStringBuilder candidates;
        if (FromStringWithDefault<bool>(request.GetHeader("X-Get-Forwarded-Candidates"), false)) {
            candidates << "X-Forwarded-Remote-Addr: " << address << "\r\n";
            candidates << "X-Forwarded-Candidates: " << nodes << "\r\n";
            candidates << "X-Forwarded-Hash: " << hash << "\r\n";
        }
        TStringBuilder redirect;
        redirect << "/node/";
        redirect << *it;
        redirect << request.GetUri();
        return GetHTTPFORWARD(request, redirect, candidates);
    }

    std::unordered_map<TString, TActorId> RunningQueries;
    std::mutex RunningQueriesMutex;

    void AddRunningQuery(const TString& queryId, const TActorId& actorId) override {
        std::lock_guard guard(RunningQueriesMutex);
        RunningQueries[queryId] = actorId;
    }

    void EndRunningQuery(const TString& queryId, const TActorId& actorId) override {
        std::lock_guard guard(RunningQueriesMutex);
        auto it = RunningQueries.find(queryId);
        if (it != RunningQueries.end() && it->second == actorId) {
            RunningQueries.erase(it);
        }
    }

    TActorId FindRunningQuery(const TString& queryId) override {
        std::lock_guard guard(RunningQueriesMutex);
        auto it = RunningQueries.find(queryId);
        if (it != RunningQueries.end()) {
            return it->second;
        }
        return {};
    }

    NJson::TJsonValue GetCapabilities() override {
        std::lock_guard guard(JsonHandlersMutex);
        NJson::TJsonValue capabilities(NJson::JSON_MAP);
        for (const auto& [name, version] : JsonHandlers.Capabilities) {
            capabilities[name] = version;
        }
        return capabilities;
    }

    int GetCapabilityVersion(const TString& name) override {
        std::lock_guard guard(JsonHandlersMutex);
        return JsonHandlers.GetCapabilityVersion(name);
    }

    void RegisterVirtualHandler(
            NKikimrViewer::EObjectType parentObjectType,
            TVirtualHandlerType handler) override {
        VirtualHandlersByParentType.insert(std::make_pair(parentObjectType, TVirtualHandler(handler)));
    }

    TVector<const TVirtualHandler*> GetVirtualHandlers(NKikimrViewer::EObjectType type, const TString&/* path*/) const override {
        TVector<const TVirtualHandler*> handlers;
        auto its = VirtualHandlersByParentType.equal_range(type);
        for (auto it = its.first; it != its.second; ++it) {
            handlers.push_back(&it->second);
        }
        return handlers;
    }

    TContentHandler GetContentHandler(NKikimrViewer::EObjectType objectType) const override {
        auto rec = ContentHandlers.find(objectType);
        return (rec != ContentHandlers.end()) ? rec->second : (TContentHandler)nullptr;
    }

    void RegisterContentHandler(
        NKikimrViewer::EObjectType objectType,
        const TContentHandler& handler) override {
        if (handler) {
            ContentHandlers.emplace(objectType, handler);
        }
    }

private:
    TJsonHandlers JsonHandlers;
    std::mutex JsonHandlersMutex;
    std::unordered_map<TString, TString> Redirect307;
    THashMap<TString, TEndpointAccessSettings> EndpointAccess;
    TVector<TString> ViewerAllowedSIDs;
    const TKikimrRunConfig KikimrRunConfig;
    std::unordered_multimap<NKikimrViewer::EObjectType, TVirtualHandler> VirtualHandlersByParentType;
    std::unordered_map<NKikimrViewer::EObjectType, TContentHandler> ContentHandlers;
    TString AllowOrigin;
    ui32 CurrentMonitoringPort;
    TString CurrentWorkerName;
    NProtobufJson::TProto2JsonConfig Proto2JsonConfig;

    // An endpoint without an explicit access level requires the maximum (administration) one,
    // so a newly added endpoint is never exposed by accident.
    EViewerEndpointAccessType GetEndpointAccessType(const TString& path) const {
        const auto itAccess = EndpointAccess.find(path);
        if (itAccess != EndpointAccess.end()) {
            return itAccess->second.AccessType;
        }

        // The access level of the endpoint is missing in the rules, it must be added there.
        YDB_LOG_ERROR("Endpoint without an explicit access level", {"path", path});

        if (!AppData()->FeatureFlags.GetEnableExtraSidsControlForHttpViewer()) {
            return EViewerEndpointAccessType::Database;
        }
        return EViewerEndpointAccessType::Administration;
    }

    bool IsDatabaseAccessEndpoint(const TString& path) const {
        return GetEndpointAccessType(path) == EViewerEndpointAccessType::Database;
    }

    // Returns true if the token has sufficient access for the endpoint's required access level.
    // Used for old-style (non-IsHttpEvent) handlers where per-endpoint SID enforcement is not
    // done at the monitoring layer. Database-level endpoints are out of scope here, they are
    // checked by ValidateDatabaseScopedRequest instead.
    bool CheckNonDatabaseEndpointAccess(const TString& path, const TString& serializedToken) const {
        if (!AppData()->FeatureFlags.GetEnableExtraSidsControlForHttpViewer()) {
            return true;
        }
        const auto& sec = AppData()->DomainsConfig.GetSecurityConfig();
        switch (GetEndpointAccessType(path)) {
            case EViewerEndpointAccessType::Administration:
                return IsTokenAllowed(serializedToken, sec.GetAdministrationAllowedSIDs());
            case EViewerEndpointAccessType::Monitoring:
                return IsTokenAllowed(serializedToken, sec.GetMonitoringAllowedSIDs())
                    || IsTokenAllowed(serializedToken, sec.GetAdministrationAllowedSIDs());
            case EViewerEndpointAccessType::Viewer:
                return IsTokenAllowed(serializedToken, sec.GetViewerAllowedSIDs())
                    || IsTokenAllowed(serializedToken, sec.GetMonitoringAllowedSIDs())
                    || IsTokenAllowed(serializedToken, sec.GetAdministrationAllowedSIDs());
            case EViewerEndpointAccessType::Any:
                return true;
            case EViewerEndpointAccessType::Database:
                Y_ENSURE(false, "database-level endpoint is not expected here: " << path);
        }
        // The switch above is exhaustive, so this code is unreachable.
        // It is still required, otherwise the compiler complains about a missing return.
        Y_ABORT("unknown access type of the endpoint %s", path.c_str());
    }

    enum class EDatabaseScopedRequestValidationResult {
        Ok,
        DatabaseRequired,
    };

    EDatabaseScopedRequestValidationResult ValidateDatabaseScopedRequest(
        const TString& path,
        const TCgiParameters& params,
        const TStringBuf& method,
        const TStringBuf& body,
        const TStringBuf& contentType,
        const TString& serializedToken,
        TString& error) const
    {
        if (!AppData()->FeatureFlags.GetEnableExtraSidsControlForHttpViewer()) {
            return EDatabaseScopedRequestValidationResult::Ok;
        }
        if (!IsDatabaseAccessEndpoint(path)) {
            return EDatabaseScopedRequestValidationResult::Ok;
        }
        if (!IsStrictDatabaseOnlyToken(AppData(), serializedToken)) {
            return EDatabaseScopedRequestValidationResult::Ok;
        }
        const auto itAccess = EndpointAccess.find(path);
        if (itAccess != EndpointAccess.end() && itAccess->second.RequireDatabaseParam) {
            if (ExtractHttpDatabaseParam(params, method, body, contentType).empty()) {
                error = TStringBuilder() << "`database` is required for " << path;
                return EDatabaseScopedRequestValidationResult::DatabaseRequired;
            }
        }
        return EDatabaseScopedRequestValidationResult::Ok;
    }

    using TPoolSnapshot = std::shared_ptr<NSysView::TEvSysView::TEvGetStoragePoolsResponse>;
    using TBridgeModeRequest = TEvViewer::TEvGetDatabaseBridgeMode;

    std::weak_ptr<NSysView::TEvSysView::TEvGetStoragePoolsResponse> IndexedPools;
    TBridgePoolModeIndex PoolModes;
    std::deque<std::pair<TMonotonic, TBridgeModeRequest::TPtr>> BridgeModeWaiters;
    TActorId PoolRefreshAlias;
    TMonotonic PoolRefreshRetryAt;

    void ForgetExpiredBridgeModeWaiters(TMonotonic now) {
        while (!BridgeModeWaiters.empty() && BridgeModeWaiters.front().first <= now) {
            BridgeModeWaiters.pop_front();
        }
    }

    void ReplyBridgeMode(const TPoolSnapshot& pools, const TBridgeModeRequest::TPtr& ev) {
        if (IndexedPools.lock() != pools) {
            PoolModes = TBridgePoolModeIndex(pools->Record);
            IndexedPools = pools;
        }
        const auto mode = PoolModes.GetDatabaseMode(ev->Get()->PoolNames);
        Send(ev->Sender, new TEvViewer::TEvDatabaseBridgeMode(mode), 0, ev->Cookie);
    }

    void EndPoolRefresh() {
        if (PoolRefreshAlias) {
            UnregisterAlias(PoolRefreshAlias);
            PoolRefreshAlias = {};
        }
    }

    void RequestPoolRefresh(TMonotonic now) {
        if (PoolRefreshAlias && now < PoolRefreshRetryAt) {
            return;
        }
        EndPoolRefresh();
        PoolRefreshAlias = RegisterAlias();
        PoolRefreshRetryAt = now + TDuration::Seconds(10);
        NTabletPipe::SendData(PoolRefreshAlias, GetTabletPipe(MakeBSControllerID()), new NSysView::TEvSysView::TEvGetStoragePoolsRequest());
    }

    void Handle(TBridgeModeRequest::TPtr& ev) {
        const TMonotonic now = TActivationContext::Monotonic();
        ForgetExpiredBridgeModeWaiters(now);
        bool needUpdate = false;
        const auto pools = GetCachedStoragePools(needUpdate);
        if (needUpdate || !pools) {
            RequestPoolRefresh(now);
        }
        if (pools) {
            ReplyBridgeMode(pools, ev);
        } else {
            BridgeModeWaiters.emplace_back(now + TBridgeModeRequest::MaxWait, std::move(ev));
        }
    }

    void Handle(TEvents::TEvWakeup::TPtr&) {
        DeleteOldSharedCacheData();
        ForgetExpiredBridgeModeWaiters(TActivationContext::Monotonic());
        if (IndexedPools.expired()) {
            PoolModes = {};
        }
        Schedule(TDuration::Seconds(10), new TEvents::TEvWakeup());
    }

    std::unordered_map<TTabletId, TActorId> TabletPipes;

    static NTabletPipe::TClientConfig GetPipeClientConfig() {
        return {
            .RetryPolicy = NTabletPipe::TClientRetryPolicy::WithRetries()
        };
    }

    void ForgetTabletPipe(TTabletId tabletId, TActorId clientId) {
        const auto it = TabletPipes.find(tabletId);
        if (it != TabletPipes.end() && it->second == clientId) {
            TabletPipes.erase(it);
            if (tabletId == MakeBSControllerID()) {
                EndPoolRefresh();
            }
        }
    }

    void Handle(TEvTabletPipe::TEvClientConnected::TPtr& ev) {
        if (ev->Get()->Status != NKikimrProto::OK) {
            ForgetTabletPipe(ev->Get()->TabletId, ev->Get()->ClientId);
        }
    }

    void Handle(TEvTabletPipe::TEvClientDestroyed::TPtr& ev) {
        ForgetTabletPipe(ev->Get()->TabletId, ev->Get()->ClientId);
    }

    TActorId GetTabletPipe(TTabletId tabletId) {
        auto itPipe = TabletPipes.find(tabletId);
        if (itPipe == TabletPipes.end()) {
            auto pipe = NTabletPipe::CreateClient(SelfId(), tabletId, GetPipeClientConfig());
            itPipe = TabletPipes.emplace(tabletId, RegisterWithSameMailbox(pipe)).first;
        }
        return itPipe->second;
    }

    void Handle(TEvViewer::TEvUpdateSharedCacheTabletRequest::TPtr& ev) {
        auto& request = *ev->Get();
        if (request.TabletId == MakeBSControllerID() && request.Request->Type() == NSysView::TEvSysView::EvGetStoragePoolsRequest) {
            RequestPoolRefresh(TActivationContext::Monotonic());
        } else {
            NTabletPipe::SendData(SelfId(), GetTabletPipe(request.TabletId), request.Request.release());
        }
    }

    void UpdateCache(std::unique_ptr<TEvViewer::TEvUpdateSharedCacheTabletResponse> update) {
        if (const auto* pools = std::get_if<TPoolSnapshot>(&update->Response)) {
            ForgetExpiredBridgeModeWaiters(TActivationContext::Monotonic());
            for (const auto& waiter : BridgeModeWaiters) {
                ReplyBridgeMode(*pools, waiter.second);
            }
            BridgeModeWaiters.clear();
        }
        UpdateSharedCacheData(std::move(update));
    }

    void Handle(TEvViewer::TEvUpdateSharedCacheTabletResponse::TPtr& ev) {
        UpdateCache(std::unique_ptr<TEvViewer::TEvUpdateSharedCacheTabletResponse>(ev->Release().Release()));
    }

    void Handle(NSysView::TEvSysView::TEvGetStoragePoolsResponse::TPtr& ev) {
        if (ev->Recipient == PoolRefreshAlias) {
            EndPoolRefresh();
            UpdateCache(std::make_unique<TEvViewer::TEvUpdateSharedCacheTabletResponse>(TPoolSnapshot(ev->Release().Release())));
        }
    }

    template<typename TEvent>
    void HandleForUpdateSharedCacheData(TAutoPtr<TEventHandle<TEvent>>& ev) {
        UpdateCache(std::make_unique<TEvViewer::TEvUpdateSharedCacheTabletResponse>(std::shared_ptr<TEvent>(ev->Release().Release())));
    }

    void PassAway() override {
        Send(StorageStatsScheduler, new TEvents::TEvPoisonPill);
        EndPoolRefresh();
        for (const auto& [tabletId, pipe] : TabletPipes) {
            NTabletPipe::CloseClient(SelfId(), pipe);
        }
    }

    STFUNC(StateWork) {
        switch (ev->GetTypeRewrite()) {
            HFunc(NMon::TEvHttpInfo, Handle);
            hFunc(NHttp::TEvHttpProxy::TEvHttpIncomingRequest, Handle);
            hFunc(TEvViewer::TEvViewerRequest, Handle);
            hFunc(TEvViewer::TEvUpdateSharedCacheTabletRequest, Handle);
            hFunc(TEvViewer::TEvUpdateSharedCacheTabletResponse, Handle);
            hFunc(TBridgeModeRequest, Handle);
            hFunc(TEvTabletPipe::TEvClientConnected, Handle);
            hFunc(TEvTabletPipe::TEvClientDestroyed, Handle);
            hFunc(NSysView::TEvSysView::TEvGetStoragePoolsResponse, Handle);
            hFunc(NSysView::TEvSysView::TEvGetGroupsResponse, HandleForUpdateSharedCacheData);
            hFunc(NSysView::TEvSysView::TEvGetVSlotsResponse, HandleForUpdateSharedCacheData);
            hFunc(NSysView::TEvSysView::TEvGetPDisksResponse, HandleForUpdateSharedCacheData);
            hFunc(NSysView::TEvSysView::TEvGetStorageStatsResponse, HandleForUpdateSharedCacheData);
            hFunc(TEvents::TEvWakeup, Handle);
        }
    }

    YAML::Node GetSwaggerPathsYaml() {
        YAML::Node paths;
        for (const TString& name : JsonHandlers.JsonHandlersList) {
            const auto& handler = JsonHandlers.JsonHandlersIndex[name];
            auto swagger = handler->GetRequestSwagger();
            if (!swagger.IsNull()) {
                paths[name] = swagger;
            }
        }
        return paths;
    }

    YAML::Node GetSwaggerYaml() {
        YAML::Node yaml;
        yaml["openapi"] = "3.0.0";
        {
            auto info = yaml["info"];
            info["version"] = "1.0.0";
            info["title"] = "YDB Viewer";
            info["description"] = "YDB API for external introspection";
        }
        yaml["paths"] = GetSwaggerPathsYaml();
        auto bearer = yaml["components"]["securitySchemes"]["bearerAuth"];
        bearer["type"] = "http";
        bearer["scheme"] = "bearer";

        return yaml;
    }

    static time_t GetCompileTimeSeconds() {
        tm compileTime = {};
        strptime(__DATE__ " " __TIME__, "%B %d %Y %H:%M:%S", &compileTime);
        return mktime(&compileTime);
    }

    static TInstant GetCompileTime() {
        static TInstant instantTime(TInstant::Seconds(GetCompileTimeSeconds()));
        return instantTime;
    }

    static bool IsPathSafe(const TString& path) {
        TStringBuf remaining(path);
        while (remaining) {
            TStringBuf component = remaining.NextTok('/');
            if (component == "..") {
                return false;
            }
        }
        return true;
    }

    bool ReplyWithFile(NMon::TEvHttpInfo::TPtr& ev, const TString& name) {
        if (name == "/api/viewer.yaml") {
            Send(ev->Sender, new NMon::TEvHttpInfoRes(GetHTTPOKYAML(ev->Get(), Dump(GetSwaggerYaml()), GetCompileTime()), 0, NMon::IEvHttpInfoRes::EContentType::Custom));
            return true;
        }
        if (!IsPathSafe(name)) {
            return false;
        }
        TString filename("content" + name);
        TString blob;
        TString type;
        TString lastModified;
        TFileStat fstat(filename);
        if (fstat.IsFile()) {
            blob = TUnbufferedFileInput(filename).ReadAll();
            if (!blob.empty()) {
                type = mimetypeByExt(filename.c_str());
                if (fstat.MTime) {
                    lastModified = TInstant::Seconds(fstat.MTime).ToRfc822String();
                }
            }
        }
        if (blob.empty()) {
            filename = TString("viewer") + name;
            if (NResource::FindExact(filename, &blob)) {
                type = mimetypeByExt(filename.c_str());
            } else {
                filename = name;
                if (filename.StartsWith("/")) {
                    filename.erase(0, 1);
                }
                if (NResource::FindExact(filename, &blob)) {
                    type = mimetypeByExt(filename.c_str());
                }
            }
            lastModified = GetCompileTime().ToRfc822String();
        }
        if (type.empty()) {
            type = "text/html";
        }
        if (!blob.empty()) {
            if (name == "/index.html" || name == "/v2/index.html") { // we send root's index in such format that it could be embedded into existing web interface
                Send(ev->Sender, new NMon::TEvHttpInfoRes(TString(static_cast<const char*>(blob.data()), blob.size())));
            } else {
                TStringStream response;
                response << "HTTP/1.1 200 Ok\r\n";
                response << "Content-Type: " << type << "\r\n";
                response << "Content-Length: " << blob.size() << "\r\n";
                if (name == "/monitoring/index.html") {
                    response << "Cache-Control: no-store,max-age=0\r\n"; // do not cache
                } else {
                    response << "Date: " << TInstant::Now().ToRfc822String() << "\r\n";
                    if (lastModified) {
                        response << "Last-Modified: " << lastModified << "\r\n";
                    }
                    response << "Cache-Control: max-age=604800\r\n"; // one week
                }
                response << "\r\n";
                response.Write(blob.data(), blob.size());
                Send(ev->Sender, new NMon::TEvHttpInfoRes(response.Str(), 0, NMon::IEvHttpInfoRes::EContentType::Custom));
            }
            return true;
        }
        return false;
    }

    void Handle(TEvViewer::TEvViewerRequest::TPtr& ev) {
        IActor* actor = CreateViewerRequestHandler(ev);
        if (actor) {
            Register(actor);
        } else {
            YDB_LOG_ERROR("Unable to process EvViewerRequest",
                {"logPrefix", GetLogPrefix()});
            Send(ev->Sender, new TEvViewer::TEvViewerResponse(), 0, ev->Cookie);
        }
    }

    void Handle(NMon::TEvHttpInfo::TPtr &ev, const TActorContext &ctx) {
        NMon::TEvHttpInfo* msg = ev->Get();
        if (msg->Request.GetMethod() == HTTP_METHOD_OPTIONS) {
            TString url(msg->Request.GetPathInfo());
            TString type = mimetypeByExt(url.c_str());
            if (type.empty()) {
                type = "application/json";
            }
            TStringBuilder response;
            response << "HTTP/1.1 204 No Content\r\n";
            FillCORS(response, msg);
            response << "Content-Type: " << type << "\r\n"
                        "Connection: Keep-Alive\r\n\r\n";
            Send(ev->Sender, new NMon::TEvHttpInfoRes(response, 0, NMon::IEvHttpInfoRes::EContentType::Custom));
            return;
        }
        TString path("/" + msg->Request.GetPage()->Path + msg->Request.GetPathInfo());
        auto itRedirect307 = Redirect307.find(path);
        if (itRedirect307 != Redirect307.end()) {
            TString redirect(msg->Request.GetUri());
            redirect.erase(0, itRedirect307->first.size());
            redirect.insert(0, itRedirect307->second);
            Send(ev->Sender, new NMon::TEvHttpInfoRes("HTTP/1.1 307 Temporary Redirect\r\nLocation: " + redirect + "\r\n\r\n", 0, NMon::IEvHttpInfoRes::EContentType::Custom));
            return;
        }
        auto handler = JsonHandlers.FindHandler(path);
        if (handler) {
            // For old-style (non-IsHttpEvent) handlers the per-endpoint SID check is not done at
            // the monitoring layer, so we enforce it here based on EndpointAccess.
            // Database-level endpoints are validated by ValidateDatabaseScopedRequest instead.
            if (!handler->IsHttpEvent() && !IsDatabaseAccessEndpoint(path) && !CheckNonDatabaseEndpointAccess(path, msg->UserToken)) {
                Send(ev->Sender, new NMon::TEvHttpInfoRes(GETHTTPACCESSDENIED(ev->Get(), "text/plain", "Access denied"), 0, NMon::IEvHttpInfoRes::EContentType::Custom));
                return;
            }
            TString scopeError;
            switch (ValidateDatabaseScopedRequest(
                path,
                msg->Request.GetParams(),
                msg->Request.GetMethod() == HTTP_METHOD_POST ? TStringBuf("POST") : TStringBuf(),
                msg->Request.GetPostContent(),
                TrimHttpContentTypeHeader(msg->Request.GetHeader("Content-Type")),
                msg->UserToken,
                scopeError)) {
                case EDatabaseScopedRequestValidationResult::DatabaseRequired:
                    Send(ev->Sender, new NMon::TEvHttpInfoRes(GetHTTPBADREQUEST(ev->Get(), "text/plain", scopeError), 0, NMon::IEvHttpInfoRes::EContentType::Custom));
                    return;
                case EDatabaseScopedRequestValidationResult::Ok:
                    break;
            }
            auto sender(ev->Sender);
            try {
                IActor* requestActor = handler->CreateRequestActor(this, ev);
                if (requestActor == nullptr) {
                    Send(sender, new NMon::TEvHttpInfoRes(GetHTTPINTERNALERROR(ev->Get(), "text/plain", "Wrong type of the handler (not evinfo)"), 0, NMon::IEvHttpInfoRes::EContentType::Custom));
                } else {
                    Register(requestActor);
                }
                return;
            }
            catch (const std::exception& e) {
                Send(sender, new NMon::TEvHttpInfoRes(TString("HTTP/1.1 400 Bad Request\r\n\r\n") + e.what(), 0, NMon::IEvHttpInfoRes::EContentType::Custom));
                return;
            }
        }
        if (path.StartsWith("/counters/hosts")) {
            Register(new TCountersHostsList(this, ev));
            return;
        }
        // TODO: check path validity
        // TODO: cache
        if (msg->Request.GetPathInfo().StartsWith('/')) {
            if (path.StartsWith("/viewer")) {
                path.erase(0, 7);
            }
            if (IsMatchesWildcard(path, "/monitoring*/static/js/*")
            || IsMatchesWildcard(path, "/monitoring*/static/css/*")
            || IsMatchesWildcard(path, "/monitoring*/static/media/*")
            || IsMatchesWildcard(path, "/monitoring*/static/assets/fonts/*")
            || IsMatchesWildcard(path, "/monitoring*/static/favicon.png")) {
                auto resPos = path.find("/static/");
                if (resPos != TString::npos) {
                    path = "/monitoring" + path.substr(resPos);
                }
            } else if (path.StartsWith("/monitoring") && path != "/monitoring/index.html") {
                 path = "/monitoring/index.html";
            }
            if (path.EndsWith('/')) {
                path += "index.html";
            }
            if (ReplyWithFile(ev, path)) {
                return;
            }
        }
        if (msg->Request.GetPathInfo() == "/tablet") {
            ui64 id = FromStringWithDefault<ui64>(ev->Get()->Request.GetParams().Get("id"), 0);
            ctx.Send(ev->Sender, new NMon::TEvHttpInfoRes("HTTP/1.1 302 Found\r\nLocation: ../tablets?TabletID=" + ToString(id) + "\r\n\r\n", 0, NMon::IEvHttpInfoRes::EContentType::Custom));
            return;
        }
        if (msg->Request.GetPathInfo().empty()) {
            ctx.Send(ev->Sender, new NMon::TEvHttpInfoRes("HTTP/1.1 302 Found\r\nLocation: " + SplitPath(msg->Request.GetPage()->Path).back() + "/\r\n\r\n", 0, NMon::IEvHttpInfoRes::EContentType::Custom));
            return;
        }
        Send(ev->Sender, new NMon::TEvHttpInfoRes(GetHTTPNOTFOUND(ev->Get()), 0, NMon::IEvHttpInfoRes::EContentType::Custom));
    }

    void Handle(NHttp::TEvHttpProxy::TEvHttpIncomingRequest::TPtr& ev) {
        if (ev->Get()->Request->Method == "OPTIONS") {
            TString uri(ev->Get()->Request->GetURI());
            TString type = mimetypeByExt(uri.c_str());
            if (type.empty()) {
                type = "application/json";
            }
            TStringBuilder response;
            response << "HTTP/1.1 204 No Content\r\n";
            FillCORS(response, ev->Get());
            response << "Content-Type: " << type << "\r\n"
                        "Connection: Keep-Alive\r\n\r\n";
            Send(ev->Sender, new NHttp::TEvHttpProxy::TEvHttpOutgoingResponse(ev->Get()->Request->CreateResponseString(response)));
            return;
        }
        const TString path(ev->Get()->Request->GetURI());
        auto itRedirect307 = Redirect307.find(path);
        if (itRedirect307 != Redirect307.end()) {
            TString redirect(ev->Get()->Request->URL);
            redirect.erase(0, itRedirect307->first.size());
            redirect.insert(0, itRedirect307->second);
            TStringBuilder response;
            response << "HTTP/1.1 307 Temporary Redirect\r\n";
            FillCORS(response, ev->Get());
            response << "Location: " + redirect + "\r\n"
                        "Connection: Keep-Alive\r\n\r\n";
            Send(ev->Sender, new NHttp::TEvHttpProxy::TEvHttpOutgoingResponse(ev->Get()->Request->CreateResponseString(response)));
            return;
        }
        const TCgiParameters proxyParams(ev->Get()->Request->URL.After('?'));
        auto handler = JsonHandlers.FindHandler(path);
        if (handler) {
            // POST checks a batch across databases. Enforce viewer access before
            // the database-scoped GET checks, including on the legacy JSON alias.
            if (ev->Get()->Request->Method == "POST" && handler == JsonHandlers.FindHandler("/viewer/tenantinfo")) {
                Register(CreateTenantInfoAccessActor(ev, ViewerAllowedSIDs));
                return;
            }
            TString scopeError;
            switch (ValidateDatabaseScopedRequest(
                path,
                proxyParams,
                ev->Get()->Request->Method,
                ev->Get()->Request->Body,
                TrimHttpContentTypeHeader(NHttp::THeaders(ev->Get()->Request->Headers).Get("Content-Type")),
                ev->Get()->UserToken,
                scopeError)) {
                case EDatabaseScopedRequestValidationResult::DatabaseRequired:
                    Send(ev->Sender, new NHttp::TEvHttpProxy::TEvHttpOutgoingResponse(
                        ev->Get()->Request->CreateResponseString(GetHTTPBADREQUEST(ev->Get(), "text/plain", scopeError))));
                    return;
                case EDatabaseScopedRequestValidationResult::Ok:
                    break;
            }
            auto sender(ev->Sender);
            try {
                IActor* requestActor = handler->CreateRequestActor(this, ev);
                if (requestActor == nullptr) {
                    Send(ev->Sender, new NHttp::TEvHttpProxy::TEvHttpOutgoingResponse(ev->Get()->Request->CreateResponseString(
                        GetHTTPINTERNALERROR(ev->Get(), "text/plain", "Wrong type of the handler (not http)"))));
                } else {
                    Register(requestActor);
                }
                return;
            }
            catch (const std::exception& e) {
                Send(sender, new NHttp::TEvHttpProxy::TEvHttpOutgoingResponse(ev->Get()->Request->CreateResponseBadRequest()));
                return;
            }
        }
        if (path.StartsWith("/healthcheck")) { // healthcheck no auth scrapping
            Register(new TJsonHealthCheck(this, ev));
            return;
        }
        Send(ev->Sender, new NHttp::TEvHttpProxy::TEvHttpOutgoingResponse(ev->Get()->Request->CreateResponseString(GetHTTPNOTFOUND(ev->Get()))));
    }
};

TString IViewer::TContentRequestContext::Dump() const
{
    auto typeToString = [] (int type) -> TString {
        using namespace NKikimrViewer;
        if (EObjectType_IsValid(type)) {
            return EObjectType_Name((EObjectType)type);
        } else {
            return TStringBuilder() << "unknown (" << type << ")";
        }
    };

    TStringBuilder result;
    result << "Path = " << Path << Endl;
    result << "Name = " << ObjectName << Endl;
    result << "Type = " << typeToString(Type) << Endl;

    result << "Limit = " << Limit << Endl;
    result << "Offset = " << Offset << Endl;
    result << "Key = " << Key << Endl;

    result << "JsonSettings.EnumAsNumbers = " << JsonSettings.EnumAsNumbers << Endl;
    result << "JsonSettings.UI64AsString = " << JsonSettings.UI64AsString << Endl;
    result << "Timeout = " << Timeout.MilliSeconds() << " ms" << Endl;

    return result;
}

IActor* CreateViewer(const TKikimrRunConfig& kikimrRunConfig) {
    return new TViewer(kikimrRunConfig);
}

void TViewer::FillCORS(TStringBuilder& stream, const TRequestState& request) {
    TString requestOrigin = request && request.HasHeader("Origin") ? request.GetHeader("Origin") : TString();
    TString origin;
    if (AllowOrigin) {
        if (IsMatchesWildcards(requestOrigin, AllowOrigin)) {
            origin = requestOrigin;
        } else {
            return; // no CORS headers - no access
        }
    } else if (requestOrigin) {
        origin = requestOrigin;
    }
    if (origin.empty()) {
        origin = "*";
    }
    if (origin) {
        stream << "Access-Control-Allow-Origin: " << origin << "\r\n"
               << "Access-Control-Allow-Credentials: true\r\n"
               << "Access-Control-Allow-Headers: Content-Type,Authorization,Origin,Accept,X-Trace-Verbosity,X-Want-Trace,traceparent\r\n"
               << "Access-Control-Expose-Headers: traceresponse,X-Worker-Name\r\n"
               << "Access-Control-Allow-Methods: OPTIONS,GET,POST,PUT,DELETE\r\n"
               << "Allow: OPTIONS,GET,POST,DELETE\r\n";
    }
}

void TViewer::FillTraceId(TStringBuilder& stream, const TRequestState& request) {
    if (request.TraceId) {
        stream << "traceresponse: " << request.TraceId.ToTraceresponseHeader() << "\r\n";
    }
}

TString TViewer::GetHTTPGATEWAYTIMEOUT(const TRequestState& request, TString contentType, TString response) {
    TStringBuilder res;
    res << "HTTP/1.1 504 Gateway Timeout\r\n"
        << "Connection: Close\r\n"
        << "X-Worker-Name: " << CurrentWorkerName << "\r\n";
    if (contentType) {
        res << "Content-Type: " << contentType << "\r\n";
    }
    if (response) {
        res << "Content-Length: " << response.size() << "\r\n";
    }
    FillCORS(res, request);
    FillTraceId(res, request);
    res << "\r\n";
    if (response) {
        res << response << "\r\n";
    }
    return res;
}

TString TViewer::GetHTTPBADREQUEST(const TRequestState& request, TString contentType, TString response) {
    TStringBuilder res;
    res << "HTTP/1.1 400 Bad Request\r\n"
        << "Connection: Close\r\n"
        << "X-Worker-Name: " << CurrentWorkerName << "\r\n";
    if (contentType) {
        res << "Content-Type: " << contentType << "\r\n";
    }
    if (response) {
        res << "Content-Length: " << response.size() << "\r\n";
    }
    FillCORS(res, request);
    FillTraceId(res, request);
    res << "\r\n";
    if (response) {
        res << response;
    }
    return res;
}

namespace {

TString BuildHttpAuthErrorResponse(TViewer* viewer, const TRequestState& request, TStringBuf statusLine, TString contentType, TString response) {
    TStringBuilder res;
    res << "HTTP/1.1 " << statusLine << "\r\n"
        << "Connection: Close\r\n";
    if (contentType) {
        res << "Content-Type: " << contentType << "\r\n";
    }
    if (response) {
        res << "Content-Length: " << response.size() << "\r\n";
    }
    viewer->FillCORS(res, request);
    viewer->FillTraceId(res, request);
    res << "\r\n";
    if (response) {
        res << response;
    }
    return res;
}

} // namespace

TString TViewer::GETHTTPACCESSDENIED(const TRequestState& request, TString contentType, TString response) {
    TStringBuf statusLine = request.GetUserTokenObject().empty() ? "401 Unauthorized" : "403 Forbidden";
    return BuildHttpAuthErrorResponse(this, request, statusLine, std::move(contentType), std::move(response));
}


TString TViewer::GetHTTPNOTFOUND(const TRequestState& request) {
    TStringBuilder res;
    res << "HTTP/1.1 404 Not Found\r\n"
        << "X-Worker-Name: " << CurrentWorkerName << "\r\n"
        << "Connection: Close\r\n"
        << "Content-Length: 0\r\n";
    FillCORS(res, request);
    FillTraceId(res, request);
    res << "\r\n";
    return res;
}

TString TViewer::GetHTTPOK(const TRequestState& request, TString contentType, TString response, TInstant lastModified) {
    TStringBuilder res;
    res << "HTTP/1.1 200 Ok\r\n"
        << "X-Worker-Name: " << CurrentWorkerName << "\r\n";
    FillCORS(res, request);
    FillTraceId(res, request);
    if (response) {
        res << "Content-Type: " << contentType << "\r\n";
        res << "Content-Length: " << response.size() << "\r\n";
        if (lastModified != TInstant()) {
            res << "Date: " << TInstant::Now().ToRfc822String() << "\r\n";
            res << "Last-Modified: " << lastModified.ToRfc822String() << "\r\n";
            res << "Cache-Control: max-age=604800\r\n"; // one week
        }
    } else {
        res << "Content-Length: 0\r\n";
    }
    res << "\r\n";
    if (response) {
        res << response;
    }
    return res;
}

TString TViewer::GetChunkedHTTPOK(const TRequestState& request, TString contentType) {
    TStringBuilder res;
    res << "HTTP/1.1 200 Ok\r\n"
        << "X-Worker-Name: " << CurrentWorkerName << "\r\n";
    FillCORS(res, request);
    FillTraceId(res, request);
    if (contentType) {
        res << "Content-Type: " << contentType << "\r\n";
    }
    res << "Transfer-Encoding: chunked\r\n";
    res << "\r\n";
    return res;
}

TString TViewer::GetHTTPINTERNALERROR(const TRequestState& request, TString contentType, TString response) {
    TStringBuilder res;
    res << "HTTP/1.1 500 Internal Server Error\r\n"
        << "X-Worker-Name: " << CurrentWorkerName << "\r\n";
    FillCORS(res, request);
    FillTraceId(res, request);
    if (response) {
        res << "Content-Type: " << contentType << "\r\n";
        res << "Content-Length: " << response.size() << "\r\n";
    } else {
        res << "Content-Length: 0\r\n";
    }
    res << "\r\n";
    if (response) {
        res << response;
    }
    return res;
}

TString TViewer::GetHTTPFORWARD(const TRequestState& request, const TString& location, const TString& candidates) {
    TStringBuilder res;
    res << "HTTP/1.1 307 Temporary Redirect\r\n"
        << "Location: " << location << "\r\n"
        << candidates
        << "Connection: Keep-Alive\r\n"
        << "Content-Length: 0\r\n";
    FillCORS(res, request);
    FillTraceId(res, request);
    res << "\r\n";
    return res;
}

NKikimrViewer::EFlag GetFlagFromTabletState(NKikimrWhiteboard::TTabletStateInfo::ETabletState state) {
    NKikimrViewer::EFlag flag = NKikimrViewer::EFlag::Grey;
    switch (state) {
    case NKikimrWhiteboard::TTabletStateInfo::Dead:
        flag = NKikimrViewer::EFlag::Red;
        break;
    case NKikimrWhiteboard::TTabletStateInfo::Created:
    case NKikimrWhiteboard::TTabletStateInfo::ResolveStateStorage:
    case NKikimrWhiteboard::TTabletStateInfo::Candidate:
    case NKikimrWhiteboard::TTabletStateInfo::BlockBlobStorage:
    case NKikimrWhiteboard::TTabletStateInfo::WriteZeroEntry:
    case NKikimrWhiteboard::TTabletStateInfo::Restored:
    case NKikimrWhiteboard::TTabletStateInfo::Discover:
    case NKikimrWhiteboard::TTabletStateInfo::Lock:
    case NKikimrWhiteboard::TTabletStateInfo::RebuildGraph:
    case NKikimrWhiteboard::TTabletStateInfo::ResolveLeader:
    case NKikimrWhiteboard::TTabletStateInfo::Terminating:
        flag = NKikimrViewer::EFlag::Yellow;
        break;
    case NKikimrWhiteboard::TTabletStateInfo::Deleted:
        break;
    case NKikimrWhiteboard::TTabletStateInfo::Active:
        flag = NKikimrViewer::EFlag::Green;
        break;
    default:
        break;
    }
    return flag;
}

NKikimrViewer::EFlag GetFlagFromTabletState(NKikimrHive::ETabletVolatileState state) {
    NKikimrViewer::EFlag flag = NKikimrViewer::EFlag::Grey;
    switch (state) {
        case NKikimrHive::ETabletVolatileState::TABLET_VOLATILE_STATE_STOPPED:
            flag = NKikimrViewer::EFlag::Red;
            break;
        case NKikimrHive::ETabletVolatileState::TABLET_VOLATILE_STATE_BOOTING:
            flag = NKikimrViewer::EFlag::Orange;
            break;
        case NKikimrHive::ETabletVolatileState::TABLET_VOLATILE_STATE_STARTING:
            flag = NKikimrViewer::EFlag::Yellow;
            break;
        case NKikimrHive::ETabletVolatileState::TABLET_VOLATILE_STATE_RUNNING:
            flag = NKikimrViewer::EFlag::Green;
            break;
        default:
            flag = NKikimrViewer::EFlag::Red;
            break;
    }
    return flag;
}

NKikimrViewer::EFlag GetPDiskStateFlag(const NKikimrWhiteboard::TPDiskStateInfo& info) {
    NKikimrViewer::EFlag flag = NKikimrViewer::EFlag::Grey;
    switch (info.GetState()) {
        case NKikimrBlobStorage::TPDiskState::Normal:
            flag = NKikimrViewer::EFlag::Green;
            break;
        case NKikimrBlobStorage::TPDiskState::Initial:
        case NKikimrBlobStorage::TPDiskState::InitialFormatRead:
        case NKikimrBlobStorage::TPDiskState::InitialSysLogRead:
        case NKikimrBlobStorage::TPDiskState::InitialCommonLogRead:
            flag = NKikimrViewer::EFlag::Yellow;
            break;
        case NKikimrBlobStorage::TPDiskState::InitialFormatReadError:
        case NKikimrBlobStorage::TPDiskState::InitialSysLogReadError:
        case NKikimrBlobStorage::TPDiskState::InitialSysLogParseError:
        case NKikimrBlobStorage::TPDiskState::InitialCommonLogReadError:
        case NKikimrBlobStorage::TPDiskState::InitialCommonLogParseError:
        case NKikimrBlobStorage::TPDiskState::CommonLoggerInitError:
        case NKikimrBlobStorage::TPDiskState::OpenFileError:
        case NKikimrBlobStorage::TPDiskState::Stopped:
            flag = NKikimrViewer::EFlag::Red;
            break;
        default:
            flag = NKikimrViewer::EFlag::Red;
            break;
    }
    return flag;
}

NKikimrViewer::EFlag GetPDiskOverallFlag(const NKikimrWhiteboard::TPDiskStateInfo& info) {
    NKikimrViewer::EFlag flag = NKikimrViewer::EFlag::Grey;
    flag = Max(flag, GetPDiskStateFlag(info));
    if (info.HasDevice()) {
        flag = Max(flag, Min(NKikimrViewer::EFlag::Orange, GetViewerFlag(info.GetDevice())));
    }
    if (info.HasRealtime()) {
        flag = Max(flag, Min(NKikimrViewer::EFlag::Orange, GetViewerFlag(info.GetRealtime())));
    }
    if (info.HasAvailableSize() && info.GetTotalSize() != 0) {
        double avail = (double)info.GetAvailableSize() / info.GetTotalSize();
        if (avail <= 0.06) {
            flag = Max(flag, NKikimrViewer::EFlag::Red);
        } else if (avail <= 0.08) {
            flag = Max(flag, NKikimrViewer::EFlag::Orange);
        } else if (avail <= 0.15) {
            flag = Max(flag, NKikimrViewer::EFlag::Yellow);
        }
    }
    return flag;
}

NKikimrViewer::EFlag GetVDiskOverallFlag(const NKikimrWhiteboard::TVDiskStateInfo& info) {
    NKikimrViewer::EFlag flag = NKikimrViewer::EFlag::Grey;
    switch (info.GetVDiskState()) {
        case NKikimrWhiteboard::EVDiskState::Initial:
        case NKikimrWhiteboard::EVDiskState::SyncGuidRecovery:
            flag = NKikimrViewer::EFlag::Yellow;
            break;
        case NKikimrWhiteboard::EVDiskState::LocalRecoveryError:
        case NKikimrWhiteboard::EVDiskState::SyncGuidRecoveryError:
        case NKikimrWhiteboard::EVDiskState::PDiskError:
            flag = NKikimrViewer::EFlag::Red;
            break;
        case NKikimrWhiteboard::EVDiskState::OK:
            flag = NKikimrViewer::EFlag::Green;
            break;
        default:
            flag = NKikimrViewer::EFlag::Red;
            break;
    }
    if (info.HasDiskSpace()) {
        flag = Max(flag, GetViewerFlag(info.GetDiskSpace()));
    }
    if (info.HasSatisfactionRank()
            && info.GetSatisfactionRank().HasFreshRank()
            && info.GetSatisfactionRank().GetFreshRank().HasFlag()) {
        flag = Max(flag, Min(NKikimrViewer::EFlag::Orange, GetViewerFlag(info.GetSatisfactionRank().GetFreshRank().GetFlag())));
    }
    if (info.HasSatisfactionRank()
            && info.GetSatisfactionRank().HasLevelRank()
            && info.GetSatisfactionRank().GetLevelRank().HasFlag()) {
        flag = Max(flag, Min(NKikimrViewer::EFlag::Orange, GetViewerFlag(info.GetSatisfactionRank().GetLevelRank().GetFlag())));
    }
    if (info.HasFrontQueues()) {
        flag = Max(flag, Min(NKikimrViewer::EFlag::Orange, GetViewerFlag(info.GetFrontQueues())));
    }
    if (info.HasReplicated() && !info.GetReplicated()) {
        flag = Max(flag, NKikimrViewer::EFlag::Blue);
    }
    return flag;
}

NKikimrViewer::EFlag GetViewerFlag(Ydb::Monitoring::StatusFlag::Status flag) {
    switch (flag) {
    case Ydb::Monitoring::StatusFlag::GREY:
    case Ydb::Monitoring::StatusFlag::UNSPECIFIED:
    case Ydb::Monitoring::StatusFlag_Status_StatusFlag_Status_INT_MIN_SENTINEL_DO_NOT_USE_:
    case Ydb::Monitoring::StatusFlag_Status_StatusFlag_Status_INT_MAX_SENTINEL_DO_NOT_USE_:
        return NKikimrViewer::EFlag::Grey;
    case Ydb::Monitoring::StatusFlag::GREEN:
        return NKikimrViewer::EFlag::Green;
    case Ydb::Monitoring::StatusFlag::BLUE:
        return NKikimrViewer::EFlag::Green;
    case Ydb::Monitoring::StatusFlag::YELLOW:
        return NKikimrViewer::EFlag::Yellow;
    case Ydb::Monitoring::StatusFlag::ORANGE:
        return NKikimrViewer::EFlag::Orange;
    case Ydb::Monitoring::StatusFlag::RED:
        return NKikimrViewer::EFlag::Red;
    }
}

NKikimrWhiteboard::EFlag GetWhiteboardFlag(NKikimrViewer::EFlag flag) {
    switch (flag) {
    case NKikimrViewer::EFlag::Grey:
    case NKikimrViewer::EFlag::EFlag_INT_MIN_SENTINEL_DO_NOT_USE_:
    case NKikimrViewer::EFlag::EFlag_INT_MAX_SENTINEL_DO_NOT_USE_:
        return NKikimrWhiteboard::EFlag::Grey;
    case NKikimrViewer::EFlag::Green:
        return NKikimrWhiteboard::EFlag::Green;
    case NKikimrViewer::EFlag::Blue:
        return NKikimrWhiteboard::EFlag::Green;
    case NKikimrViewer::EFlag::Yellow:
        return NKikimrWhiteboard::EFlag::Yellow;
    case NKikimrViewer::EFlag::Orange:
        return NKikimrWhiteboard::EFlag::Orange;
    case NKikimrViewer::EFlag::Red:
        return NKikimrWhiteboard::EFlag::Red;
    }
}

NKikimrViewer::EFlag GetViewerFlag(NKikimrWhiteboard::EFlag flag) {
    switch (flag) {
    case NKikimrWhiteboard::EFlag::Grey:
        return NKikimrViewer::EFlag::Grey;
    case NKikimrWhiteboard::EFlag::Green:
        return NKikimrViewer::EFlag::Green;
    case NKikimrWhiteboard::EFlag::Yellow:
        return NKikimrViewer::EFlag::Yellow;
    case NKikimrWhiteboard::EFlag::Orange:
        return NKikimrViewer::EFlag::Orange;
    case NKikimrWhiteboard::EFlag::Red:
        return NKikimrViewer::EFlag::Red;
    default:
        return NKikimrViewer::EFlag::Grey;
    }
}

}
