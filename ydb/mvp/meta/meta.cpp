#include "mvp.h"
#include "meta_db_clusters.h"
#include "meta_clusters.h"
#include "meta_cluster.h"
#include "meta_cp_databases.h"
#include "meta_cp_databases_verbose.h"
#include "meta_cloud.h"
#include "meta_capabilities.h"
#include "meta_support_links.h"
#include "meta_cache.h"
#include "meta_health.h"
#include "meta_database_statuses.h"

#include <ydb/mvp/core/http_check.h>
#include <ydb/mvp/core/http_sensors.h>
#include <ydb/mvp/core/mvp_swagger.h>
#include <ydb/mvp/core/mvp_tokens.h>
#include <ydb/mvp/core/mvp_log.h>
#include <ydb/mvp/core/cache_policy.h>

#include <ydb/library/actors/http/http_static.h>
#include <ydb/library/actors/http/http_cache.h>

#include <util/system/hostname.h>

#define YDB_LOG_THIS_FILE_COMPONENT EService::MVP

using namespace NMVP;
using namespace NActors;

NHttp::TCachePolicy GetIncomingMetaCachePolicy(const NHttp::THttpRequest* request) {
    NHttp::TCachePolicy policy;
    if (request->Method != "GET") {
        return policy;
    }
    TStringBuf url(request->URL);
    // Do not serve a cached HC override past its TTL (including KeepOnError).
    if (InstanceMVP && InstanceMVP->MetaSettings.Healthcheck.Enabled && url.starts_with("/meta/cp_databases")) {
        return policy;
    }
    if (!TMVP::DbUserTokenSource && url.starts_with("/meta/cp_databases")) {
        policy.TimeToExpire = TDuration::Days(3);
        policy.TimeToRefresh = TDuration::Seconds(60);
        policy.KeepOnError = true;
    }
    if (url.starts_with("/meta/clusters")) {
        policy.TimeToExpire = TDuration::Days(7);
        policy.TimeToRefresh = TDuration::Seconds(60);
        policy.KeepOnError = true;
    }
    return NHttp::GetDefaultCachePolicy(request, policy);
}

TYdbLocation MetaLocation =
    {
        "meta",
        "meta",
        {},
        {}
    };

// TODO(xenoxeno)
TString LocalEndpoint;

namespace {

std::mutex SeenLock;
std::unordered_set<TString> SeenIds;

bool HasSeenId(const TString& id) {
    std::lock_guard<std::mutex> lock(SeenLock);
    return SeenIds.count(id) != 0;
}

void MarkIdAsSeen(const TString& id) {
    std::lock_guard<std::mutex> lock(SeenLock);
    SeenIds.insert(id);
}

}

bool GetCacheOwnership(const TString& id, NMeta::TGetCacheOwnershipCallback cb) {
    MetaLocation.GetTableClient(NYdb::NTable::TClientSettings().Database(MetaLocation.RootDomain).AuthToken(MVPAppData()->Tokenator->GetToken("meta-token")))
                .CreateSession().Subscribe([id, cb = move(cb)](const NYdb::NTable::TAsyncCreateSessionResult& result) {
                    auto resultCopy = result;
                    auto res = resultCopy.ExtractValue();
                    if (res.IsSuccess()) {
                        // got session
                        auto session = res.GetSession();
                        TStringBuilder query;
                        query << "DECLARE $ID AS Text;\n"
                                 "DECLARE $FORWARD AS Text;\n";
                        if (!HasSeenId(id)) {
                            query << "UPSERT INTO `ydb/Forwards.db`(Id) VALUES($ID);\n";
                        }
                        query << "UPDATE `ydb/Forwards.db` SET Forward=$FORWARD, Deadline=CurrentUtcTimestamp() + Interval('PT60S') WHERE Id=$ID AND (Deadline IS NULL OR (Deadline < CurrentUtcTimestamp()) OR (Forward = $FORWARD AND Deadline < (CurrentUtcTimestamp() + Interval('PT30S'))));\n"
                                 "SELECT Forward, Deadline FROM `ydb/Forwards.db` WHERE Id=$ID;\n";
                        NYdb::TParamsBuilder params;
                        params.AddParam("$ID", NYdb::TValueBuilder().Utf8(id).Build());
                        params.AddParam("$FORWARD", NYdb::TValueBuilder().Utf8(LocalEndpoint).Build());
                        session.ExecuteDataQuery(
                            query,
                            NYdb::NTable::TTxControl::BeginTx(NYdb::NTable::TTxSettings::SerializableRW()).CommitTx(),
                            params.Build()).Subscribe([id, cb = move(cb), session](const NYdb::NTable::TAsyncDataQueryResult& result) mutable {
                                NYdb::NTable::TAsyncDataQueryResult resultCopy = result;
                                auto res = resultCopy.ExtractValue();
                                if (res.IsSuccess()) {
                                    MarkIdAsSeen(id);
                                    try {
                                        // got result
                                        auto resultSet = res.GetResultSet(0);
                                        NYdb::TResultSetParser rsParser(resultSet);
                                        if (rsParser.TryNextRow()) {
                                            TString forward = rsParser.ColumnParser(0).GetOptionalUtf8().value();
                                            TInstant deadline = rsParser.ColumnParser(1).GetOptionalTimestamp().value();
                                            if (forward == LocalEndpoint) {
                                                YDB_LOG_DEBUG_CTX((NMVP::InstanceMVP->ActorSystem), "GetCacheOwnership got data (forward to myself until)",
                                                    {"id", id},
                                                    {"deadline", deadline});
                                                cb({.Deadline = deadline});
                                            } else {
                                                YDB_LOG_DEBUG_CTX((NMVP::InstanceMVP->ActorSystem), "GetCacheOwnership got data (forward to until)",
                                                    {"id", id},
                                                    {"forward", forward},
                                                    {"deadline", deadline});
                                                cb({.ForwardUrl = forward, .Deadline = deadline});
                                            }
                                        } else {
                                            // no data
                                            YDB_LOG_DEBUG_CTX((NMVP::InstanceMVP->ActorSystem), "GetCacheOwnership failed to get data",
                                                {"id", id});
                                            cb({});
                                        }
                                    } catch (const std::exception& e) {
                                        // exception
                                        YDB_LOG_DEBUG_CTX((NMVP::InstanceMVP->ActorSystem), "GetCacheOwnership",
                                            {"id", id},
                                            {"exception", e.what()});
                                        cb({});
                                    }
                                } else {
                                    // no result
                                    YDB_LOG_DEBUG_CTX((NMVP::InstanceMVP->ActorSystem), "GetCacheOwnership( - failed to get result:\n",
                                        {"id", id},
                                        {"res", (NYdb::TStatus&)res});
                                    cb({});
                                }
                                session.Close();
                            });
                    } else {
                        // no session
                        YDB_LOG_DEBUG_CTX((NMVP::InstanceMVP->ActorSystem), "GetCacheOwnership( - failed to get session:\n",
                            {"id", id},
                            {"res", (NYdb::TStatus&)res});
                        cb({});
                    }
                });

    return true;
}

NActors::IActor* CreateMemProfiler();

TString TMVP::GetMetaDatabaseAuthToken(const TRequest& request) {
    TString authToken;
    if (TMVP::MetaDatabaseTokenName.empty()) {
        authToken = request.GetAuthToken();
    } else {
        NMVP::TMvpTokenator* tokenator = MVPAppData()->Tokenator;
        if (tokenator) {
            authToken = tokenator->GetToken(TMVP::MetaDatabaseTokenName);
        }
    }
    return authToken;
}

NYdb::NTable::TClientSettings TMVP::GetMetaDatabaseClientSettings(const TRequest& request, const TYdbLocation& location) {
    NYdb::NTable::TClientSettings clientSettings = GetStrictMetaDatabaseClientSettings(request, location);
    if (TString database = location.GetDatabaseName(request)) {
        clientSettings.Database(database);
    }
    return clientSettings;
}

NYdb::NTable::TClientSettings TMVP::GetStrictMetaDatabaseClientSettings(const TRequest& request, const TYdbLocation& location) {
    NYdb::NTable::TClientSettings clientSettings;
    clientSettings.AuthToken(GetMetaDatabaseAuthToken(request));
    clientSettings.Database(location.RootDomain);
    return clientSettings;
}

void TMVP::RegisterMetaHandler(const NActors::TActorId& proxyId, const TString& path, NActors::TActorId handlerId, ui32 version) {
    MetaCapabilities->AddCapability(path, version);
    ActorSystem.Send(proxyId, new NHttp::TEvHttpProxy::TEvRegisterHandler(path, handlerId));
}

void TMVP::InitMeta() {
    MetaLocation.Endpoints.emplace_back("api", MetaApiEndpoint);
    MetaLocation.Endpoints.emplace_back("cluster-api", MetaApiEndpoint);
    MetaLocation.RootDomain = MetaDatabase;

    LocalEndpoint = StartupOptions.GetLocalEndpoint();

    if (MetaSettings.Healthcheck.Enabled) {
        HealthQueryServiceId = ActorSystem.Register(CreateHealthQueryService(MetaLocation));
        // Authorization must run on every request, bypassing both incoming caches.
        RegisterMetaHandler(HttpProxyId, "/meta/database_statuses",
            ActorSystem.Register(CreateDatabaseStatusesHandler(HttpProxyId, HealthQueryServiceId,
                MetaLocation, MetaSettings.Healthcheck, MetaSettings.ServiceEndpoint)));
        if (MetaSettings.Healthcheck.Collect) {
            HealthMonitorId = ActorSystem.Register(CreateHealthMonitor(HttpProxyId, HealthQueryServiceId, MetaDatabase,
                                                      MetaDatabaseTokenName, MetaSettings, LocalEndpoint));
        }
        RegisterMetaHandler(HttpProxyId, "/meta/healthcheck",
            ActorSystem.Register(CreateCachedHealthcheckHandler(HttpProxyId, HealthQueryServiceId,
                HealthMonitorId, MetaLocation, MetaSettings, LocalEndpoint)));
    }

    TActorId httpIncomingProxyId = ActorSystem.Register(NHttp::CreateIncomingHttpCache(HttpProxyId, GetIncomingMetaCachePolicy));

    if (MetaCache) {
        httpIncomingProxyId = ActorSystem.Register(NMeta::CreateHttpMetaCache(httpIncomingProxyId, GetIncomingMetaCachePolicy, GetCacheOwnership));
    }

    RegisterMetaHandler(
        httpIncomingProxyId,
        "/meta/db_clusters",
        ActorSystem.Register(new NMVP::THandlerActorMetaDbClusters(MetaLocation))
    );

    RegisterMetaHandler(
        httpIncomingProxyId,
        "/meta/clusters",
        ActorSystem.Register(new NMVP::THandlerActorMetaClusters(HttpProxyId, MetaLocation))
    );

    RegisterMetaHandler(
        httpIncomingProxyId,
        "/meta/cluster",
        ActorSystem.Register(new NMVP::THandlerActorMetaCluster(HttpProxyId, MetaLocation))
    );

    RegisterMetaHandler(
        httpIncomingProxyId,
        "/meta/cp_databases",
        ActorSystem.Register(new NMVP::THandlerActorMetaCpDatabases(HttpProxyId, MetaLocation))
    );

    RegisterMetaHandler(
        httpIncomingProxyId,
        "/meta/cp_databases_verbose",
        ActorSystem.Register(new NMVP::THandlerActorMetaCpDatabasesVerbose(HttpProxyId, MetaLocation))
    );

    RegisterMetaHandler(
        httpIncomingProxyId,
        "/meta/cloud",
        ActorSystem.Register(new NMVP::THandlerActorMetaCloud(HttpProxyId, MetaLocation))
    );

    RegisterMetaHandler(
        httpIncomingProxyId,
        "/meta/support_links",
        ActorSystem.Register(new NMVP::TMetaSupportLinksHandlerActor(HttpProxyId, MetaLocation, MetaSettings)),
        2
    );

    RegisterMetaHandler(
        HttpProxyId,
        "/ping",
        ActorSystem.Register(new NMVP::THandlerActorHttpCheck())
    );

    RegisterMetaHandler(
        HttpProxyId,
        "/mem_profiler",
        ActorSystem.Register(CreateMemProfiler())
    );

    RegisterMetaHandler(
        HttpProxyId,
        "/mvp/sensors.json",
        ActorSystem.Register(new NMVP::THandlerActorHttpSensors())
    );

    RegisterMetaHandler(
        HttpProxyId,
        "/api/mvp.json",
        ActorSystem.Register(new NMVP::THandlerActorMvpSwagger())
    );

    RegisterMetaHandler(
        HttpProxyId,
        "/api/",
        ActorSystem.Register(NHttp::CreateHttpStaticContentHandler(
            "/api/", // url
            "./content/api/", // file path
            "/mvp/content/api/", // resource path
            "index.html" // index name
        ))
    );

    RegisterMetaHandler(
        httpIncomingProxyId,
        "/capabilities",
        ActorSystem.Register(new NMVP::THandlerActorMetaCapabilities(MetaCapabilities))
    );

}
