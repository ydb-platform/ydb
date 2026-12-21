#pragma once

#include <ydb/core/kqp/common/simple/temp_tables.h>
#include <ydb/core/kqp/federated_query/kqp_federated_query_helpers.h>
#include <ydb/core/kqp/provider/yql_kikimr_gateway.h>
#include <ydb/core/kqp/provider/yql_kikimr_settings.h>
#include <ydb/core/scheme/scheme_tabledefs.h>
#include <ydb/core/tx/scheme_cache/scheme_cache.h>
#include <ydb/library/actors/wilson/wilson_trace.h>

#include <library/cpp/threading/future/core/future.h>

#include <util/system/mutex.h>

#include <functional>

namespace NKikimr::NKqp {

class TKqpTableMetadataLoader : public NYql::IKikimrGateway::IKqpTableMetadataLoader {
public:

    enum class EStatisticsMode { Eager, Deferred };

    // The optional provider overrides traceId, even when it returns empty.
    // It must retain any captured context.
    explicit TKqpTableMetadataLoader(const TString& cluster,
        TActorSystem* actorSystem,
        NYql::TKikimrConfiguration::TPtr config,
        bool needCollectSchemeData = false,
        TKqpTempTablesState::TConstPtr tempTablesState = nullptr,
        const std::optional<TKqpFederatedQuerySetup>& federatedQuerySetup = std::nullopt,
        NWilson::TTraceId traceId = {},
        std::function<NWilson::TTraceId()> traceParentProvider = {},
        EStatisticsMode statisticsMode = EStatisticsMode::Eager)
        : Cluster(cluster)
        , NeedCollectSchemeData(needCollectSchemeData)
        , ActorSystem(actorSystem)
        , Config(config)
        , TempTablesState(std::move(tempTablesState))
        , FederatedQuerySetup(federatedQuerySetup)
        , TraceId(std::move(traceId))
        , TraceParentProvider(std::move(traceParentProvider))
        , StatisticsMode(statisticsMode)
    {}

    NThreading::TFuture<NYql::IKikimrGateway::TTableMetadataResult> LoadTableMetadata(
        const TString& cluster, const TString& table, const NYql::IKikimrGateway::TLoadTableMetadataSettings& settings, const TString& database,
        const TIntrusiveConstPtr<NACLib::TUserToken>& userToken);

    // Complete a deferred load using the already resolved physical identity.
    NThreading::TFuture<NYql::IKikimrGateway::TTableMetadataResult> LoadTableStatistics(
        const NYql::TKikimrTableMetadataPtr& table, const TString& database);

    TVector<NKikimrKqp::TKqpTableMetadataProto> GetCollectedSchemeData();

    ~TKqpTableMetadataLoader() = default;

protected:

    std::weak_ptr<TKqpTableMetadataLoader> weak_from_base() {
        return std::static_pointer_cast<TKqpTableMetadataLoader>(shared_from_this());
    }

private:
    NThreading::TFuture<NYql::IKikimrGateway::TTableMetadataResult> LoadTableMetadataImpl(
        const TString& cluster, const TString& table, const NYql::IKikimrGateway::TLoadTableMetadataSettings& settings,
        const TString& database, const TIntrusiveConstPtr<NACLib::TUserToken>& userToken, const char* purpose,
        const NWilson::TTraceId& traceParent);

    template<typename TPath>
    NThreading::TFuture<NYql::IKikimrGateway::TTableMetadataResult> LoadTableMetadataCache(
        const TString& cluster, const TPath& id, NYql::IKikimrGateway::TLoadTableMetadataSettings settings, const TString& database,
        const TIntrusiveConstPtr<NACLib::TUserToken>& userToken, const char* purpose, const NWilson::TTraceId& traceParent);

    NThreading::TFuture<NYql::IKikimrGateway::TTableMetadataResult> LoadIndexMetadataByPathId(
        const TString& cluster, const NKikimr::TIndexId& indexId, const TString& tableName, const TString& database,
        const TIntrusiveConstPtr<NACLib::TUserToken>& userToken, const NWilson::TTraceId& traceParent);

    NThreading::TFuture<NYql::IKikimrGateway::TTableMetadataResult> LoadIndexMetadata(
        NYql::IKikimrGateway::TTableMetadataResult& loadTableMetadataResult, const TString& database,
        const TIntrusiveConstPtr<NACLib::TUserToken>& userToken, const NWilson::TTraceId& traceParent);

    void OnLoadedTableMetadata(NYql::IKikimrGateway::TTableMetadataResult& loadTableMetadataResult);

    NThreading::TFuture<NYql::IKikimrGateway::TTableMetadataResult> LoadSysViewRewrittenMetadata(
        const TString& cluster, const TString& table, const TString& sysViewName);

    const TString Cluster;
    TVector<NKikimrKqp::TKqpTableMetadataProto> CollectedSchemeData;
    TMutex Lock;
    bool NeedCollectSchemeData;
    TActorSystem* ActorSystem;
    NYql::TKikimrConfiguration::TPtr Config;
    TKqpTempTablesState::TConstPtr TempTablesState;
    std::optional<TKqpFederatedQuerySetup> FederatedQuerySetup;
    NWilson::TTraceId TraceId;
    // Resolves the parent when a load starts.
    // Each load passes that parent down to its follow-up requests: they are sent
    // from callbacks, when an unrelated compilation span may be running.
    std::function<NWilson::TTraceId()> TraceParentProvider;
    const EStatisticsMode StatisticsMode;

    NThreading::TFuture<NYql::IKikimrGateway::TTableMetadataResult> RequestTableStatistics(
        const NYql::IKikimrGateway::TTableMetadataResult& result, const TString& database,
        const TString& table, const char* purpose, const NWilson::TTraceId& traceParent,
        const NWilson::TTraceId& metadataDependency);

    NWilson::TTraceId GetTraceParent() const {
        return TraceParentProvider ? TraceParentProvider() : NWilson::TTraceId(TraceId);
    }
};

} // namespace NKikimr::NKqp
