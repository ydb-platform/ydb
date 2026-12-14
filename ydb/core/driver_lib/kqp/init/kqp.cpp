#include "initializers.h"

#include <ydb/core/base/appdata.h>
#include <ydb/core/base/domain.h>
#include <ydb/core/kqp/common/simple/services.h>
#include <ydb/core/kqp/common/warmup/warmup.h>
#include <ydb/core/kqp/federated_query/kqp_federated_query_helpers.h>
#include <ydb/core/kqp/compile_service/kqp_warmup_compile_actor.h>
#include <ydb/core/kqp/proxy_service/kqp_proxy_service.h>
#include <ydb/core/kqp/rm_service/kqp_rm_service.h>
#include <ydb/core/kqp/runtime/scheduler/kqp_compute_scheduler_service.h>
#include <ydb/core/grpc_services/grpc_endpoint.h>
#include <ydb/core/protos/config.pb.h>
#include <ydb/library/actors/core/actorsystem.h>
#include <ydb/library/yql/providers/s3/actors/yql_s3_actors_factory_impl.h>
#include <ydb/services/scheme_secret/service.h>

#include <yql/essentials/utils/log/log.h>
#include <yql/essentials/utils/log/tls_backend.h>

#include <library/cpp/logger/null.h>

#include <util/generic/yexception.h>

#include <algorithm>

namespace NKikimr {
    namespace {

        class TKqpAppDataInitializer final: public IAppDataInitializer {
            const NKikimrConfig::TAppConfig& Config;

        public:
            explicit TKqpAppDataInitializer(const NKikimrConfig::TAppConfig& appConfig)
                : Config(appConfig)
            {
            }

            void Initialize(TAppData* appData) override {
                appData->KqpComputeScheduler = NKqp::CreateKqpComputeScheduler(appData->Counters, Config);
            }
        };

        class TKqpServiceInitializer final: public IServiceInitializer {
            const NKikimrConfig::TAppConfig& Config;
            const ui32 NodeId;
            std::shared_ptr<NKqp::IQueryReplayBackendFactory> QueryReplayBackendFactory;
            const NActors::TActorId GrpcServersManagerId;
            IGlobalObjectStorage& GlobalObjects;

        public:
            TKqpServiceInitializer(const NKikimrConfig::TAppConfig& appConfig, ui32 nodeId,
                                   std::shared_ptr<NKqp::IQueryReplayBackendFactory> queryReplayBackendFactory,
                                   NActors::TActorId grpcServersManagerId, IGlobalObjectStorage& globalObjects)
                : Config(appConfig)
                , NodeId(nodeId)
                , QueryReplayBackendFactory(std::move(queryReplayBackendFactory))
                , GrpcServersManagerId(grpcServersManagerId)
                , GlobalObjects(globalObjects)
            {
            }

            void InitializeServices(NActors::TActorSystemSetup* setup, const TAppData* appData) override {
                bool enableKqp = true;
                TVector<NKikimrKqp::TKqpSetting> settings;
                if (Config.HasKQPConfig()) {
                    auto& kqpConfig = Config.GetKQPConfig();
                    if (kqpConfig.HasEnable()) {
                        enableKqp = kqpConfig.GetEnable();
                    }

                    for (auto& setting : kqpConfig.GetSettings()) {
                        settings.push_back(setting);
                    }
                }

                if (enableKqp) {
                    NKikimrKqp::TKqpSetting enableSpilling;
                    enableSpilling.SetName("_KqpEnableSpilling");
                    enableSpilling.SetValue(appData->EnableKqpSpilling ? "true" : "false");
                    settings.emplace_back(std::move(enableSpilling));

                    auto kqpProxySharedResources = std::make_shared<NKqp::TKqpProxySharedResources>();

                    const TString warmupDomainName = appData->DomainsInfo->Domain ? appData->DomainsInfo->Domain->Name : TString();
                    TDuration warmupDeadline;
                    if (NKqp::IsCompileCacheWarmupEnabled(Config.GetTableServiceConfig(), appData->TenantName, warmupDomainName)) {
                        auto warmupProto = Config.GetTableServiceConfig().GetCompileCacheWarmupConfig();
                        warmupDeadline = TDuration::Seconds(std::max(
                            warmupProto.GetHardDeadlineSeconds(), warmupProto.GetSoftDeadlineSeconds()));
                    }

                    // Create resource manager
                    auto rm = NKqp::CreateKqpResourceManagerActor(Config.GetTableServiceConfig().GetResourceManager(), nullptr,
                                                                  {}, kqpProxySharedResources, NodeId, warmupDeadline);
                    setup->LocalServices.push_back(std::make_pair(
                        NKqp::MakeKqpRmServiceID(NodeId),
                        TActorSetupCmd(rm, TMailboxType::HTSwap, appData->UserPoolId)));

                    // We need to keep YqlLoggerScope alive as long as something may be trying to log
                    GlobalObjects.AddGlobalObject(std::make_shared<NYql::NLog::YqlLoggerScope>(
                        new NYql::NLog::TTlsLogBackend(new TNullLogBackend())));

                    auto proxy = NKqp::CreateKqpProxyService(Config.GetLogConfig(), Config.GetTableServiceConfig(),
                                                             Config.GetQueryServiceConfig(), Config.GetTliConfig(), std::move(settings), QueryReplayBackendFactory, std::move(kqpProxySharedResources),
                                                             NKqp::MakeKqpFederatedQuerySetupFactory(setup, appData, Config), NYql::NDq::CreateS3ActorsFactory());
                    setup->LocalServices.push_back(std::make_pair(
                        NKqp::MakeKqpProxyID(NodeId),
                        TActorSetupCmd(proxy, TMailboxType::HTSwap, appData->UserPoolId)));

                    auto describeSchemaSecretsService = NSecret::TDescribeSchemaSecretsServiceFactory().CreateService();
                    setup->LocalServices.push_back(std::make_pair(
                        NSecret::MakeDescribeSchemaSecretServiceId(NodeId),
                        TActorSetupCmd(describeSchemaSecretsService, TMailboxType::HTSwap, appData->UserPoolId)));

                    if (NKqp::IsCompileCacheWarmupEnabled(Config.GetTableServiceConfig(), appData->TenantName, warmupDomainName)) {
                        auto warmupConfig = NKqp::ImportWarmupConfigFromProto(Config.GetTableServiceConfig().GetCompileCacheWarmupConfig());

                        const ui32 cacheSize = Config.GetTableServiceConfig().GetCompileQueryCacheSize();
                        if (cacheSize > 0 && warmupConfig.MaxQueriesToLoad > cacheSize) {
                            warmupConfig.MaxQueriesToLoad = cacheSize;
                        }

                        TString database = appData->TenantName;
                        const TString& cluster = warmupDomainName;

                        TVector<NActors::TActorId> notifyActorIds = {
                            NKqp::MakeKqpRmServiceID(NodeId),
                            NKqp::MakeKqpProxyID(NodeId),
                            GrpcServersManagerId,
                            NGRpcService::CreateGrpcPublisherServiceActorId(),
                        };
                        auto warmupActor = NKqp::CreateKqpWarmupActor(warmupConfig, database, cluster, std::move(notifyActorIds));
                        setup->LocalServices.push_back(std::make_pair(
                            NKqp::MakeKqpWarmupActorId(NodeId),
                            TActorSetupCmd(warmupActor, TMailboxType::HTSwap, appData->UserPoolId)));
                    }
                }
            }
        };

    } // namespace

    TIntrusivePtr<IAppDataInitializer> CreateKqpAppDataInitializer(const TAppDataInitializerContext& context) {
        return new TKqpAppDataInitializer(context.AppConfig);
    }

    TIntrusivePtr<IServiceInitializer> CreateKqpServiceInitializer(const TServiceInitializerContext& context) {
        if (!context.ServicesMask.EnableKqp || !context.AppConfig.GetKQPConfig().GetEnable()) {
            return nullptr;
        }
        Y_ENSURE(context.GlobalObjects, "Global object storage is required for KQP");
        return new TKqpServiceInitializer(context.AppConfig, context.NodeId, context.QueryReplayBackendFactory,
                                          context.GrpcServersManagerId, *context.GlobalObjects);
    }

} // namespace NKikimr
