#include "initializers.h"

#include <ydb/core/base/appdata.h>
#include <ydb/core/fq/libs/config/protos/fq_config.pb.h>
#include <ydb/core/fq/libs/init/init.h>
#include <ydb/core/fq/libs/shared_resources/interface/shared_resources.h>
#include <ydb/core/public_http/http_service.h>
#include <ydb/core/protos/config.pb.h>
#include <ydb/core/protos/tenant_pool.pb.h>
#include <ydb/library/actors/core/actorsystem.h>
#include <ydb/library/security/ydb_credentials_provider_factory.h>

namespace NKikimr {
    namespace {

        class TFederatedQueryServiceInitializer final: public IServiceInitializer {
        public:
            TFederatedQueryServiceInitializer(const TServiceInitializerContext& context, TFederatedQueryDependencies dependencies)
                : Config(context.AppConfig)
                , NodeId(context.NodeId)
                , Dependencies(std::move(dependencies))
                , ActorSystemInfo(context.ActorSystemInfo)
                , SharedResources(NFq::CreateYqSharedResources(
                      Config.GetFederatedQueryConfig(), CreateYdbCredentialsProviderFactory,
                      context.AppData->Counters->GetSubgroup("counters", "yq")))
            {
            }

            void InitializeServices(NActors::TActorSystemSetup* setup, const TAppData* appData) override {
                const auto& config = Config.GetFederatedQueryConfig();
                if (!config.GetEnabled()) {
                    return;
                }

                TString tenant = "default_yq_tenant_name";
                for (const auto& slot : Config.GetTenantPoolConfig().GetSlots()) {
                    if (slot.GetTenantName()) {
                        tenant = slot.GetTenantName();
                        break;
                    }
                }

                auto actorRegistrator = [&](NActors::TActorId serviceActorId, NActors::IActor* actor) {
                    setup->LocalServices.emplace_back(serviceActorId,
                                                      NActors::TActorSetupCmd(actor, NActors::TMailboxType::HTSwap, appData->UserPoolId));
                };

                if (Config.HasPublicHttpConfig()) {
                    NPublicHttp::Initialize(setup->LocalServices, *appData, Config.GetPublicHttpConfig());
                }

                NFq::Init(config, NodeId, actorRegistrator, appData, tenant,
                          Dependencies.PqCmConnections, SharedResources, Dependencies.FolderServiceFactory,
                          ActorSystemInfo->InterconnectPort, Dependencies.AdditionalComputationNodeFactories);
            }

            void OnActorSystemCreated(NActors::TActorSystem* actorSystem) override {
                SharedResources->Init(actorSystem);
            }

            void Stop() override {
                SharedResources->Stop();
            }

        private:
            const NKikimrConfig::TAppConfig& Config;
            const ui32 NodeId;
            const TFederatedQueryDependencies Dependencies;
            const std::shared_ptr<TActorSystemInitializationInfo> ActorSystemInfo;
            const NFq::IYqSharedResources::TPtr SharedResources;
        };

    } // namespace

    TServiceInitializersFactory CreateFederatedQueryServiceInitializerFactory(TFederatedQueryDependencies dependencies) {
        return [dependencies = std::move(dependencies)](const TServiceInitializerContext& context) -> TIntrusivePtr<IServiceInitializer> {
            if (!context.ServicesMask.EnableYandexQuery || !context.AppConfig.GetFederatedQueryConfig().GetEnabled()) {
                return nullptr;
            }
            Y_ENSURE(context.ActorSystemInfo, "Actor system initialization info is required for Federated Query");
            return new TFederatedQueryServiceInitializer(context, dependencies);
        };
    }

} // namespace NKikimr
