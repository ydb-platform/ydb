#include "initializers.h"

#include <ydb/core/base/appdata.h>
#include <ydb/library/actors/core/actorsystem.h>
#include <ydb/services/workload_manager/registry/resource_pool_registry_actor.h>
#include <ydb/services/workload_manager/service/service.h>
#include <ydb/services/workload_manager/state/gateway_internal.h>
#include <ydb/services/workload_manager/state/workload_manager_state_actor.h>

namespace NKikimr {
    namespace {

        class TWorkloadManagerServiceInitializer final: public IServiceInitializer {
            const ui32 NodeId;
            std::shared_ptr<NWorkloadManager::NPrivate::TWorkloadManagerGateway> Gateway;

        public:
            TWorkloadManagerServiceInitializer(ui32 nodeId, TAppData* appData)
                : NodeId(nodeId)
                , Gateway(std::make_shared<NWorkloadManager::NPrivate::TWorkloadManagerGateway>())
            {
                appData->WorkloadManagerGateway = Gateway;
            }

            void InitializeServices(NActors::TActorSystemSetup* setup, const TAppData* appData) override {
                setup->LocalServices.emplace_back(
                    NWorkloadManager::MakeWorkloadManagerStateActorId(NodeId),
                    NActors::TActorSetupCmd(NWorkloadManager::CreateWorkloadManagerStateActor(Gateway), NActors::TMailboxType::HTSwap, appData->UserPoolId));

                setup->LocalServices.emplace_back(
                    NWorkloadManager::MakeResourcePoolRegistryId(NodeId),
                    NActors::TActorSetupCmd(NWorkloadManager::CreateResourcePoolRegistryActor(), NActors::TMailboxType::HTSwap, appData->UserPoolId));

                auto workloadManager = NWorkloadManager::CreateService(NWorkloadManager::GetWorkloadManagerCounters(appData->Counters));
                setup->LocalServices.emplace_back(
                    NWorkloadManager::MakeServiceId(NodeId),
                    NActors::TActorSetupCmd(workloadManager, NActors::TMailboxType::HTSwap, appData->UserPoolId));
            }
        };

    } // namespace

    TIntrusivePtr<IServiceInitializer> CreateWorkloadManagerServiceInitializer(const TServiceInitializerContext& context) {
        auto initializer = MakeIntrusive<TWorkloadManagerServiceInitializer>(context.NodeId, context.AppData);
        // KQP also uses the gateway when workload manager actors are disabled.
        if (!context.ServicesMask.EnableWorkloadManagerService) {
            return nullptr;
        }
        return initializer;
    }

} // namespace NKikimr
