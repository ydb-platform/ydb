#include "initializers.h"

#include <ydb/core/base/appdata.h>
#include <ydb/core/base/services/blobstorage_service_id.h>
#include <ydb/core/load_test/nbs_dbg_like_load_tablet.h>
#include <ydb/core/load_test/service_actor.h>
#include <ydb/core/mind/local.h>

#include <ydb/library/actors/core/actorsystem.h>

namespace NKikimr {
namespace {

class TLoadTestServiceInitializer final: public IServiceInitializer {
    const ui32 NodeId;
    const bool EnableLoadService;

public:
    explicit TLoadTestServiceInitializer(const TServiceInitializerContext& context)
        : NodeId(context.NodeId)
        , EnableLoadService(context.ServicesMask.EnableLoadService)
    {
    }

    void RegisterTablets(TLocalConfig* localConfig, const TAppData* appData) override {
        localConfig->TabletClassInfo.emplace(
            TTabletTypes::NbsLoadTablet, new TTabletSetupInfo(&NNbsDbgLike::CreateNbsDbgLikeLoadTablet, NActors::TMailboxType::ReadAsFilled,
                                             appData->UserPoolId, NActors::TMailboxType::ReadAsFilled, appData->SystemPoolId));
    }

    void InitializeServices(NActors::TActorSystemSetup* setup, const TAppData* appData) override {
        if (EnableLoadService) {
            setup->LocalServices.emplace_back(MakeLoadServiceID(NodeId),
                NActors::TActorSetupCmd(CreateLoadTestActor(appData->Counters), NActors::TMailboxType::HTSwap, appData->UserPoolId));
            // FIXME: correct service id
        }
    }
};

}   // namespace

TIntrusivePtr<IServiceInitializer> CreateLoadTestServiceInitializer(const TServiceInitializerContext& context) {
    return new TLoadTestServiceInitializer(context);
}

}   // namespace NKikimr
