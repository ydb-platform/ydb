#include "initializers.h"

#include <ydb/core/base/appdata.h>
#include <ydb/core/base/counters.h>
#include <ydb/core/tx/long_tx_service/long_tx_service.h>
#include <ydb/core/tx/long_tx_service/public/events.h>

#include <ydb/library/actors/core/actorsystem.h>

namespace NKikimr {
namespace {

class TLongTxServiceInitializer final: public IServiceInitializer {
    const ui32 NodeId;

public:
    explicit TLongTxServiceInitializer(ui32 nodeId)
        : NodeId(nodeId)
    {
    }

    void InitializeServices(NActors::TActorSystemSetup* setup, const TAppData* appData) override {
        auto tabletGroup = GetServiceCounters(appData->Counters, "tablets");
        auto longTxGroup = tabletGroup->GetSubgroup("type", "LONG_TX");
        auto counters = MakeIntrusive<NLongTxService::TLongTxServiceCounters>(longTxGroup);

        NLongTxService::TLongTxServiceSettings settings{
            .Counters = counters,
        };

        setup->LocalServices.emplace_back(NLongTxService::MakeLongTxServiceID(NodeId),
            NActors::TActorSetupCmd(NLongTxService::CreateLongTxService(settings), NActors::TMailboxType::ReadAsFilled, appData->UserPoolId));
    }
};

}   // namespace

TIntrusivePtr<IServiceInitializer> CreateLongTxServiceInitializer(const TServiceInitializerContext& context) {
    if (!context.ServicesMask.EnableLongTxService) {
        return nullptr;
    }
    return MakeIntrusive<TLongTxServiceInitializer>(context.NodeId);
}

}   // namespace NKikimr
