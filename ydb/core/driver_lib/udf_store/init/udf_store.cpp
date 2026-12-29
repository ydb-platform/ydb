#include "initializers.h"

#include <ydb/core/base/appdata.h>
#include <ydb/core/kqp/common/dynamic_function_registry/dynamic_function_registry.h>
#include <ydb/core/mind/local.h>
#include <ydb/core/protos/config.pb.h>

#include <ydb/library/actors/core/actorsystem.h>
#include <ydb/services/udf_store/compile_controller/compile_controller.h>
#include <ydb/services/udf_store/service.h>

namespace NKikimr {
namespace {

class TUdfStoreServiceInitializer final: public IServiceInitializer {
    const NKikimrConfig::TUdfStoreConfig Config;
    const bool EnableService;
    const ui32 NodeId;
    const TIntrusivePtr<NMiniKQL::IMutableFunctionRegistry> FunctionRegistry;

public:
    explicit TUdfStoreServiceInitializer(const TServiceInitializerContext& context)
        : Config(context.AppConfig.GetUdfStoreConfig())
        , EnableService(context.ServicesMask.EnableUdfStore && context.AppConfig.HasUdfStoreConfig())
        , NodeId(context.NodeId)
        , FunctionRegistry(context.ServicesMask.EnableUdfStore ? context.FunctionRegistry : nullptr)
    {
    }

    void RegisterTablets(TLocalConfig* localConfig, const TAppData* appData) override {
        localConfig->TabletClassInfo.emplace(TTabletTypes::WasmCompileController,
            new TTabletSetupInfo(&NUdfStore::CreateWasmCompileController, NActors::TMailboxType::ReadAsFilled, appData->UserPoolId,
                NActors::TMailboxType::ReadAsFilled, appData->SystemPoolId));
    }

    void InitializeServices(NActors::TActorSystemSetup* setup, const TAppData* appData) override {
        if (!EnableService) {
            return;
        }
        auto service = NUdfStore::CreateService(Config, FunctionRegistry);
        if (!service) {
            return;
        }
        setup->LocalServices.emplace_back(
            NUdfStore::MakeServiceId(NodeId), NActors::TActorSetupCmd(service, NActors::TMailboxType::HTSwap, appData->UserPoolId));
    }
};

}   // namespace

TIntrusivePtr<IServiceInitializer> CreateUdfStoreServiceInitializer(const TServiceInitializerContext& context) {
    if (context.ServicesMask.EnableUdfStore) {
        Y_ABORT_UNLESS(NKqp::AsDynamicFunctionRegistry(context.FunctionRegistry),
            "FunctionRegistry must implement NKqp::IDynamicFunctionRegistry for UDF store");
    }
    // The compile controller tablet is available even when the local UDF store service is disabled.
    return MakeIntrusive<TUdfStoreServiceInitializer>(context);
}

}   // namespace NKikimr
