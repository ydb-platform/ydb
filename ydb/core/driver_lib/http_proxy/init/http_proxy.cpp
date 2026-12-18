#include "initializers.h"

#include <ydb/core/base/appdata.h>
#include <ydb/core/http_proxy/auth_factory.h>
#include <ydb/core/protos/config.pb.h>

#include <ydb/library/actors/core/actorsystem.h>

#include <util/generic/yexception.h>

namespace NKikimr {
namespace {

class THttpProxyServiceInitializer final: public IServiceInitializer {
public:
    explicit THttpProxyServiceInitializer(const NKikimrConfig::TAppConfig& config)
        : HttpProxyConfig(config.GetHttpProxyConfig())
        , GrpcConfig(config.GetGRpcConfig())
    {
    }

    void InitializeServices(NActors::TActorSystemSetup* setup, const TAppData* appData) override {
        Y_ENSURE(appData->DataStreamsAuthFactory, "HTTP proxy requires an authentication factory");
        appData->DataStreamsAuthFactory->Initialize(setup->LocalServices, *appData, HttpProxyConfig, GrpcConfig);
    }

private:
    const NKikimrConfig::THttpProxyConfig HttpProxyConfig;
    const NKikimrConfig::TGRpcConfig GrpcConfig;
};

}   // namespace

TIntrusivePtr<IServiceInitializer> CreateHttpProxyServiceInitializer(const TServiceInitializerContext& context) {
    if (!context.ServicesMask.EnableHttpProxy) {
        return nullptr;
    }
    return new THttpProxyServiceInitializer(context.AppConfig);
}

}   // namespace NKikimr
