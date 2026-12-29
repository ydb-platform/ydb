#pragma once

#include <ydb/core/driver_lib/service_initializer/factory.h>

namespace NKikimr {

class TGrpcServiceFactory;

void RegisterUdfGrpcService(TGrpcServiceFactory& factory);

TIntrusivePtr<IServiceInitializer> CreateUdfStoreServiceInitializer(const TServiceInitializerContext& context);

}   // namespace NKikimr
