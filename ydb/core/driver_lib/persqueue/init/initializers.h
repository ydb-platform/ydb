#pragma once

#include <ydb/core/driver_lib/service_initializer/factory.h>

namespace NKikimr {

TIntrusivePtr<IAppDataInitializer> CreatePersQueueAppDataInitializer(const TAppDataInitializerContext& context);
TIntrusivePtr<IServiceInitializer> CreatePersQueueServiceInitializer(const TServiceInitializerContext& context);

}   // namespace NKikimr
