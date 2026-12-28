#pragma once

#include <ydb/core/driver_lib/service_initializer/factory.h>

namespace NKikimr {

    TIntrusivePtr<IAppDataInitializer> CreateKqpAppDataInitializer(const TAppDataInitializerContext& context);
    TIntrusivePtr<IServiceInitializer> CreateKqpServiceInitializer(const TServiceInitializerContext& context);

} // namespace NKikimr
