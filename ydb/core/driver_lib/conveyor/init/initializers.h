#pragma once

#include <ydb/core/driver_lib/service_initializer/factory.h>

namespace NKikimr {

    TIntrusivePtr<IServiceInitializer> CreateConveyorServiceInitializer(const TServiceInitializerContext& context);

} // namespace NKikimr
