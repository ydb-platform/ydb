#pragma once

#include <ydb/core/driver_lib/service_initializer/factory.h>

namespace NKikimr {

    TIntrusivePtr<IServiceInitializer> CreateWorkloadManagerServiceInitializer(const TServiceInitializerContext& context);

} // namespace NKikimr
