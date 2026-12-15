#pragma once

#include <ydb/core/driver_lib/service_initializer/factory.h>

namespace NKikimr {

    TIntrusivePtr<IServiceInitializer> CreateColumnShardServiceInitializer(const TServiceInitializerContext& context);

} // namespace NKikimr
