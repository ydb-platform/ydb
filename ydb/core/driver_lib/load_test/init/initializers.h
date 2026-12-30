#pragma once

#include <ydb/core/driver_lib/service_initializer/factory.h>

namespace NKikimr {

TIntrusivePtr<IServiceInitializer> CreateLoadTestServiceInitializer(const TServiceInitializerContext& context);

}   // namespace NKikimr
