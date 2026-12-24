#pragma once

#include <ydb/core/driver_lib/service_initializer/factory.h>

namespace NKikimr {

TIntrusivePtr<IServiceInitializer> CreateHttpProxyServiceInitializer(const TServiceInitializerContext& context);

}   // namespace NKikimr
