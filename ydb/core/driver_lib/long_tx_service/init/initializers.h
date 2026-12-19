#pragma once

#include <ydb/core/driver_lib/service_initializer/factory.h>

namespace NKikimr {

TIntrusivePtr<IServiceInitializer> CreateLongTxServiceInitializer(const TServiceInitializerContext& context);

}   // namespace NKikimr
