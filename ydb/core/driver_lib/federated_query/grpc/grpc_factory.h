#pragma once

#include <ydb/core/driver_lib/federated_query/federated_query.h>

namespace NKikimr {

    IFederatedQueryGrpcServicesFactory* CreateFederatedQueryGrpcServicesFactory();

} // namespace NKikimr
