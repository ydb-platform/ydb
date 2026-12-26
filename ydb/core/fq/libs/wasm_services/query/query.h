#pragma once

#include "execution.h"

#include <ydb/public/api/protos/draft/fq.pb.h>

namespace NFq::NWasmServices {

NYql::TDqFunctionGatewayFactory::TPtr CreateServiceGatewayFactory(const IServiceModuleSource& source, const NConfig::TWasmServicesConfig& config,
    const THashMap<TString, FederatedQuery::Connection>& connections);
TString PrepareServiceConnection(const FederatedQuery::Connection& connection, const TString& currentIamToken);
std::shared_ptr<const IServiceModuleSource> RegisterServiceTransforms(NYql::NDq::TDqAsyncIoFactory& factory,
    const NConfig::TWasmServicesConfig& config, ui32 userPool, NMonitoring::TDynamicCounterPtr counters = {});

}   // namespace NFq::NWasmServices
