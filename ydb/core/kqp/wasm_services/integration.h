#pragma once

#include <ydb/core/fq/libs/wasm_services/query/execution.h>
#include <ydb/core/kqp/provider/yql_kikimr_gateway.h>

#include <yql/essentials/core/yql_data_provider.h>

namespace NKikimr::NKqp {

NYql::TDataProviderInfo CreateKqpWasmServiceProvider(NYql::TTypeAnnotationContext& types, const NFq::NWasmServices::IServiceModuleSource& source,
    const NFq::NConfig::TWasmServicesConfig& config, TIntrusivePtr<NYql::IKikimrGateway> gateway, const TString& cluster,
    NExternalSource::IExternalSourceFactory::TPtr externalSources);

std::shared_ptr<const NFq::NWasmServices::IServiceModuleSource> RegisterKqpWasmServiceTransforms(NYql::NDq::TDqAsyncIoFactory& factory,
    const NFq::NConfig::TWasmServicesConfig& config, ui32 userPool, NMonitoring::TDynamicCounterPtr counters);

}   // namespace NKikimr::NKqp
