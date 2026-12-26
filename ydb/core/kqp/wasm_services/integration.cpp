#include "connection.h"
#include "integration.h"

#include <ydb/core/fq/libs/wasm_services/transport.h>

#include <ydb/library/aclib/aclib.h>
#include <ydb/library/yql/providers/function/provider/dq_function_provider.h>

#include <algorithm>

namespace NKikimr::NKqp {
using namespace NFq::NWasmServices;

NYql::TDataProviderInfo CreateKqpWasmServiceProvider(NYql::TTypeAnnotationContext& types, const NFq::NWasmServices::IServiceModuleSource& source,
    const NFq::NConfig::TWasmServicesConfig& config, TIntrusivePtr<NYql::IKikimrGateway> gateway, const TString& cluster,
    NExternalSource::IExternalSourceFactory::TPtr externalSources) {
    auto state = MakeIntrusive<NYql::NDqFunction::TDqFunctionState>();
    state->Types = &types;
    state->GatewayFactory =
        CreateServiceGatewayFactoryWithResolver(source, config, [gateway, cluster, externalSources](const TString& connection) {
            Y_ENSURE(connection.StartsWith('/'), "KQP WASM service CONNECTION must be an absolute database path");
            return gateway
                ->LoadTableMetadata(cluster, connection,
                    NYql::IKikimrGateway::TLoadTableMetadataSettings()
                        .WithExternalDatasources(true)
                        .WithAuthInfo(false)
                        .WithRequiredAccess(NACLib::SelectRow)
                        .WithExternalSourceFactory(externalSources))
                .Apply([connection](const auto& future) {
                    const auto& result = future.GetValue();
                    Y_ENSURE(result.Success() && result.Metadata && result.Metadata->IsExternalDataSource(),
                        "Unknown or inaccessible external service connection");
                    return TResolvedServiceConnection{ connection, SerializeWasmServiceConnection(*result.Metadata) };
                });
        });
    NYql::TDataProviderInfo provider;
    provider.Source = NYql::NDqFunction::CreateDqFunctionDataSource(state);
    provider.Sink = NYql::NDqFunction::CreateDqFunctionDataSink(state);
    return provider;
}

std::shared_ptr<const NFq::NWasmServices::IServiceModuleSource> RegisterKqpWasmServiceTransforms(NYql::NDq::TDqAsyncIoFactory& factory,
    const NFq::NConfig::TWasmServicesConfig& config, ui32 userPool, NMonitoring::TDynamicCounterPtr counters) {
    if (!config.GetEnabled()) {
        return {};
    }
    return RegisterServiceTransformsWithResolver(
        factory, config, [](const TResolvedServiceConnection& connection, const THashMap<TString, TString>& secureParams) {
            const auto settings = DeserializeWasmServiceConnection(connection.Settings);
            TBinding binding;
            binding.Protocol = settings.Protocol == "HTTP" ? EProtocol::Http : EProtocol::Grpc;
            binding.Endpoint = settings.Endpoint;
            binding.CaCertificate = settings.CaCertificate;
            if (settings.SecretReference) {
                const auto entry = secureParams.find(ServiceConnectionKey(connection.Id));
                Y_ENSURE(entry != secureParams.end(), "External service credential is unavailable");
                const auto& secret = entry->second;
                Y_ENSURE(!secret.empty() && secret.size() <= 1024 && std::all_of(secret.begin(), secret.end(), [](unsigned char c) {
                    return c > 32 && c < 127;
                }), "Invalid external service token");
                binding.Headers.emplace_back(binding.Protocol == EProtocol::Http ? "Authorization" : "authorization", "Bearer " + secret);
            }
            if (binding.Protocol == EProtocol::Grpc) {
                grpc::SslCredentialsOptions options;
                options.pem_root_certs = settings.CaCertificate;
                binding.GrpcCredentials = settings.UseTls ? grpc::SslCredentials(options) : grpc::InsecureChannelCredentials();
            }
            return binding;
        }, userPool, std::move(counters));
}

}   // namespace NKikimr::NKqp
