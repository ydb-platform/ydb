#include "grpc_service.h"

#include <ydb/core/grpc_services/config_response_printer.h>
#include <ydb/core/grpc_services/grpc_helper.h>
#include <ydb/core/grpc_services/base/base.h>
#include <ydb/core/grpc_services/service_config.h>
#include <ydb/core/jaeger_tracing/request_discriminator.h>
#include <ydb/library/grpc/server/grpc_method_setup.h>

namespace NKikimr::NGRpcService {

TConfigGRpcService::TConfigGRpcService(NActors::TActorSystem* actorSystem, TIntrusivePtr<NMonitoring::TDynamicCounters> counters, NActors::TActorId grpcRequestProxyId) \
    : ActorSystem_(actorSystem) \
    , Counters_(std::move(counters))
    , GRpcRequestProxyId_(grpcRequestProxyId)
{
}

TConfigGRpcService::~TConfigGRpcService() = default;

void TConfigGRpcService::InitService(grpc::ServerCompletionQueue* cq, NYdbGrpc::TLoggerPtr logger) {
    CQ_ = cq;
    SetupIncomingRequests(std::move(logger));
}

void TConfigGRpcService::SetupIncomingRequests(NYdbGrpc::TLoggerPtr logger) {
    using namespace Ydb::Config;
    auto getCounterBlock = CreateCounterCb(Counters_, ActorSystem_);

#ifdef SETUP_BOOTSTRAP_CLUSTER_METHOD
#error SETUP_BOOTSTRAP_CLUSTER_METHOD macro already defined
#endif

#define SETUP_BOOTSTRAP_CLUSTER_METHOD(methodName, methodCallback, rlMode, requestType, auditMode) \
    SETUP_RUNTIME_EVENT_METHOD(methodName,                 \
        YDB_API_DEFAULT_REQUEST_TYPE(methodName),          \
        YDB_API_DEFAULT_RESPONSE_TYPE(methodName),         \
        methodCallback,                                    \
        rlMode,                                            \
        requestType,                                       \
        YDB_API_DEFAULT_COUNTER_BLOCK(config, methodName), \
        auditMode,                                         \
        EEmptyDatabaseMode::EmptyDatabaseAllowed,          \
        BOOTSTRAP_CLUSTER,                                 \
        TGrpcRequestOperationCall,                         \
        GRpcRequestProxyId_,                               \
        CQ_,                                               \
        nullptr,                                           \
        nullptr,                                           \
        TSecurityTextFormatPrinter<methodName##Request>,   \
        TConfigOperationResponsePrinter<methodName##Response>)

    SETUP_METHOD(ReplaceConfig, DoReplaceConfig, RLMODE(Rps), CONFIG_REPLACECONFIG, config,
        TAuditMode::Modifying(TAuditMode::TLogClassConfig::ClusterAdmin), EEmptyDatabaseMode::EmptyDatabaseAllowed,
        TSecurityTextFormatPrinter<ReplaceConfigRequest>, TConfigOperationResponsePrinter<ReplaceConfigResponse>);
    SETUP_METHOD(FetchConfig, DoFetchConfig, RLMODE(Rps), CONFIG_FETCHCONFIG, config,
        TAuditMode::NonModifying(), EEmptyDatabaseMode::EmptyDatabaseAllowed,
        TSecurityTextFormatPrinter<FetchConfigRequest>, TConfigOperationResponsePrinter<FetchConfigResponse>);
    SETUP_BOOTSTRAP_CLUSTER_METHOD(BootstrapCluster, DoBootstrapCluster, RLMODE(Rps), CONFIG_BOOTSTRAP, TAuditMode::Modifying(TAuditMode::TLogClassConfig::ClusterAdmin));

#undef SETUP_BOOTSTRAP_CLUSTER_METHOD
}

} // namespace NKikimr::NGRpcService
