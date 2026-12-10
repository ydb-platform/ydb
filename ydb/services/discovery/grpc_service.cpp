#include "grpc_service.h"
#include <ydb/core/grpc_services/service_discovery.h>
#include <ydb/core/grpc_services/grpc_helper.h>
#include <ydb/core/grpc_services/base/base.h>
#include <ydb/core/grpc_services/grpc_request_proxy.h>
#include <ydb/core/grpc_services/rpc_calls.h>
#include <ydb/library/grpc/server/grpc_method_setup.h>

namespace NKikimr {
namespace NGRpcService {

void TGRpcDiscoveryService::SetupIncomingRequests(NYdbGrpc::TLoggerPtr logger) {
    using namespace Ydb::Discovery;
    auto getCounterBlock = CreateCounterCb(Counters_, ActorSystem_);
    ReportSdkBuildInfo();

#ifdef SETUP_DISCOVERY_METHOD
#error SETUP_DISCOVERY_METHOD macro already defined
#endif

#define SETUP_DISCOVERY_METHOD(methodName, methodCallback, rlMode, requestType, auditMode) \
    SETUP_METHOD(methodName, methodCallback, rlMode, requestType, discovery, auditMode, EEmptyDatabaseMode::EmptyDatabaseForbidden)

    SETUP_DISCOVERY_METHOD(WhoAmI, DoWhoAmIRequest, RLSWITCH(Rps), UNSPECIFIED, TAuditMode::NonModifying());
    SETUP_DISCOVERY_METHOD(NodeRegistration, DoNodeRegistrationRequest, RLSWITCH(Rps), UNSPECIFIED, TAuditMode::Modifying(TAuditMode::TLogClassConfig::NodeRegistration));

#ifdef SETUP_LEGACY_EVENT_METHOD
#error SETUP_LEGACY_EVENT_METHOD macro already defined
#endif

#define SETUP_LEGACY_EVENT_METHOD(methodName, inputType, outputType, action)                                          \
    MakeIntrusive<TGRpcRequest<inputType, outputType, TGRpcDiscoveryService>>(this, &Service_, CQ_,                   \
        [this](NYdbGrpc::IRequestContextBase* reqCtx) {                                                               \
           NGRpcService::ReportGrpcReqToMon(*ActorSystem_, reqCtx->GetPeer(), GetSdkBuildInfoIfNeeded(reqCtx));       \
           action;                                                                                                    \
        }, &TGrpcAsyncService::Y_CAT(Request, methodName),                                                            \
        Y_STRINGIZE(methodName), logger, YDB_API_DEFAULT_COUNTER_BLOCK(discovery, methodName))->Run();

     SETUP_LEGACY_EVENT_METHOD(ListEndpoints, ListEndpointsRequest, ListEndpointsResponse, {
         auto request = MakeHolder<TEvListEndpointsRequest>(reqCtx);
         // Leave room for ordinary RPCs on this listener.
         request->AllowLongPolling = !MaxInFlight_ || request->GetProtoRequest()->snapshot_hash().empty()
             || RequestsInProgress() <= MaxInFlight_ / 2;
         ActorSystem_->Send(GRpcRequestProxyId_, request.Release());
     });

#undef SETUP_DISCOVERY_METHOD
#undef SETUP_LEGACY_EVENT_METHOD
 }

} // namespace NGRpcService
} // namespace NKikimr
