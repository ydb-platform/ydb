#include "grpc_service.h"

#include <ydb/core/grpc_services/grpc_helper.h>
#include <ydb/core/grpc_services/base/base.h>
#include <ydb/core/grpc_services/service_bridge.h>
#include <ydb/core/jaeger_tracing/request_discriminator.h>
#include <ydb/library/grpc/server/grpc_method_setup.h>

namespace NKikimr::NGRpcService {

TBridgeGRpcService::TBridgeGRpcService(NActors::TActorSystem* actorSystem, TIntrusivePtr<NMonitoring::TDynamicCounters> counters, NActors::TActorId grpcRequestProxyId)
    : ActorSystem_(actorSystem)
    , Counters_(std::move(counters))
    , GRpcRequestProxyId_(grpcRequestProxyId)
{
}

TBridgeGRpcService::~TBridgeGRpcService() = default;

void TBridgeGRpcService::InitService(grpc::ServerCompletionQueue* cq, NYdbGrpc::TLoggerPtr logger) {
    CQ_ = cq;
    SetupIncomingRequests(std::move(logger));
}

void TBridgeGRpcService::SetupIncomingRequests(NYdbGrpc::TLoggerPtr logger) {
    using namespace Ydb::Bridge;
    auto getCounterBlock = CreateCounterCb(Counters_, ActorSystem_);

#ifdef SETUP_BRIDGE_METHOD
#error SETUP_BRIDGE_METHOD macro already defined
#endif

#define SETUP_BRIDGE_METHOD(methodName, methodCallback, rlMode, requestType, auditMode) \
    SETUP_METHOD_WITH_EVENT_TYPE(methodName, methodCallback, rlMode, requestType, bridge, auditMode, EEmptyDatabaseMode::EmptyDatabaseAllowed, CLUSTER_MANAGEMENT)

    SETUP_BRIDGE_METHOD(GetClusterState, DoGetClusterState, RLMODE(Rps), BRIDGE_GETCLUSTERSTATE, TAuditMode::NonModifying());
    SETUP_BRIDGE_METHOD(ListPileSynchronization, DoListPileSynchronization, RLMODE(Rps), BRIDGE_LISTPILESYNCHRONIZATION, TAuditMode::NonModifying());
    SETUP_BRIDGE_METHOD(ListDatabaseSynchronization, DoListDatabaseSynchronization, RLMODE(Rps), BRIDGE_LISTDATABASESYNCHRONIZATION, TAuditMode::NonModifying());
    SETUP_BRIDGE_METHOD(ListGroupSynchronization, DoListGroupSynchronization, RLMODE(Rps), BRIDGE_LISTGROUPSYNCHRONIZATION, TAuditMode::NonModifying());
    SETUP_BRIDGE_METHOD(UpdateClusterState, DoUpdateClusterState, RLMODE(Rps), BRIDGE_UPDATECLUSTERSTATE, TAuditMode::Modifying(TAuditMode::TLogClassConfig::ClusterAdmin));
    SETUP_BRIDGE_METHOD(ConvertToBridge, DoConvertToBridge, RLMODE(Rps), BRIDGE_CONVERTTOBRIDGE, TAuditMode::Modifying(TAuditMode::TLogClassConfig::ClusterAdmin));
    SETUP_BRIDGE_METHOD(SetBackupCredentials, DoSetBackupCredentials, RLMODE(Rps), BRIDGE_SETBACKUPCREDENTIALS, TAuditMode::Modifying(TAuditMode::TLogClassConfig::ClusterAdmin));
    SETUP_BRIDGE_METHOD(AddPile, DoAddPile, RLMODE(Rps), BRIDGE_ADDPILE, TAuditMode::Modifying(TAuditMode::TLogClassConfig::ClusterAdmin));
    SETUP_BRIDGE_METHOD(RemovePile, DoRemovePile, RLMODE(Rps), BRIDGE_REMOVEPILE, TAuditMode::Modifying(TAuditMode::TLogClassConfig::ClusterAdmin));
    SETUP_BRIDGE_METHOD(SetDatabaseBridgeMode, DoSetDatabaseBridgeMode, RLMODE(Rps), BRIDGE_SETDATABASEBRIDGEMODE, TAuditMode::Modifying(TAuditMode::TLogClassConfig::ClusterAdmin));
    SETUP_BRIDGE_METHOD(GetRollbackStatus, DoGetRollbackStatus, RLMODE(Rps), BRIDGE_GETROLLBACKSTATUS, TAuditMode::NonModifying());
    SETUP_BRIDGE_METHOD(Rollback, DoRollback, RLMODE(Rps), BRIDGE_ROLLBACK, TAuditMode::Modifying(TAuditMode::TLogClassConfig::ClusterAdmin));

#undef SETUP_BRIDGE_METHOD
}

} // namespace NKikimr::NGRpcService
