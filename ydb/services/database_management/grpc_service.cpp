#include "grpc_service.h"

#include <ydb/core/base/appdata.h>
#include <ydb/core/base/auth.h>
#include <ydb/core/base/database_kind.h>
#include <ydb/core/base/path.h>
#include <ydb/core/discovery/discovery.h>
#include <ydb/core/grpc_services/base/base.h>
#include <ydb/core/grpc_services/grpc_helper.h>
#include <ydb/core/grpc_services/rpc_deferrable.h>
#include <ydb/core/tx/schemeshard/schemeshard.h>
#include <ydb/core/tx/tx_proxy/proxy.h>
#include <ydb/library/grpc/server/grpc_method_setup.h>

namespace NKikimr::NGRpcService {
namespace {

using namespace Ydb;

using TTriggerRediscoveryRequest = TGrpcRequestOperationCall<DatabaseManagement::TriggerRediscoveryRequest,
    DatabaseManagement::TriggerRediscoveryResponse, NRuntimeEvents::EType::TRIGGER_REDISCOVERY>;

class TTriggerRediscoveryRPC : public TRpcOperationRequestActor<TTriggerRediscoveryRPC, TTriggerRediscoveryRequest> {
    using TBase = TRpcOperationRequestActor<TTriggerRediscoveryRPC, TTriggerRediscoveryRequest>;

public:
    TTriggerRediscoveryRPC(IRequestOpCtx* request, TMonotonic receivedAt)
        : TBase(request)
        , Deadline(OperationTimeout_ ? receivedAt + OperationTimeout_ : TMonotonic::Max())
    {}

    void Bootstrap(const TActorContext& ctx) {
        if (OperationTimeout_) {
            const auto now = TMonotonic::Now();
            if (now >= Deadline) {
                return Reply(StatusIds::TIMEOUT);
            }
            OperationTimeout_ = Deadline - now;
        }
        TBase::Bootstrap(ctx);
        const auto& token = Request_->GetInternalToken();
        // DefaultUserSIDs may have supplied a token for an anonymous request.
        if (!token || token->GetOriginalUserToken().empty() || token->GetUserSID().empty()) {
            return Reply(StatusIds::UNAUTHORIZED);
        }
        const auto name = Request_->GetDatabaseName();
        const auto database = name ? CanonizePath(*name) : TString{};
        if (!name || !name->StartsWith('/') || database.empty()) {
            return Reply(StatusIds::BAD_REQUEST);
        }
        Request_->AddAuditLogPart("target_database", database);
        const auto& cancelAfter = GetProtoRequest()->operation_params().cancel_after();
        if (cancelAfter.seconds() || cancelAfter.nanos()) {
            return Reply(StatusIds::UNSUPPORTED, "TriggerRediscovery does not support cancel_after",
                NKikimrIssues::TIssuesIds::DEFAULT_ERROR, ctx);
        }
        auto describe = MakeHolder<TEvTxUserProxy::TEvNavigate>();
        describe->Record.SetDatabaseName(database);
        describe->Record.MutableDescribePath()->SetPath(database);
        describe->Record.MutableDescribePath()->MutableOptions()->SetReturnChildren(false);
        Send(MakeTxProxyID(), describe.Release(), IEventHandle::FlagTrackDelivery);
        Become(&TThis::StateWork);
    }

    void OnOperationTimeout(const TActorContext&) {
        Reply(TriggerSent ? StatusIds::UNDETERMINED : StatusIds::TIMEOUT);
    }

private:
    STATEFN(StateWork) {
        switch (ev->GetTypeRewrite()) {
            hFunc(NSchemeShard::TEvSchemeShard::TEvDescribeSchemeResult, Handle);
            sFunc(TEvDiscovery::TEvRediscoveryComplete, Complete);
            sFunc(TEvents::TEvUndelivered, Undelivered);
            default: StateFuncBase(ev);
        }
    }

    void Handle(NSchemeShard::TEvSchemeShard::TEvDescribeSchemeResult::TPtr& ev) {
        const auto& record = ev->Get()->GetRecord();
        switch (record.GetStatus()) {
            case NKikimrScheme::StatusSuccess:
                break;
            case NKikimrScheme::StatusPathDoesNotExist:
                return Reply(StatusIds::NOT_FOUND);
            case NKikimrScheme::StatusAccessDenied:
                return Reply(StatusIds::UNAUTHORIZED);
            default:
                return Reply(StatusIds::UNAVAILABLE);
        }
        const auto& desc = record.GetPathDescription();
        if (!IsDatabase(desc)) {
            return Reply(StatusIds::BAD_REQUEST);
        }
        const auto* token = Request_->GetInternalToken().Get();
        const bool clusterAdmin = !AppData()->AdministrationAllowedSIDs.empty() && IsAdministrator(AppData(), token);
        if (!clusterAdmin && !IsDatabaseAdministrator(token, desc.GetSelf().GetOwner())) {
            return Reply(StatusIds::UNAUTHORIZED);
        }
        if (Request_->IsClientLost() || Request_->GetDeadline() <= TActivationContext::Now() || TMonotonic::Now() >= Deadline) {
            return Reply(StatusIds::TIMEOUT);
        }

        const auto& key = desc.GetDomainDescription().GetDomainKey();
        if (!key.HasSchemeShard() || !key.HasPathId()) {
            return Reply(StatusIds::UNAVAILABLE);
        }
        // ListEndpoints on every gRPC listener uses the first local request proxy.
        TriggerSent = true;
        Send(CreateGRpcRequestProxyId(), new TEvDiscovery::TEvTriggerRediscovery(TPathId::FromDomainKey(key)),
            IEventHandle::FlagTrackDelivery);
    }

    void Complete() {
        DatabaseManagement::TriggerRediscoveryResult result;
        result.set_node_id(SelfId().NodeId());
        ReplyWithResult(StatusIds::SUCCESS, result, ActorContext());
    }

    void Undelivered() {
        Reply(TriggerSent ? StatusIds::UNDETERMINED : StatusIds::UNAVAILABLE);
    }

    const TMonotonic Deadline;
    bool TriggerSent = false;
};

auto DoTriggerRediscovery(TMonotonic receivedAt) {
    return [receivedAt](std::unique_ptr<IRequestOpCtx> request, const IFacilityProvider& facility) {
        facility.RegisterActor(new TTriggerRediscoveryRPC(request.release(), receivedAt));
    };
}

} // namespace

void TGRpcDatabaseManagementService::SetupIncomingRequests(NYdbGrpc::TLoggerPtr logger) {
    using namespace Ydb::DatabaseManagement;
    auto getCounterBlock = CreateCounterCb(Counters_, ActorSystem_);
    SETUP_RUNTIME_EVENT_METHOD(TriggerRediscovery, TriggerRediscoveryRequest, TriggerRediscoveryResponse,
        DoTriggerRediscovery(TMonotonic::Now()), RLSWITCH(Rps), UNSPECIFIED, YDB_API_DEFAULT_COUNTER_BLOCK(database_management, TriggerRediscovery),
        TAuditMode::Modifying(TAuditMode::TLogClassConfig::DatabaseAdmin), EEmptyDatabaseMode::EmptyDatabaseForbidden,
        TRIGGER_REDISCOVERY, TGrpcRequestOperationCall, GRpcRequestProxyId_, CQ_, nullptr, nullptr);
}

} // namespace NKikimr::NGRpcService
