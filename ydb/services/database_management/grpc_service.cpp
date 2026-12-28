#include "grpc_service.h"

#include <ydb/core/base/appdata.h>
#include <ydb/core/base/auth.h>
#include <ydb/core/base/path.h>
#include <ydb/core/discovery/discovery.h>
#include <ydb/core/grpc_services/base/base.h>
#include <ydb/core/grpc_services/grpc_helper.h>
#include <ydb/core/tx/schemeshard/schemeshard.h>
#include <ydb/core/tx/tx_proxy/proxy.h>
#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/grpc/server/grpc_method_setup.h>

namespace NKikimr::NGRpcService {
namespace {

using namespace Ydb;

class TTriggerRediscoveryRPC : public TActorBootstrapped<TTriggerRediscoveryRPC> {
public:
    explicit TTriggerRediscoveryRPC(std::unique_ptr<IRequestOpCtx> request)
        : Request(std::move(request))
    {}

    void Bootstrap() {
        const auto& token = Request->GetInternalToken();
        // DefaultUserSIDs may have supplied a token for an anonymous request.
        if (!token || token->GetOriginalUserToken().empty() || token->GetUserSID().empty()) {
            return Reply(StatusIds::UNAUTHORIZED);
        }
        const auto name = Request->GetDatabaseName();
        const auto database = name ? CanonizePath(*name) : TString{};
        if (!name || !name->StartsWith('/') || database.empty()) {
            return Reply(StatusIds::BAD_REQUEST);
        }
        Request->AddAuditLogPart("target_database", database);
        Request->SetFinishAction([system = TActivationContext::ActorSystem(), self = SelfId()] {
            system->Send(self, new TEvents::TEvPoisonPill);
        });
        auto describe = MakeHolder<TEvTxUserProxy::TEvNavigate>();
        describe->Record.SetDatabaseName(database);
        describe->Record.MutableDescribePath()->SetPath(database);
        describe->Record.MutableDescribePath()->MutableOptions()->SetReturnChildren(false);
        Send(MakeTxProxyID(), describe.Release(), IEventHandle::FlagTrackDelivery);
        Become(&TThis::StateWork);
    }

private:
    STATEFN(StateWork) {
        switch (ev->GetTypeRewrite()) {
            hFunc(NSchemeShard::TEvSchemeShard::TEvDescribeSchemeResult, Handle);
            sFunc(TEvDiscovery::TEvRediscoveryComplete, Complete);
            sFunc(TEvents::TEvUndelivered, Undelivered);
            sFunc(TEvents::TEvPoison, Cancel);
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
        const auto& self = desc.GetSelf();
        const auto& key = desc.GetDomainDescription().GetDomainKey();
        const bool isRoot = self.GetPathType() == NKikimrSchemeOp::EPathTypeDir
            && self.GetPathId() == NSchemeShard::RootPathId
            && key.GetPathId() == self.GetPathId() && key.GetSchemeShard() == self.GetSchemeshardId();
        if (!isRoot && self.GetPathType() != NKikimrSchemeOp::EPathTypeSubDomain
                && self.GetPathType() != NKikimrSchemeOp::EPathTypeExtSubDomain) {
            return Reply(StatusIds::BAD_REQUEST);
        }
        const auto* token = Request->GetInternalToken().Get();
        const bool clusterAdmin = !AppData()->AdministrationAllowedSIDs.empty() && IsAdministrator(AppData(), token);
        if (!clusterAdmin && !IsDatabaseAdministrator(token, self.GetOwner())) {
            return Reply(StatusIds::UNAUTHORIZED);
        }
        if (Request->IsClientLost() || Request->GetDeadline() <= TActivationContext::Now()) {
            return Cancel();
        }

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
        Request->SendResult(result, StatusIds::SUCCESS);
        PassAway();
    }

    void Undelivered() {
        Reply(TriggerSent ? StatusIds::UNDETERMINED : StatusIds::UNAVAILABLE);
    }

    void Cancel() {
        // A dispatched reset still needs its completion audit record.
        if (!TriggerSent) {
            Reply(Request->GetDeadline() <= TActivationContext::Now() ? StatusIds::TIMEOUT : StatusIds::CANCELLED);
        }
    }

    void Reply(StatusIds::StatusCode status) {
        Request->ReplyWithYdbStatus(status);
        PassAway();
    }

    std::unique_ptr<IRequestOpCtx> Request;
    bool TriggerSent = false;
};

void DoTriggerRediscovery(std::unique_ptr<IRequestOpCtx> request, const IFacilityProvider& facility) {
    facility.RegisterActor(new TTriggerRediscoveryRPC(std::move(request)));
}

} // namespace

void TGRpcDatabaseManagementService::SetupIncomingRequests(NYdbGrpc::TLoggerPtr logger) {
    using namespace Ydb::DatabaseManagement;
    auto getCounterBlock = CreateCounterCb(Counters_, ActorSystem_);
    SETUP_RUNTIME_EVENT_METHOD(TriggerRediscovery, TriggerRediscoveryRequest, TriggerRediscoveryResponse,
        DoTriggerRediscovery, RLSWITCH(Rps), UNSPECIFIED, YDB_API_DEFAULT_COUNTER_BLOCK(database_management, TriggerRediscovery),
        TAuditMode::Modifying(TAuditMode::TLogClassConfig::DatabaseAdmin), EEmptyDatabaseMode::EmptyDatabaseForbidden,
        TRIGGER_REDISCOVERY, TGrpcRequestOperationCall, GRpcRequestProxyId_, CQ_, nullptr, nullptr);
}

} // namespace NKikimr::NGRpcService
