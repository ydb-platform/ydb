#include "rpc_deferrable.h"
#include "service_cms.h"

#include <ydb/core/base/appdata.h>
#include <ydb/core/base/auth.h>
#include <ydb/core/base/path.h>
#include <ydb/core/discovery/discovery.h>
#include <ydb/core/grpc_services/base/base.h>
#include <ydb/core/tx/schemeshard/schemeshard.h>
#include <ydb/core/tx/tx_proxy/proxy.h>
#include <ydb/public/api/protos/draft/ydb_database_management.pb.h>

namespace NKikimr::NGRpcService {

using namespace Ydb;

using TTriggerRediscoveryRequest = TGrpcRequestOperationCall<DatabaseManagement::TriggerRediscoveryRequest,
    DatabaseManagement::TriggerRediscoveryResponse>;

class TTriggerRediscoveryRPC : public TRpcOperationRequestActor<TTriggerRediscoveryRPC, TTriggerRediscoveryRequest> {
    using TBase = TRpcOperationRequestActor<TTriggerRediscoveryRPC, TTriggerRediscoveryRequest>;

public:
    TTriggerRediscoveryRPC(IRequestOpCtx* request, const TVector<TActorId>& proxies)
        : TBase(request)
        , Proxies(proxies)
    {}

    void Bootstrap(const TActorContext& ctx) {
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
        auto describe = MakeHolder<TEvTxUserProxy::TEvNavigate>();
        describe->Record.SetDatabaseName(database);
        describe->Record.MutableDescribePath()->SetPath(database);
        describe->Record.MutableDescribePath()->MutableOptions()->SetReturnChildren(false);
        Send(MakeTxProxyID(), describe.Release(), IEventHandle::FlagTrackDelivery);
        Become(&TThis::StateAuthorize);
    }

    void OnOperationTimeout(const TActorContext&) {
        Reply(Pending ? StatusIds::UNDETERMINED : StatusIds::TIMEOUT);
    }

private:
    STATEFN(StateAuthorize) {
        switch (ev->GetTypeRewrite()) {
            hFunc(NSchemeShard::TEvSchemeShard::TEvDescribeSchemeResult, Handle);
            cFunc(TEvents::TEvUndelivered::EventType, Unavailable);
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
                return Unavailable();
        }
        const auto& desc = record.GetPathDescription();
        const auto& self = desc.GetSelf();
        if (self.GetPathId() != NSchemeShard::RootPathId && self.GetPathType() != NKikimrSchemeOp::EPathTypeSubDomain &&
            self.GetPathType() != NKikimrSchemeOp::EPathTypeExtSubDomain) {
            return Reply(StatusIds::BAD_REQUEST);
        }
        const auto* token = Request_->GetInternalToken().Get();
        const bool clusterAdmin = !AppData()->AdministrationAllowedSIDs.empty() && IsAdministrator(AppData(), token);
        if (!clusterAdmin && !IsDatabaseAdministrator(token, self.GetOwner())) {
            return Reply(StatusIds::UNAUTHORIZED);
        }
        if (Request_->IsClientLost() || Request_->GetDeadline() <= TActivationContext::Now()) {
            return Reply(StatusIds::TIMEOUT);
        }

        const auto& key = desc.GetDomainDescription().GetDomainKey();
        if (!key.HasSchemeShard() || !key.HasPathId()) {
            return Unavailable();
        }
        const auto databaseId = TPathId::FromDomainKey(key);
        Pending = Proxies.size();
        for (const auto& proxy : Proxies) {
            Send(proxy, new TEvDiscovery::TEvTriggerRediscovery(databaseId), IEventHandle::FlagTrackDelivery);
        }
        Become(&TThis::StateWait);
    }

    STATEFN(StateWait) {
        switch (ev->GetTypeRewrite()) {
            HFunc(TEvDiscovery::TEvRediscoveryComplete, HandleComplete);
            cFunc(TEvents::TEvUndelivered::EventType, Undetermined);
            default: StateFuncBase(ev);
        }
    }

    void HandleComplete(TEvDiscovery::TEvRediscoveryComplete::TPtr&, const TActorContext& ctx) {
        if (--Pending == 0) {
            DatabaseManagement::TriggerRediscoveryResult result;
            result.set_node_id(SelfId().NodeId());
            ReplyWithResult(StatusIds::SUCCESS, result, ctx);
        }
    }

    void Unavailable() { Reply(StatusIds::UNAVAILABLE); }
    void Undetermined() { Reply(StatusIds::UNDETERMINED); }

    const TVector<TActorId> Proxies;
    size_t Pending = 0;
};

void DoTriggerRediscovery(const TVector<TActorId>& proxies, std::unique_ptr<IRequestOpCtx> request, const IFacilityProvider& facility) {
    facility.RegisterActor(new TTriggerRediscoveryRPC(request.release(), proxies));
}

} // namespace NKikimr::NGRpcService
