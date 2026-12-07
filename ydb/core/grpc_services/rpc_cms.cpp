#include "service_cms.h"
#include "rpc_deferrable.h"

#include <ydb/core/grpc_services/base/base.h>
#include <ydb/core/base/appdata.h>
#include <ydb/core/base/auth.h>
#include <ydb/core/base/path.h>
#include <ydb/core/base/tablet_pipe.h>
#include <ydb/core/cms/console/console.h>
#include <ydb/core/discovery/discovery.h>
#include <ydb/public/api/protos/draft/ydb_database_management.pb.h>
#include <ydb/public/api/protos/ydb_cms.pb.h>

namespace NKikimr {
namespace NGRpcService {

using namespace NActors;
using namespace NConsole;
using namespace Ydb;

using TEvCreateTenantRequest = TGrpcRequestOperationCall<Cms::CreateDatabaseRequest,
    Cms::CreateDatabaseResponse>;
using TEvAlterTenantRequest = TGrpcRequestOperationCall<Cms::AlterDatabaseRequest,
    Cms::AlterDatabaseResponse>;
using TEvGetTenantStatusRequest = TGrpcRequestOperationCall<Cms::GetDatabaseStatusRequest,
    Cms::GetDatabaseStatusResponse>;
using TEvListTenantsRequest = TGrpcRequestOperationCall<Cms::ListDatabasesRequest,
    Cms::ListDatabasesResponse>;
using TEvRemoveTenantRequest = TGrpcRequestOperationCall<Cms::RemoveDatabaseRequest,
    Cms::RemoveDatabaseResponse>;
using TEvDescribeTenantOptionsRequest = TGrpcRequestOperationCall<Cms::DescribeDatabaseOptionsRequest,
    Cms::DescribeDatabaseOptionsResponse>;

template <typename TRequest, typename TCmsRequest, typename TCmsResponse>
class TCmsRPC : public TRpcOperationRequestActor<TCmsRPC<TRequest, TCmsRequest, TCmsResponse>, TRequest> {
    using TThis = TCmsRPC<TRequest, TCmsRequest, TCmsResponse>;
    using TBase = TRpcOperationRequestActor<TThis, TRequest>;

    TActorId CmsPipe;

public:
    TCmsRPC(IRequestOpCtx* msg)
        : TBase(msg)
    {
        if constexpr (std::is_same_v<TCmsRequest, TEvConsole::TEvTriggerRediscovery>) {
            constexpr auto maxWait = TDuration::Minutes(1); // Older Console versions ignore this event.
            this->OperationTimeout_ = this->OperationTimeout_ ? Min(this->OperationTimeout_, maxWait) : maxWait;
        }
    }

    void Bootstrap(const TActorContext &ctx)
    {
        TBase::Bootstrap(ctx);

        if (this->GetProtoRequest()->operation_params().has_forget_after() && this->GetProtoRequest()->operation_params().operation_mode() != Ydb::Operations::OperationParams::SYNC) {
            this->Request_->RaiseIssue(NYql::TIssue("forget_after is not supported for this type of operation"));
            this->Request_->ReplyWithYdbStatus(Ydb::StatusIds::UNSUPPORTED);
            Die(ctx);
            return;
        }

        NTabletPipe::TClientConfig pipeConfig;
        pipeConfig.RetryPolicy = {.RetryLimitCount = 10};
        auto pipe = NTabletPipe::CreateClient(ctx.SelfID, MakeConsoleID(), pipeConfig);
        CmsPipe = ctx.RegisterWithSameMailbox(pipe);

        this->Become(&TThis::StateWork);
        SendRequest(ctx);
    }

private:
    void Die(const TActorContext &ctx)
    {
        NTabletPipe::CloseClient(ctx, CmsPipe);
        TBase::Die(ctx);
    }

    template<typename T>
    void HandleWithOperationParams(T& ev, const TActorContext& ctx)
    {
        const auto& response = ev->Get()->Record.GetResponse();
        if (response.operation().ready() == false
            && this->GetProtoRequest()->operation_params().operation_mode() == Ydb::Operations::OperationParams::SYNC) {
            auto request = MakeHolder<TEvConsole::TEvNotifyOperationCompletionRequest>();
            request->Record.MutableRequest()->set_id(response.operation().id());
            request->Record.SetUserToken(this->Request_->GetSerializedToken());
            request->Record.SetPeerName(this->Request_->GetPeerName());

            NTabletPipe::SendData(ctx, CmsPipe, request.Release());
        } else {
            TProtoResponseHelper::SendProtoResponse(response, response.operation().status(), this->Request_);
            Die(ctx);
        }
    }

    void Handle(TEvConsole::TEvCreateTenantResponse::TPtr& ev, const TActorContext& ctx) {
        HandleWithOperationParams(ev, ctx);
    }

    void Handle(TEvConsole::TEvRemoveTenantResponse::TPtr& ev, const TActorContext& ctx) {
        HandleWithOperationParams(ev, ctx);
    }

    template<typename T>
    void Handle(T& ev, const TActorContext& ctx)
    {
        auto& response = ev->Get()->Record.GetResponse();
        TProtoResponseHelper::SendProtoResponse(response, response.operation().status(), this->Request_);
        Die(ctx);
    }

    void Handle(TEvConsole::TEvOperationCompletionNotification::TPtr& ev, const TActorContext& ctx)
    {
        this->Request_->SendOperation(ev->Get()->Record.GetResponse().operation());
        Die(ctx);
    }

    void Handle(TEvConsole::TEvNotifyOperationCompletionResponse::TPtr& ev, const TActorContext& ctx)
    {
        if (ev->Get()->Record.GetResponse().operation().ready() == true) {
            this->Request_->SendOperation(ev->Get()->Record.GetResponse().operation());
            Die(ctx);
        }
    }

    void Undelivered(const TActorContext &ctx) {
        this->Request_->RaiseIssue(NYql::TIssue("CMS is unavailable"));
        this->Request_->ReplyWithYdbStatus(Ydb::StatusIds::UNAVAILABLE);
        Die(ctx);
    }

    void Handle(TEvTabletPipe::TEvClientConnected::TPtr &ev, const TActorContext &ctx) noexcept
    {
        if (ev->Get()->Status != NKikimrProto::OK)
            Undelivered(ctx);
    }

    void Handle(TEvConsole::TEvTriggerRediscoveryResponse::TPtr& ev, const TActorContext& ctx) {
        this->Reply(ev->Get()->Record.GetCode(), ctx);
    }

    void StateAuthorizeRediscovery(TAutoPtr<IEventHandle>& ev) {
        if (ev->GetTypeRewrite() != NSchemeShard::TEvSchemeShard::EvDescribeSchemeResult) {
            return StateWork(ev);
        }
        const auto& record = ev->Get<NSchemeShard::TEvSchemeShard::TEvDescribeSchemeResult>()->GetRecord();
        if (record.GetStatus() != NKikimrScheme::StatusSuccess) {
            return this->Reply(record.GetStatus() == NKikimrScheme::StatusPathDoesNotExist ? StatusIds::NOT_FOUND : StatusIds::UNAVAILABLE);
        }
        const auto& desc = record.GetPathDescription();
        const auto& self = desc.GetSelf();
        if (self.GetPathId() != NSchemeShard::RootPathId && self.GetPathType() != NKikimrSchemeOp::EPathTypeSubDomain &&
                self.GetPathType() != NKikimrSchemeOp::EPathTypeExtSubDomain) {
            return this->Reply(StatusIds::BAD_REQUEST);
        }
        const auto* token = this->Request_->GetInternalToken().Get();
        const bool clusterAdmin = !AppData()->AdministrationAllowedSIDs.empty() && IsAdministrator(AppData(), token);
        if (!clusterAdmin && !IsDatabaseAdministrator(token, self.GetOwner())) {
            return this->Reply(StatusIds::UNAUTHORIZED);
        }
        if (this->Request_->IsClientLost() || this->Request_->GetDeadline() <= TActivationContext::Now()) {
            return this->Reply(StatusIds::TIMEOUT);
        }

        auto trigger = MakeHolder<TEvConsole::TEvTriggerRediscovery>();
        trigger->Record = desc.GetDomainDescription().GetDomainKey();
        NTabletPipe::SendData(this->SelfId(), CmsPipe, trigger.Release());
        this->Become(&TThis::StateAwaitRediscovery);
    }

    void StateAwaitRediscovery(TAutoPtr<IEventHandle>& ev) {
        const auto type = ev->GetTypeRewrite();
        if (type == TEvTabletPipe::EvClientDestroyed ||
            (type == TEvents::TEvWakeup::EventType && ev->Get<TEvents::TEvWakeup>()->Tag == TBase::WakeupTagTimeout)) {
            return this->Reply(StatusIds::UNDETERMINED);
        }
        StateWork(ev);
    }

    void StateWork(TAutoPtr<IEventHandle>& ev) {
        switch (ev->GetTypeRewrite()) {
            HFunc(TCmsResponse, Handle);
            CFunc(TEvTabletPipe::EvClientDestroyed, Undelivered);
            HFunc(TEvTabletPipe::TEvClientConnected, Handle);
            HFunc(TEvConsole::TEvOperationCompletionNotification, Handle);
            HFunc(TEvConsole::TEvNotifyOperationCompletionResponse, Handle);
            default: TBase::StateFuncBase(ev);
        }
    }

    void SendRequest(const TActorContext &ctx)
    {
        auto request = MakeHolder<TCmsRequest>();
        request->Record.MutableRequest()->CopyFrom(*this->GetProtoRequest());
        if (AppData(ctx)->FeatureFlags.GetEnableRelativePaths()) {
            auto& body = *request->Record.MutableRequest();
            const auto root = DatabaseFromDomain(AppData(ctx));
            if constexpr (requires { body.path(); }) {
                body.set_path(PrependDomainIfNeeded(root, body.path()));
            }
            if constexpr (requires { body.serverless_resources(); }) {
                if (body.has_serverless_resources()) {
                    auto* resources = body.mutable_serverless_resources();
                    resources->set_shared_database_path(PrependDomainIfNeeded(root, resources->shared_database_path()));
                }
            }
        }
        request->Record.SetUserToken(this->Request_->GetSerializedToken());
        request->Record.SetPeerName(this->Request_->GetPeerName());
        NTabletPipe::SendData(ctx, CmsPipe, request.Release());
    }
};

using TTriggerRediscoveryRPC = TCmsRPC<TGrpcRequestOperationCall<DatabaseManagement::TriggerRediscoveryRequest,
    DatabaseManagement::TriggerRediscoveryResponse>, TEvConsole::TEvTriggerRediscovery, TEvConsole::TEvTriggerRediscoveryResponse>;

template <>
void TTriggerRediscoveryRPC::SendRequest(const TActorContext& ctx) {
    if (!IsDiscoveryLongPollingEnabled()) {
        return Reply(StatusIds::UNSUPPORTED);
    }
    // DefaultUserSIDs can synthesize an anonymous token. Its token has no original credential.
    const auto& token = Request_->GetInternalToken();
    if (!token || token->GetOriginalUserToken().empty() || token->GetUserSID().empty()) {
        return Reply(StatusIds::UNAUTHORIZED);
    }
    const auto name = Request_->GetDatabaseName();
    const auto database = name ? CanonizePath(*name) : TString{};
    if (!name || !name->StartsWith('/') || database.empty()) {
        return Reply(StatusIds::BAD_REQUEST);
    }
    Request_->AddAuditLogPart("target_database", database);
    // Read the current owner from the database's SchemeShard leader.
    auto describe = MakeHolder<TEvTxUserProxy::TEvNavigate>();
    describe->Record.SetDatabaseName(database);
    describe->Record.MutableDescribePath()->SetPath(database);
    describe->Record.MutableDescribePath()->MutableOptions()->SetReturnChildren(false);
    ctx.Send(MakeTxProxyID(), describe.Release());
    Become(&TThis::StateAuthorizeRediscovery);
}

void DoTriggerRediscovery(std::unique_ptr<IRequestOpCtx> request, const IFacilityProvider& facility) {
    facility.RegisterActor(new TTriggerRediscoveryRPC(request.release()));
}

void DoCreateTenantRequest(std::unique_ptr<IRequestOpCtx> p, const IFacilityProvider& f) {
    f.RegisterActor(
        new TCmsRPC<TEvCreateTenantRequest,
                    TEvConsole::TEvCreateTenantRequest,
                    TEvConsole::TEvCreateTenantResponse>(p.release()));
}

void DoAlterTenantRequest(std::unique_ptr<IRequestOpCtx> p, const IFacilityProvider& f) {
    f.RegisterActor(
        new TCmsRPC<TEvAlterTenantRequest,
                    TEvConsole::TEvAlterTenantRequest,
                    TEvConsole::TEvAlterTenantResponse>(p.release()));
}

void DoGetTenantStatusRequest(std::unique_ptr<IRequestOpCtx> p, const IFacilityProvider& f) {
    f.RegisterActor(
        new TCmsRPC<TEvGetTenantStatusRequest,
                    TEvConsole::TEvGetTenantStatusRequest,
                    TEvConsole::TEvGetTenantStatusResponse>(p.release()));
}

void DoListTenantsRequest(std::unique_ptr<IRequestOpCtx> p, const IFacilityProvider& f) {
    f.RegisterActor(
        new TCmsRPC<TEvListTenantsRequest,
                TEvConsole::TEvListTenantsRequest,
                TEvConsole::TEvListTenantsResponse>(p.release()));
}

void DoRemoveTenantRequest(std::unique_ptr<IRequestOpCtx> p, const IFacilityProvider& f) {
    f.RegisterActor(
        new TCmsRPC<TEvRemoveTenantRequest,
                TEvConsole::TEvRemoveTenantRequest,
                TEvConsole::TEvRemoveTenantResponse>(p.release()));
}

void DoDescribeTenantOptionsRequest(std::unique_ptr<IRequestOpCtx> p, const IFacilityProvider& f) {
    f.RegisterActor(
        new TCmsRPC<TEvDescribeTenantOptionsRequest,
                    TEvConsole::TEvDescribeTenantOptionsRequest,
                    TEvConsole::TEvDescribeTenantOptionsResponse>(p.release()));
}

template<>
IActor* TEvCreateTenantRequest::CreateRpcActor(NKikimr::NGRpcService::IRequestOpCtx* msg) {
    return new TCmsRPC<TEvCreateTenantRequest,
                       TEvConsole::TEvCreateTenantRequest,
                       TEvConsole::TEvCreateTenantResponse>(msg);
}

template<>
IActor* TEvAlterTenantRequest::CreateRpcActor(NKikimr::NGRpcService::IRequestOpCtx* msg) {
    return new TCmsRPC<TEvAlterTenantRequest,
                       TEvConsole::TEvAlterTenantRequest,
                       TEvConsole::TEvAlterTenantResponse>(msg);
}

template<>
IActor* TEvGetTenantStatusRequest::CreateRpcActor(NKikimr::NGRpcService::IRequestOpCtx* msg) {
    return new TCmsRPC<TEvGetTenantStatusRequest,
                       TEvConsole::TEvGetTenantStatusRequest,
                       TEvConsole::TEvGetTenantStatusResponse>(msg);
}

template<>
IActor* TEvListTenantsRequest::CreateRpcActor(NKikimr::NGRpcService::IRequestOpCtx* msg) {
    return new TCmsRPC<TEvListTenantsRequest,
                       TEvConsole::TEvListTenantsRequest,
                       TEvConsole::TEvListTenantsResponse>(msg);
}

template<>
IActor* TEvRemoveTenantRequest::CreateRpcActor(NKikimr::NGRpcService::IRequestOpCtx* msg) {
    return new TCmsRPC<TEvRemoveTenantRequest,
                       TEvConsole::TEvRemoveTenantRequest,
                       TEvConsole::TEvRemoveTenantResponse>(msg);
}

template<>
IActor* TEvDescribeTenantOptionsRequest::CreateRpcActor(NKikimr::NGRpcService::IRequestOpCtx* msg) {
    return new TCmsRPC<TEvDescribeTenantOptionsRequest,
                       TEvConsole::TEvDescribeTenantOptionsRequest,
                       TEvConsole::TEvDescribeTenantOptionsResponse>(msg);
}

} // namespace NGRpcService
} // namespace NKikimr
