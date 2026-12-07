#include "service_cms.h"
#include "rpc_deferrable.h"

#include <ydb/core/grpc_services/base/base.h>
#include <ydb/core/base/appdata.h>
#include <ydb/core/base/auth.h>
#include <ydb/core/base/board_reset.h>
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

        SendRequest(ctx);

        this->Become(&TThis::StateWork);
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

using TEvTriggerRediscoveryRequest = TGrpcRequestOperationCall<DatabaseManagement::TriggerRediscoveryRequest,
    DatabaseManagement::TriggerRediscoveryResponse>;

class TTriggerRediscoveryRPC : public TRpcOperationRequestActor<TTriggerRediscoveryRPC, TEvTriggerRediscoveryRequest> {
    TActorId Resetter;
    TInstant Deadline;
    StatusIds::StatusCode ExpiryStatus;

public:
    using TRpcOperationRequestActor::TRpcOperationRequestActor;

    void Bootstrap(const TActorContext& ctx) {
        const auto now = ctx.Now();
        const auto limit = Min(Request_->GetDeadline(), now + TDuration::Minutes(1));
        const auto timeout = OperationTimeout_ ? Min(limit, now + OperationTimeout_) : limit;
        Deadline = CancelAfter_ ? Min(timeout, now + CancelAfter_) : timeout;
        ExpiryStatus = Deadline < timeout ? StatusIds::CANCELLED : StatusIds::TIMEOUT;
        if (Deadline <= now) {
            return Reply(ExpiryStatus);
        }
        OperationTimeout_ = Deadline - now;
        TRpcOperationRequestActor::Bootstrap(ctx);

        const auto& nameservice = AppData()->DynamicNameserviceConfig;
        if (!IsDiscoveryLongPollingEnabled() || !HasBoardResetQuorum() ||
                (nameservice && SelfId().NodeId() > nameservice->MaxStaticNodeId)) {
            return Reply(StatusIds::UNSUPPORTED);
        }
        // DefaultUserSIDs may supply a token even when no credential was presented.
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

        // Fetch the current owner and logical domain key from the same SchemeShard leader response.
        auto describe = MakeHolder<TEvTxUserProxy::TEvNavigate>();
        describe->Record.SetDatabaseName(database);
        auto* path = describe->Record.MutableDescribePath();
        path->SetPath(database);
        path->MutableOptions()->SetReturnChildren(false);
        Send(MakeTxProxyID(), describe.Release());
        Become(&TThis::StateWork);
    }

private:
    STFUNC(StateWork) {
        switch (ev->GetTypeRewrite()) {
            hFunc(NSchemeShard::TEvSchemeShard::TEvDescribeSchemeResult, Handle);
            case TEvBoardReset::TEvResult::EventType:
                if (Resetter && ev->Sender == Resetter) {
                    Reply(ev->Get<TEvBoardReset::TEvResult>()->Success ? StatusIds::SUCCESS : StatusIds::UNDETERMINED);
                }
                break;
            case TEvents::TSystem::Wakeup:
            case TRpcServices::EvForgetOperation:
                if (Resetter) {
                    Send(Resetter, new TEvents::TEvPoisonPill);
                    return Reply(StatusIds::UNDETERMINED);
                }
                return Reply(ev->GetTypeRewrite() == TRpcServices::EvForgetOperation ? StatusIds::CANCELLED : ExpiryStatus);
            default: StateFuncBase(ev);
        }
    }

    void Handle(NSchemeShard::TEvSchemeShard::TEvDescribeSchemeResult::TPtr& ev) {
        if (Resetter) {
            return;
        }
        const auto& record = ev->Get()->GetRecord();
        if (record.GetStatus() != NKikimrScheme::StatusSuccess) {
            return Reply(record.GetStatus() == NKikimrScheme::StatusPathDoesNotExist ? StatusIds::NOT_FOUND : StatusIds::UNAVAILABLE);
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
        const auto& key = desc.GetDomainDescription().GetDomainKey();
        if (!key.GetSchemeShard() || !key.GetPathId()) {
            return Reply(StatusIds::UNAVAILABLE);
        }
        const auto now = TActivationContext::Now();
        if (const bool lost = Request_->IsClientLost(); lost || Deadline <= now) {
            return Reply(lost ? StatusIds::CANCELLED : ExpiryStatus);
        }
        Resetter = Register(CreateBoardReset(MakeRediscoveryBoardPath(TPathId::FromDomainKey(key)), SelfId(), Deadline - now));
    }
};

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
