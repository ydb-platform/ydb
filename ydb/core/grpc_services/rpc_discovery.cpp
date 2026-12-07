#include "grpc_request_proxy.h"

#include "rpc_calls.h"
#include "rpc_deferrable.h"
#include "rpc_kqp_base.h"
#include "service_cms.h"

#include <ydb/core/base/appdata.h>
#include <ydb/core/base/auth.h>
#include <ydb/core/base/database_kind.h>
#include <ydb/core/base/location.h>
#include <ydb/core/base/path.h>
#include <ydb/core/discovery/discovery.h>
#include <ydb/public/api/protos/draft/ydb_database_management.pb.h>

#include <yql/essentials/public/issue/yql_issue_message.h>
#include <yql/essentials/public/issue/yql_issue.h>

#include <ydb/library/actors/core/interconnect.h>
#include <ydb/library/actors/interconnect/interconnect.h>
#include <ydb/library/actors/core/hfunc.h>

#include <util/random/shuffle.h>

namespace NKikimr::NGRpcService {

using namespace NActors;
using namespace Ydb;
using namespace NKqp;

class TListEndpointsRPC : public TActorBootstrapped<TListEndpointsRPC> {
    THolder<TEvListEndpointsRequest> Request;
    const TActorId CacheId;
    TActorId Discoverer;

    THolder<TEvDiscovery::TEvDiscoveryData> LookupResponse;
    THolder<TEvInterconnect::TEvNodeInfo> NameserviceResponse;

    NWilson::TSpan Span;

public:
    static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
        return NKikimrServices::TActivity::GRPC_REQ;
    }

    TListEndpointsRPC(TEvListEndpointsRequest::TPtr &msg, TActorId cacheId)
        : Request(msg->Release().Release())
        , CacheId(cacheId)
        , Span(TWilsonGrpc::RequestActor, Request->GetWilsonTraceId(), "ListEndpointsRpc")
    {}

    void Bootstrap() {
        // request endpoints
        const TString& database = Request->GetProtoRequest()->database();
        const TString resolvedDatabase = AppData()->FeatureFlags.GetEnableRelativePaths()
            ? PrependDomainIfNeeded(TString("/") + AppData()->DomainsInfo->GetDomain()->Name, database)
            : database;
        const auto& request = *Request->GetProtoRequest();
        const bool longPolling = IsDiscoveryLongPollingEnabled();
        const bool unfiltered = Request->GetEndpointId().empty() && request.service().empty();
        NDiscovery::TDiscoveryPoll poll;
        if (unfiltered && longPolling && !request.snapshot_hash().empty()) {
            poll = {request.snapshot_hash(), Request->SslServer()};
            Request->SetFinishAction([system = TActivationContext::ActorSystem(), self = SelfId()] {
                system->Send(self, new TEvents::TEvPoisonPill);
            });
        }
        Discoverer = Register(CreateDiscoverer(&MakeEndpointsBoardPath,
            Request->NormalizePath(resolvedDatabase),
            unfiltered && (Request->AllowLongPolling || !longPolling), SelfId(), CacheId, std::move(poll)));

        // request self node info
        Send(GetNameserviceActorId(), new TEvInterconnect::TEvGetNode(SelfId().NodeId()));

        Become(&TThis::StateWait);
    }

    void PassAway() override {
        if (Discoverer) {
            Send(Discoverer, new TEvents::TEvPoisonPill());
        }
        Span.EndOk();

        TActorBootstrapped<TListEndpointsRPC>::PassAway();
    }

    STATEFN(StateWait) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvDiscovery::TEvDiscoveryData, Handle);
            hFunc(TEvInterconnect::TEvNodeInfo, Handle);
            hFunc(TEvDiscovery::TEvError, Handle);
            sFunc(TEvents::TEvPoison, Cancel);
        }
    }

    void Cancel() {
        Request->ReplyWithRpcStatus(grpc::StatusCode::CANCELLED, {}, {});
        PassAway();
    }

    void Handle(TEvDiscovery::TEvDiscoveryData::TPtr &ev) {
        Discoverer = {};

        LookupResponse.Reset(ev->Release().Release());
        TryReplyAndDie();
    }

    void Handle(TEvInterconnect::TEvNodeInfo::TPtr &ev) {
        NameserviceResponse.Reset(ev->Release().Release());
        TryReplyAndDie();
    }

    void Handle(TEvDiscovery::TEvError::TPtr &ev) {
        Discoverer = {};

        auto issue = MakeIssue(ErrorToIssueCode(ev->Get()->Status), ev->Get()->Error);
        Request->RaiseIssue(issue);
        Reply(ErrorToStatusCode(ev->Get()->Status));
    }

    static NKikimrIssues::TIssuesIds::EIssueCode ErrorToIssueCode(TEvDiscovery::TEvError::EStatus status) {
        switch (status) {
            case TEvDiscovery::TEvError::KEY_PARSE_ERROR: return NKikimrIssues::TIssuesIds::KEY_PARSE_ERROR;
            case TEvDiscovery::TEvError::RESOLVE_ERROR: return NKikimrIssues::TIssuesIds::GENERIC_RESOLVE_ERROR;
            case TEvDiscovery::TEvError::DATABASE_NOT_EXIST: return NKikimrIssues::TIssuesIds::DATABASE_NOT_EXIST;
            case TEvDiscovery::TEvError::ACCESS_DENIED: return NKikimrIssues::TIssuesIds::ACCESS_DENIED;
            default: return NKikimrIssues::TIssuesIds::DEFAULT_ERROR;
        }
    }

    static Ydb::StatusIds::StatusCode ErrorToStatusCode(TEvDiscovery::TEvError::EStatus status) {
        switch (status) {
            case TEvDiscovery::TEvError::KEY_PARSE_ERROR: return Ydb::StatusIds::BAD_REQUEST;
            case TEvDiscovery::TEvError::RESOLVE_ERROR: return Ydb::StatusIds::UNAVAILABLE;
            case TEvDiscovery::TEvError::DATABASE_NOT_EXIST: return Ydb::StatusIds::NOT_FOUND;
            case TEvDiscovery::TEvError::ACCESS_DENIED: return Ydb::StatusIds::NOT_FOUND;
            case TEvDiscovery::TEvError::REDISCOVERY_REQUESTED: return Ydb::StatusIds::ABORTED;
            default: return Ydb::StatusIds::BAD_REQUEST;
        }
    }

    bool CheckServices(const TSet<TString> &req, const NKikimrStateStorage::TEndpointBoardEntry &entry) {
        if (req.empty())
            return true;

        for (const auto &x : entry.GetServices())
            if (req.count(x))
                return true;

        return false;
    }

    void TryReplyAndDie() {
        if (!NameserviceResponse || !LookupResponse)
            return;

        Y_ABORT_UNLESS(LookupResponse->Status == TEvStateStorage::TEvBoardInfo::EStatus::Ok);

        const TSet<TString> services(
            Request->GetProtoRequest()->Getservice().begin(), Request->GetProtoRequest()->Getservice().end());

        TString cachedMessage, cachedMessageSsl;

        TString endpointId = Request->GetEndpointId();

        if (!LookupResponse->CachedMessage.empty() && !LookupResponse->CachedMessageSsl.empty()) {
            cachedMessage = LookupResponse->CachedMessage;
            cachedMessageSsl = LookupResponse->CachedMessageSsl;
        } else {
            NDiscovery::TCachedMessageData cachedMessageData(
                LookupResponse->InfoEntries,
                NameserviceResponse, LookupResponse->BridgeInfo,
                endpointId, services);

            cachedMessage = std::move(cachedMessageData.CachedMessage);
            cachedMessageSsl = std::move(cachedMessageData.CachedMessageSsl);
        }

        if (Request->SslServer()) {
            ReplySerialized(std::move(cachedMessageSsl), Ydb::StatusIds::SUCCESS);
        } else {
            ReplySerialized(std::move(cachedMessage), Ydb::StatusIds::SUCCESS);
        }
    }

    void ReplySerialized(TString message, Ydb::StatusIds::StatusCode status) {
        Request->SendSerializedResult(std::move(message), status);
        PassAway();
    }

    void Reply(Ydb::StatusIds::StatusCode status) {
        Request->ReplyWithYdbStatus(status);
        PassAway();
    }
};

void TGRpcRequestProxy::Handle(TEvListEndpointsRequest::TPtr& ev, const TActorContext& ctx) {
    if (!DiscoveryCacheActorID) {
        DiscoveryCacheActorID = ctx.Register(CreateDiscoveryCache());
    }

    ctx.Register(new TListEndpointsRPC(ev, DiscoveryCacheActorID));
}

using TTriggerRediscoveryRequest = TGrpcRequestOperationCall<DatabaseManagement::TriggerRediscoveryRequest,
    DatabaseManagement::TriggerRediscoveryResponse, NRuntimeEvents::EType::TRIGGER_REDISCOVERY>;

class TTriggerRediscoveryRPC : public TRpcOperationRequestActor<TTriggerRediscoveryRPC, TTriggerRediscoveryRequest> {
    using TBase = TRpcOperationRequestActor<TTriggerRediscoveryRPC, TTriggerRediscoveryRequest>;

public:
    using TBase::TBase;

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
        if (Request_->IsClientLost() || Request_->GetDeadline() <= TActivationContext::Now()) {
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

    bool TriggerSent = false;
};

void DoTriggerRediscovery(std::unique_ptr<IRequestOpCtx> request, const IFacilityProvider& facility) {
    facility.RegisterActor(new TTriggerRediscoveryRPC(request.release()));
}

}
