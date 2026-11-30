#include "grpc_request_proxy.h"

#include "rpc_calls.h"

#include <ydb/core/base/appdata.h>
#include <ydb/core/base/path.h>
#include <ydb/core/discovery/discovery.h>

#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/core/hfunc.h>
#include <ydb/library/wilson_ids/wilson.h>
#include <ydb/library/ydb_issue/issue_helpers.h>

namespace NKikimr::NGRpcService {

using namespace NActors;

class TListEndpointsRPC : public TActorBootstrapped<TListEndpointsRPC> {
    THolder<TEvListEndpointsRequest> Request;
    const TActorId CacheId;
    TActorId Discoverer;
    THolder<TEvDiscovery::TEvDiscoveryData> RawEndpoints;
    THolder<TEvInterconnect::TEvNodeInfo> NodeInfo;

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
        const auto& request = *Request->GetProtoRequest();
        const bool longPolling = AppData()->FeatureFlags.GetEnableDiscoveryLongPolling();
        const bool wait = longPolling && !request.snapshot_hash().empty();
        const bool filtered = !Request->GetEndpointId().empty() || !request.service().empty();
        const bool legacyFilter = filtered && !longPolling;
        std::shared_ptr<NDiscovery::TListEndpointsOptions> options;
        if (legacyFilter) {
            Send(GetNameserviceActorId(), new TEvInterconnect::TEvGetNode(SelfId().NodeId()));
        } else if (wait || filtered) {
            options = std::make_shared<NDiscovery::TListEndpointsOptions>();
            options->EndpointId = Request->GetEndpointId();
            options->Services.insert(request.service().begin(), request.service().end());
            options->Ssl = Request->SslServer();
        }
        if (wait) {
            options->SnapshotHash = request.snapshot_hash();
            options->AllowWait = Request->HasCapacityForLongPoll();
            Request->SetFinishAction([system = TActivationContext::ActorSystem(), self = SelfId()] {
                system->Send(self, new TEvents::TEvPoisonPill);
            });
        }
        const TString& database = request.database();
        const TString resolvedDatabase = AppData()->FeatureFlags.GetEnableRelativePaths()
            ? PrependDomainIfNeeded(TString("/") + AppData()->DomainsInfo->GetDomain()->Name, database)
            : database;
        Discoverer = Register(CreateDiscoverer(&MakeEndpointsBoardPath,
            Request->NormalizePath(resolvedDatabase), !legacyFilter, SelfId(), CacheId, std::move(options)));

        Become(&TThis::StateWait);
    }

    void PassAway() override {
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
        Send(Discoverer, new TEvents::TEvPoisonPill);
        Request->ReplyWithRpcStatus(grpc::StatusCode::CANCELLED, {}, {});
        PassAway();
    }

    void Handle(TEvDiscovery::TEvDiscoveryData::TPtr &ev) {
        auto* result = ev->Get();
        if (result->CachedMessage.empty()) {
            RawEndpoints = ev->Release();
            return MaybeReplyFiltered();
        }
        Reply(std::move(Request->SslServer() ? result->CachedMessageSsl : result->CachedMessage));
    }

    void Handle(TEvInterconnect::TEvNodeInfo::TPtr& ev) {
        NodeInfo = ev->Release();
        MaybeReplyFiltered();
    }

    void MaybeReplyFiltered() {
        if (RawEndpoints && NodeInfo) {
            const auto& services = Request->GetProtoRequest()->service();
            NDiscovery::TCachedMessageData result(std::move(RawEndpoints->InfoEntries), NodeInfo, RawEndpoints->BridgeInfo,
                Request->GetEndpointId(), TSet<TString>(services.begin(), services.end()));
            Reply(std::move(Request->SslServer() ? result.CachedMessageSsl : result.CachedMessage));
        }
    }

    void Reply(TString&& message) {
        Request->SendSerializedResult(std::move(message), Ydb::StatusIds::SUCCESS);
        PassAway();
    }

    void Handle(TEvDiscovery::TEvError::TPtr &ev) {
        const auto& error = *ev->Get();
        const auto [status, issue] = ErrorCodes(error.Status);
        Request->RaiseIssue(MakeIssue(issue, error.Error));
        Request->ReplyWithYdbStatus(status);
        PassAway();
    }

    using TError = TEvDiscovery::TEvError;
    using TIssue = NKikimrIssues::TIssuesIds;
    using TStatus = Ydb::StatusIds;

    static std::pair<TStatus::StatusCode, TIssue::EIssueCode> ErrorCodes(TError::EStatus status) {
        switch (status) {
            case TError::KEY_PARSE_ERROR: return {TStatus::BAD_REQUEST, TIssue::KEY_PARSE_ERROR};
            case TError::RESOLVE_ERROR: return {TStatus::UNAVAILABLE, TIssue::GENERIC_RESOLVE_ERROR};
            case TError::DATABASE_NOT_EXIST: return {TStatus::NOT_FOUND, TIssue::DATABASE_NOT_EXIST};
            case TError::ACCESS_DENIED: return {TStatus::NOT_FOUND, TIssue::ACCESS_DENIED};
            case TError::OVERLOADED: return {TStatus::OVERLOADED, TIssue::DEFAULT_ERROR};
            default: return {TStatus::BAD_REQUEST, TIssue::DEFAULT_ERROR};
        }
    }
};

void TGRpcRequestProxy::Handle(TEvListEndpointsRequest::TPtr& ev, const TActorContext& ctx) {
    if (!DiscoveryCacheActorID) {
        DiscoveryCacheActorID = ctx.Register(CreateDiscoveryCache({}, {}, true));
    }
    ctx.Register(new TListEndpointsRPC(ev, DiscoveryCacheActorID));
}

}
