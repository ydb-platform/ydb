#include "grpc_request_proxy.h"

#include "rpc_calls.h"
#include "rpc_kqp_base.h"

#include <ydb/core/base/appdata.h>
#include <ydb/core/base/location.h>
#include <ydb/core/discovery/discovery.h>

#include <yql/essentials/public/issue/yql_issue_message.h>
#include <yql/essentials/public/issue/yql_issue.h>

#include <ydb/library/actors/core/interconnect.h>
#include <ydb/library/actors/interconnect/interconnect.h>
#include <ydb/library/actors/core/hfunc.h>
#include <ydb/library/actors/core/log.h>

#include <util/random/shuffle.h>

#include <algorithm>

namespace NKikimr::NGRpcService {

using namespace NActors;
using namespace Ydb;
using namespace NKqp;

class TListEndpointsRPC : public TActorBootstrapped<TListEndpointsRPC> {
    THolder<TEvListEndpointsRequest> Request;
    const TActorId CacheId;
    TActorId Discoverer;
<<<<<<< HEAD
    bool SplitClientsByBalancer = false;
<<<<<<< HEAD
<<<<<<< HEAD
    bool UsedGoodBalancer = false;
=======
    bool UsedBadBalancer = false;
>>>>>>> abc65730fe1 (split clients by balancers)
=======
    bool UsedGoodBalancer = false;
>>>>>>> a4d01f52ac0 (fix after review)
=======
    bool PrefixHostnames = false;
>>>>>>> a69b69d52a7 (new way to split clients)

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
        const TString database = Request->NormalizePath(Request->GetProtoRequest()->database());
        const auto& userToken = Request->GetInternalToken();
        YDB_LOG_INFO_COMP(NKikimrServices::DISCOVERY, "ListEndpoints request",
            {"database", database},
            {"endpoint", Request->GetAuthority()},
            {"peer", Request->GetPeerName()},
            {"sdk_build_info", Request->GetSdkBuildInfo().GetOrElse("undef")},
            {"user_agent", Request->GetGrpcUserAgent().GetOrElse("undef")},
            {"trace_id", Request->GetTraceId().GetOrElse("undef")},
            {"user_sid", userToken ? userToken->GetUserSID() : TString("undef")},
            {"client_instance_id", Request->GetPeerMetaValues("x-client-instance-id").GetOrElse("undef")});

        // request endpoints
<<<<<<< HEAD
        SplitClientsByBalancer = AppData()->FeatureFlags.GetEnableBalancerNodeSplit();
        if (SplitClientsByBalancer) {
            const auto& goodBalancers = AppData()->PQConfig.GetGoodBalancers();
            const TString authority = Request->GetAuthority();
            UsedGoodBalancer = std::any_of(goodBalancers.begin(), goodBalancers.end(), [&authority](const auto& balancer) {
                return balancer == authority;
=======
        const TString& database = Request->GetProtoRequest()->database();
        const TString resolvedDatabase = AppData()->FeatureFlags.GetEnableRelativePaths()
            ? PrependDomainIfNeeded(TString("/") + AppData()->DomainsInfo->GetDomain()->Name, database)
            : database;
        const auto& request = *Request->GetProtoRequest();
        const bool longPolling = IsDiscoveryLongPollingEnabled();
        if (AppData()->FeatureFlags.GetEnableBalancerNodeSplit()) {
            const auto& goodBalancers = AppData()->PQConfig.GetGoodBalancers();
            const TString authority = Request->GetAuthority();
            PrefixHostnames = !std::any_of(goodBalancers.begin(), goodBalancers.end(), [&authority](const auto& balancer) {
                return balancer == authority;
            });
        }
        // Request-specific hostnames need raw entries and cannot use the shared snapshot hash.
        const bool unfiltered = Request->GetEndpointId().empty() && request.service().empty() && !PrefixHostnames;
        NDiscovery::TDiscoveryPoll poll;
        if (unfiltered && longPolling && !request.snapshot_hash().empty()) {
            poll = {request.snapshot_hash(), Request->SslServer()};
            Request->SetFinishAction([system = TActivationContext::ActorSystem(), self = SelfId()] {
                system->Send(self, new TEvents::TEvPoisonPill);
>>>>>>> abc65730fe1 (split clients by balancers)
            });
        }
        // Request-specific filtering needs raw entries instead of the shared serialized response.
        const bool unfiltered = Request->GetEndpointId().empty()
            && Request->GetProtoRequest()->Getservice().empty() && !SplitClientsByBalancer;
        Discoverer = Register(CreateDiscoverer(&MakeEndpointsBoardPath,
            database, unfiltered, SelfId(), CacheId));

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
        }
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
<<<<<<< HEAD
            if (SplitClientsByBalancer) {
<<<<<<< HEAD
<<<<<<< HEAD
                const ui32 nodeIdParity = UsedGoodBalancer ? 0 : 1;
=======
                const ui32 nodeIdParity = UsedBadBalancer ? 0 : 1;
>>>>>>> abc65730fe1 (split clients by balancers)
=======
                const ui32 nodeIdParity = UsedGoodBalancer ? 0 : 1;
>>>>>>> a4d01f52ac0 (fix after review)
                auto& entries = LookupResponse->InfoEntries;
                for (auto it = entries.begin(); it != entries.end();) {
=======
            if (PrefixHostnames) {
                for (auto& [actorId, info] : LookupResponse->InfoEntries) {
>>>>>>> a69b69d52a7 (new way to split clients)
                    NKikimrStateStorage::TEndpointBoardEntry entry;
                    if (entry.ParseFromString(info.Payload)) {
                        entry.SetAddress(TStringBuilder() << "new-" << entry.GetAddress());
                        entry.SerializeToString(&info.Payload);
                    }
                }
            }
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

}
