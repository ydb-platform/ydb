#include "grpc_pq_write.h"
#include "grpc_pq_actor.h"
#include "grpc_pq_session.h"
#include "ydb/core/client/server/grpc_proxy_status.h"

#include <ydb/core/base/appdata.h>
#include <util/generic/queue.h>
#include <util/generic/vector.h>

using namespace NActors;
using namespace NKikimrClient;

using grpc::Status;

namespace NKikimr {
namespace NGRpcProxy {

using namespace NPersQueue;

///////////////////////////////////////////////////////////////////////////////


void TPQWriteServiceImpl::TSession::OnCreated() {            // Start waiting for new session.
    Proxy->WaitWriteSession();
    if (Proxy->TooMuchSessions()) {
        ReplyWithError("proxy overloaded", NPersQueue::NErrorCode::OVERLOAD);
        return;
    }
    if (NeedDiscoverClusters) {
        TMaybe<TString> localCluster = Proxy->AvailableLocalCluster();
        if (!localCluster.Defined()) {
            ReplyWithError("initializing", NPersQueue::NErrorCode::INITIALIZING);
            return;
        } else if (localCluster->empty()) {
            ReplyWithError("cluster disabled", NPersQueue::NErrorCode::CLUSTER_DISABLED);
            return;
        } else if (!CreateActor(*localCluster)) {
            Proxy->ReleaseSession(this);
            return;
        }
    } else if (!CreateActor(TString())) {
        Proxy->ReleaseSession(this);
        return;
    }

    ReadyForNextRead();
}

void TPQWriteServiceImpl::TSession::OnRead(const TWriteRequest& request) {

    switch (request.GetRequestCase()) {
        case TWriteRequest::kInit: {
            SendEvent(new TEvPQProxy::TEvWriteInit(request, GetPeerName(), GetDatabase(), GetRequestId()));
            break;
        }
        case TWriteRequest::kDataBatch:
        case TWriteRequest::kData: {
            SendEvent(new TEvPQProxy::TEvWrite(request));
            break;
        }
        default: {
            ReplyWithError("unsupported request", NPersQueue::NErrorCode::BAD_REQUEST);
        }
    }
}

void TPQWriteServiceImpl::TSession::OnDone() {
    {
        TGuard<TSpinLock> lock(Lock);
        IsDone = true;
    }
    SendEvent(new TEvPQProxy::TEvDone());
}


TPQWriteServiceImpl::TSession::TSession(std::shared_ptr<TPQWriteServiceImpl> proxy,
             grpc::ServerCompletionQueue* cq, ui64 cookie, const TActorId& schemeCache,
             TIntrusivePtr<NMonitoring::TDynamicCounters> counters, bool needDiscoverClusters)
    : ISession(cq)
    , Proxy(proxy)
    , Cookie(cookie)
    , SchemeCache(schemeCache)
    , Counters(counters)
    , NeedDiscoverClusters(needDiscoverClusters)
{
}

void TPQWriteServiceImpl::TSession::Start() {
    if (!Proxy->IsShuttingDown()) {
        Proxy->RequestSession(&Context, &Stream, CQ, CQ, new TRequestCreated(this));
    }
}

ui64 TPQWriteServiceImpl::TSession::GetCookie() const {
    return Cookie;
}

void TPQWriteServiceImpl::TSession::DestroyStream(const TString& reason, const NPersQueue::NErrorCode::EErrorCode errorCode) {
    // Send poison pill to the actor(if it is alive)
    NotifyDieCommand("write-session " + ToString<ui64>(Cookie) + ": " + reason, errorCode);
    // Remove reference to session from "cookie -> session" map.
    Proxy->ReleaseSession(this);
}

void TPQWriteServiceImpl::TSession::NotifyAccountDisabled(const TString& account) {
    SendEvent(new TEvPQProxy::TEvDieIfAccountDisabled(
        account, "account disabled", NPersQueue::NErrorCode::CLUSTER_DISABLED));
}

void TPQWriteServiceImpl::TSession::NotifyDieCommand(const TString& reason, NPersQueue::NErrorCode::EErrorCode errorCode,
        THashMap<TString, THashMap<TString, bool>> accountClusterClientWriteOverrides) {
    SendEvent(new TEvPQProxy::TEvDieCommand(reason, errorCode,
        std::move(accountClusterClientWriteOverrides)));
}

bool TPQWriteServiceImpl::TSession::IsShuttingDown() const {
    return Proxy->IsShuttingDown();
}

bool TPQWriteServiceImpl::TSession::CreateActor(const TString &localCluster) {
    TGuard<TSpinLock> lock(Lock);
    if (IsDone) {
        ReplyWithError("is done", NPersQueue::NErrorCode::INITIALIZING);
        return false;
    }

    auto classifier = Proxy->GetClassifier();
    auto* actor = new TWriteSessionActor(this, Cookie, SchemeCache, Counters, localCluster,
                    classifier ? classifier->ClassifyAddress(GetPeerName()) : "unknown");
    ui32 poolId = Proxy->ActorSystem->AppData<::NKikimr::TAppData>()->UserPoolId;
    ActorId = Proxy->ActorSystem->Register(actor, TMailboxType::HTSwap, poolId);
    return true;
}

void TPQWriteServiceImpl::TSession::SendEvent(IEventBase* ev) {
    std::unique_ptr<IEventBase>  e;
    e.reset(ev);

    auto lock(Guard(Lock));
    if (ActorId) {
        lock.Release();
        Proxy->ActorSystem->Send(ActorId, e.release());
    }
}

///////////////////////////////////////////////////////////////////////////////


TPQWriteServiceImpl::TPQWriteServiceImpl(const std::vector<grpc::ServerCompletionQueue*>& cqs,
                             NActors::TActorSystem* as, const TActorId& schemeCache,
                             TIntrusivePtr<NMonitoring::TDynamicCounters> counters, const ui32 maxSessions)
    : CQS(cqs)
    , ActorSystem(as)
    , SchemeCache(schemeCache)
    , Counters(counters)
    , MaxSessions(maxSessions)
    , NeedDiscoverClusters(false)
{
}

void TPQWriteServiceImpl::InitClustersUpdater()
{
    TAppData* appData = ActorSystem->AppData<TAppData>();
    NeedDiscoverClusters = !appData->PQConfig.GetTopicsAreFirstClassCitizen();
    if (NeedDiscoverClusters) {
        ClustersUpdaterStatus = std::make_shared<TClustersUpdater::TStatus>();
        ActorSystem->Register(new TClustersUpdater(this, ClustersUpdaterStatus));
    }
}


ui64 TPQWriteServiceImpl::NextCookie() {
    return AtomicIncrement(LastCookie);
}


void TPQWriteServiceImpl::ReleaseSession(TSessionRef session) {
    auto lock(Guard(Lock));
    if (Sessions.erase(session->GetCookie())) {
        lock.Release();
        ActorSystem->Send(MakeGRpcProxyStatusID(ActorSystem->NodeId), new TEvGRpcProxyStatus::TEvUpdateStatus(0, 0, -1, 0));
    }
}


void TPQWriteServiceImpl::SetupIncomingRequests() {
    WaitWriteSession();
}


void TPQWriteServiceImpl::WaitWriteSession() {

    const ui64 cookie = NextCookie();

    ActorSystem->Send(MakeGRpcProxyStatusID(ActorSystem->NodeId), new TEvGRpcProxyStatus::TEvUpdateStatus(0,0,1,0));

    TSessionRef session(new TSession(shared_from_this(), CQS[cookie % CQS.size()], cookie, SchemeCache, Counters, NeedDiscoverClusters));
    {
        with_lock (Lock) {
            Sessions[cookie] = session;
        }
    }

    session->Start();
}


bool TPQWriteServiceImpl::TooMuchSessions() {
    with_lock (Lock) {
        return Sessions.size() >= MaxSessions;
    }
}


TMaybe<TString> TPQWriteServiceImpl::AvailableLocalCluster() {
    with_lock (Lock) {
        return AvailableLocalClusterName;
    }
}


void TPQWriteServiceImpl::NetClassifierUpdated(NAddressClassifier::TLabeledAddressClassifier::TConstPtr classifier) {
    TVector<TSessionRef> sessions;
    with_lock (Lock) {
        if (!DatacenterClassifier) {
            sessions.reserve(Sessions.size());
            for (const auto& [cookie, session] : Sessions) {
                Y_UNUSED(cookie);
                sessions.push_back(session);
            }
        }
        DatacenterClassifier = classifier;
    }
    // A pending gRPC request has no actor yet; keep it registered for later updates.
    for (const auto& session : sessions) {
        session->NotifyDieCommand("datacenter classifier initialized, restart session please", NPersQueue::NErrorCode::INITIALIZING);
    }
}



void TPQWriteServiceImpl::CheckAccountChange(const TString& account, const bool enabled) {
    TVector<TSessionRef> sessions;
    with_lock (Lock) {
        if (enabled) {
            NotifiedDisabledAccounts.erase(account);
            return;
        }
        if (!NotifiedDisabledAccounts.insert(account).second) {
            return;
        }
        sessions.reserve(Sessions.size());
        for (const auto& [cookie, session] : Sessions) {
            Y_UNUSED(cookie);
            sessions.push_back(session);
        }
    }
    // CreateActor takes the session lock before the service lock. Notify without
    // holding the service lock; intrusive references keep the sessions alive.
    for (const auto& session : sessions) {
        session->NotifyAccountDisabled(account);
    }
}

void TPQWriteServiceImpl::ClustersListUpdated(NPQ::NClusterTracker::TClustersList::TConstPtr list) {
    TString localCluster;
    bool enabled = false;
    for (const auto& cluster : list->Clusters) {
        if (cluster.IsLocal) {
            localCluster = cluster.Name;
            enabled = cluster.IsEnabled;
            break;
        }
    }
    if (localCluster.empty()) {
        return;
    }
    THashMap<TString, THashMap<TString, bool>> accountClusterClientWriteOverrides;
    for (const auto& [accountName, accountClusters] : list->Accounts) {
        if (!accountClusters.ClusterClientWriteOverrides.empty()) {
            auto& overrides = accountClusterClientWriteOverrides[accountName];
            overrides.insert(accountClusters.ClusterClientWriteOverrides.begin(), accountClusters.ClusterClientWriteOverrides.end());
        }
    }
    TVector<TSessionRef> sessions;
    with_lock (Lock) {
        AvailableLocalClusterName = enabled || !accountClusterClientWriteOverrides.empty() ? localCluster : TString();
        if (!enabled) {
            NotifiedDisabledAccounts.clear();
            sessions.reserve(Sessions.size());
            for (const auto& [cookie, session] : Sessions) {
                Y_UNUSED(cookie);
                sessions.push_back(session);
            }
        }
        for (auto it = NotifiedDisabledAccounts.begin(); it != NotifiedDisabledAccounts.end();) {
            const auto account = list->Accounts.find(*it);
            if (account != list->Accounts.end()) {
                const auto writeOverride = account->second.ClusterClientWriteOverrides.find(localCluster);
                if (writeOverride != account->second.ClusterClientWriteOverrides.end() && !writeOverride->second) {
                    ++it;
                    continue;
                }
            }
            NotifiedDisabledAccounts.erase(it++);
        }
    }
    for (const auto& session : sessions) {
        auto overrides = accountClusterClientWriteOverrides;
        session->NotifyDieCommand("cluster disabled", NPersQueue::NErrorCode::CLUSTER_DISABLED, std::move(overrides));
    }
}


///////////////////////////////////////////////////////////////////////////////

}
}
