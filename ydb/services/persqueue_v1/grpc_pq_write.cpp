#include "grpc_pq_write.h"

#include <ydb/core/base/appdata.h>
#include <ydb/core/tx/scheme_board/cache.h>

#include <util/generic/queue.h>

using namespace NActors;
using namespace NKikimrClient;

using grpc::Status;

namespace NKikimr {
namespace NGRpcProxy {
namespace V1 {

using namespace PersQueue::V1;

///////////////////////////////////////////////////////////////////////////////

IActor* CreatePQWriteService(const TActorId& schemeCache,
                             TIntrusivePtr<::NMonitoring::TDynamicCounters> counters, const ui32 maxSessions) {
    return new TPQWriteService(schemeCache, counters, maxSessions);
}



TPQWriteService::TPQWriteService(const TActorId& schemeCache,
                             TIntrusivePtr<::NMonitoring::TDynamicCounters> counters, const ui32 maxSessions)
    : TBase(NKikimrServices::PQ_WRITE_PROXY)
    , SchemeCache(schemeCache)
    , Counters(counters)
    , MaxSessions(maxSessions)
    , Enabled(false)
{
}


void TPQWriteService::Bootstrap(const TActorContext& ctx) {
    HaveClusters = !AppData(ctx)->PQConfig.GetTopicsAreFirstClassCitizen(); // ToDo[migration]: switch to proper option
    if (HaveClusters) {
        LOG_D("send TEvClusterTracker::TEvSubscribe");

        ctx.Send(NPQ::NClusterTracker::MakeClusterTrackerID(),
                 new NPQ::NClusterTracker::TEvClusterTracker::TEvSubscribe);
    }
    ctx.Send(NNetClassifier::MakeNetClassifierID(), new NNetClassifier::TEvNetClassifier::TEvSubscribe);
    Become(&TThis::StateFunc);
}


ui64 TPQWriteService::NextCookie() {
    return ++LastCookie;
}

void TPQWriteService::Handle(NNetClassifier::TEvNetClassifier::TEvClassifierUpdate::TPtr& ev, const TActorContext& ctx) {

    if (!DatacenterClassifier) {
        for (auto it = Sessions.begin(); it != Sessions.end(); ++it) {
            ctx.Send(it->second, new TEvPQProxy::TEvDieCommand("datacenter classifier initialized, restart session please", PersQueue::ErrorCode::INITIALIZING));
        }
    }
    DatacenterClassifier = ev->Get()->Classifier;
}


void TPQWriteService::Handle(NPQ::NClusterTracker::TEvClusterTracker::TEvClustersUpdate::TPtr& ev, const TActorContext& ctx) {
    YDB_LOG_ENSURE(ev->Get()->ClustersList,
        {"localCluster", LocalCluster},
        {"enabled", Enabled});
    YDB_LOG_ENSURE(ev->Get()->ClustersList->Clusters.size(),
        {"clusters", ev->Get()->ClustersList->Clusters.size()},
        {"localCluster", LocalCluster},
        {"enabled", Enabled});

    const auto& clusters = ev->Get()->ClustersList->Clusters;

    AccountClusterClientWriteOverrides.clear();
    for (const auto& [accountName, accountClusters] : ev->Get()->ClustersList->Accounts) {
        if (!accountClusters.ClusterClientWriteOverrides.empty()) {
            auto& overrides = AccountClusterClientWriteOverrides[accountName];
            overrides.insert(accountClusters.ClusterClientWriteOverrides.begin(), accountClusters.ClusterClientWriteOverrides.end());
        }
    }

    LocalCluster = "";
    Enabled = false;

    // Rebalance load on installation clusters: if preferred cluster is enabled and session is alive long enough close it so client can recreate it in preferred cluster
    auto remoteClusterEnabledDelay = TDuration::Seconds(AppData(ctx)->PQConfig.GetRemoteClusterEnabledDelaySec());
    auto closeClientSessionWithEnabledRemotePreferredClusterDelay = TDuration::Seconds(AppData(ctx)->PQConfig.GetCloseClientSessionWithEnabledRemotePreferredClusterDelaySec());
    const auto clustersListUpdatedAt = ev->Get()->ClustersListUpdateTimestamp ? *ev->Get()->ClustersListUpdateTimestamp : TInstant::Now();
    THashSet<TString> remoteClusters;
    THashSet<TString> rebalanceClusters;
    for (const auto& cluster : clusters) {
        if (cluster.IsLocal) {
            LocalCluster = cluster.Name;
            Enabled = cluster.IsEnabled;
            continue;
        }

        remoteClusters.emplace(cluster.Name);

        if (!cluster.IsEnabled) {
            ClustersEnabledAt.erase(cluster.Name);
            continue;
        }

        if (!ClustersEnabledAt.contains(cluster.Name)) {
            ClustersEnabledAt[cluster.Name] = clustersListUpdatedAt;
        }

        const bool readyToCreateSessions = ClustersEnabledAt[cluster.Name] <= (TInstant::Now() - remoteClusterEnabledDelay);
        if (readyToCreateSessions) {
            rebalanceClusters.emplace(cluster.Name);
        }
    }

    if (!Enabled) {
        NotifiedDisabledAccounts.clear();
        for (auto it = Sessions.begin(); it != Sessions.end(); ++it) {
            auto accountClusterClientWriteOverrides = AccountClusterClientWriteOverrides;
            Send(it->second, new TEvPQProxy::TEvDieCommand("cluster disabled", PersQueue::ErrorCode::CLUSTER_DISABLED,
                std::move(accountClusterClientWriteOverrides)));
        }
        return;
    }

    for (const auto& sessionsByPreferredCluster : SessionsByRemotePreferredCluster) {
        const auto& cluster = sessionsByPreferredCluster.first;
        if (rebalanceClusters.contains(cluster) || !remoteClusters.contains(cluster)) {
            const TString closeReason = TStringBuilder() << "Session preferred cluster " << cluster.Quote()
                << (remoteClusters.contains(cluster) ? " is enabled for at least " + ToString(closeClientSessionWithEnabledRemotePreferredClusterDelay) : " is unknown")
                << " and session is older than " << closeClientSessionWithEnabledRemotePreferredClusterDelay;

            const auto closeUpToCreatedAt = TInstant::Now() - closeClientSessionWithEnabledRemotePreferredClusterDelay;

            for (const auto& session : sessionsByPreferredCluster.second) {
                const auto& createdAt = session.second;
                if (createdAt <= closeUpToCreatedAt) {
                    auto accountClusterClientWriteOverrides = AccountClusterClientWriteOverrides;
                    const auto& workerID = Sessions[session.first];
                    Send(workerID, new TEvPQProxy::TEvDieCommand(closeReason,
                        PersQueue::ErrorCode::PREFERRED_CLUSTER_MISMATCHED, std::move(accountClusterClientWriteOverrides)));
                }
            }
        }
    }

    THashSet<TString> disabledAccounts;
    for (const auto& [accountName, accountClusters] : ev->Get()->ClustersList->Accounts) {
        if (!LocalCluster) {
            continue;
        }
        const auto writeOverride = accountClusters.ClusterClientWriteOverrides.find(*LocalCluster);
        if (writeOverride != accountClusters.ClusterClientWriteOverrides.end() && !writeOverride->second) {
            disabledAccounts.emplace(accountName);
        }
    }

    for (const auto& disabledAccount : disabledAccounts) {
        if (NotifiedDisabledAccounts.contains(disabledAccount)) {
            continue;
        }
        for (auto it = Sessions.begin(); it != Sessions.end(); ++it) {
            Send(it->second, new TEvPQProxy::TEvDieIfAccountDisabled(disabledAccount, "account disabled", PersQueue::ErrorCode::CLUSTER_DISABLED));
        }
    }
    NotifiedDisabledAccounts = std::move(disabledAccounts);
}

void TPQWriteService::Handle(TEvPQProxy::TEvSessionSetPreferredCluster::TPtr& ev, const TActorContext&) {
    const auto& cookie = ev->Get()->Cookie;
    const auto& preferredCluster = ev->Get()->PreferredCluster;
    if (!Sessions.contains(cookie)) {
        LOG_E("Got TEvSessionSetPreferredCluster message from session with cookie that is not in session collection",
            {"cookie", cookie});
        return;
    }
    if (!preferredCluster.empty() && *LocalCluster != preferredCluster) {
        SessionsByRemotePreferredCluster[preferredCluster][cookie] = TInstant::Now();
        RemotePreferredClusterBySessionCookie[cookie] = std::move(preferredCluster);
    }
}

void TPQWriteService::Handle(TEvPQProxy::TEvSessionDead::TPtr& ev, const TActorContext&) {
    const auto& cookie = ev->Get()->Cookie;
    Sessions.erase(cookie);
    if (RemotePreferredClusterBySessionCookie.contains(cookie)) {
        const auto& preferredCluster = RemotePreferredClusterBySessionCookie[cookie];
        SessionsByRemotePreferredCluster[preferredCluster].erase(cookie);
        if (SessionsByRemotePreferredCluster[preferredCluster].empty()) {
            SessionsByRemotePreferredCluster.erase(preferredCluster);
        }
        RemotePreferredClusterBySessionCookie.erase(cookie);
    }
}


void TPQWriteService::Handle(NKikimr::NGRpcService::TEvStreamTopicWriteRequest::TPtr& ev, const TActorContext& ctx) {
    HandleWriteRequest<NKikimr::NGRpcService::TEvStreamTopicWriteRequest>(ev, ctx);
}

void TPQWriteService::Handle(NKikimr::NGRpcService::TEvStreamPQWriteRequest::TPtr& ev, const TActorContext& ctx) {
    HandleWriteRequest<NKikimr::NGRpcService::TEvStreamPQWriteRequest>(ev, ctx);
}

bool TPQWriteService::TooMuchSessions() {
    return Sessions.size() >= MaxSessions;
}

TString TPQWriteService::AvailableLocalCluster(const TActorContext&) const {
    return HaveClusters && Enabled ? *LocalCluster : "";
}

///////////////////////////////////////////////////////////////////////////////

}
}
}


void NKikimr::NGRpcService::TGRpcRequestProxyHandleMethods::Handle(NKikimr::NGRpcService::TEvStreamPQWriteRequest::TPtr& ev, const TActorContext& ctx) {
    ctx.Send(NKikimr::NGRpcProxy::V1::GetPQWriteServiceActorID(), ev->Release().Release());
}

void NKikimr::NGRpcService::TGRpcRequestProxyHandleMethods::Handle(NKikimr::NGRpcService::TEvStreamTopicWriteRequest::TPtr& ev, const TActorContext& ctx) {
    ctx.Send(NKikimr::NGRpcProxy::V1::GetPQWriteServiceActorID(), ev->Release().Release());
}
