#pragma once

#include "cluster_tracker_factory.h"

#include <ydb/core/base/events.h>

#include <library/cpp/containers/absl/flat_hash_map.h>
#include <library/cpp/containers/absl/flat_hash_set.h>
#include <library/cpp/monlib/dynamic_counters/counters.h>

#include <util/generic/maybe.h>
#include <util/generic/ptr.h>
#include <util/generic/strbuf.h>
#include <util/generic/string.h>
#include <util/generic/vector.h>

namespace NKikimr::NPQ::NClusterTracker {

using NActors::TActorId;

struct TClustersList : public TAtomicRefCount<TClustersList>, TNonCopyable {
    using TConstPtr = TIntrusiveConstPtr<TClustersList>;

    TClustersList() = default;

    struct TCluster {
        TString Name;
        TString Datacenter; // is equal to cluster name at the moment
        TString Balancer;
        bool IsEnabled = false;
        bool IsAvailable = true;
        bool IsLocal = false;
        bool IsFnx = false;
        ui64 Weight = 1000;

        TString DebugString() const;

        bool operator==(const TCluster& other) const;
    };

    bool operator==(const TClustersList& other) const;
    TString DebugString() const;

    const TVector<TCluster>& GetClusters(TStringBuf authority) const;
    // Read clusters for an account: FNX clusters from Write, plus non-FNX clusters from Read
    // (every non-FNX cluster when Read is empty). Unknown account: every non-FNX cluster.
    TVector<TCluster> GetReadClusters(TStringBuf account) const;
    // Sum of PQ/Config/V2/Account.version. Each account keeps its own version.
    i64 SumAccountVersions() const;
    void BuildVisibleClusters();

    struct TAccountClusters {
        absl::flat_hash_set<TString> Read;
        absl::flat_hash_set<TString> Write;
        // Cluster name -> KB/s from the account rolling write quota (Account.writeWeights).
        // Empty when the Account table has no writeWeights column.
        absl::flat_hash_map<TString, ui64> WriteWeights;
        // Cluster name -> explicit client write override: true allows, false denies.
        // An absent entry leaves the cluster's global setting in effect.
        absl::flat_hash_map<TString, bool> ClusterClientWriteOverrides;
        // From PQ/Config/V2/Account.version. Independent of every other account.
        i64 Version = 0;

        bool operator==(const TAccountClusters& rhs) const = default;
    };

    TVector<TCluster> Clusters;
    const TCluster* LocalCluster = nullptr;

    // Balancer.name -> FNX cluster names from Balancer.clusters (CM table).
    absl::flat_hash_map<TString, TVector<TString>> Balancers;
    // Account name -> read/write cluster names from PQ/Config/V2/Account.
    absl::flat_hash_map<TString, TAccountClusters> Accounts;
    // Non-FNX clusters: empty or unknown :authority.
    TVector<TCluster> DefaultVisibleClusters;
    // Balancer.name -> clusters visible for that host. Filled by BuildVisibleClusters().
    absl::flat_hash_map<TString, TVector<TCluster>> ClustersByBalancer;

    i64 Version = 0;
    i64 ClusterVersion = 0;
    i64 BalancerVersion = 0;
};

struct TEvClusterTracker {
    enum EEv {
        EvClustersUpdate = EventSpaceBegin(TKikimrEvents::ES_PQ_CLUSTER_TRACKER),
        EvSubscribe,
        EvGetClustersList,
        EvGetClustersListResponse,
        EvEnd
    };

    struct TEvClustersUpdate : public NActors::TEventLocal<TEvClustersUpdate, EvClustersUpdate> {
        TClustersList::TConstPtr ClustersList;
        TMaybe<TInstant> ClustersListUpdateTimestamp;
    };

    struct TEvSubscribe : public NActors::TEventLocal<TEvSubscribe, EvSubscribe> {
    };

    struct TEvGetClustersList : public NActors::TEventLocal<TEvGetClustersList, EvGetClustersList> {
    };

    struct TEvGetClustersListResponse : public NActors::TEventLocal<TEvGetClustersListResponse, EvGetClustersListResponse> {
        bool Success = true;
        TClustersList::TConstPtr ClustersList;
    };

    static_assert(EvEnd < EventSpaceEnd(TKikimrEvents::ES_PQ_CLUSTER_TRACKER), "Unexpected TEvClusterTracker event range");
};

} // namespace NKikimr::NPQ::NClusterTracker
