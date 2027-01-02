#include "tablet_delivery.h"

#include <ydb/core/base/tablet.h>
#include <ydb/core/base/tablet_pipecache.h>
#include <ydb/core/base/tablet_pipe.h>
#include <ydb/core/base/tablet_resolver.h>
#include <ydb/library/services/services.pb.h>

#include <util/generic/set.h>
#include <util/generic/algorithm.h>
#include <util/generic/hash.h>
#include <util/generic/hash_set.h>
#include <util/generic/is_in.h>
#include <library/cpp/containers/stack_vector/stack_vec.h>
#include <ydb/library/actors/core/hfunc.h>

#include <deque>
#include <list>

namespace NKikimr {

class TPipePerNodeCache : public TActor<TPipePerNodeCache> {
    static constexpr auto ConnectTimeout = TDuration::Seconds(30);
    static constexpr auto ConnectCloseGrace = TDuration::Seconds(30);
    static constexpr auto NodeRequestTimeout = TDuration::Minutes(2);
    static constexpr auto OneShotActivationTimeout = TDuration::Minutes(2);
    static constexpr auto HandshakeBackoff = TDuration::Minutes(1);
    static constexpr auto ActivationRetryDelay = TDuration::MilliSeconds(250);
    static constexpr auto ActivationFollowerConnectTimeout = TDuration::Seconds(1);
    static constexpr auto AbandonedWatchInterval = TDuration::Minutes(1);
    static constexpr auto AbandonedWatchTimeout = TDuration::Minutes(3);
    static constexpr auto UnavailableRouteRetryDelay = TDuration::Seconds(1);

    TIntrusiveConstPtr<TPipePerNodeCacheConfig> Config;
    NTabletPipe::TClientConfig PipeConfig;
    const TDuration IdleTimeout;

    enum EEv {
        EvExpireIdle = EventSpaceBegin(TEvents::ES_PRIVATE),
        EvRetryPool,
        EvExpireConnect,
        EvExpireBackoffs,
        EvAbortConnect,
        EvWatchAbandonedConnects,
        EvExpireNodeRequests,
    };

    struct TEvExpireIdle : TEventLocal<TEvExpireIdle, EvExpireIdle> {
        const ui64 TabletId;
        const TActorId Client;

        TEvExpireIdle(ui64 tabletId, TActorId client)
            : TabletId(tabletId)
            , Client(client)
        {}
    };

    struct TEvRetryPool : TEventLocal<TEvRetryPool, EvRetryPool> {
        const ui64 TabletId;
        const ui64 Cookie;

        TEvRetryPool(ui64 tabletId, ui64 cookie)
            : TabletId(tabletId)
            , Cookie(cookie)
        {}
    };

    struct TEvExpireConnect : TEventLocal<TEvExpireConnect, EvExpireConnect> {
        const ui64 TabletId;
        const TActorId Client;
        const bool YieldActivationSlot;

        TEvExpireConnect(ui64 tabletId, TActorId client, bool yieldActivationSlot = false)
            : TabletId(tabletId)
            , Client(client)
            , YieldActivationSlot(yieldActivationSlot)
        {}
    };

    struct TEvExpireBackoffs : TEventLocal<TEvExpireBackoffs, EvExpireBackoffs> {
        explicit TEvExpireBackoffs(ui64 tabletId)
            : TabletId(tabletId)
        {}

        const ui64 TabletId;
    };

    struct TEvAbortConnect : TEventLocal<TEvAbortConnect, EvAbortConnect> {
        TEvAbortConnect(ui64 tabletId, TActorId client)
            : TabletId(tabletId)
            , Client(client)
        {}

        const ui64 TabletId;
        const TActorId Client;
    };

    struct TEvWatchAbandonedConnects : TEventLocal<TEvWatchAbandonedConnects, EvWatchAbandonedConnects> {
        TEvWatchAbandonedConnects(ui64 tabletId, ui64 cookie)
            : TabletId(tabletId)
            , Cookie(cookie)
        {}

        const ui64 TabletId;
        const ui64 Cookie;
    };

    struct TEvExpireNodeRequests : TEventLocal<TEvExpireNodeRequests, EvExpireNodeRequests> {
        TEvExpireNodeRequests(ui64 tabletId, ui64 cookie)
            : TabletId(tabletId)
            , Cookie(cookie)
        {}

        const ui64 TabletId;
        const ui64 Cookie;
    };

    struct TCounters {
        ::NMonitoring::TDynamicCounters::TCounterPtr Tablets;
        ::NMonitoring::TDynamicCounters::TCounterPtr Subscribers;
        ::NMonitoring::TDynamicCounters::TCounterPtr PipesActive;
        ::NMonitoring::TDynamicCounters::TCounterPtr PipesInactive;
        ::NMonitoring::TDynamicCounters::TCounterPtr PipesConnecting;
        ::NMonitoring::TDynamicCounters::TCounterPtr EventCreate;
        ::NMonitoring::TDynamicCounters::TCounterPtr EventConnectOk;
        ::NMonitoring::TDynamicCounters::TCounterPtr EventConnectFailure;
        ::NMonitoring::TDynamicCounters::TCounterPtr EventGracefulShutdown;
        ::NMonitoring::TDynamicCounters::TCounterPtr EventDisconnect;
        bool HaveCounters = false;

        explicit TCounters(::NMonitoring::TDynamicCounterPtr counters) {
            if (counters) {
                Tablets = counters->GetCounter("PipeCache/Tablets");
                Subscribers = counters->GetCounter("PipeCache/Subscribers");
                PipesActive = counters->GetCounter("PipeCache/Pipes/Active");
                PipesInactive = counters->GetCounter("PipeCache/Pipes/Inactive");
                PipesConnecting = counters->GetCounter("PipeCache/Pipes/Connecting");
                EventCreate = counters->GetCounter("PipeCache/Event/Create", true);
                EventConnectOk = counters->GetCounter("PipeCache/Event/ConnectOk", true);
                EventConnectFailure = counters->GetCounter("PipeCache/Event/ConnectFailure", true);
                EventGracefulShutdown = counters->GetCounter("PipeCache/Event/GracefulShutdown", true);
                EventDisconnect = counters->GetCounter("PipeCache/Event/Disconnect", true);
                HaveCounters = true;
            }
        }

        explicit operator bool() const {
            return HaveCounters;
        }
    };

    TCounters Counters;

    struct TNodeRequest {
        TActorId Sender;
        ui64 Cookie;
        TMonotonic ExpiresAt;

        TNodeRequest(TActorId sender, ui64 cookie, TMonotonic expiresAt = {})
            : Sender(sender)
            , Cookie(cookie)
            , ExpiresAt(expiresAt)
        { }
    };

    struct TClientSubscription {
        ui64 SeqNo;
        ui64 Cookie;
    };

    struct TClientState {
        TActorId Client;
        TActorId ResolvedTablet;
        TActorId ResolvedTabletActor;
        // Followers have distinct replica keys. The leader uses an empty key.
        TActorId ReplicaKey;
        THashMap<TActorId, TClientSubscription> Peers;
        ui64 LastSentSeqNo = 0;
        ui64 MaxForwardedSeqNo = Max<ui64>();
        TVector<TNodeRequest> NodeRequests;
        TMonotonic IdleDeadline = TMonotonic::Zero();
        TMonotonic ConnectDeadline = TMonotonic::Zero();
        ui32 NodeId = 0;
        bool Connected = false;
        bool PoolActive = false;
        bool PoolPreferred = true;
        bool AcceptsSubscriptions = true;
        bool Closing = false;

        bool CanAcceptSubscriptions() const {
            return AcceptsSubscriptions && !Closing;
        }

        bool CanParkConnect(TMonotonic now) const {
            return Closing && !Connected && now >= ConnectDeadline;
        }
    };

    enum class EPoolDemand {
        Existing,
        PendingRequest,
        NewSubscription,
        OneShot,
    };

    struct TPoolState {
        using TPending = std::list<TEvPipeCache::TEvForward::TPtr>;
        using TNodeRequests = std::list<TNodeRequest>;

        struct TAbandonedConnect {
            TActorId Client;
            ui64 SeqNo;
            TMonotonic ExpiresAt;
            TMonotonic NextProbeAt;
            TMonotonic BootingUntil;
            bool ReplacementTried = false;
        };

        TStackVec<TClientState*, 3> Active;
        TPending Pending;
        THashMap<TActorId, TVector<TPending::iterator>> PendingByPeer;
        TNodeRequests NodeRequests;
        THashMap<TActorId, std::deque<TNodeRequests::iterator>> NodeRequestsByPeer;
        size_t NextClient = 0;
        size_t LastTarget = 0;
        ui64 ResolveCookie = 0;
        ui64 RetryCookie = 0;
        ui64 AbandonedWatchCookie = 0;
        ui64 NodeExpiryCookie = 0;
        TMonotonic RetryAt;
        std::optional<TMonotonic> NextResolveAttempt;
        TMonotonic ActivationDeadline;
        TMonotonic AbandonedRouteDeadline;
        TActorId ActivationTablet;
        TMonotonic RefreshAt;
        NTabletPipe::TClientRetryState ResolveRetryState;
        THashMap<TActorId, TMonotonic> HandshakeBackoffs;
        THashMap<TActorId, TAbandonedConnect> AbandonedConnects;
        bool BackoffExpiryScheduled = false;
        bool ResolveExpandedTarget = false;
        bool ResolveForOneShot = false;
        bool ResolveForActivation = false;
        bool ResolveDuringActivation = false;
        bool ProbeLeaderNext = true;
        bool TriedLeaderProbe = false;
        bool RetryForOneShot = false;
        bool RefreshAfterClose = false;
        bool WaitForClosingPipe = false;
        bool RetryExhausted = false;

        bool HasPendingRequests() const {
            return !Pending.empty() || !NodeRequests.empty();
        }

        void Enqueue(TEvPipeCache::TEvForward::TPtr& event) {
            auto& requests = PendingByPeer[event->Sender];
            requests.push_back(Pending.insert(Pending.end(), std::move(event)));
        }

        void CancelRequests(TActorId peer) {
            if (const auto it = PendingByPeer.find(peer); it != PendingByPeer.end()) {
                for (auto request : it->second) {
                    Pending.erase(request);
                }
                PendingByPeer.erase(it);
            }
            if (const auto it = NodeRequestsByPeer.find(peer); it != NodeRequestsByPeer.end()) {
                for (auto request : it->second) {
                    NodeRequests.erase(request);
                }
                NodeRequestsByPeer.erase(it);
                if (NodeRequests.empty()) {
                    NodeExpiryCookie = 0;
                }
            }
        }

        void EnqueueNodeRequest(TActorId peer, ui64 cookie, TMonotonic expiresAt) {
            NodeRequestsByPeer[peer].push_back(NodeRequests.emplace(NodeRequests.end(), peer, cookie, expiresAt));
        }

        TNodeRequest PopNodeRequest() {
            const auto request = NodeRequests.front();
            NodeRequests.pop_front();
            auto it = NodeRequestsByPeer.find(request.Sender);
            it->second.pop_front();
            if (it->second.empty()) {
                NodeRequestsByPeer.erase(it);
            }
            return request;
        }

        TPending TakePending() {
            PendingByPeer.clear();
            return std::exchange(Pending, {});
        }

        void PruneBackoffs(TMonotonic now) {
            for (auto it = HandshakeBackoffs.begin(); it != HandshakeBackoffs.end();) {
                if (it->second <= now) {
                    HandshakeBackoffs.erase(it++);
                } else {
                    ++it;
                }
            }
        }

        void ResetRetry() {
            RetryCookie = 0;
            NextResolveAttempt.reset();
            ActivationDeadline = {};
            AbandonedRouteDeadline = {};
            ActivationTablet = {};
            ProbeLeaderNext = true;
            TriedLeaderProbe = false;
            ResolveRetryState = {};
            RetryForOneShot = false;
            WaitForClosingPipe = false;
            RetryExhausted = false;
        }
    };

    struct TTabletState {
        bool ForceReconnect = false;

        THashMap<TActorId, TClientState> ByClient;
        THashMap<TActorId, TClientState*> ByPeer;

        TActorId LastClient;
        TInstant LastCreated;
        THolder<TPoolState> Pool;

        TClientState* FindClient(const TActorId& clientId) {
            auto it = ByClient.find(clientId);
            if (it == ByClient.end()) {
                return nullptr;
            }
            return &it->second;
        }

        TClientState* GetActive() {
            return ByClient.FindPtr(LastClient);
        }

        bool IsActive(const TActorId& client) const {
            if (Pool) {
                const auto* state = ByClient.FindPtr(client);
                return state && state->PoolActive;
            }
            return client == LastClient;
        }

        bool IsActive(TClientState* clientState) const {
            return Pool ? clientState->PoolActive : clientState->Client == LastClient;
        }

        bool HasActivationWaiters() const {
            return Pool->HasPendingRequests() && (!ByPeer.empty() || !Pool->NodeRequests.empty());
        }

        void Deactivate(const TActorId& client) {
            if (Pool) {
                if (auto* state = FindClient(client); state && state->PoolActive) {
                    state->PoolActive = false;
                    auto& active = Pool->Active;
                    active.erase(Find(active, state));
                }
                return;
            }
            if (LastClient == client) {
                LastClient = TActorId();
            }
        }
    };

    struct TPeerState {
        THashSet<ui64> ConnectedToTablet;
    };

    using TByTablet = THashMap<ui64, TTabletState>;
    using TByPeer = THashMap<TActorId, TPeerState>;
    using TEndpoint = TEvTabletResolver::TEvForwardResult::TEndpoint;

    static TActorId ReplicaKey(const TEndpoint& endpoint) {
        return endpoint.Leader ? TActorId{} : endpoint.Tablet;
    }

    static bool MatchesEndpoint(const TClientState& client, const TEndpoint& endpoint) {
        return client.ReplicaKey == ReplicaKey(endpoint) && client.ResolvedTablet == endpoint.Tablet
            && client.ResolvedTabletActor == endpoint.TabletActor;
    }

    TByTablet ByTablet;
    TByPeer ByPeer;
    ui64 NextPoolCookie = 0;

    TTabletState* FindTablet(ui64 tablet) {
        auto it = ByTablet.find(tablet);
        if (it == ByTablet.end()) {
            return nullptr;
        }
        return &it->second;
    }

    TTabletState* EnsureTablet(ui64 tabletId) {
        auto it = ByTablet.find(tabletId);
        if (it != ByTablet.end()) {
            return &it->second;
        }
        if (Counters) {
            Counters.Tablets->Inc();
        }
        auto& state = ByTablet[tabletId];
        if (Config->MaxActiveClients > 1 && !PipeConfig.ConnectToUserTablet
                && !PipeConfig.FollowerId && !PipeConfig.HintTablet && !PipeConfig.HintTabletActor) {
            state.Pool = MakeHolder<TPoolState>();
        }
        return &state;
    }

    void ForgetTablet(ui64 tabletId) {
        if (ByTablet.erase(tabletId) && Counters) {
            Counters.Tablets->Dec();
        }
    }

    void RefreshIdleDeadline(ui64 tablet, TClientState& client) {
        if (IdleTimeout && client.Peers.empty() && client.NodeRequests.empty()) {
            const bool scheduled = client.IdleDeadline != TMonotonic::Zero();
            client.IdleDeadline = TActivationContext::Monotonic() + IdleTimeout;
            if (!scheduled) {
                Schedule(IdleTimeout, new TEvExpireIdle(tablet, client.Client));
            }
        }
    }

    void Handle(TEvExpireIdle::TPtr& ev) {
        const auto& request = *ev->Get();
        auto* tabletState = FindTablet(request.TabletId);
        if (!tabletState) {
            return;
        }
        auto* client = tabletState->FindClient(request.Client);
        if (!client) {
            return;
        }
        const auto& pool = tabletState->Pool;
        // A preferred replacement still has work while an older pipe is serving
        // as a fallback. Let its handshake deadline handle stalled connections.
        const bool neededConnect = !client->Connected && pool && (pool->HasPendingRequests()
            || (client->PoolPreferred && AnyOf(pool->Active, [](const auto* active) {
                return active->Connected && !active->PoolPreferred;
            })));
        if (!tabletState->IsActive(client) || client->Peers || client->NodeRequests || neededConnect) {
            client->IdleDeadline = TMonotonic::Zero();
        } else if (const auto now = TActivationContext::Monotonic(); now < client->IdleDeadline) {
            Schedule(client->IdleDeadline - now, new TEvExpireIdle(request.TabletId, request.Client));
        } else if (tabletState->Pool) {
            RetirePoolClient(request.TabletId, *tabletState, *client);
            if (client->Connected) {
                OnReadyPoolClientLost(request.TabletId, *tabletState);
            }
        } else {
            NTabletPipe::CloseClient(SelfId(), request.Client);
            DropClient(request.TabletId, request.Client, client->Connected, false, false);
        }
    }

    void RemoveClientPeer(ui64 tablet, TTabletState* tabletState, TClientState* clientState, const TActorId& peer) {
        clientState->Peers.erase(peer);

        // Remove old clients that no longer have any peers
        if (clientState->Peers.empty() && !tabletState->IsActive(clientState)) {
            if (tabletState->Pool) {
                ClosePoolClient(tablet, *clientState);
                return;
            }
            TActorId client = clientState->Client;
            if (Counters) {
                if (clientState->Connected) {
                    Counters.PipesInactive->Dec();
                } else {
                    Counters.PipesConnecting->Dec();
                }
            }
            NTabletPipe::CloseClient(SelfId(), client);
            tabletState->ByClient.erase(client);
        }
    }

    void UnlinkOne(TActorId peer, ui64 tablet) {
        auto *tabletState = FindTablet(tablet);
        if (Y_UNLIKELY(!tabletState))
            return;

        auto byPeerIt = tabletState->ByPeer.find(peer);
        if (byPeerIt == tabletState->ByPeer.end()
                && (!tabletState->Pool || (!tabletState->Pool->PendingByPeer.contains(peer)
                    && !tabletState->Pool->NodeRequestsByPeer.contains(peer)))) {
            return;
        }

        auto* clientState = byPeerIt != tabletState->ByPeer.end() ? byPeerIt->second : nullptr;
        if (byPeerIt != tabletState->ByPeer.end()) {
            tabletState->ByPeer.erase(byPeerIt);
        }

        if (tabletState->Pool) {
            auto& pool = *tabletState->Pool;
            pool.CancelRequests(peer);
            if (!pool.HasPendingRequests()) {
                // Keep the outstanding resolver request available for later callers.
                pool.ResetRetry();
                for (auto* client : pool.Active) {
                    RefreshIdleDeadline(tablet, *client);
                }
            }
        }
        if (!clientState) {
            MaybeForgetPool(tablet, *tabletState);
            return;
        }

        const bool active = tabletState->IsActive(clientState);
        RemoveClientPeer(tablet, tabletState, clientState, peer);
        if (active && clientState->Connected) {
            RefreshIdleDeadline(tablet, *clientState);
        }

        // Avoid keeping dead tablets forever
        if (tabletState->ByClient.empty()) {
            ForgetTablet(tablet);
        }
    }

    void DropClient(ui64 tablet, TActorId client, bool connected, bool notDelivered, bool isDeleted, bool tabletStarting = false) {
        auto *tabletState = FindTablet(tablet);
        if (Y_UNLIKELY(!tabletState))
            return;

        auto *clientState = tabletState->FindClient(client);
        if (!clientState)
            return;

        for (auto &kv : clientState->Peers) {
            const auto &peer = kv.first;
            const ui64 seqNo = kv.second.SeqNo;
            const ui64 cookie = kv.second.Cookie;
            const bool msgNotDelivered = notDelivered || seqNo > clientState->MaxForwardedSeqNo;
            Send(peer, new TEvPipeCache::TEvDeliveryProblem(tablet, connected, msgNotDelivered, isDeleted,
                clientState->ResolvedTabletActor), 0, cookie);

            tabletState->ByPeer.erase(peer);

            RemovePeerTabletIfIdle(peer, tablet, *tabletState);
        }
        clientState->Peers.clear();

        for (auto &req : clientState->NodeRequests) {
            Send(req.Sender, new TEvPipeCache::TEvGetTabletNodeResult(tablet, 0), 0, req.Cookie);
        }

        if (Counters) {
            if (clientState->Connected) {
                if (tabletState->IsActive(clientState)) {
                    Counters.PipesActive->Dec();
                } else {
                    Counters.PipesInactive->Dec();
                }
            } else {
                Counters.PipesConnecting->Dec();
            }
        }

        const bool closedByCache = clientState->Closing;
        const bool failedPoolConnect = !clientState->Connected && clientState->PoolActive;
        const bool lostReadyPipe = clientState->Connected && clientState->PoolActive && !closedByCache;
        const bool leaderStarting = tabletStarting && !PipeConfig.ForceFollower;
        if (tabletState->Pool) {
            auto& pool = *tabletState->Pool;
            if (leaderStarting) {
                pool.ActivationTablet = clientState->ResolvedTablet;
                if (failedPoolConnect && tabletState->HasActivationWaiters()) {
                    // A fresh NOTREADY reply confirms that the leader is
                    // still booting. Keep waiting while callers need it.
                    pool.ActivationDeadline = TActivationContext::Monotonic() + ConnectTimeout;
                } else if (failedPoolConnect && pool.HasPendingRequests() && !pool.ActivationDeadline) {
                    pool.ActivationDeadline = TActivationContext::Monotonic() + OneShotActivationTimeout;
                }
            }
            if (leaderStarting || lostReadyPipe) {
                BackOffPoolRoute(pool, clientState->ResolvedTablet);
            }
        }
        // Each pipe reports tablet or epoch-scoped node failures to the resolver.
        tabletState->Deactivate(client);
        tabletState->ByClient.erase(client);

        // Avoid keeping dead tablets forever
        if (tabletState->Pool) {
            auto& pool = *tabletState->Pool;
            pool.WaitForClosingPipe = false;
            if (lostReadyPipe) {
                OnReadyPoolClientLost(tablet, *tabletState);
            }
            if (failedPoolConnect) {
                if (pool.HasPendingRequests()) {
                    if (PickPoolClient(pool, false)) {
                        DrainPoolRequests(tablet, *tabletState);
                    } else {
                        RetryPoolRequests(tablet, *tabletState, isDeleted && pool.Active.empty());
                    }
                }
            } else if (!closedByCache || pool.HasPendingRequests() || pool.RefreshAfterClose
                    || AnyOf(pool.Active, [](const auto* item) { return !item->PoolPreferred; })) {
                ResolvePool(tablet, *tabletState);
            }
            MaybeForgetPool(tablet, *tabletState);
            return;
        }
        if (tabletState->ByClient.empty()) {
            ForgetTablet(tablet);
        }
    }

    void ClosePoolClient(ui64 tabletId, TClientState& client) {
        if (!client.Closing) {
            client.Closing = true;
            if (client.Connected) {
                NTabletPipe::CloseClient(SelfId(), client.Client);
            } else {
                // Older tablets can queue the server before reporting its ID.
                // Allow a late reply to close the server before releasing the slot.
                Send(client.Client, new TEvTabletPipe::TEvShutdown());
                Schedule(ConnectCloseGrace, new TEvAbortConnect(tabletId, client.Client));
            }
        }
    }

    void RetirePoolClient(ui64 tabletId, TTabletState& tablet, TClientState& client) {
        Y_ABORT_UNLESS(client.PoolActive);
        tablet.Deactivate(client.Client);
        if (Counters && client.Connected) {
            Counters.PipesActive->Dec();
            Counters.PipesInactive->Inc();
        }
        if (client.Peers.empty()) {
            ClosePoolClient(tabletId, client);
        }
    }

    void ReactivatePoolClient(TPoolState& pool, TClientState& client) {
        Y_ABORT_UNLESS(client.Connected && !client.PoolActive && client.CanAcceptSubscriptions());
        client.PoolActive = true;
        pool.Active.push_back(&client);
        if (Counters) {
            Counters.PipesInactive->Dec();
            Counters.PipesActive->Inc();
        }
    }

    void RetireUnpreferredPoolClients(ui64 tabletId, TTabletState& tablet) {
        auto& active = tablet.Pool->Active;
        // Keep one connected pipe in service until a preferred pipe connects.
        // Retiring pipes can hold their slots as long as subscribers use them.
        const TClientState* fallback = nullptr;
        for (const auto* client : active) {
            if (client->Connected && client->CanAcceptSubscriptions()) {
                if (client->PoolPreferred) {
                    fallback = nullptr;
                    break;
                }
                if (!fallback || (fallback->Peers.empty() && !client->Peers.empty())) {
                    fallback = client;
                }
            }
        }
        for (size_t i = active.size(); i > 0; --i) {
            auto& client = *active[i - 1];
            if (!client.PoolPreferred && &client != fallback) {
                RetirePoolClient(tabletId, tablet, client);
            }
        }
    }

    void MaybeForgetPool(ui64 tabletId, TTabletState& tablet) {
        auto& pool = *tablet.Pool;
        if (tablet.ByClient.empty() && !pool.HasPendingRequests() && !pool.ResolveCookie && pool.AbandonedConnects.empty()) {
            pool.PruneBackoffs(TActivationContext::Monotonic());
            if (pool.HandshakeBackoffs.empty()) {
                ForgetTablet(tabletId);
            } else if (!pool.BackoffExpiryScheduled) {
                pool.BackoffExpiryScheduled = true;
                Schedule(HandshakeBackoff, new TEvExpireBackoffs(tabletId));
            }
        }
    }

    void Handle(TEvExpireBackoffs::TPtr& ev) {
        const auto tabletId = ev->Get()->TabletId;
        if (auto* tablet = FindTablet(tabletId); tablet && tablet->Pool) {
            tablet->Pool->BackoffExpiryScheduled = false;
            MaybeForgetPool(tabletId, *tablet);
        }
    }

    TClientState* PickPoolClient(TPoolState& pool, bool subscribe) {
        // Keep unsent requests in the pool until the handshake succeeds so
        // the pool can retry them against another endpoint.
        auto& active = pool.Active;
        if (active.empty()) {
            return nullptr;
        }
        for (size_t i = 0; i < active.size(); ++i) {
            const size_t index = (pool.NextClient + i) % active.size();
            if (active[index]->Connected && active[index]->CanAcceptSubscriptions()) {
                if (subscribe) {
                    pool.NextClient = index + 1;
                }
                return active[index];
            }
        }
        return nullptr;
    }

    size_t PoolTarget(const TTabletState& tablet, bool additionalRequest) const {
        return Min<size_t>(Config->MaxActiveClients, Max<size_t>(1, tablet.ByPeer.size() + additionalRequest));
    }

    void OnReadyPoolClientLost(ui64 tabletId, TTabletState& tablet) {
        auto& pool = *tablet.Pool;
        if (PickPoolClient(pool, false)) {
            return;
        }
        const auto fallback = FindIf(tablet.ByClient, [](const auto& item) {
            const auto& client = item.second;
            return client.Connected && !client.PoolActive && client.CanAcceptSubscriptions();
        });
        if (fallback != tablet.ByClient.end()) {
            ReactivatePoolClient(pool, fallback->second);
            DrainPoolRequests(tabletId, tablet);
        } else if (!pool.Active.empty() && !pool.NextResolveAttempt) {
            // Make room for a ready replacement even if the remaining
            // handshakes already satisfy the normal pool target.
            pool.NextResolveAttempt = TActivationContext::Monotonic();
        }
    }

    bool CanProbeWhileClosing(const TTabletState& tablet, TMonotonic now) const {
        return tablet.ByClient.size() < Config->MaxActiveClients || AnyOf(tablet.ByClient, [&](const auto& item) {
            return item.second.CanParkConnect(now);
        });
    }

    void ResolvePool(ui64 tabletId, TTabletState& tablet, EPoolDemand demand = EPoolDemand::Existing) {
        auto& pool = *tablet.Pool;
        const bool oneShot = demand == EPoolDemand::OneShot || pool.RetryForOneShot || pool.RefreshAfterClose;
        const bool additionalRequest = demand == EPoolDemand::NewSubscription || oneShot;
        if (pool.ResolveCookie) {
            pool.ResolveForOneShot |= oneShot;
            pool.RetryForOneShot = false;
            pool.RefreshAfterClose = false;
            return;
        }
        const auto now = TActivationContext::Monotonic();
        const bool full = tablet.ByClient.size() >= Config->MaxActiveClients;
        if (pool.WaitForClosingPipe) {
            if (demand != EPoolDemand::PendingRequest || !CanProbeWhileClosing(tablet, now)) {
                return;
            }
            // Fresh demand may find a different replica while this route closes.
            pool.WaitForClosingPipe = false;
            pool.NextResolveAttempt = now + UnavailableRouteRetryDelay;
        }
        if (tablet.ByPeer.empty() && !pool.HasPendingRequests() && !additionalRequest) {
            return;
        }

        const bool hasConnected = PickPoolClient(pool, false);
        if (!hasConnected && pool.RetryExhausted) {
            return;
        }
        const bool reclaimDrainingSlot = full && !hasConnected && !pool.Active.empty() && pool.HasPendingRequests()
            && AnyOf(tablet.ByClient, [](const auto& item) { return item.second.Connected && !item.second.PoolActive; });
        const bool expand = pool.NextResolveAttempt.has_value() || reclaimDrainingSlot;
        const size_t target = expand
            ? Max(PoolTarget(tablet, additionalRequest), Min<size_t>(Config->MaxActiveClients, pool.Active.size() + 1))
            : PoolTarget(tablet, additionalRequest);
        const bool refresh = hasConnected && Config->PipeRefreshTime && now >= pool.RefreshAt;
        const size_t preferred = CountIf(pool.Active, [](const auto* client) { return client->PoolPreferred; });
        if (!refresh && preferred >= target) {
            return;
        }
        if (!hasConnected && !pool.Active.empty() && target <= pool.LastTarget && !expand) {
            // Wait for this round of connects before retrying. A burst can
            // still raise the target and open the remaining slots.
            return;
        }
        if (!refresh && full && !pool.Active.empty() && !reclaimDrainingSlot) {
            // Connecting and retiring clients retain their slots. An empty
            // pool can still discover and reactivate a healthy retired client.
            return;
        }
        const auto retryAt = pool.NextResolveAttempt.value_or(
            !refresh && (hasConnected || reclaimDrainingSlot) && target <= pool.LastTarget ? pool.RetryAt : TMonotonic::Zero());
        if (now < retryAt) {
            pool.RetryForOneShot = oneShot;
            if (!pool.RetryCookie) {
                pool.RetryCookie = ++NextPoolCookie;
                Schedule(retryAt - now, new TEvRetryPool(tabletId, pool.RetryCookie));
            }
            return;
        }

        const bool activationRecovery = !hasConnected && !PipeConfig.ForceFollower && now < pool.ActivationDeadline
            && AnyOf(pool.Active, [&](const auto* client) { return client->ResolvedTablet != pool.ActivationTablet; });
        const bool pollingActivation = activationRecovery && pool.ProbeLeaderNext;
        TEvTabletResolver::TEvForward::TResolveFlags flags;
        flags.SetAllowFollower(PipeConfig.AllowFollower && !pollingActivation);
        flags.SetForceFollower(PipeConfig.ForceFollower);
        flags.SetPreferLocal(PipeConfig.PreferLocal);
        flags.SetForceLocal(PipeConfig.ForceLocal);
        auto request = MakeHolder<TEvTabletResolver::TEvForward>(tabletId, nullptr, flags);
        request->MaxEndpoints = Config->MaxActiveClients;
        pool.PruneBackoffs(now);
        for (const auto& [actor, _] : pool.HandshakeBackoffs) {
            if (!pollingActivation || actor != pool.ActivationTablet) {
                request->AvoidTablets.push_back(actor);
            }
        }
        for (const auto& [actor, _] : pool.AbandonedConnects) {
            request->UnavailableTablets.push_back(actor);
        }
        for (const auto& [_, client] : tablet.ByClient) {
            if (client.Closing && !client.Connected && !IsIn(request->UnavailableTablets, client.ResolvedTablet)) {
                request->UnavailableTablets.push_back(client.ResolvedTablet);
            }
        }
        for (const auto* client : pool.Active) {
            if (activationRecovery && !pollingActivation) {
                if (!IsIn(request->AvoidTablets, client->ResolvedTablet)) {
                    request->AvoidTablets.push_back(client->ResolvedTablet);
                }
            } else if (client->ReplicaKey) {
                request->PreferredTablets.push_back(client->ReplicaKey);
            }
        }
        pool.RetryCookie = 0;
        pool.ResolveCookie = ++NextPoolCookie;
        pool.ResolveExpandedTarget = expand;
        pool.ResolveForOneShot = oneShot;
        pool.ResolveForActivation = pollingActivation;
        pool.ResolveDuringActivation = activationRecovery;
        if (activationRecovery) {
            pool.ProbeLeaderNext = !pollingActivation;
        }
        pool.RetryForOneShot = false;
        pool.RefreshAfterClose = false;
        pool.NextResolveAttempt.reset();
        pool.LastTarget = target;
        Send(MakeTabletResolverID(), request.Release(), 0, pool.ResolveCookie);
    }

    void Handle(TEvRetryPool::TPtr& ev) {
        const auto& request = *ev->Get();
        if (auto* tablet = FindTablet(request.TabletId); tablet && tablet->Pool && tablet->Pool->RetryCookie == request.Cookie) {
            tablet->Pool->RetryCookie = 0;
            ResolvePool(request.TabletId, *tablet);
        }
    }

    void ScheduleNodeRequestExpiry(ui64 tabletId, TPoolState& pool, TMonotonic now) {
        if (!pool.NodeExpiryCookie && !pool.NodeRequests.empty()) {
            pool.NodeExpiryCookie = ++NextPoolCookie;
            Schedule(pool.NodeRequests.front().ExpiresAt - now, new TEvExpireNodeRequests(tabletId, pool.NodeExpiryCookie));
        }
    }

    void Handle(TEvExpireNodeRequests::TPtr& ev) {
        const auto tabletId = ev->Get()->TabletId;
        auto* tablet = FindTablet(tabletId);
        if (!tablet || !tablet->Pool || tablet->Pool->NodeExpiryCookie != ev->Get()->Cookie) {
            return;
        }
        auto& pool = *tablet->Pool;
        pool.NodeExpiryCookie = 0;
        const auto now = TActivationContext::Monotonic();
        while (!pool.NodeRequests.empty() && pool.NodeRequests.front().ExpiresAt <= now) {
            const auto request = pool.PopNodeRequest();
            RemovePeerTabletIfIdle(request.Sender, tabletId, *tablet);
            Send(request.Sender, new TEvPipeCache::TEvGetTabletNodeResult(tabletId, 0), 0, request.Cookie);
        }
        ScheduleNodeRequestExpiry(tabletId, pool, now);
        if (!pool.HasPendingRequests()) {
            pool.ResetRetry();
            for (auto* client : pool.Active) {
                RefreshIdleDeadline(tabletId, *client);
            }
        }
        MaybeForgetPool(tabletId, *tablet);
    }

    void BackOffPoolRoute(TPoolState& pool, TActorId tablet) {
        const auto now = TActivationContext::Monotonic();
        pool.HandshakeBackoffs[tablet] = now + HandshakeBackoff;
        if (pool.ResolveCookie) {
            // Repeat discovery with the new backoff after the slot is freed.
            pool.ResolveCookie = 0;
            pool.RetryForOneShot |= pool.ResolveForOneShot;
            if (pool.ResolveExpandedTarget && !pool.NextResolveAttempt) {
                pool.NextResolveAttempt = now;
            }
        }
    }

    void Handle(TEvExpireConnect::TPtr& ev) {
        const auto& request = *ev->Get();
        if (auto* tablet = FindTablet(request.TabletId)) {
            if (auto* client = tablet->FindClient(request.Client); client && client->PoolActive
                    && !client->Connected && !client->Closing) {
                auto& pool = *tablet->Pool;
                const auto now = TActivationContext::Monotonic();
                if (request.YieldActivationSlot && (!pool.HasPendingRequests() || PickPoolClient(pool, false)
                        || now >= pool.ActivationDeadline)) {
                    return;
                }
                BackOffPoolRoute(pool, client->ResolvedTablet);
                RetirePoolClient(request.TabletId, *tablet, *client);
                if (request.YieldActivationSlot) {
                    pool.NextResolveAttempt = now;
                    pool.ProbeLeaderNext = true;
                    ParkClosingConnect(request.TabletId, *tablet, *client);
                } else if (PickPoolClient(pool, false)) {
                    ResolvePool(request.TabletId, *tablet);
                } else {
                    RetryPoolRequests(request.TabletId, *tablet);
                }
            }
        }
    }

    void Handle(TEvAbortConnect::TPtr& ev) {
        const auto& request = *ev->Get();
        if (auto* tablet = FindTablet(request.TabletId)) {
            if (const auto* client = tablet->FindClient(request.Client); client && !client->Connected) {
                ParkClosingConnect(request.TabletId, *tablet, *client);
            }
        }
    }

    void ParkClosingConnect(ui64 tabletId, TTabletState& tablet, const TClientState& client) {
        // A legacy tablet may have queued the connect without returning a server ID.
        // Free the pool slot while allowing that handshake to run to completion.
        auto& pool = *tablet.Pool;
        const auto actor = client.ResolvedTablet;
        const auto [it, inserted] = pool.AbandonedConnects.try_emplace(actor, TPoolState::TAbandonedConnect{
            client.Client, ++NextPoolCookie, TActivationContext::Monotonic() + AbandonedWatchTimeout, {}, {}});
        if (inserted) {
            WatchAbandonedConnect(tabletId, actor, it->second);
            ScheduleAbandonedWatch(tabletId, pool);
        } else {
            NTabletPipe::CloseClient(SelfId(), client.Client);
        }
        DropClient(tabletId, client.Client, false, true, false);
    }

    void WatchAbandonedConnect(ui64 tabletId, TActorId actor, TPoolState::TAbandonedConnect& watch) {
        const auto now = TActivationContext::Monotonic();
        if (now < watch.NextProbeAt) {
            return;
        }
        watch.NextProbeAt = now + UnavailableRouteRetryDelay;
        Send(actor, new TEvTablet::TEvTabletStateSubscribe(tabletId, watch.SeqNo), IEventHandle::FlagTrackDelivery, tabletId);
        // Older tablets may support ping but not tablet state subscriptions.
        Send(actor, new TEvTablet::TEvPing(tabletId, 0), 0, watch.SeqNo);
    }

    void ScheduleAbandonedWatch(ui64 tabletId, TPoolState& pool) {
        if (!pool.AbandonedWatchCookie && !pool.AbandonedConnects.empty()) {
            pool.AbandonedWatchCookie = ++NextPoolCookie;
            Schedule(AbandonedWatchInterval, new TEvWatchAbandonedConnects(tabletId, pool.AbandonedWatchCookie));
        }
    }

    void Handle(TEvWatchAbandonedConnects::TPtr& ev) {
        const auto& request = *ev->Get();
        const auto tabletId = request.TabletId;
        if (auto* tablet = FindTablet(tabletId); tablet && tablet->Pool && tablet->Pool->AbandonedWatchCookie == request.Cookie) {
            auto& pool = *tablet->Pool;
            pool.AbandonedWatchCookie = 0;
            const auto now = TActivationContext::Monotonic();
            bool expired = false;
            for (auto it = pool.AbandonedConnects.begin(); it != pool.AbandonedConnects.end();) {
                auto& [actor, watch] = *it;
                if (now < watch.ExpiresAt) {
                    WatchAbandonedConnect(tabletId, actor, watch);
                    ++it;
                } else {
                    Send(actor, new TEvTablet::TEvTabletStateUnsubscribe(tabletId, watch.SeqNo));
                    if (watch.Client) {
                        NTabletPipe::CloseClient(SelfId(), watch.Client);
                    }
                    pool.HandshakeBackoffs.erase(actor);
                    pool.AbandonedConnects.erase(it++);
                    expired = true;
                }
            }
            ScheduleAbandonedWatch(tabletId, pool);
            if (expired) {
                ResumeAfterAbandonedConnect(tabletId, *tablet);
            }
        }
    }

    void ResumeAfterAbandonedConnect(ui64 tabletId, TTabletState& tablet) {
        auto& pool = *tablet.Pool;
        if (pool.HasPendingRequests() && !pool.RetryExhausted) {
            pool.NextResolveAttempt = TActivationContext::Monotonic();
            ResolvePool(tabletId, tablet);
        }
        MaybeForgetPool(tabletId, tablet);
    }

    void ReleaseAbandonedConnect(ui64 tabletId, TTabletState& tablet, TActorId actor) {
        auto& abandoned = tablet.Pool->AbandonedConnects;
        const auto it = abandoned.find(actor);
        if (it->second.Client) {
            NTabletPipe::CloseClient(SelfId(), it->second.Client);
        }
        abandoned.erase(it);
        tablet.Pool->HandshakeBackoffs.erase(actor);
        ResumeAfterAbandonedConnect(tabletId, tablet);
    }

    void ObserveAbandonedRouteBooting(const TTabletState& tablet, TPoolState::TAbandonedConnect& watch) {
        if (tablet.HasActivationWaiters()) {
            const auto now = TActivationContext::Monotonic();
            watch.ExpiresAt = now + AbandonedWatchTimeout;
            watch.BootingUntil = now + ConnectTimeout;
        }
    }

    void Handle(TEvTablet::TEvTabletStateUpdate::TPtr& ev) {
        const auto& record = ev->Get()->Record;
        using TState = NKikimrTabletBase::TEvTabletStateUpdate;
        const auto tabletId = record.GetTabletId();
        if (auto* tablet = FindTablet(tabletId); tablet && tablet->Pool) {
            auto* watch = tablet->Pool->AbandonedConnects.FindPtr(ev->Sender);
            if (watch && watch->SeqNo == record.GetSeqNo()) {
                switch (record.GetState()) {
                    case TState::StateBooting:
                        ObserveAbandonedRouteBooting(*tablet, *watch);
                        break;
                    case TState::StateActive:
                    case TState::StateTerminating:
                    case TState::StateDead:
                        Send(ev->Sender, new TEvTablet::TEvTabletStateUnsubscribe(tabletId, watch->SeqNo));
                        ReleaseAbandonedConnect(tabletId, *tablet, ev->Sender);
                        break;
                    default:
                        break;
                }
            }
        }
    }

    void Handle(TEvTablet::TEvPong::TPtr& ev) {
        const auto& record = ev->Get()->Record;
        const auto tabletId = record.GetTabletID();
        if (auto* tablet = FindTablet(tabletId); tablet && tablet->Pool) {
            auto* watch = tablet->Pool->AbandonedConnects.FindPtr(ev->Sender);
            // Legacy tablets may omit the ping cookie.
            if (!watch || (ev->Cookie && ev->Cookie != watch->SeqNo)) {
                return;
            }
            const auto flags = record.GetFlags();
            if (watch->Client && (flags & TEvTablet::TEvPong::FlagBoot)) {
                ObserveAbandonedRouteBooting(*tablet, *watch);
            }
        }
    }

    void Handle(TEvents::TEvUndelivered::TPtr& ev) {
        if (ev->Get()->SourceType == TEvTablet::EvTabletStateSubscribe && IsTabletActorGone(*ev, SelfId().NodeId())) {
            const auto tabletId = ev->Cookie;
            if (auto* tablet = FindTablet(tabletId); tablet && tablet->Pool && tablet->Pool->AbandonedConnects.contains(ev->Sender)) {
                ReleaseAbandonedConnect(tabletId, *tablet, ev->Sender);
            }
        }
    }

    void StartPoolClient(ui64 tabletId, TTabletState& tablet, const TEndpoint& endpoint, ui64 cacheEpoch, bool usesActivationSlot) {
        auto config = PipeConfig;
        config.HintTablet = endpoint.Tablet;
        config.HintTabletActor = endpoint.TabletActor;
        config.HintCacheEpoch = cacheEpoch;
        config.AllowFollower = !endpoint.Leader;
        config.ForceFollower = !endpoint.Leader;
        // Retry through the pool so all attempts share one budget and each
        // attempt can pick a different replica.
        config.RetryPolicy = NTabletPipe::TClientRetryPolicy::WithoutRetries();
        config.WaitForTabletActivation = false;
        const TActorId id = Register(NTabletPipe::CreateClient(SelfId(), tabletId, config));
        auto& client = tablet.ByClient[id];
        client.Client = id;
        client.ResolvedTablet = endpoint.Tablet;
        client.ResolvedTabletActor = endpoint.TabletActor;
        client.ReplicaKey = ReplicaKey(endpoint);
        client.PoolActive = true;
        tablet.Pool->Active.push_back(&client);
        client.ConnectDeadline = TActivationContext::Monotonic() + ConnectTimeout;
        if (Counters) {
            Counters.PipesConnecting->Inc();
            Counters.EventCreate->Inc();
        }
        Schedule(ConnectTimeout, new TEvExpireConnect(tabletId, id));
        if (usesActivationSlot) {
            // Give this follower a chance to connect before probing the leader again.
            Schedule(ActivationFollowerConnectTimeout, new TEvExpireConnect(tabletId, id, true));
        }
        if (!tablet.Pool->HasPendingRequests()) {
            RefreshIdleDeadline(tabletId, client);
        }
    }

    TPoolState::TPending TakePoolRequests(ui64 tabletId, TTabletState& tablet) {
        auto& pool = *tablet.Pool;
        for (const auto& [peer, _] : pool.PendingByPeer) {
            if (!tablet.ByPeer.contains(peer) && !pool.NodeRequestsByPeer.contains(peer)) {
                RemovePeerTablet(peer, tabletId);
            }
        }
        return pool.TakePending();
    }

    TPoolState::TNodeRequests TakeNodeRequests(ui64 tabletId, TTabletState& tablet) {
        auto& pool = *tablet.Pool;
        for (const auto& [peer, _] : pool.NodeRequestsByPeer) {
            if (!tablet.ByPeer.contains(peer) && !pool.PendingByPeer.contains(peer)) {
                RemovePeerTablet(peer, tabletId);
            }
        }
        pool.NodeRequestsByPeer.clear();
        pool.NodeExpiryCookie = 0;
        return std::exchange(pool.NodeRequests, {});
    }

    void FailPoolRequests(ui64 tabletId, TTabletState& tablet, bool isDeleted) {
        // Like an established pipe, report the latest subscription for
        // each sender. None of these requests reached the tablet.
        const auto pending = TakePoolRequests(tabletId, tablet);
        for (auto it = pending.rbegin(); it != pending.rend(); ++it) {
            const auto& ev = *it;
            const auto& options = ev->Get()->Options;
            if (options.Subscribe && tablet.ByPeer.erase(ev->Sender)) {
                Send(ev->Sender, new TEvPipeCache::TEvDeliveryProblem(tabletId, false, true, isDeleted), 0, options.SubscribeCookie);
                RemovePeerTabletIfIdle(ev->Sender, tabletId, tablet);
            }
        }
        for (const auto& req : TakeNodeRequests(tabletId, tablet)) {
            Send(req.Sender, new TEvPipeCache::TEvGetTabletNodeResult(tabletId, 0), 0, req.Cookie);
        }
    }

    void RetryPoolRequests(ui64 tabletId, TTabletState& tablet, bool isDeleted = false) {
        auto& pool = *tablet.Pool;
        if (!pool.HasPendingRequests() || pool.ResolveCookie) {
            return;
        }
        if (!pool.RetryExhausted && !isDeleted) {
            if (pool.NextResolveAttempt) {
                ResolvePool(tabletId, tablet);
                return;
            }
            pool.RetryCookie = 0;
            const auto now = TActivationContext::Monotonic();
            if (now < pool.ActivationDeadline) {
                // A booting leader can publish its route before it accepts reads.
                pool.NextResolveAttempt = Min(now + ActivationRetryDelay, pool.ActivationDeadline);
                ResolvePool(tabletId, tablet);
                return;
            }
            TDuration delay;
            if (PipeConfig.RetryPolicy && pool.ResolveRetryState.IsAllowedToRetry(delay, PipeConfig.RetryPolicy)) {
                pool.NextResolveAttempt = now + delay;
                ResolvePool(tabletId, tablet);
                return;
            }
        }
        pool.RetryCookie = 0;
        pool.NextResolveAttempt.reset();
        pool.RetryExhausted = true;
        if (pool.Active.empty()) {
            pool.ResetRetry();
            FailPoolRequests(tabletId, tablet, isDeleted);
        }
    }

    void DrainPoolRequests(ui64 tabletId, TTabletState& tablet) {
        auto& pool = *tablet.Pool;
        auto* client = PickPoolClient(pool, false);
        if (!client) {
            return;
        }
        pool.ResetRetry();
        const bool hadPendingRequests = pool.HasPendingRequests();
        for (auto& pending : TakePoolRequests(tabletId, tablet)) {
            Handle(pending);
        }
        for (const auto& req : TakeNodeRequests(tabletId, tablet)) {
            ReplyTabletNode(tabletId, *client, req.Sender, req.Cookie);
        }
        if (hadPendingRequests && !pool.HasPendingRequests()) {
            for (auto* active : pool.Active) {
                if (!active->Connected) {
                    RefreshIdleDeadline(tabletId, *active);
                }
            }
        }
    }

    void Handle(TEvTabletResolver::TEvForwardResult::TPtr& ev) {
        const auto& result = *ev->Get();
        const ui64 tabletId = result.TabletID;
        auto* tablet = FindTablet(tabletId);
        if (!tablet || !tablet->Pool || tablet->Pool->ResolveCookie != ev->Cookie) {
            return;
        }
        auto& pool = *tablet->Pool;
        pool.ResolveCookie = 0;
        const bool expand = std::exchange(pool.ResolveExpandedTarget, false);
        const bool oneShot = std::exchange(pool.ResolveForOneShot, false);
        const bool activationProbe = std::exchange(pool.ResolveForActivation, false);
        const bool activationRecovery = std::exchange(pool.ResolveDuringActivation, false);
        if (activationRecovery && PickPoolClient(pool, false)) {
            return;
        }
        pool.TriedLeaderProbe |= activationProbe;
        const auto now = TActivationContext::Monotonic();
        pool.RetryAt = now + TDuration::Seconds(5);
        pool.RefreshAt = now + Config->PipeRefreshTime;
        bool waitingForClosingPipe = false;
        bool waitingForAbandonedRoute = false;
        TMonotonic confirmedBootUntil;
        if (result.Status == NKikimrProto::OK) {
            const auto& endpoints = result.Endpoints;
            for (auto& [_, client] : tablet->ByClient) {
                if (activationProbe && client.ReplicaKey) {
                    continue;
                }
                const bool preferred = AnyOf(endpoints, [&](const auto& endpoint) {
                    return MatchesEndpoint(client, endpoint);
                });
                if (!preferred && activationRecovery && client.PoolActive && !client.Connected) {
                    // This lookup seeks another route while these connects continue.
                    continue;
                }
                client.PoolPreferred = preferred;
                if (client.PoolPreferred && !client.PoolActive && client.Connected && client.CanAcceptSubscriptions()) {
                    ReactivatePoolClient(pool, client);
                }
            }
            RetireUnpreferredPoolClients(tabletId, *tablet);
            if ((oneShot || !tablet->ByPeer.empty() || pool.HasPendingRequests()) && !pool.RetryExhausted) {
                const size_t target = expand
                    ? Max(PoolTarget(*tablet, false), pool.LastTarget)
                    : PoolTarget(*tablet, false);
                size_t preferred = CountIf(pool.Active, [](const auto* client) { return client->PoolPreferred; });
                bool needsLeaderSlot = pool.HasPendingRequests() && !PickPoolClient(pool, false)
                    && !PipeConfig.ForceFollower && now < pool.ActivationDeadline
                    && !AnyOf(pool.Active, [](const auto* client) { return !client->ReplicaKey; });
                for (const auto& endpoint : endpoints) {
                    if (preferred >= target) {
                        break;
                    }
                    auto* watch = pool.AbandonedConnects.FindPtr(endpoint.Tablet);
                    if (watch && (!pool.HasPendingRequests() || watch->ReplacementTried || !pool.AbandonedRouteDeadline
                            || now < Max(pool.AbandonedRouteDeadline, watch->BootingUntil))) {
                        waitingForAbandonedRoute = true;
                        confirmedBootUntil = Max(confirmedBootUntil, watch->BootingUntil);
                        if (pool.HasPendingRequests()) {
                            WatchAbandonedConnect(tabletId, endpoint.Tablet, *watch);
                        }
                        continue;
                    }
                    const auto existing = FindIf(tablet->ByClient, [&](const auto& item) {
                        const auto& client = item.second;
                        return (!client.Connected && client.ResolvedTablet == endpoint.Tablet)
                            || (client.CanAcceptSubscriptions() && MatchesEndpoint(client, endpoint));
                    });
                    if (existing != tablet->ByClient.end()) {
                        if (pool.HasPendingRequests() && existing->second.CanParkConnect(now)) {
                            // Start watching the tablet during the close grace
                            // period. A ready reply can reopen the route.
                            pool.NextResolveAttempt = now + UnavailableRouteRetryDelay;
                            ParkClosingConnect(tabletId, *tablet, existing->second);
                            return;
                        }
                        waitingForClosingPipe |= existing->second.Closing;
                    } else {
                        const bool usesActivationSlot = needsLeaderSlot && !endpoint.Leader
                            && tablet->ByClient.size() + 1 == Config->MaxActiveClients
                            && AnyOf(pool.Active, [&](const auto* client) { return client->ResolvedTablet != pool.ActivationTablet; });
                        if (usesActivationSlot && !pool.TriedLeaderProbe) {
                            // Keep a slot for the next activation probe while followers connect.
                            continue;
                        }
                        if (tablet->ByClient.size() >= Config->MaxActiveClients) {
                            pool.RefreshAfterClose |= oneShot;
                            const bool hasClosingPipe = AnyOf(tablet->ByClient, [](const auto& item) {
                                return item.second.Closing;
                            });
                            const auto idleFallback = FindIf(pool.Active, [](const auto* client) {
                                return !client->PoolPreferred && client->Connected && client->Peers.empty();
                            });
                            if (idleFallback != pool.Active.end() && !hasClosingPipe) {
                                RetirePoolClient(tabletId, *tablet, **idleFallback);
                                return;
                            }
                            if (!PickPoolClient(pool, false) && (pool.HasPendingRequests() || oneShot)) {
                                if (hasClosingPipe) {
                                    // Resume filling this target as soon as a slot is freed.
                                    pool.NextResolveAttempt = now;
                                }
                                // Keep subscribed pipes alive when a stalled
                                // handshake can leave room for the replacement.
                                const auto stalled = FindIf(tablet->ByClient, [&](const auto& item) {
                                    return item.second.CanParkConnect(now);
                                });
                                if (stalled != tablet->ByClient.end()) {
                                    ParkClosingConnect(tabletId, *tablet, stalled->second);
                                    return;
                                }
                                // Reclaim a draining slot when no pipe can serve the requests.
                                const auto closing = FindIf(tablet->ByClient, [](const auto& item) {
                                    return item.second.Connected && item.second.Closing;
                                });
                                if (closing == tablet->ByClient.end()) {
                                    const auto draining = FindIf(tablet->ByClient, [](const auto& item) {
                                        return item.second.Connected;
                                    });
                                    if (draining == tablet->ByClient.end()) {
                                        waitingForClosingPipe = true;
                                        break;
                                    }
                                    ClosePoolClient(tabletId, draining->second);
                                }
                                // The remaining handshakes must leave room for the replacement.
                                pool.NextResolveAttempt = now;
                                return;
                            }
                            break;
                        }
                        StartPoolClient(tabletId, *tablet, endpoint, result.CacheEpoch, usesActivationSlot);
                        if (watch) {
                            // Keep the parked handshake long enough to close
                            // a late server, but try the route once more.
                            watch->ReplacementTried = true;
                        }
                        needsLeaderSlot &= !endpoint.Leader;
                        ++preferred;
                    }
                }
            }
        }
        if (pool.Active.empty() && waitingForClosingPipe && !pool.RetryExhausted) {
            if (pool.HasPendingRequests() && CanProbeWhileClosing(*tablet, now)) {
                pool.NextResolveAttempt = now + UnavailableRouteRetryDelay;
                ResolvePool(tabletId, *tablet);
            } else {
                pool.WaitForClosingPipe = true;
            }
        } else if (pool.Active.empty() && waitingForAbandonedRoute && pool.HasPendingRequests()) {
            if (!pool.AbandonedRouteDeadline) {
                pool.AbandonedRouteDeadline = now + ConnectTimeout;
            }
            const auto deadline = Max(pool.AbandonedRouteDeadline, confirmedBootUntil);
            if (now < deadline) {
                pool.NextResolveAttempt = Min(now + UnavailableRouteRetryDelay, deadline);
                ResolvePool(tabletId, *tablet);
            } else {
                pool.ResetRetry();
                FailPoolRequests(tabletId, *tablet, false);
            }
        } else if (!PickPoolClient(pool, false) && (pool.Active.empty() || result.Status != NKikimrProto::OK)) {
            RetryPoolRequests(tabletId, *tablet);
        } else {
            DrainPoolRequests(tabletId, *tablet);
            if (pool.HasPendingRequests() && now < pool.ActivationDeadline && !pool.NextResolveAttempt
                    && !AnyOf(pool.Active, [&](const auto* client) { return client->ResolvedTablet == pool.ActivationTablet; })) {
                pool.NextResolveAttempt = Min(now + ActivationRetryDelay, pool.ActivationDeadline);
            }
            if (pool.NextResolveAttempt && pool.HasPendingRequests()) {
                ResolvePool(tabletId, *tablet);
            }
        }
        MaybeForgetPool(tabletId, *tablet);
    }

    TClientState* EnsureClient(TTabletState *tabletState, ui64 tabletId) {
        TClientState *clientState = nullptr;
        if (!tabletState->LastClient || tabletState->ForceReconnect || Config->PipeRefreshTime && tabletState->ByClient.size() < 2 && Config->PipeRefreshTime < (TActivationContext::Now() - tabletState->LastCreated)) {
            tabletState->ForceReconnect = false;
            // Remove current client if it is idle
            if (tabletState->LastClient) {
                clientState = tabletState->FindClient(tabletState->LastClient);
                Y_ABORT_UNLESS(clientState);
                if (clientState->Peers.empty()) {
                    if (Counters) {
                        if (clientState->Connected) {
                            Counters.PipesActive->Dec();
                        } else {
                            Counters.PipesConnecting->Dec();
                        }
                    }
                    NTabletPipe::CloseClient(SelfId(), tabletState->LastClient);
                    tabletState->ByClient.erase(tabletState->LastClient);
                    tabletState->LastClient = TActorId();
                }
            }
            if (Counters) {
                Counters.PipesConnecting->Inc();
                Counters.EventCreate->Inc();
            }
            tabletState->LastClient = Register(NTabletPipe::CreateClient(SelfId(), tabletId, PipeConfig));
            tabletState->LastCreated = TActivationContext::Now();
            clientState = &tabletState->ByClient[tabletState->LastClient];
            clientState->Client = tabletState->LastClient;
        } else {
            clientState = tabletState->FindClient(tabletState->LastClient);
            Y_ABORT_UNLESS(clientState, "Missing expected client state for active client");
        }
        return clientState;
    }

    void Handle(TEvPipeCache::TEvForcePipeReconnect::TPtr &ev) {
        const ui64 tablet = ev->Get()->TabletId;
        if (auto* tabletState = ByTablet.FindPtr(tablet)) {
            if (auto& pool = tabletState->Pool) {
                pool->ResolveCookie = 0;
                pool->ResetRetry();
                for (auto& [_, client] : tabletState->ByClient) {
                    client.AcceptsSubscriptions = false;
                }
                while (!pool->Active.empty()) {
                    RetirePoolClient(tablet, *tabletState, *pool->Active.back());
                }
                ResolvePool(tablet, *tabletState);
                MaybeForgetPool(tablet, *tabletState);
            } else {
                tabletState->ForceReconnect = true;
            }
        }
    }

    void Handle(TEvPipeCache::TEvGetTabletNode::TPtr &ev) {
        const ui64 tablet = ev->Get()->TabletId;
        auto *tabletState = EnsureTablet(tablet);
        if (auto& pool = tabletState->Pool) {
            if (auto* client = PickPoolClient(*pool, false)) {
                ResolvePool(tablet, *tabletState, EPoolDemand::OneShot);
                ReplyTabletNode(tablet, *client, ev->Sender, ev->Cookie);
            } else {
                const auto now = TActivationContext::Monotonic();
                pool->EnqueueNodeRequest(ev->Sender, ev->Cookie, now + NodeRequestTimeout);
                EnsurePeer(ev->Sender)->ConnectedToTablet.insert(tablet);
                ScheduleNodeRequestExpiry(tablet, *pool, now);
                ResolvePool(tablet, *tabletState, EPoolDemand::PendingRequest);
            }
        } else {
            ReplyTabletNode(tablet, *EnsureClient(tabletState, tablet), ev->Sender, ev->Cookie);
        }
    }

    void ReplyTabletNode(ui64 tablet, TClientState& client, TActorId sender, ui64 cookie) {
        if (client.Connected) {
            Send(sender, new TEvPipeCache::TEvGetTabletNodeResult(tablet, client.NodeId), 0, cookie);
            RefreshIdleDeadline(tablet, client);
        } else {
            client.NodeRequests.emplace_back(sender, cookie);
        }
    }

    TPeerState* EnsurePeer(const TActorId& peer) {
        auto it = ByPeer.find(peer);
        if (it != ByPeer.end()) {
            return &it->second;
        }
        if (Counters) {
            Counters.Subscribers->Inc();
        }
        return &ByPeer[peer];
    }

    void RemovePeerTablet(const TActorId& peer, ui64 tablet) {
        auto it = ByPeer.find(peer);
        Y_ABORT_UNLESS(it != ByPeer.end());
        it->second.ConnectedToTablet.erase(tablet);
        if (it->second.ConnectedToTablet.empty()) {
            ForgetPeer(it);
        }
    }

    void RemovePeerTabletIfIdle(const TActorId& peer, ui64 tabletId, const TTabletState& tablet) {
        if (!tablet.ByPeer.contains(peer) && (!tablet.Pool
                || (!tablet.Pool->PendingByPeer.contains(peer) && !tablet.Pool->NodeRequestsByPeer.contains(peer)))) {
            RemovePeerTablet(peer, tabletId);
        }
    }

    void ForgetPeer(TByPeer::iterator peerIt) {
        ByPeer.erase(peerIt);
        if (Counters) {
            Counters.Subscribers->Dec();
        }
    }

    void Handle(TEvPipeCache::TEvForward::TPtr &ev) {
        TEvPipeCache::TEvForward *msg = ev->Get();
        const ui64 tablet = msg->TabletId;
        const bool subscribe = msg->Options.Subscribe;
        const ui64 subscribeCookie = msg->Options.SubscribeCookie;
        const bool autoConnect = msg->Options.AutoConnect;
        const TActorId peer = ev->Sender;
        const ui64 cookie = ev->Cookie;

        // Don't create an empty tablet record that won't be used
        if (Y_UNLIKELY(!msg->Options.AutoConnect && !ByTablet.contains(tablet))) {
            if (subscribe) {
                Send(peer, new TEvPipeCache::TEvDeliveryProblem(tablet, false, true, false), 0, subscribeCookie);
            }
            return;
        }

        auto *tabletState = EnsureTablet(tablet);

        TClientState *clientState = nullptr;

        // Follow-up messages keep their affinity. A fresh subscription can
        // reuse that pipe only while it still accepts new requests.
        if (!subscribe || tabletState->Pool) {
            auto it = tabletState->ByPeer.find(peer);
            if (it != tabletState->ByPeer.end()) {
                clientState = it->second;
                if (subscribe && clientState && (!clientState->PoolActive || !clientState->CanAcceptSubscriptions())) {
                    clientState = nullptr;
                }
            }
        }

        if (!clientState && tabletState->Pool) {
            auto& pool = *tabletState->Pool;
            const auto it = tabletState->ByPeer.find(peer);
            const bool waiting = it != tabletState->ByPeer.end() && !it->second;
            if (autoConnect || subscribe || waiting) {
                clientState = PickPoolClient(pool, subscribe);
            }
            const bool canWait = autoConnect || waiting
                || (subscribe && (!pool.Active.empty() || pool.ResolveCookie || pool.RetryCookie));
            if (!clientState && canWait) {
                if (subscribe && !waiting) {
                    auto*& link = tabletState->ByPeer[peer];
                    if (link) {
                        RemoveClientPeer(tablet, tabletState, link, peer);
                        link = nullptr;
                    }
                }
                EnsurePeer(peer)->ConnectedToTablet.insert(tablet);
                pool.Enqueue(ev);
                if (autoConnect) {
                    ResolvePool(tablet, *tabletState, EPoolDemand::PendingRequest);
                }
                return;
            }
            if (!clientState) {
                if (subscribe) {
                    Send(peer, new TEvPipeCache::TEvDeliveryProblem(tablet, false, true, false), 0, subscribeCookie);
                }
                return;
            }
            if (autoConnect) {
                const auto demand = it != tabletState->ByPeer.end() ? EPoolDemand::Existing
                    : subscribe ? EPoolDemand::NewSubscription : EPoolDemand::OneShot;
                ResolvePool(tablet, *tabletState, demand);
            }
        } else if (tabletState->Pool && subscribe && autoConnect) {
            ResolvePool(tablet, *tabletState);
        }

        // Keep the single-client cache's refresh and resubscription behavior.
        if (!clientState) {
            if (Y_LIKELY(msg->Options.AutoConnect)) {
                clientState = EnsureClient(tabletState, tablet);
            } else if (Y_UNLIKELY(subscribe)) {
                // Use the last active client or send the delivery problem immediately
                // Note that this is not a typical use-case, implemented for completeness
                clientState = tabletState->GetActive();
                if (!clientState) {
                    Send(peer, new TEvPipeCache::TEvDeliveryProblem(tablet, false, true, false), 0, subscribeCookie);
                    return;
                }
            } else {
                return;
            }
        }

        Y_ABORT_UNLESS(clientState);

        if (subscribe) {
            TClientState *&link = tabletState->ByPeer[peer];
            if (link != clientState) {
                if (Y_UNLIKELY(link)) {
                    // Resubscribing to a new pipe
                    RemoveClientPeer(tablet, tabletState, link, peer);
                } else {
                    // Register new peer to tablet connection
                    EnsurePeer(peer)->ConnectedToTablet.insert(tablet);
                }
                link = clientState;
            }
            const ui64 seqNo = ++clientState->LastSentSeqNo;
            clientState->Peers[peer] = { seqNo, subscribeCookie };
            NTabletPipe::SendDataWithSeqNo(peer, clientState->Client, msg->Ev.Release(), seqNo, cookie, std::move(ev->TraceId));
        } else {
            NTabletPipe::SendData(peer, clientState->Client, msg->Ev.Release(), cookie, std::move(ev->TraceId));
            if (clientState->Connected) {
                RefreshIdleDeadline(tablet, *clientState);
            }
        }
    }

    void Handle(TEvPipeCache::TEvUnlink::TPtr &ev) {
        TEvPipeCache::TEvUnlink *msg = ev->Get();
        const ui64 tablet = msg->TabletId;
        const TActorId peer = ev->Sender;

        auto byPeerIt = ByPeer.find(peer);
        if (byPeerIt == ByPeer.end())
            return;

        auto &connectedTo = byPeerIt->second.ConnectedToTablet;
        if (tablet == 0) { // unlink everything
            for (ui64 x : connectedTo)
                UnlinkOne(peer, x);
            ForgetPeer(byPeerIt);
            return;
        } else {
            UnlinkOne(peer, tablet);
            connectedTo.erase(tablet);
            if (connectedTo.empty()) {
                ForgetPeer(byPeerIt);
            }
            return;
        }
    }

    void Handle(TEvTabletPipe::TEvClientConnected::TPtr &ev) {
        const TEvTabletPipe::TEvClientConnected *msg = ev->Get();

        auto *tabletState = FindTablet(msg->TabletId);
        if (tabletState && tabletState->Pool && !tabletState->FindClient(msg->ClientId)) {
            auto& abandoned = tabletState->Pool->AbandonedConnects;
            const auto it = FindIf(abandoned, [&](const auto& item) { return item.second.Client == msg->ClientId; });
            if (it != abandoned.end()) {
                Send(it->first, new TEvTablet::TEvTabletStateUnsubscribe(msg->TabletId, it->second.SeqNo));
                ReleaseAbandonedConnect(msg->TabletId, *tabletState, it->first);
                return;
            }
        }
        if (msg->Status != NKikimrProto::OK) {
            if (Counters) {
                Counters.EventConnectFailure->Inc();
            }
            return DropClient(msg->TabletId, msg->ClientId, false, true, msg->Dead, msg->Status == NKikimrProto::NOTREADY);
        } else {
            if (Counters) {
                Counters.EventConnectOk->Inc();
            }
        }

        if (tabletState) {
            auto *clientState = tabletState->FindClient(msg->ClientId);
            if (clientState && !clientState->Connected) {
                if (clientState->Closing) {
                    return;
                }
                clientState->NodeId = msg->ServerId.NodeId();
                if (msg->TabletActor) {
                    clientState->ResolvedTabletActor = msg->TabletActor;
                }
                clientState->Connected = true;
                if (Counters) {
                    if (tabletState->IsActive(clientState)) {
                        Counters.PipesActive->Inc();
                    } else {
                        Counters.PipesInactive->Inc();
                    }
                    Counters.PipesConnecting->Dec();
                }
                if (!clientState->Closing) {
                    auto nodeRequests = std::move(clientState->NodeRequests);
                    for (auto &req : nodeRequests) {
                        Send(req.Sender, new TEvPipeCache::TEvGetTabletNodeResult(msg->TabletId, clientState->NodeId), 0, req.Cookie);
                    }
                }
                if (tabletState->IsActive(clientState)) {
                    if (tabletState->Pool) {
                        RetireUnpreferredPoolClients(msg->TabletId, *tabletState);
                        DrainPoolRequests(msg->TabletId, *tabletState);
                    }
                    RefreshIdleDeadline(msg->TabletId, *clientState);
                }
                return;
            }
            if (clientState) {
                return;
            }
        }

        // Unknown client (dropped before it connected)
        NTabletPipe::CloseClient(SelfId(), msg->ClientId);
    }

    void Handle(TEvTabletPipe::TEvClientShuttingDown::TPtr &ev) {
        const auto *msg = ev->Get();

        if (Counters) {
            Counters.EventGracefulShutdown->Inc();
        }

        TTabletState *tabletState = FindTablet(msg->TabletId);
        if (tabletState) {
            TClientState *clientState = tabletState->FindClient(msg->ClientId);
            if (clientState) {
                clientState->MaxForwardedSeqNo = msg->MaxForwardedSeqNo;
                clientState->AcceptsSubscriptions = false;
            }
            if (tabletState->Pool) {
                if (clientState && clientState->PoolActive) {
                    RetirePoolClient(msg->TabletId, *tabletState, *clientState);
                    if (clientState->Connected) {
                        OnReadyPoolClientLost(msg->TabletId, *tabletState);
                    }
                    ResolvePool(msg->TabletId, *tabletState);
                }
                return;
            }
            if (tabletState->IsActive(msg->ClientId)) {
                Y_ABORT_UNLESS(clientState, "Missing expected client state for active client");
                if (Counters && Y_LIKELY(clientState->Connected)) {
                    Counters.PipesInactive->Inc();
                    Counters.PipesActive->Dec();
                }
                tabletState->Deactivate(msg->ClientId);
                if (clientState->Peers.empty()) {
                    if (Counters) {
                        if (Y_LIKELY(clientState->Connected)) {
                            Counters.PipesInactive->Dec();
                        } else {
                            Counters.PipesConnecting->Dec();
                        }
                    }
                    NTabletPipe::CloseClient(SelfId(), msg->ClientId);
                    tabletState->ByClient.erase(msg->ClientId);

                    // Avoid keeping dead tablets forever
                    if (tabletState->ByClient.empty()) {
                        ForgetTablet(msg->TabletId);
                    }
                }
            }
        }
    }

    void Handle(TEvTabletPipe::TEvClientDestroyed::TPtr &ev) {
        const TEvTabletPipe::TEvClientDestroyed *msg = ev->Get();

        if (Counters) {
            Counters.EventDisconnect->Inc();
        }

        DropClient(msg->TabletId, msg->ClientId, true, false, false);
    }

public:
    static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
        return NKikimrServices::TActivity::TABLET_PIPE_SERVER;
    }

    TPipePerNodeCache(const TIntrusivePtr<TPipePerNodeCacheConfig> &config)
        : TActor(&TThis::StateWork)
        , Config(config)
        , PipeConfig(Config->PipeConfig)
        , IdleTimeout(Config->PipeIdleTimeout)
        , Counters(Config->Counters)
    {
        PipeConfig.ExpectShutdown = true;
        if (Config->MaxActiveClients > 1) {
            SetActivityType("PooledTabletPipeCache");
        }
    }

    STFUNC(StateWork) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvPipeCache::TEvGetTabletNode, Handle);
            hFunc(TEvPipeCache::TEvForcePipeReconnect, Handle);
            hFunc(TEvPipeCache::TEvForward, Handle);
            hFunc(TEvPipeCache::TEvUnlink, Handle);
            hFunc(TEvExpireIdle, Handle);
            hFunc(TEvRetryPool, Handle);
            hFunc(TEvExpireConnect, Handle);
            hFunc(TEvExpireBackoffs, Handle);
            hFunc(TEvAbortConnect, Handle);
            hFunc(TEvWatchAbandonedConnects, Handle);
            hFunc(TEvExpireNodeRequests, Handle);
            hFunc(TEvTablet::TEvTabletStateUpdate, Handle);
            hFunc(TEvTablet::TEvPong, Handle);
            hFunc(TEvents::TEvUndelivered, Handle);
            hFunc(TEvTabletResolver::TEvForwardResult, Handle);
            hFunc(TEvTabletPipe::TEvClientConnected, Handle);
            hFunc(TEvTabletPipe::TEvClientShuttingDown, Handle);
            hFunc(TEvTabletPipe::TEvClientDestroyed, Handle);
        }
    }
};

NTabletPipe::TClientConfig TPipePerNodeCacheConfig::DefaultPipeConfig() {
    NTabletPipe::TClientConfig config;
    config.RetryPolicy = {
        .RetryLimitCount = 3,
    };
    return config;
}

NTabletPipe::TClientConfig TPipePerNodeCacheConfig::DefaultPersistentPipeConfig() {
    NTabletPipe::TClientConfig config;
    config.CheckAliveness = true;
    config.RetryPolicy = {
        .RetryLimitCount = 30,
        .MinRetryTime = TDuration::MilliSeconds(10),
        .MaxRetryTime = TDuration::MilliSeconds(500),
        .BackoffMultiplier = 2,
    };
    return config;
}

IActor* CreatePipePerNodeCache(const TIntrusivePtr<TPipePerNodeCacheConfig> &config) {
    return new TPipePerNodeCache(config);
}

TActorId MakePipePerNodeCacheID(EPipePerNodeCache kind) {
    char x[12] = "PipeCache";
    switch (kind) {
        case EPipePerNodeCache::Leader:
            x[9] = 'A';
            break;
        case EPipePerNodeCache::Follower:
            x[9] = 'F';
            break;
        case EPipePerNodeCache::Persistent:
            x[9] = 'P';
            break;
    }
    return TActorId(0, TStringBuf(x, 12));
}

TActorId MakePipePerNodeCacheID(bool allowFollower) {
    return MakePipePerNodeCacheID(allowFollower ? EPipePerNodeCache::Follower : EPipePerNodeCache::Leader);
}

}
