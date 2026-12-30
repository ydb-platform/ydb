#include <ydb/core/base/tablet_pipecache.h>
#include <ydb/core/base/tablet_pipe.h>
#include <ydb/core/base/tablet_resolver.h>
#include <ydb/library/services/services.pb.h>

#include <util/generic/set.h>
#include <util/generic/algorithm.h>
#include <util/generic/hash.h>
#include <util/generic/hash_set.h>
#include <library/cpp/containers/stack_vector/stack_vec.h>
#include <ydb/library/actors/core/hfunc.h>

namespace NKikimr {

class TPipePerNodeCache : public TActor<TPipePerNodeCache> {
    TIntrusiveConstPtr<TPipePerNodeCacheConfig> Config;
    NTabletPipe::TClientConfig PipeConfig;
    const TDuration IdleTimeout;

    enum EEv {
        EvExpireIdle = EventSpaceBegin(TEvents::ES_PRIVATE),
        EvRetryPool,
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

        TNodeRequest(TActorId sender, ui64 cookie)
            : Sender(sender)
            , Cookie(cookie)
        { }
    };

    struct TClientSubscription {
        ui64 SeqNo;
        ui64 Cookie;
    };

    struct TClientState {
        TActorId Client;
        // The leader fallback owns a single slot even if its pipe retries
        // against a different leader incarnation.
        TActorId ReplicaKey;
        THashMap<TActorId, TClientSubscription> Peers;
        ui64 LastSentSeqNo = 0;
        ui64 MaxForwardedSeqNo = Max<ui64>();
        TVector<TNodeRequest> NodeRequests;
        TMonotonic IdleDeadline = TMonotonic::Zero();
        ui32 NodeId = 0;
        bool Connected = false;
        bool PoolActive = false;
        bool PoolPreferred = true;
        bool Closing = false;
    };

    struct TPoolState {
        TStackVec<TClientState*, 3> Active;
        TVector<TEvPipeCache::TEvForward::TPtr> Pending;
        TVector<TNodeRequest> NodeRequests;
        size_t NextClient = 0;
        size_t LastTarget = 0;
        ui64 ResolveCookie = 0;
        ui64 RetryCookie = 0;
        TMonotonic RetryAt;
        TMonotonic NextResolveAttempt;
        TMonotonic RefreshAt;
        NTabletPipe::TClientRetryState ResolveRetryState;

        bool HasPendingRequests() const {
            return !Pending.empty() || !NodeRequests.empty();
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
        if (!tabletState || !tabletState->IsActive(request.Client)) {
            return;
        }
        auto& client = *tabletState->FindClient(request.Client);
        if (client.Peers || client.NodeRequests
                || (!client.Connected && tabletState->Pool && tabletState->Pool->HasPendingRequests())) {
            client.IdleDeadline = TMonotonic::Zero();
        } else if (const auto now = TActivationContext::Monotonic(); now < client.IdleDeadline) {
            Schedule(client.IdleDeadline - now, new TEvExpireIdle(request.TabletId, request.Client));
        } else if (tabletState->Pool) {
            RetirePoolClient(*tabletState, client);
        } else {
            NTabletPipe::CloseClient(SelfId(), request.Client);
            DropClient(request.TabletId, request.Client, client.Connected, false, false);
        }
    }

    void RemoveClientPeer(TTabletState* tabletState, TClientState* clientState, const TActorId& peer) {
        clientState->Peers.erase(peer);

        // Remove old clients that no longer have any peers
        if (clientState->Peers.empty() && !tabletState->IsActive(clientState)) {
            if (tabletState->Pool) {
                ClosePoolClient(*clientState);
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
        if (byPeerIt == tabletState->ByPeer.end())
            return;

        auto *clientState = byPeerIt->second;
        tabletState->ByPeer.erase(byPeerIt);

        if (!clientState) {
            Y_ABORT_UNLESS(tabletState->Pool);
            auto& pool = *tabletState->Pool;
            auto& pending = pool.Pending;
            pending.erase(std::remove_if(pending.begin(), pending.end(),
                [&](const auto& event) { return event->Sender == peer; }), pending.end());
            if (!pool.HasPendingRequests()) {
                for (auto* client : pool.Active) {
                    RefreshIdleDeadline(tablet, *client);
                }
            }
            MaybeForgetPool(tablet, *tabletState);
            return;
        }

        const bool active = tabletState->IsActive(clientState);
        RemoveClientPeer(tabletState, clientState, peer);
        if (active) {
            RefreshIdleDeadline(tablet, *clientState);
        }

        // Avoid keeping dead tablets forever
        if (tabletState->ByClient.empty()) {
            ForgetTablet(tablet);
        }
    }

    void DropClient(ui64 tablet, TActorId client, bool connected, bool notDelivered, bool isDeleted) {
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
            Send(peer, new TEvPipeCache::TEvDeliveryProblem(tablet, connected, msgNotDelivered, isDeleted), 0, cookie);

            tabletState->ByPeer.erase(peer);

            RemovePeerTablet(peer, tablet);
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
        const bool failedPoolConnect = notDelivered && !clientState->Connected && clientState->PoolActive;
        if (tabletState->Pool && clientState->PoolActive && clientState->ReplicaKey) {
            Send(MakeTabletResolverID(),
                new TEvTabletResolver::TEvTabletProblem(tablet, clientState->ReplicaKey));
        }
        tabletState->Deactivate(client);
        tabletState->ByClient.erase(client);

        // Avoid keeping dead tablets forever
        if (tabletState->Pool) {
            const auto& pool = *tabletState->Pool;
            if (failedPoolConnect && pool.Active.empty()) {
                RetryPoolRequests(tablet, *tabletState, isDeleted);
            } else if (!closedByCache || pool.HasPendingRequests()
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

    void ClosePoolClient(TClientState& client) {
        if (!client.Closing) {
            client.Closing = true;
            if (client.Connected) {
                NTabletPipe::CloseClient(SelfId(), client.Client);
            } else {
                // A normal shutdown waits for the connect. An idle pipe
                // with no subscribers can abandon that connect immediately.
                Send(client.Client, new TEvents::TEvPoisonPill);
            }
        }
    }

    void RetirePoolClient(TTabletState& tablet, TClientState& client) {
        Y_ABORT_UNLESS(client.PoolActive);
        tablet.Deactivate(client.Client);
        if (Counters && client.Connected) {
            Counters.PipesActive->Dec();
            Counters.PipesInactive->Inc();
        }
        if (client.Peers.empty()) {
            ClosePoolClient(client);
        }
    }

    void RetireUnpreferredPoolClients(TTabletState& tablet) {
        auto& active = tablet.Pool->Active;
        // Keep one connected pipe in service until a preferred pipe connects.
        // Retiring pipes can hold their slots as long as subscribers use them.
        const auto connected = FindIf(active, [](const auto* client) { return client->Connected; });
        const auto* fallback = connected != active.end() && !AnyOf(active, [](const auto* client) {
            return client->Connected && client->PoolPreferred;
        }) ? *connected : nullptr;
        for (size_t i = active.size(); i > 0; --i) {
            auto& client = *active[i - 1];
            if (!client.PoolPreferred && &client != fallback) {
                RetirePoolClient(tablet, client);
            }
        }
    }

    void MaybeForgetPool(ui64 tabletId, const TTabletState& tablet) {
        if (tablet.ByClient.empty() && tablet.Pool->Pending.empty() && tablet.Pool->NodeRequests.empty()
                && !tablet.Pool->ResolveCookie) {
            ForgetTablet(tabletId);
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
            if (active[index]->Connected) {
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

    void ResolvePool(ui64 tabletId, TTabletState& tablet, bool additionalRequest = false) {
        auto& pool = *tablet.Pool;
        if (pool.ResolveCookie || (tablet.ByPeer.empty() && pool.Pending.empty() && pool.NodeRequests.empty() && !additionalRequest)) {
            return;
        }

        const auto now = TActivationContext::Monotonic();
        const size_t target = PoolTarget(tablet, additionalRequest);
        const bool hasConnected = AnyOf(pool.Active, [](const auto* client) { return client->Connected; });
        const bool refresh = hasConnected && Config->PipeRefreshTime && now >= pool.RefreshAt;
        const size_t preferred = CountIf(pool.Active, [](const auto* client) { return client->PoolPreferred; });
        if (!refresh && preferred >= target) {
            return;
        }
        if (!hasConnected && !pool.Active.empty() && target <= pool.LastTarget) {
            // Wait for this round of connects before retrying. A burst can
            // still raise the target and open the remaining slots.
            return;
        }
        if (!refresh && tablet.ByClient.size() >= Config->MaxActiveClients) {
            // Connecting and retiring clients retain their slots until
            // their terminal notification. That notification retries here.
            return;
        }
        auto retryAt = pool.NextResolveAttempt;
        if (!refresh && !pool.Active.empty() && target <= pool.LastTarget) {
            retryAt = pool.RetryAt;
        }
        if (now < retryAt) {
            if (!pool.RetryCookie) {
                pool.RetryCookie = ++NextPoolCookie;
                Schedule(retryAt - now, new TEvRetryPool(tabletId, pool.RetryCookie));
            }
            return;
        }

        TEvTabletResolver::TEvForward::TResolveFlags flags;
        flags.SetAllowFollower(PipeConfig.AllowFollower);
        flags.SetForceFollower(PipeConfig.ForceFollower);
        flags.SetPreferLocal(PipeConfig.PreferLocal);
        flags.SetForceLocal(PipeConfig.ForceLocal);
        auto request = MakeHolder<TEvTabletResolver::TEvForward>(tabletId, nullptr, flags);
        request->MaxEndpoints = Config->MaxActiveClients;
        for (const auto* client : pool.Active) {
            if (client->ReplicaKey) {
                request->PreferredTablets.push_back(client->ReplicaKey);
            }
        }
        pool.RetryCookie = 0;
        pool.ResolveCookie = ++NextPoolCookie;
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

    void StartPoolClient(ui64 tabletId, TTabletState& tablet, const TEndpoint& endpoint) {
        auto config = PipeConfig;
        config.HintTablet = endpoint.Tablet;
        config.HintTabletActor = endpoint.TabletActor;
        config.AllowFollower = !endpoint.Leader;
        config.ForceFollower = !endpoint.Leader;
        // Retry through the pool so all attempts share one budget and each
        // attempt can pick a different replica.
        config.RetryPolicy = NTabletPipe::TClientRetryPolicy::WithoutRetries();
        const TActorId id = Register(NTabletPipe::CreateClient(SelfId(), tabletId, config));
        auto& client = tablet.ByClient[id];
        client.Client = id;
        client.ReplicaKey = ReplicaKey(endpoint);
        client.PoolActive = true;
        tablet.Pool->Active.push_back(&client);
        if (Counters) {
            Counters.PipesConnecting->Inc();
            Counters.EventCreate->Inc();
        }
    }

    void FailPoolRequests(ui64 tabletId, TTabletState& tablet, bool isDeleted) {
        auto& pool = *tablet.Pool;
        // Like an established pipe, report the latest subscription for
        // each sender. None of these requests reached the tablet.
        for (auto it = pool.Pending.rbegin(); it != pool.Pending.rend(); ++it) {
            const auto& ev = *it;
            const auto& options = ev->Get()->Options;
            if (options.Subscribe && tablet.ByPeer.erase(ev->Sender)) {
                Send(ev->Sender, new TEvPipeCache::TEvDeliveryProblem(tabletId, false, true, isDeleted), 0, options.SubscribeCookie);
                RemovePeerTablet(ev->Sender, tabletId);
            }
        }
        pool.Pending.clear();
        for (const auto& req : pool.NodeRequests) {
            Send(req.Sender, new TEvPipeCache::TEvGetTabletNodeResult(tabletId, 0), 0, req.Cookie);
        }
        pool.NodeRequests.clear();
    }

    void RetryPoolRequests(ui64 tabletId, TTabletState& tablet, bool isDeleted = false) {
        auto& pool = *tablet.Pool;
        if (!pool.HasPendingRequests()) {
            return;
        }
        pool.RetryCookie = 0;
        TDuration delay;
        if (!isDeleted && PipeConfig.RetryPolicy && pool.ResolveRetryState.IsAllowedToRetry(delay, PipeConfig.RetryPolicy)) {
            pool.NextResolveAttempt = TActivationContext::Monotonic() + delay;
            ResolvePool(tabletId, tablet);
        } else {
            pool.ResolveRetryState = {};
            pool.NextResolveAttempt = {};
            FailPoolRequests(tabletId, tablet, isDeleted);
        }
    }

    void DrainPoolRequests(ui64 tabletId, TPoolState& pool) {
        auto* client = PickPoolClient(pool, false);
        if (!client) {
            return;
        }
        pool.ResolveRetryState = {};
        pool.NextResolveAttempt = {};
        for (auto& pending : std::exchange(pool.Pending, {})) {
            Handle(pending);
        }
        for (const auto& req : std::exchange(pool.NodeRequests, {})) {
            ReplyTabletNode(tabletId, *client, req.Sender, req.Cookie);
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
        const auto now = TActivationContext::Monotonic();
        pool.RetryAt = now + TDuration::Seconds(5);
        pool.RefreshAt = now + Config->PipeRefreshTime;
        if (result.Status == NKikimrProto::OK) {
            const auto& endpoints = result.Endpoints;
            for (auto* client : pool.Active) {
                client->PoolPreferred = AnyOf(endpoints, [&](const auto& endpoint) {
                    return ReplicaKey(endpoint) == client->ReplicaKey;
                });
            }
            RetireUnpreferredPoolClients(*tablet);
            if (!tablet->ByPeer.empty() || pool.HasPendingRequests()) {
                const size_t target = PoolTarget(*tablet, false);
                size_t preferred = CountIf(pool.Active, [](const auto* client) { return client->PoolPreferred; });
                for (const auto& endpoint : endpoints) {
                    if (preferred >= target || tablet->ByClient.size() >= Config->MaxActiveClients) {
                        break;
                    }
                    if (std::none_of(tablet->ByClient.begin(), tablet->ByClient.end(), [&](const auto& item) {
                            return item.second.ReplicaKey == ReplicaKey(endpoint);
                    })) {
                        StartPoolClient(tabletId, *tablet, endpoint);
                        ++preferred;
                    }
                }
            }
        }
        if (pool.Active.empty() && result.Endpoints.empty()) {
            // A new tablet may be registered before its followers become discoverable.
            RetryPoolRequests(tabletId, *tablet);
        } else {
            DrainPoolRequests(tabletId, pool);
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
                pool->RetryCookie = 0;
                pool->ResolveRetryState = {};
                pool->NextResolveAttempt = {};
                while (!pool->Active.empty()) {
                    RetirePoolClient(*tabletState, *pool->Active.back());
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
                ResolvePool(tablet, *tabletState, true);
                ReplyTabletNode(tablet, *client, ev->Sender, ev->Cookie);
            } else {
                pool->NodeRequests.emplace_back(ev->Sender, ev->Cookie);
                ResolvePool(tablet, *tabletState);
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

        // Pooled subscriptions keep their endpoint for their whole lifetime,
        // including resubscriptions that update the delivery cookie.
        if (!subscribe || tabletState->Pool) {
            auto it = tabletState->ByPeer.find(peer);
            if (it != tabletState->ByPeer.end()) {
                clientState = it->second;
            }
        }

        if (!clientState && tabletState->Pool) {
            auto& pool = *tabletState->Pool;
            const bool waiting = tabletState->ByPeer.contains(peer);
            if (msg->Options.AutoConnect || subscribe || waiting) {
                clientState = PickPoolClient(pool, subscribe);
            }
            if (msg->Options.AutoConnect) {
                ResolvePool(tablet, *tabletState, !waiting);
            }
            const bool canWait = msg->Options.AutoConnect || waiting || (subscribe && !pool.Active.empty());
            if (!clientState && canWait) {
                if (subscribe && !waiting) {
                    tabletState->ByPeer[peer] = nullptr;
                    EnsurePeer(peer)->ConnectedToTablet.insert(tablet);
                }
                pool.Pending.push_back(std::move(ev));
                return;
            }
            if (!clientState) {
                if (subscribe) {
                    Send(peer, new TEvPipeCache::TEvDeliveryProblem(tablet, false, true, false), 0, subscribeCookie);
                }
                return;
            }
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
                    RemoveClientPeer(tabletState, link, peer);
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
            RefreshIdleDeadline(tablet, *clientState);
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

        if (msg->Status != NKikimrProto::OK) {
            if (Counters) {
                Counters.EventConnectFailure->Inc();
            }
            return DropClient(msg->TabletId, msg->ClientId, false, true, msg->Dead);
        } else {
            if (Counters) {
                Counters.EventConnectOk->Inc();
            }
        }

        auto *tabletState = FindTablet(msg->TabletId);
        if (tabletState) {
            auto *clientState = tabletState->FindClient(msg->ClientId);
            if (clientState && !clientState->Connected) {
                clientState->NodeId = msg->ServerId.NodeId();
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
                        RetireUnpreferredPoolClients(*tabletState);
                        DrainPoolRequests(msg->TabletId, *tabletState->Pool);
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
            }
            if (tabletState->Pool) {
                if (clientState && clientState->PoolActive) {
                    RetirePoolClient(*tabletState, *clientState);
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
