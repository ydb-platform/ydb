#include "tablet_delivery.h"

#include <ydb/core/base/tablet_resolver.h>
#include <ydb/core/base/tablet_pipe.h>
#include <ydb/library/services/services.pb.h>
#include <ydb/core/base/counters.h>
#include <ydb/core/base/statestorage.h>
#include <ydb/core/base/tabletid.h>
#include <ydb/core/base/tablet.h>
#include <ydb/core/base/appdata.h>
#include <ydb/library/actors/async/async.h>
#include <ydb/library/actors/async/cancellation.h>
#include <ydb/library/actors/async/event.h>
#include <ydb/library/actors/async/sleep.h>
#include <ydb/library/actors/async/timeout.h>
#include <ydb/library/actors/core/hfunc.h>
#include <ydb/library/actors/core/log.h>
#include <ydb/library/actors/core/interconnect.h>
#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/interconnect/interconnect.h>
#include <ydb/core/util/cache.h>
#include <util/generic/algorithm.h>
#include <util/generic/is_in.h>
#include <util/generic/map.h>
#include <util/generic/deque.h>
#include <library/cpp/containers/absl/flat_hash_map.h>
#include <library/cpp/containers/absl/flat_hash_set.h>
#include <library/cpp/random_provider/random_provider.h>

#include <list>
#include <map>
#include <tuple>
#include <utility>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::TABLET_RESOLVER


namespace NKikimr {

const TDuration TabletResolverRefreshNodesPeriod = TDuration::Seconds(60);
static constexpr TDuration TabletResolverFollowerRefreshPeriod = TDuration::Minutes(5);

static constexpr ui32 TabletSuspectInstantRetryCount = 0;
static constexpr TDuration TabletSuspectMinRetryDelay = TDuration::MilliSeconds(1);
static constexpr TDuration TabletSuspectMaxRetryDelay = TDuration::MilliSeconds(50);

static constexpr ui32 TabletSubscriptionInstantRetryCount = 1;
static constexpr ui32 TabletSubscriptionMaxRetryCount = 70;
static constexpr TDuration TabletSubscriptionMinRetryDelay = TDuration::MilliSeconds(1);
static constexpr TDuration TabletSubscriptionMaxRetryDelay = TDuration::MilliSeconds(500);
static constexpr TDuration RouteVerificationTimeout = TDuration::Seconds(30);
static constexpr TDuration FollowerSubscriptionMaxRetryDelay = TDuration::Seconds(30);

class TTabletResolver : public TActorBootstrapped<TTabletResolver> {
    struct TEvPrivate {
        enum EEv {
            EvRefreshNodes = EventSpaceBegin(TEvents::ES_PRIVATE),
            EvEnd
        };

        struct TEvRefreshNodes : public TEventLocal<TEvRefreshNodes, EvRefreshNodes> {
        };

        static_assert(EvEnd < EventSpaceEnd(TEvents::ES_PRIVATE), "expect EvEnd < EventSpaceEnd(TEvents::ES_PRIVATE)");
    };

    using EProblemReason = TEvTabletResolver::TEvTabletProblem::EReason;

    enum class ETabletRole { Leader, Follower };

    struct TTabletStateWatch {
        TAsyncCancellationScope Scope;

        TTabletStateWatch() = default;
        TTabletStateWatch(TTabletStateWatch&&) = default;

        ~TTabletStateWatch() {
            if (TlsActivationContext) {
                Scope.Cancel();
            }
        }
    };

    enum class EFollowerState : ui8 { Reachable, Unreachable, CheckingRole };

    struct TCachedFollower {
        TActorId UserActorId;
        using TFollowerId = TEvStateStorage::TEvInfo::TFollowerIdHolder;
        TFollowerId RegisteredId;
        TFollowerId AnnouncedId;
        ui64 CacheEpoch = 0;
        bool InStateStorage = false;
        EFollowerState State = EFollowerState::Reachable;
        TMonotonic AnnouncedUntil = TMonotonic::Zero();
        TTabletStateWatch Watch;

        void MarkUnreachable(TAsyncEvent& changed) {
            if (std::exchange(State, EFollowerState::Unreachable) == EFollowerState::CheckingRole) {
                changed.NotifyAll();
            }
        }

        TFollowerId GetFollowerId() const {
            // A live State Storage registration takes precedence, including an unknown ID.
            return InStateStorage ? RegisteredId : AnnouncedId;
        }

        bool IsRegistered(TMonotonic now) const {
            return InStateStorage || now < AnnouncedUntil;
        }

        bool IsSelectable(TMonotonic now) const {
            return State == EFollowerState::Reachable && IsRegistered(now);
        }
    };

    static bool CanSelectFollower(const TEvTabletResolver::TEvForward::TResolveFlags& flags) {
        return flags.AllowFollower() && flags.FollowerId != 0u;
    }

    struct TPendingRequests {
        using TForward = TEvTabletResolver::TEvForward;
        struct TRequest {
            ui64 Order;
            TForward::TPtr Ev;
        };
        using TIterator = std::list<TRequest>::iterator;
        using TPriority = TForward::EResolvePrio;

        std::list<TRequest> Requests;
        ui64 NextOrder = 0;
        bool HasNewLeaderRequest = false;
        // The list preserves arrival order. Only follower-capable requests need an index.
        std::map<std::optional<ui32>, std::map<std::pair<TPriority, TPriority>, TVector<TIterator>>> ByFollower;

        void Index(TIterator it) {
            const auto& flags = it->Ev->Get()->ResolveFlags;
            if (CanSelectFollower(flags)) {
                ByFollower[flags.FollowerId][{flags.LocalNodePrio, flags.LocalDcPrio}].push_back(it);
            }
        }

        void Push(TForward::TPtr ev) {
            auto it = Requests.insert(Requests.end(), {NextOrder++, std::move(ev)});
            Index(it);
            const auto& flags = it->Ev->Get()->ResolveFlags;
            HasNewLeaderRequest |= flags.FollowerId.value_or(0) == 0 && flags.FollowerPrio != TPriority::ResPrioForce;
        }

        void TakeMatching(std::optional<ui32> id, bool local, bool localDc, TVector<TIterator>& matches) {
            auto bucket = ByFollower.find(id);
            if (bucket == ByFollower.end()) {
                return;
            }
            auto& groups = bucket->second;
            for (auto it = groups.begin(); it != groups.end();) {
                const auto& requests = it->second;
                const auto& flags = requests.front()->Ev->Get()->ResolveFlags;
                if (flags.GetTabletPriority(local, localDc, /*isFollower=*/true)) {
                    matches.insert(matches.end(), requests.begin(), requests.end());
                    it = groups.erase(it);
                } else {
                    ++it;
                }
            }
            if (groups.empty()) {
                ByFollower.erase(bucket);
            }
        }
    };

    struct TEntry {
        enum EState : ui8 {
            StResolve,
            StNormal,
            StRemove,
        };

        static const char* StateToString(EState state) {
            switch (state) {
            case StResolve: return "StResolve";
            case StNormal: return "StNormal";
            case StRemove: return "StRemove";
            }
        }

        void MarkLeaderAlive() {
            if (CurrentLeaderProblem) {
                RoutesChanged.NotifyAll();
            }
            CurrentLeaderSuspect = false;
            CurrentLeaderProblem = false;
            CurrentLeaderProblemPermanent = false;
        }

        const ui64 TabletId;
        EState State = StResolve;

        bool InCache : 1 = false;
        bool CurrentLeaderSuspect : 1 = false;
        bool CurrentLeaderProblem : 1 = false;
        bool CurrentLeaderProblemPermanent : 1 = false;

        size_t VerifyingBatches = 0;

        bool CanEvict() const {
            return !InCache && !VerifyingBatches;
        }

        void RemoveIfUnused() {
            if (State == StNormal && CanEvict()) {
                State = StRemove;
                Wakeup.NotifyOne();
            }
        }

        std::unique_ptr<TPendingRequests> Queue;
        TActorId KnownLeader;
        TActorId KnownLeaderTablet;
        // A lookup timeout can leave the leader watch live without a resolved leader route.
        TActorId WatchedLeader;
        TActorId WatchedLeaderTablet;
        // A minority may still name any terminated system actor. When the history
        // fills up, require direct confirmation of every newly reported leader.
        static constexpr size_t MaxDeadActors = 64;
        TVector<TActorId> DeadActors;
        void RememberDeadActor(const TActorId& actorId) {
            if (DeadActors.size() < MaxDeadActors && !IsIn(DeadActors, actorId)) {
                DeadActors.push_back(actorId);
            }
        }

        bool LeaderNeedsConfirmation = false;
        bool LookupAllowsLeader = false;
        TAsyncEvent RoutesChanged;
        TTabletStateWatch LeaderWatch;
        // A non-quorum reply can supply a routable leader without authorizing its announcements.
        std::unique_ptr<TTabletStateWatch> UnconfirmedLeaderWatch;

        TMonotonic LastResolved;

        absl::flat_hash_map<TActorId, TCachedFollower, THash<TActorId>> KnownFollowers;
        absl::flat_hash_map<TActorId, TMonotonic, THash<TActorId>> RetiredFollowers;

        // A quorum confirms the leader but may omit an unreachable follower. Remember its system ID
        // separately so callers never scan withdrawn routes. On overflow, verify every new actor
        // directly for the rest of this cache entry's lifetime.
        static constexpr size_t MaxMissingUnreachable = 64;
        std::optional<absl::flat_hash_set<TActorId, THash<TActorId>>> MissingUnreachable{std::in_place};

        void RememberUnreachable(const TActorId& actor) {
            if (MissingUnreachable) {
                MissingUnreachable->insert(actor);
                if (MissingUnreachable->size() > MaxMissingUnreachable) {
                    MissingUnreachable.reset();
                }
            }
        }

        bool RefreshFollowersOnDemand = false;
        TMonotonic NextFollowerCleanup = TMonotonic::Zero();

        void PruneFollowers(TMonotonic now) {
            absl::erase_if(KnownFollowers, [this, now](const auto& item) {
                const auto& [actor, follower] = item;
                if (follower.IsRegistered(now)) {
                    return false;
                }
                // The watch disappears along with this route.
                if (follower.State == EFollowerState::CheckingRole) {
                    RoutesChanged.NotifyAll();
                }
                if (follower.State != EFollowerState::Reachable && actor != WatchedLeader) {
                    RememberUnreachable(actor);
                }
                return true;
            });
            absl::erase_if(RetiredFollowers, [this, now](const auto& item) {
                if (item.second > now) {
                    return false;
                }
                RememberUnreachable(item.first);
                return true;
            });
            NextFollowerCleanup = now + TabletResolverFollowerRefreshPeriod;
        }

        void MaybePruneFollowers(TMonotonic now) {
            if (now >= NextFollowerCleanup) {
                PruneFollowers(now);
            }
        }

        void RetireFollower(const TActorId& actorId, TMonotonic now) {
            if (MissingUnreachable) {
                MissingUnreachable->erase(actorId);
            }
            RetiredFollowers[actorId] = now + TabletResolverFollowerRefreshPeriod;
        }

        // Keep rejecting a terminated or promoted follower while either discovery source still reports it.
        TCachedFollower* TryDiscoverFollower(const TActorId& actorId, const TActorId& userActorId, TMonotonic now) {
            auto it = RetiredFollowers.find(actorId);
            if (it == RetiredFollowers.end() && userActorId) {
                it = RetiredFollowers.find(userActorId);
            }
            if (it != RetiredFollowers.end()) {
                if (it->first != actorId) {
                    RetiredFollowers.erase(it);
                }
                RetireFollower(actorId, now);
                return nullptr;
            }
            if (actorId == WatchedLeader || actorId == KnownLeader) {
                return nullptr;
            }
            auto [route, inserted] = KnownFollowers.try_emplace(actorId);
            if (inserted && (!MissingUnreachable || MissingUnreachable->erase(actorId))) {
                route->second.State = EFollowerState::Unreachable;
            }
            if (userActorId && MissingUnreachable && MissingUnreachable->erase(userActorId)) {
                route->second.MarkUnreachable(RoutesChanged);
                route->second.Watch.Scope.Cancel();
            }
            return &route->second;
        }

        ui64 CacheEpoch = 0;
        ui64 LastCheckEpoch = 0;

        TAsyncEvent Wakeup;

        explicit TEntry(ui64 tabletId)
            : TabletId(tabletId)
        {}
    };

    struct TResolveInfo {
    public:
        TEvTabletResolver::TEvForward::TResolveFlags ResFlags;
        TMonotonic Now;
        TDuration SinceLastResolve;
        ui32 NumLocal;
        ui32 NumLocalDc;
        ui32 NumOtherDc;
        bool* NeedFollowerUpdate;
        bool PendingVerification = false;

        TResolveInfo(const TEvTabletResolver::TEvForward& msg, TMonotonic lastResolved, bool* needFollowerUpdate)
            : ResFlags(msg.ResolveFlags)
            , Now(TActivationContext::Monotonic())
            , SinceLastResolve(Now - lastResolved)
            , NumLocal(0)
            , NumLocalDc(0)
            , NumOtherDc(0)
            , NeedFollowerUpdate(needFollowerUpdate)
        {}

        ~TResolveInfo() {
            if (!NeedFollowerUpdate)
                return;
            else if (!CanSelectFollower(ResFlags)) {
                *NeedFollowerUpdate = false;
                return;
            }
            *NeedFollowerUpdate = (!NumLocalDc && SinceLastResolve > TDuration::Seconds(2)) ||
                (SinceLastResolve > TabletResolverFollowerRefreshPeriod);
        }

        void Count(bool isLocal, bool isLocalDc) {
            if (isLocal)
                ++NumLocal;
            if (isLocal || isLocalDc)
                ++NumLocalDc;
            else
                ++NumOtherDc;
        }
    };

    /**
     * Allows local coroutines to receive supported events with a specific cookie
     */
    class TEventStream : public TIntrusiveListItem<TEventStream> {
    public:
        TEventStream(TTabletResolver* self, ui64 cookie)
            : Self(self)
            , Cookie(cookie)
        {
            Self->EventStreams[Cookie] = this;
        }

        ~TEventStream() {
            Self->EventStreams.erase(Cookie);
        }

        async<IEventHandle::TPtr> Next() {
            Y_ABORT_UNLESS(!NextEvent, "Unexpected event pending before Next()");
            co_await ReceivedEvent.Wait();
            // Note: NextEvent is nullptr on TEvNodeDisconnected
            co_return std::move(NextEvent);
        }

        void OnConnect() {
            Connected = true;
        }

        void OnEvent(IEventHandle::TPtr&& ev) {
            Y_ABORT_UNLESS(ReceivedEvent.HasAwaiters(), "Nobody is waiting");
            NextEvent = std::move(ev);
            ReceivedEvent.NotifyOne();
        }

        void OnDisconnect() {
            Y_ABORT_UNLESS(ReceivedEvent.HasAwaiters(), "Nobody is waiting");
            Y_ABORT_UNLESS(!NextEvent, "Unexpected event pending in OnDisconnect()");
            ReceivedEvent.NotifyOne();
        }

        bool HadConnect() const {
            return Connected;
        }

    private:
        TTabletResolver* const Self;
        const ui64 Cookie;
        IEventHandle::TPtr NextEvent;
        TAsyncEvent ReceivedEvent;
        bool Connected = false;
    };

    absl::flat_hash_map<ui64, TEventStream*> EventStreams;

    struct TInterconnectSession {
        TIntrusiveList<TEventStream> EventStreams;
    };

    typedef NCache::T2QCache<ui64, TEntry*> TTabletCache;

    TIntrusivePtr<TTabletResolverConfig> Config;
    THashMap<ui64, TEntry> Tablets;
    TTabletCache TabletCache;
    THashMap<ui32, TString> NodeToDcMapping;

    THashMap<ui32, ui64> NodeProblems;
    ui64 LastNodeProblemsUpdateEpoch = 0;

    ui64 LastCacheEpoch = 0;

    THashMap<TActorId, TInterconnectSession> InterconnectSessions;
    ui64 LastSeqNo = 0;

    ::NMonitoring::TDynamicCounters::TCounterPtr SelectedLeaderLocal;
    ::NMonitoring::TDynamicCounters::TCounterPtr SelectedLeaderLocalDc;
    ::NMonitoring::TDynamicCounters::TCounterPtr SelectedLeaderOtherDc;

    ::NMonitoring::TDynamicCounters::TCounterPtr SelectedFollowerLocal;
    ::NMonitoring::TDynamicCounters::TCounterPtr SelectedFollowerLocalDc;
    ::NMonitoring::TDynamicCounters::TCounterPtr SelectedFollowerOtherDc;

    ::NMonitoring::TDynamicCounters::TCounterPtr SelectedNone;

    ::NMonitoring::TDynamicCounters::TCounterPtr InFlyResolveCounter;

    std::optional<TString> FindNodeDc(ui32 nodeId) const {
        auto it = NodeToDcMapping.find(nodeId);
        return it != NodeToDcMapping.end() ? std::make_optional(it->second) : std::nullopt;
    }

    std::pair<bool, bool> GetFollowerLocality(ui32 nodeId, const std::optional<TString>& selfDc) const {
        return {nodeId == SelfId().NodeId(), selfDc && FindNodeDc(nodeId) == selfDc};
    }

    async<TEvStateStorage::TEvInfo::TPtr> LookupTablet(ui64 tabletId) {
        const ui64 cookie = ++LastSeqNo;
        const TActorId proxy = MakeStateStorageProxyID();
        Send(proxy, new TEvStateStorage::TEvLookup(tabletId, 0), IEventHandle::FlagTrackDelivery, cookie);

        InFlyResolveCounter->Inc();
        Y_DEFER { InFlyResolveCounter->Dec(); };

        // We may receive either TEvStateStorage::TEvInfo or TEvUndelivered
        TEventStream stream(this, cookie);
        auto ev = co_await stream.Next();
        Y_ABORT_UNLESS(ev); // local event cannot disconnect
        switch (ev->GetTypeRewrite()) {
            case TEvStateStorage::TEvInfo::EventType:
                co_return std::move(reinterpret_cast<TEvStateStorage::TEvInfo::TPtr&>(ev));

            case TEvents::TEvUndelivered::EventType:
                co_return nullptr;

            default:
                Y_ABORT_S("Unexpected resolve reply " << Hex(ev->GetTypeRewrite()) << " " << ev->ToString());
        }
    }

    void TabletResolveLoop(ui64 tabletId) {
        TEntry& entry = Tablets.at(tabletId);
        Y_ABORT_UNLESS(entry.State == TEntry::StResolve);

        Y_DEFER {
            TabletCache.Erase(tabletId);
            Tablets.erase(tabletId);
        };

        ui32 retryNumber = 0;
        TDuration retryDelay;
        for (;;) {
            // On every iteration we make a new resolve request
            Y_ABORT_UNLESS(entry.State == TEntry::StResolve,
                "Unexpected entry.State: %s", TEntry::StateToString(entry.State));

            if (retryDelay) {
                TDuration delay = (entry.LastResolved + retryDelay) - TActivationContext::Monotonic();
                if (delay) {
                    YDB_LOG_TRACE("Sleeping before retry",
                        {"tabletId", tabletId},
                        {"delay", delay});
                    co_await AsyncSleepFor(delay);
                }
            }

            {
                YDB_LOG_TRACE("Sending TEvLookup",
                    {"tabletId", tabletId});
                auto ev = co_await LookupTablet(tabletId);
                if (!ev) {
                    // StateStorage proxy is not configured on this node
                    YDB_LOG_INFO("State storage proxy not configured",
                        {"tabletId", tabletId});
                    if (auto queue = std::move(entry.Queue)) {
                        for (auto& request : queue->Requests) {
                            SendResolveError(request.Ev);
                        }
                    }
                    break;
                }

                auto* msg = ev->Get();

                YDB_LOG_TRACE("Received TEvInfo",
                    {"tabletId", tabletId},
                    {"status", msg->Status},
                    {"event", msg->ToString()});

                // This will handle errors and send replies
                ApplyEntryInfo(entry, *msg);
            }

            if (entry.CanEvict()) {
                // All requests for this evicted entry have finished.
                YDB_LOG_TRACE("Stopped processing evicted entry",
                    {"tabletId", tabletId});
                break;
            }

            if (entry.KnownLeader && entry.CurrentLeaderSuspect && !entry.CurrentLeaderProblemPermanent) {
                // Send a best-effort ping request to a suspicious leader
                // Don't track delivery or node disconnections, since this is
                // only needed when older stable versions don't support tablet
                // state subscriptions.
                // TODO(snaury): remove in 2026.
                Send(entry.KnownLeader, new TEvTablet::TEvPing(tabletId, 0), 0, entry.CacheEpoch);
            }

            // Note: we move to StNormal and wait even when resolve fails, but
            // any attempt to resolve leader will wake us up and we will retry
            // with an appropriate delay when necessary.
            entry.State = TEntry::StNormal;

            // Wait until the next iteration
            co_await entry.Wakeup.Wait();

            if (entry.State == TEntry::StRemove) {
                YDB_LOG_TRACE("Stopped processing evicted entry",
                    {"tabletId", tabletId});
                break;
            }

            // Don't overload state storage when leader is inaccessible
            if (entry.CurrentLeaderSuspect && entry.CurrentLeaderProblem) {
                if (++retryNumber <= TabletSuspectInstantRetryCount) {
                    retryDelay = {};
                } else if (!retryDelay) {
                    retryDelay = TabletSuspectMinRetryDelay;
                } else {
                    retryDelay = Min(retryDelay * 2, TabletSuspectMaxRetryDelay);
                }
            } else {
                retryNumber = 0;
                retryDelay = {};
            }
        }

        // Forced removal and an unavailable State Storage proxy also finish outstanding batches.
        if (entry.VerifyingBatches) {
            entry.State = TEntry::StRemove;
            entry.RoutesChanged.NotifyAll();
            co_await entry.Wakeup.Wait();
        }
    }

    void OnTabletAlive(ui64 tabletId, const TActorId& actorId) {
        auto it = Tablets.find(tabletId);
        if (it == Tablets.end()) {
            return;
        }

        TEntry& entry = it->second;
        if (entry.KnownLeader == actorId) {
            // We just confirmed this leader is alive
            entry.MarkLeaderAlive();
        }
    }

    void OnTabletActive(ui64 tabletId, const TActorId& actorId, const TEvTablet::TEvTabletStateUpdate& update, ui64 watchCookie) {
        auto it = Tablets.find(tabletId);
        if (it == Tablets.end()) {
            return;
        }

        TEntry& entry = it->second;
        if (entry.KnownLeader == actorId || entry.WatchedLeader == actorId) {
            const auto userActor = update.GetUserActorId();
            if (entry.KnownLeader == actorId) {
                entry.MarkLeaderAlive();
                if (std::exchange(entry.LeaderNeedsConfirmation, false)) {
                    entry.RoutesChanged.NotifyAll();
                }
                if (!entry.KnownLeaderTablet) {
                    entry.KnownLeaderTablet = userActor;
                }
            }

            CheckDelayedNodeProblem(entry);
            const bool retryAll = entry.KnownLeader == actorId && !entry.CurrentLeaderProblem && entry.Queue &&
                std::exchange(entry.Queue->HasNewLeaderRequest, false);
            TVector<TPendingRequests::TIterator> matches;
            if (entry.WatchedLeader == actorId) {
                if (userActor) {
                    entry.WatchedLeaderTablet = userActor;
                }
                OnReadyFollowers(entry, update, entry.Queue && !retryAll ? &matches : nullptr);
            }
            if (entry.Queue) {
                if (retryAll) {
                    RetryQueued(entry);
                } else if (!matches.empty()) {
                    SendMatching(entry, matches);
                }
            }
            return;
        }

        auto itFollower = entry.KnownFollowers.find(actorId);
        if (itFollower != entry.KnownFollowers.end()) {
            auto& follower = itFollower->second;
            if (!follower.UserActorId) {
                follower.UserActorId = update.GetUserActorId();
            }
            if (!update.Record.HasLeader()) {
                // Both initial discovery and recovery can miss promotion on an older tablet.
                follower.State = EFollowerState::CheckingRole;
                Send(actorId, new TEvTabletPipe::TEvConnect(tabletId, SelfId()),
                    IEventHandle::FlagTrackDelivery, watchCookie);
            } else {
                OnFollowerReachable(entry, actorId, follower);
            }
        }
    }

    void OnFollowerReachable(TEntry& entry, const TActorId& actorId, TCachedFollower& follower) {
        if (std::exchange(follower.State, EFollowerState::Reachable) != EFollowerState::Reachable) {
            entry.RoutesChanged.NotifyAll();
            follower.CacheEpoch = ++LastCacheEpoch;
            if (entry.Queue) {
                CheckDelayedNodeProblem(entry);
                TVector<TPendingRequests::TIterator> matches;
                CollectFollowerRequests(entry, actorId, follower, matches);
                SendMatching(entry, matches);
            }
        }
    }

    void WatchFollower(TEntry& entry, const TActorId& actorId, TCachedFollower& follower) {
        // Eviction during a lookup leaves the entry alive and able to serve requests.
        // Keep watching its routes until the owning entry is destroyed.
        if (!follower.Watch.Scope.HasSinks()) {
            if (follower.State == EFollowerState::CheckingRole) {
                follower.MarkUnreachable(entry.RoutesChanged);
            }
            TabletStateSubscriptionLoop(entry.TabletId, actorId, &follower.Watch.Scope, ETabletRole::Follower);
        }
    }

    void OnReadyFollowers(TEntry& entry, const TEvTablet::TEvTabletStateUpdate& update,
            TVector<TPendingRequests::TIterator>* matches) {
        if (update.Record.ReadyFollowersSize() == 0) {
            return;
        }
        const TMonotonic now = TActivationContext::Monotonic();
        const ui64 epoch = ++LastCacheEpoch;
        for (const auto& ready : update.Record.GetReadyFollowers()) {
            const TActorId actorId = ActorIdFromProto(ready.GetActorId());
            const TActorId userActorId = ActorIdFromProto(ready.GetUserActorId());
            if (!actorId || !userActorId || !ready.GetFollowerId()) {
                continue;
            }

            auto* follower = entry.TryDiscoverFollower(actorId, userActorId, now);
            if (!follower) {
                continue;
            }
            const bool wasSelectable = follower->IsSelectable(now);
            const auto previousId = follower->GetFollowerId();
            follower->AnnouncedId = TCachedFollower::TFollowerId(ready.GetFollowerId());
            follower->UserActorId = userActorId;
            follower->CacheEpoch = epoch;
            follower->AnnouncedUntil = now + TabletResolverFollowerRefreshPeriod;
            WatchFollower(entry, actorId, *follower);
            if (follower->IsSelectable(now) && (!wasSelectable || previousId != follower->GetFollowerId())) {
                entry.RoutesChanged.NotifyAll();
            }
            if (matches) {
                CollectFollowerRequests(entry, actorId, *follower, *matches);
            }
        }
        entry.MaybePruneFollowers(now);
    }

    void OnTabletProblem(TEntry& entry, const TActorId& actorId, EProblemReason reason, bool fromFollowerWatch = false) {
        YDB_LOG_TRACE("Processing tablet problem",
            {"tabletId", entry.TabletId},
            {"actorId", actorId},
            {"entryState", TEntry::StateToString(entry.State)});

        // A pipe can report ActorGone after a lookup has already replaced the leader.
        const bool actorGone = reason == EProblemReason::ActorGone;
        if (actorGone && actorId) {
            entry.RememberDeadActor(actorId);
        }

        if (fromFollowerWatch || reason == EProblemReason::FollowerPromoted) {
            // Defer a lookup until a caller needs followers.
            if (reason == EProblemReason::Unavailable) {
                entry.KnownFollowers.at(actorId).MarkUnreachable(entry.RoutesChanged);
            } else {
                InvalidateFollower(entry, actorId, /*permanent=*/true);
            }
            return;
        }

        if (!actorId) {
            // TEvTabletProblem without actorId is used for forced eviction
            if (entry.State == TEntry::StNormal) {
                entry.State = TEntry::StRemove;
                entry.Wakeup.NotifyOne();
            }
            return;
        }

        const bool watchedLeader = entry.WatchedLeader == actorId;
        if (watchedLeader && actorGone) {
            entry.WatchedLeaderTablet = {};
            entry.LeaderWatch.Scope.Cancel();
        }

        if (entry.KnownLeader == actorId || entry.KnownLeaderTablet == actorId) {
            YDB_LOG_TRACE("Marking leader with a problem",
                {"tabletId", entry.TabletId},
                {"knownLeaderNodeId", entry.KnownLeader},
                {"permanent", actorGone});
            entry.CurrentLeaderProblem = true;
            if (actorGone) {
                entry.CurrentLeaderProblemPermanent = true;
                entry.LeaderNeedsConfirmation = false;
                entry.UnconfirmedLeaderWatch.reset();
                entry.RoutesChanged.NotifyAll();
            }
            // Note: we want to delay resolve until the next request
            return;
        }

        // Preserve the eager lookup after an explicit pipe failure.
        if (!watchedLeader && InvalidateFollower(entry, actorId, actorGone) && entry.State == TEntry::StNormal) {
            entry.State = TEntry::StResolve;
            entry.Wakeup.NotifyOne();
        }
    }

    bool InvalidateFollower(TEntry& entry, TActorId actorId, bool permanent) {
        // Pipe clients may know only the user actor when connecting via a hint.
        auto it = entry.KnownFollowers.find(actorId);
        if (it == entry.KnownFollowers.end()) {
            it = FindIf(entry.KnownFollowers, [&](const auto& item) { return item.second.UserActorId == actorId; });
        }
        const bool removed = it != entry.KnownFollowers.end();
        if (removed) {
            actorId = it->first;
            if (it->second.State == EFollowerState::CheckingRole) {
                entry.RoutesChanged.NotifyAll();
            }
            entry.RefreshFollowersOnDemand = true;
            if (!permanent && it->second.State != EFollowerState::Reachable) {
                entry.RememberUnreachable(actorId);
            }
            entry.KnownFollowers.erase(it);
        }
        if (permanent) {
            // The route stays retired even if a lookup already removed it.
            const auto now = TActivationContext::Monotonic();
            entry.RetireFollower(actorId, now);
            entry.MaybePruneFollowers(now);
        }
        return removed;
    }

    void TabletStateSubscriptionLoop(ui64 tabletId, TActorId actorId, TAsyncCancellationScope* scope, ETabletRole role,
            bool watchFollowers = false) {
        // The cache owns cancellation. It may move or erase the watch while we are suspended.
        *scope = co_await TAsyncCancellationScope::WithCurrentHandler();

        auto onProblem = [&](EProblemReason reason) {
            if (auto* entry = Tablets.FindPtr(tabletId)) {
                OnTabletProblem(*entry, actorId, reason, role == ETabletRole::Follower);
            }
        };

        ui32 retryNumber = 0;
        TDuration retryDelay;
        for (;;) {
            if (retryDelay) {
                YDB_LOG_TRACE("Sleeping before retry",
                    {"tabletId", tabletId},
                    {"actor", actorId},
                    {"retryDelay", retryDelay});
            }
            // Note: this yields and checks for scope cancellation even when delay is zero
            co_await AsyncSleepFor(retryDelay);

            if (role == ETabletRole::Follower) {
                auto& entry = Tablets.at(tabletId);
                const auto& follower = entry.KnownFollowers.at(actorId);
                const auto now = TActivationContext::Monotonic();
                // Bound background retries by the last positive discovery, even on an idle tablet.
                if (now >= follower.AnnouncedUntil && (!follower.InStateStorage ||
                        (follower.State != EFollowerState::Reachable && now >= entry.LastResolved + TabletResolverFollowerRefreshPeriod))) {
                    // Stop probing, but retain Unreachable if discovery reports this actor again.
                    // A renewed watch must confirm StateActive before we select it.
                    entry.RefreshFollowersOnDemand = true;
                    co_return;
                }
            }
            const ui64 seqNo = ++LastSeqNo;
            ui32 flags = IEventHandle::FlagTrackDelivery;
            if (actorId.NodeId() != SelfId().NodeId()) {
                flags |= IEventHandle::FlagSubscribeOnSession;
            }
            YDB_LOG_TRACE("Sending TEvTabletStateSubscribe",
                {"tabletId", tabletId},
                {"actor", actorId},
                {"seqNo", seqNo});
            auto request = MakeHolder<TEvTablet::TEvTabletStateSubscribe>(tabletId, seqNo);
            request->Record.SetWatchFollowers(watchFollowers);
            Send(actorId, request.Release(), flags, seqNo);

            bool subscribed = true;
            Y_DEFER {
                // Skip the unsubscribe after disconnect, failed delivery or actor system shutdown.
                if (subscribed && TlsActivationContext) {
                    YDB_LOG_TRACE("Sending TEvTabletStateUnsubscribe",
                        {"tabletId", tabletId},
                        {"actor", actorId},
                        {"seqNo", seqNo});
                    Send(actorId, new TEvTablet::TEvTabletStateUnsubscribe(tabletId, seqNo));
                }
            };

            TEventStream stream(this, seqNo);
            while (subscribed) {
                auto ev = co_await stream.Next();
                if (!ev) {
                    // Node disconnected, start a new iteration
                    subscribed = false;
                    YDB_LOG_TRACE("Node connection lost",
                        {"tabletId", tabletId},
                        {"actorId", actorId},
                        {"connectionStatus", (stream.HadConnect() ? "disconnected" : "failed to connect")});
                    if (role == ETabletRole::Follower || !stream.HadConnect()) {
                        onProblem(EProblemReason::Unavailable);
                    }
                    break;
                }

                if (ev->GetTypeRewrite() == TEvents::TEvUndelivered::EventType) {
                    // A failed role probe can still have a live state subscription to clean up.
                    subscribed = ev->Get<TEvents::TEvUndelivered>()->SourceType == TEvTabletPipe::EvConnect;
                    if (IsTabletActorGone(*ev, SelfId().NodeId())) {
                        onProblem(EProblemReason::ActorGone);
                        co_return;
                    }
                    onProblem(EProblemReason::Unavailable);
                    break;
                }

                switch (ev->GetTypeRewrite()) {
                    case TEvTabletPipe::EvConnectResult: {
                        if (ev->Get<TEvTabletPipe::TEvConnectResult>()->Record.GetLeader()) {
                            onProblem(EProblemReason::FollowerPromoted);
                            co_return;
                        }
                        auto& entry = Tablets.at(tabletId);
                        OnFollowerReachable(entry, actorId, entry.KnownFollowers.at(actorId));
                        break;
                    }
                    case TEvTablet::TEvTabletStateUpdate::EventType: {
                        retryNumber = 0;
                        retryDelay = {};
                        auto* msg = ev->Get<TEvTablet::TEvTabletStateUpdate>();
                        YDB_LOG_TRACE("Received tablet state update",
                            {"tabletId", tabletId},
                            {"actorId", actorId},
                            {"update", msg->ToString()});
                        using TState = NKikimrTabletBase::TEvTabletStateUpdate;
                        const auto state = msg->Record.GetState();
                        if (state == TState::StateTerminating || state == TState::StateDead) {
                            onProblem(EProblemReason::ActorGone);
                            co_return;
                        }
                        // A ready follower boots again on promotion. A late subscription may only see the new role.
                        if (role == ETabletRole::Follower && (state == TState::StateBooting || msg->Record.GetLeader())) {
                            onProblem(EProblemReason::FollowerPromoted);
                            co_return;
                        }
                        if (state == TState::StateActive) {
                            OnTabletActive(tabletId, actorId, *msg, seqNo);
                        } else {
                            OnTabletAlive(tabletId, actorId);
                        }
                        break;
                    }
                    default: {
                        Y_ABORT_S("Unexpected tablet state notification " << Hex(ev->GetTypeRewrite()) << " " << ev->ToString());
                    }
                }
            }

            if (role == ETabletRole::Leader) {
                if (stream.HadConnect()) {
                    retryNumber = 0;
                    retryDelay = {};
                    continue;
                }
                if (++retryNumber > TabletSubscriptionMaxRetryCount) {
                    break;
                }
                if (retryNumber <= TabletSubscriptionInstantRetryCount) {
                    continue;
                }
            }

            // A follower route survives transient failures and is probed until its registration expires.
            const auto maxDelay = role == ETabletRole::Follower ? FollowerSubscriptionMaxRetryDelay : TabletSubscriptionMaxRetryDelay;
            retryDelay = retryDelay ? Min(retryDelay * 2, maxDelay) : TabletSubscriptionMinRetryDelay;
        }
    }

    std::pair<TActorId, TActorId> SelectForward(const TEntry& entry, TResolveInfo& info,
            const TEvTabletResolver::TEvForward& request, bool considerLeader,
            TVector<TEvTabletResolver::TEvForwardResult::TEndpoint>& endpoints) {
        const ui64 tabletId = request.TabletID;
        const ui32 selfNode = SelfId().NodeId();
        const std::optional<TString> selfDc = FindNodeDc(selfNode);
        const std::optional<TString> leaderDc = FindNodeDc(entry.KnownLeader.NodeId());

        struct TCandidate {
            TActorId KnownLeader;
            TActorId KnownLeaderTablet;
            bool IsLocal;
            bool IsLocalDc;
            bool IsLeader;
        };

        ui32 disallowed = 0; // do not save (prio == 0), just count

        std::tuple<bool, bool, ui32> winnersPrio;
        TStackVec<TCandidate, 8> winners;

        auto considerCandidate = [&](TCandidate candidate, bool needsVerification) {
            if (!needsVerification) {
                info.Count(candidate.IsLocal, candidate.IsLocalDc);
            }
            const ui32 priority = info.ResFlags.GetTabletPriority(candidate.IsLocal, candidate.IsLocalDc, !candidate.IsLeader);
            if (!priority) {
                ++disallowed;
                return;
            }
            if (needsVerification) {
                info.PendingVerification = true;
                return;
            }
            const auto prio = std::tuple{
                !IsIn(request.UnavailableTablets, candidate.KnownLeader),
                !IsIn(request.AvoidTablets, candidate.KnownLeader),
                priority,
            };
            if (winnersPrio < prio) {
                winnersPrio = prio;
                winners.clear();
            }
            if (winnersPrio == prio) {
                winners.push_back(std::move(candidate));
            }
        };

        // Specifying an explicit follower ID overrides other options,
        // but followerId == 0 goes through the same leader selection code below
        bool allowLeader = considerLeader && entry.KnownLeader && (!entry.CurrentLeaderProblem || entry.LeaderNeedsConfirmation);

        if (info.ResFlags.FollowerId && (*info.ResFlags.FollowerId != 0)) {
            // An explicit followerId > 0 is set, so do not even try the leader
            allowLeader = false;
        }

        if (allowLeader) {
            bool isLocal = (entry.KnownLeader.NodeId() == selfNode);
            bool isLocalDc = selfDc && leaderDc == selfDc;
            considerCandidate({entry.KnownLeader, entry.KnownLeaderTablet, isLocal, isLocalDc, true},
                entry.LeaderNeedsConfirmation);
        }

        const bool allowFollowers = CanSelectFollower(info.ResFlags);
        if (allowFollowers) {
            for (const auto& [actorId, followerInfo] : entry.KnownFollowers) {
                if (!followerInfo.IsRegistered(info.Now) || followerInfo.State == EFollowerState::Unreachable) {
                    continue;
                }

                // If the caller requested an explicit follower ID, disregard all followers,
                // which have different follower IDs
                //
                // NOTE: There may still be multiple followers with the same follower ID,
                //       thus the code here goes through all followers and, if multiple
                //       followers are found, goes through the same random selection path below
                if (info.ResFlags.FollowerId) {
                    const auto id = followerInfo.GetFollowerId();
                    if (!id.Defined() || id.Get() != *info.ResFlags.FollowerId) {
                        // If the follower ID for the given follower is not known,
                        // it should be skipped for the explicit follower ID case!
                        continue;
                    }
                }

                const auto [isLocal, isLocalDc] = GetFollowerLocality(actorId.NodeId(), selfDc);
                considerCandidate({actorId, followerInfo.UserActorId, isLocal, isLocalDc, false},
                    followerInfo.State == EFollowerState::CheckingRole);
            }
        }

        auto dcName = [](const std::optional<TString>& x) { return x ? x->data() : "<none>"; };

        if (!winners.empty()) {
            size_t winnerIndex = (winners.size() == 1 ? 0 : (AppData()->RandomProvider->GenRand64() % winners.size()));
            if (request.MaxEndpoints > 1) {
                // KnownFollowers is keyed by system tablet actor, so this also
                // distinguishes replicas placed on the same node.
                const auto addEndpoint = [&](const TCandidate& candidate) {
                    if (endpoints.size() < request.MaxEndpoints) {
                        endpoints.push_back({candidate.KnownLeader, candidate.KnownLeaderTablet, candidate.IsLeader});
                    }
                };
                const auto isPreferred = [&](const TCandidate& candidate) {
                    return Find(request.PreferredTablets, candidate.KnownLeader) != request.PreferredTablets.end();
                };
                for (const auto& candidate : winners) {
                    if (isPreferred(candidate)) {
                        addEndpoint(candidate);
                    }
                }
                for (size_t i = 0; i < winners.size() && endpoints.size() < request.MaxEndpoints; ++i) {
                    const auto& candidate = winners[(winnerIndex + i) % winners.size()];
                    if (!isPreferred(candidate)) {
                        addEndpoint(candidate);
                    }
                }
            }
            const TCandidate& winner = winners[winnerIndex];

            YDB_LOG_DEBUG("Selecting forward node",
                {"selfNodeId", selfNode},
                {"selfDataCenter", dcName(selfDc)},
                {"leaderDataCenter", dcName(leaderDc)},
                {"resolveFlags", info.ResFlags},
                {"localCandidateCount", info.NumLocal},
                {"localDc", info.NumLocalDc},
                {"other", info.NumOtherDc},
                {"disallowed", disallowed},
                {"tabletId", tabletId},
                {"followers", entry.KnownFollowers.size()},
                {"allowLeader", allowLeader},
                {"allowFollowers", allowFollowers},
                {"candidates", winners.size()},
                {"winner", winner.KnownLeader});

            if (winner.IsLeader) {
                if (winner.IsLocal)
                    SelectedLeaderLocal->Inc();
                if (winner.IsLocal || winner.IsLocalDc)
                    SelectedLeaderLocalDc->Inc();
                else
                    SelectedLeaderOtherDc->Inc();
            } else {
                if (winner.IsLocal)
                    SelectedFollowerLocal->Inc();
                if (winner.IsLocal || winner.IsLocalDc)
                    SelectedFollowerLocalDc->Inc();
                else
                    SelectedFollowerOtherDc->Inc();
            }

            return std::make_pair(winner.KnownLeader, winner.KnownLeaderTablet);
        }

        YDB_LOG_INFO("No forward candidates",
            {"selfNodeId", selfNode},
            {"selfDataCenter", dcName(selfDc)},
            {"leaderDataCenter", dcName(leaderDc)},
            {"resolveFlags", info.ResFlags},
            {"localCandidateCount", info.NumLocal},
            {"localDc", info.NumLocalDc},
            {"other", info.NumOtherDc},
            {"disallowed", disallowed},
            {"tabletId", tabletId},
            {"followers", entry.KnownFollowers.size()},
            {"allowLeader", allowLeader},
            {"allowFollowers", allowFollowers});

        SelectedNone->Inc();

        return std::make_pair(TActorId(), TActorId());
    }

    bool SendForward(const TEntry& entry, const TEvTabletResolver::TEvForward::TPtr& ev,
                     bool* needFollowerUpdate = nullptr, bool considerLeader = true, bool* pendingVerification = nullptr) {
        auto* msg = ev->Get();
        TResolveInfo info(*msg, entry.LastResolved, needFollowerUpdate); // fills needFollowerUpdate in dtor
        TVector<TEvTabletResolver::TEvForwardResult::TEndpoint> endpoints;
        const auto endpoint = SelectForward(entry, info, *msg, considerLeader, endpoints);
        if (pendingVerification) {
            *pendingVerification = info.PendingVerification;
        }
        if (endpoint.first) {
            auto result = MakeHolder<TEvTabletResolver::TEvForwardResult>(msg->TabletID, endpoint.second, endpoint.first, LastCacheEpoch);
            result->Endpoints = std::move(endpoints);
            Send(ev->Sender, result.Release(), 0, ev->Cookie);
            if (!!msg->Ev) {
                Send(IEventHandle::Forward(std::move(msg->Ev), msg->SelectActor(endpoint.second, endpoint.first)));
            }
            return true;
        } else {
            return false;
        }
    }

    void PushQueue(TEntry& entry, TEvTabletResolver::TEvForward::TPtr& ev) {
        if (!entry.Queue) {
            entry.Queue = std::make_unique<TPendingRequests>();
        }
        entry.Queue->Push(std::move(ev));
    }

    void CollectFollowerRequests(TEntry& entry, const TActorId& actor, const TCachedFollower& follower,
            TVector<TPendingRequests::TIterator>& matches) {
        if (!follower.IsSelectable(TActivationContext::Monotonic())) {
            return;
        }
        const auto [local, localDc] = GetFollowerLocality(actor.NodeId(), FindNodeDc(SelfId().NodeId()));
        entry.Queue->TakeMatching(std::nullopt, local, localDc, matches);
        if (const auto id = follower.GetFollowerId(); id.Defined()) {
            entry.Queue->TakeMatching(id.Get(), local, localDc, matches);
        }
    }

    void RetryRequest(TEntry& entry, TPendingRequests::TIterator it) {
        auto& ev = it->Ev;
        if (SendForward(entry, ev)) {
            entry.Queue->Requests.erase(it);
        } else {
            entry.Queue->Index(it);
        }
    }

    void SendMatching(TEntry& entry, TVector<TPendingRequests::TIterator>& matches) {
        Sort(matches, [](auto a, auto b) { return a->Order < b->Order; });
        for (auto it : matches) {
            RetryRequest(entry, it);
        }
        if (entry.Queue->Requests.empty()) {
            entry.Queue.reset();
        }
    }

    void RetryQueued(TEntry& entry) {
        entry.Queue->ByFollower.clear();
        for (auto it = entry.Queue->Requests.begin(); it != entry.Queue->Requests.end();) {
            RetryRequest(entry, it++);
        }
        if (entry.Queue->Requests.empty()) {
            entry.Queue.reset();
        }
    }

    void DispatchLookupRequests(TEntry& entry, std::list<TPendingRequests::TRequest>& requests) {
        CheckDelayedNodeProblem(entry);
        requests.remove_if([&](auto& request) {
            const auto& ev = request.Ev;
            bool pending = false;
            if (SendForward(entry, ev, nullptr, entry.LookupAllowsLeader, &pending)) {
                return true;
            }
            if (pending) {
                return false;
            }
            SendResolveError(ev);
            return true;
        });
    }

    void WaitForLookupRoutes(ui64 tabletId, std::list<TPendingRequests::TRequest> requests) {
        // A batch keeps the entry and its watches alive even if the cache evicts it.
        auto& entry = Tablets.at(tabletId);
        ++entry.VerifyingBatches;
        const bool finished = co_await WithTimeout(RouteVerificationTimeout, [&]() -> async<void> {
            while (co_await entry.RoutesChanged.Wait() && entry.State != TEntry::StRemove) {
                DispatchLookupRequests(entry, requests);
                if (requests.empty()) {
                    break;
                }
            }
        });
        if (!finished && entry.State != TEntry::StRemove) {
            DispatchLookupRequests(entry, requests);
        }
        for (auto& request : requests) {
            SendResolveError(request.Ev);
        }
        if (--entry.VerifyingBatches == 0) {
            if (entry.State == TEntry::StRemove) {
                entry.Wakeup.NotifyOne();
            } else {
                entry.RemoveIfUnused();
            }
        }
    }

    void SendResolveError(const TEvTabletResolver::TEvForward::TPtr& ev) {
        Send(ev->Sender, new TEvTabletResolver::TEvForwardResult(NKikimrProto::ERROR, ev->Get()->TabletID), 0, ev->Cookie);
    }

    void ApplyEntryInfo(TEntry& entry, TEvStateStorage::TEvInfo& msg) {
        const auto now = TActivationContext::Monotonic();
        // A minority reply can still name a previous leader. Only replace the subscription on quorum.
        const bool authoritative = msg.Status == NKikimrProto::OK || msg.Status == NKikimrProto::NODATA;
        const TActorId confirmedLeader = msg.Status == NKikimrProto::OK ? msg.CurrentLeader : TActorId{};
        const bool changeWatch = authoritative && entry.WatchedLeader != confirmedLeader;
        if (changeWatch) {
            if (entry.WatchedLeader) {
                // A former leader cannot become a follower under the same actor ID.
                entry.RetireFollower(entry.WatchedLeader, now);
            }
            entry.LeaderWatch.Scope.Cancel();
            entry.WatchedLeader = confirmedLeader;
            entry.WatchedLeaderTablet = {};
        }

        if (msg.CurrentLeader && msg.CurrentLeader != entry.WatchedLeader && msg.CurrentLeader != entry.KnownLeader) {
            // Even a previous leader cannot serve as a follower under the same system actor ID.
            InvalidateFollower(entry, msg.CurrentLeader, /*permanent=*/true);
        }

        // A delayed replica may report a system actor after its watch observed termination.
        const TActorId leader = IsIn(entry.DeadActors, msg.CurrentLeader)
            ? TActorId{} : msg.CurrentLeader;
        const bool allowLeader = msg.Status == NKikimrProto::OK || !msg.Followers.empty();
        if (std::exchange(entry.LookupAllowsLeader, allowLeader) != allowLeader || entry.KnownLeader != leader) {
            entry.RoutesChanged.NotifyAll();
        }
        if (entry.KnownLeader != leader || entry.WatchedLeader == leader) {
            entry.UnconfirmedLeaderWatch.reset();
        }

        if (!leader || entry.KnownLeader != leader) {
            entry.LeaderNeedsConfirmation = leader && entry.DeadActors.size() == TEntry::MaxDeadActors;
            if (entry.LeaderNeedsConfirmation && leader == entry.WatchedLeader) {
                entry.LeaderWatch.Scope.Cancel();
            }
            entry.KnownLeader = leader;
            entry.KnownLeaderTablet = leader ? msg.CurrentLeaderTablet : TActorId{};
            if (entry.KnownLeader) {
                // Assume leader is alive when encountered for the first time
                entry.MarkLeaderAlive();
            } else {
                // Note: currently state storage will reply with an error when
                // the leader is missing, but this code path will handle
                // followers without a leader in the future.
                entry.CurrentLeaderSuspect = true;
                entry.CurrentLeaderProblem = true;
                entry.CurrentLeaderProblemPermanent = true;
            }
        } else {
            if (entry.CurrentLeaderProblem) {
                entry.CurrentLeaderSuspect = true;
            }
            if (entry.CurrentLeaderProblem && !entry.CurrentLeaderProblemPermanent) {
                entry.CurrentLeaderProblem = false;
                entry.RoutesChanged.NotifyAll();
            }
            if (msg.CurrentLeaderTablet) {
                entry.KnownLeaderTablet = msg.CurrentLeaderTablet;
            }
        }

        if (entry.KnownLeader && entry.KnownLeader == entry.WatchedLeader) {
            if (entry.KnownLeaderTablet) {
                entry.WatchedLeaderTablet = entry.KnownLeaderTablet;
            } else {
                entry.KnownLeaderTablet = entry.WatchedLeaderTablet;
            }
        }

        entry.LastResolved = now;
        entry.RefreshFollowersOnDemand = false;
        entry.CacheEpoch = ++LastCacheEpoch;
        CheckDelayedNodeProblem(entry);
        for (const auto& follower : msg.Followers) {
            auto* cached = entry.TryDiscoverFollower(follower.Follower, follower.FollowerTablet, now);
            if (!cached) {
                continue;
            }
            if (!cached->InStateStorage || cached->RegisteredId != follower.FollowerId) {
                entry.RoutesChanged.NotifyAll();
            }
            cached->UserActorId = follower.FollowerTablet;
            cached->RegisteredId = follower.FollowerId;
            cached->CacheEpoch = entry.CacheEpoch;
            cached->InStateStorage = true;
            // State Storage returns active registrations and may restore a route after a transient failure.
            WatchFollower(entry, follower.Follower, *cached);
        }

        for (auto& [actorId, follower] : entry.KnownFollowers) {
            if (follower.InStateStorage && follower.CacheEpoch != entry.CacheEpoch) {
                follower.InStateStorage = false;
                entry.RoutesChanged.NotifyAll();
            }
            if (changeWatch) {
                follower.AnnouncedUntil = TMonotonic::Zero();
            }
        }
        entry.PruneFollowers(now);

        YDB_LOG_DEBUG("Applied tablet entry",
            {"tabletId", msg.TabletID},
            {"leaderNodeId", entry.KnownLeader},
            {"followerCount", entry.KnownFollowers.size()});

        if (entry.WatchedLeader && !IsIn(entry.DeadActors, entry.WatchedLeader) && !entry.LeaderWatch.Scope.HasSinks()) {
            TabletStateSubscriptionLoop(entry.TabletId, entry.WatchedLeader, &entry.LeaderWatch.Scope,
                ETabletRole::Leader, /*watchFollowers=*/true);
        }
        if (entry.KnownLeader && entry.KnownLeader != entry.WatchedLeader) {
            if (!entry.UnconfirmedLeaderWatch) {
                entry.UnconfirmedLeaderWatch = std::make_unique<TTabletStateWatch>();
            }
            if (!entry.UnconfirmedLeaderWatch->Scope.HasSinks()) {
                TabletStateSubscriptionLoop(entry.TabletId, entry.KnownLeader, &entry.UnconfirmedLeaderWatch->Scope,
                    ETabletRole::Leader);
            }
        }

        if (auto queue = std::move(entry.Queue)) {
            DispatchLookupRequests(entry, queue->Requests);
            if (!queue->Requests.empty()) {
                WaitForLookupRoutes(entry.TabletId, std::move(queue->Requests));
            }
        }
    }

    TEntry& GetEntry(ui64 tabletId) {
        bool created = false;
        auto it = Tablets.find(tabletId);
        if (it == Tablets.end()) {
            auto res = Tablets.emplace(
                std::piecewise_construct,
                std::forward_as_tuple(tabletId),
                std::forward_as_tuple(tabletId));
            it = res.first;
            created = true;
        }

        TEntry& entry = it->second;
        if (created) {
            TabletResolveLoop(tabletId);
        }

        // Entry may be evicted while resolving, reinsert back into cache on additional hits
        TEntry** ignored;
        if (!entry.InCache) {
            bool ok = TabletCache.Insert(tabletId, &entry, ignored);
            Y_DEBUG_ABORT_UNLESS(ok, "Unexpected failure to reinsert previously evicted tablet");
            entry.InCache = true;
        } else {
            bool ok = TabletCache.Find(tabletId, ignored);
            Y_DEBUG_ABORT_UNLESS(ok, "Unexpected failure to find an unevicted tablet");
        }

        return entry;
    }

    void CheckDelayedNodeProblem(TEntry& entry) {
        if (entry.LastCheckEpoch < LastNodeProblemsUpdateEpoch) {
            entry.LastCheckEpoch = LastCacheEpoch;

            auto* leaderProblemEpoch = NodeProblems.FindPtr(entry.KnownLeader.NodeId());
            if (leaderProblemEpoch && entry.CacheEpoch <= *leaderProblemEpoch) {
                YDB_LOG_DEBUG("Delayed leader invalidation",
                    {"tabletId", entry.TabletId},
                    {"leaderNodeId", entry.KnownLeader});
                entry.CurrentLeaderProblem = true;
            }

            for (auto& [actorId, follower] : entry.KnownFollowers) {
                auto* problemEpoch = NodeProblems.FindPtr(actorId.NodeId());
                if (problemEpoch && follower.CacheEpoch <= *problemEpoch && follower.State == EFollowerState::Reachable) {
                    YDB_LOG_DEBUG("Rechecking unreachable follower",
                        {"tabletId", entry.TabletId},
                        {"followerNodeId", actorId});
                    follower.State = EFollowerState::Unreachable;
                    follower.Watch.Scope.Cancel();
                    WatchFollower(entry, actorId, follower);
                }
            }
        }
    }

    void Handle(TEvTabletResolver::TEvForward::TPtr& ev) {
        TEvTabletResolver::TEvForward* msg = ev->Get();
        const ui64 tabletId = msg->TabletID;

        TEntry& entry = GetEntry(tabletId);
        CheckDelayedNodeProblem(entry);
        YDB_LOG_DEBUG("Processing forward request",
            {"tabletId", tabletId},
            {"entryState", TEntry::StateToString(entry.State)},
            {"leader", entry.KnownLeader},
            {"leaderProblemSuffix", (entry.CurrentLeaderProblem ? " (known problem)" : "")},
            {"followers", entry.KnownFollowers.size()},
            {"ev", msg->ToString()});

        switch (entry.State) {
            case TEntry::StNormal: {
                bool needUpdate = false;
                if (!SendForward(entry, ev, &needUpdate)) {
                    PushQueue(entry, ev);
                    needUpdate = true;
                }
                if (needUpdate || (entry.RefreshFollowersOnDemand && CanSelectFollower(msg->ResolveFlags))) {
                    entry.State = TEntry::StResolve;
                    entry.Wakeup.NotifyOne();
                }
                break;
            }
            case TEntry::StResolve: {
                // Try to handle requests even while resolving
                if (entry.CacheEpoch == 0 || !SendForward(entry, ev)) {
                    PushQueue(entry, ev);
                }
                break;
            }
            case TEntry::StRemove: {
                Y_ABORT("Unexpected StRemove state");
            }
        }
    }

    void Handle(TEvTabletResolver::TEvTabletProblem::TPtr& ev) {
        TEvTabletResolver::TEvTabletProblem* msg = ev->Get();
        const ui64 tabletId = msg->TabletID;

        // Note: avoid promoting tablet entry in the cache
        auto it = Tablets.find(tabletId);
        if (it == Tablets.end()) {
            YDB_LOG_DEBUG("Tablet not cached",
                {"tabletId", tabletId});
            return;
        }

        TEntry& entry = it->second;
        YDB_LOG_DEBUG("Processing tablet problem",
            {"tabletId", tabletId},
            {"actorId", msg->Actor},
            {"entryState", TEntry::StateToString(entry.State)});

        OnTabletProblem(entry, msg->Actor, msg->Reason);
    }

    void Handle(TEvTabletResolver::TEvNodeProblem::TPtr& ev) {
        TEvTabletResolver::TEvNodeProblem* msg = ev->Get();
        const ui32 nodeId = msg->NodeId;
        const ui64 problemEpoch = msg->CacheEpoch;

        ui64& maxProblemEpoch = NodeProblems[nodeId];
        if (maxProblemEpoch < problemEpoch) {
            YDB_LOG_DEBUG("Updated max problem epoch",
                {"nodeId", nodeId},
                {"maxProblemEpoch", problemEpoch});
            maxProblemEpoch = problemEpoch;
            LastNodeProblemsUpdateEpoch = ++LastCacheEpoch;
        } else {
            YDB_LOG_DEBUG("Ignored stale problem epoch",
                {"nodeId", nodeId},
                {"problemEpoch", problemEpoch},
                {"maxProblemEpoch", maxProblemEpoch});
        }
    }

    void Handle(TEvTablet::TEvPong::TPtr& ev) {
        auto* msg = ev->Get();
        const ui64 tabletId = msg->Record.GetTabletID();

        YDB_LOG_TRACE("Received pong",
            {"tabletId", tabletId},
            {"actorId", ev->Sender},
            {"cookie", ev->Cookie});

        auto it = Tablets.find(tabletId);
        if (it == Tablets.end()) {
            return;
        }

        TEntry& entry = it->second;
        if (ev->Sender != entry.KnownLeader || entry.CurrentLeaderProblemPermanent) {
            return;
        }

        if (ev->Cookie == 0 || ev->Cookie == entry.CacheEpoch) {
            // We have confirmed this tablet instance was alive in the current cache epoch
            // Note: older versions don't relay request cookie and it will always be zero
            entry.MarkLeaderAlive();
        }
    }

    void Handle(TEvInterconnect::TEvNodeConnected::TPtr& ev) {
        auto& session = InterconnectSessions[ev->Sender];

        auto it = EventStreams.find(ev->Cookie);
        if (it != EventStreams.end()) {
            session.EventStreams.PushBack(it->second);
            it->second->OnConnect();
        }
    }

    void Handle(TEvInterconnect::TEvNodeDisconnected::TPtr& ev) {
        auto itSession = InterconnectSessions.find(ev->Sender);
        if (itSession != InterconnectSessions.end()) {
            auto& session = itSession->second;
            while (!session.EventStreams.Empty()) {
                auto* stream = session.EventStreams.PopFront();
                stream->OnDisconnect();
            }
            InterconnectSessions.erase(itSession);
        }

        auto it = EventStreams.find(ev->Cookie);
        if (it != EventStreams.end() && !it->second->HadConnect()) {
            it->second->OnDisconnect();
        }
    }

    void HandleRoleProbe(IEventHandle::TPtr& ev) {
        const auto& record = ev->Get<TEvTabletPipe::TEvConnectResult>()->Record;
        if (const auto server = ActorIdFromProto(record.GetServerId())) {
            // Always release the server, including replies to an already cancelled watch.
            Send(server, new TEvTabletPipe::TEvPeerClosed(record.GetTabletId(), SelfId(), server));
            HandleStream(ev);
        }
    }

    void HandleStream(IEventHandle::TPtr& ev) {
        auto it = EventStreams.find(ev->Cookie);
        if (it != EventStreams.end()) {
            it->second->OnEvent(std::move(ev));
        }
    }

    void Handle(TEvInterconnect::TEvNodesInfo::TPtr& ev) {
        const TEvInterconnect::TEvNodesInfo* msg = ev->Get();
        bool distinct = false;
        for (const auto& nodeInfo : msg->Nodes) {
            if (nodeInfo.Location.GetDataCenterId() != msg->Nodes[0].Location.GetDataCenterId())
                distinct = true;
            NodeToDcMapping[nodeInfo.NodeId] = nodeInfo.Location.GetDataCenterId();
        }

        if (!distinct)
            NodeToDcMapping.clear();

        Schedule(TabletResolverRefreshNodesPeriod, new TEvPrivate::TEvRefreshNodes);
    }

    void Handle(TEvPrivate::TEvRefreshNodes::TPtr&) {
        RefreshNodes();
    }

    void RefreshNodes() {
        Send(GetNameserviceActorId(), new TEvInterconnect::TEvListNodes());
    }

    void OnEvictEntry(TEntry& entry) {
        entry.InCache = false;
        entry.RemoveIfUnused();
    }

public:
    static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
        return NKikimrServices::TActivity::TABLET_RESOLVER_ACTOR;
    }

    TTabletResolver(const TIntrusivePtr<TTabletResolverConfig>& config)
        : Config(config)
        , TabletCache(new NCache::T2QCacheConfig())
    {
        TabletCache.SetOverflowCallback([this](const NCache::ICache<ui64, TEntry*>& cache) {
            return cache.GetUsedSize() >= Config->TabletCacheLimit;
        });

        TabletCache.SetEvictionCallback([this](const ui64& key, TEntry*& value, ui64 size) {
            Y_UNUSED(key);
            Y_UNUSED(size);

            if (!value) {
                // Moved from, but not erased?
                return;
            }

            OnEvictEntry(*value);
        });
    }

    ~TTabletResolver() {
        TabletCache.SetEvictionCallback(&TTabletCache::DefaultEvictionCallback);
        TabletCache.SetOverflowCallback(&TTabletCache::DefaultOverflowCallback);
    }

    void Bootstrap() {
        RefreshNodes();
        Become(&TThis::StateWork);

        auto tablets = GetServiceCounters(AppData()->Counters, "tablets");

        SelectedLeaderLocal = tablets->GetCounter("TabletResolver/SelectedLeaderLocal", true);
        SelectedLeaderLocalDc = tablets->GetCounter("TabletResolver/SelectedLeaderLocalDc", true);
        SelectedLeaderOtherDc = tablets->GetCounter("TabletResolver/SelectedLeaderOtherDc", true);
        SelectedFollowerLocal = tablets->GetCounter("TabletResolver/SelectedFollowerLocal", true);
        SelectedFollowerLocalDc = tablets->GetCounter("TabletResolver/SelectedFollowerLocalDc", true);
        SelectedFollowerOtherDc = tablets->GetCounter("TabletResolver/SelectedFollowerOtherDc", true);
        SelectedNone = tablets->GetCounter("TabletResolver/SelectedNone", true);

        InFlyResolveCounter = tablets->GetCounter("TabletResolver/InFly");
    }

    STFUNC(StateWork) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvTabletResolver::TEvForward, Handle);
            hFunc(TEvTabletResolver::TEvTabletProblem, Handle);
            hFunc(TEvTabletResolver::TEvNodeProblem, Handle);
            hFunc(TEvTablet::TEvPong, Handle);
            fFunc(TEvTabletPipe::EvConnectResult, HandleRoleProbe);
            hFunc(TEvInterconnect::TEvNodeConnected, Handle);
            hFunc(TEvInterconnect::TEvNodeDisconnected, Handle);
            fFunc(TEvStateStorage::TEvInfo::EventType, HandleStream);
            fFunc(TEvTablet::TEvTabletStateUpdate::EventType, HandleStream);
            fFunc(TEvents::TEvUndelivered::EventType, HandleStream);
            hFunc(TEvInterconnect::TEvNodesInfo, Handle);
            hFunc(TEvPrivate::TEvRefreshNodes, Handle);
            default:
                YDB_LOG_WARN("Unexpected event",
                    {"eventType", Hex(ev->GetTypeRewrite())},
                    {"event", ev->ToString()});
                break;
        }
    }
};

IActor* CreateTabletResolver(const TIntrusivePtr<TTabletResolverConfig>& config) {
    return new TTabletResolver(config);
}

TActorId MakeTabletResolverID() {
    const char x[12] = "TabletProxy";
    return TActorId(0, TStringBuf(x, 12));
}

}
