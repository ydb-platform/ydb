#include "discovery.h"

#include <ydb/core/base/appdata.h>
#include <ydb/core/base/counters.h>
#include <ydb/core/base/path.h>
#include <ydb/core/base/feature_flags.h>
#include <ydb/core/base/statestorage.h>
#include <ydb/core/blobstorage/base/blobstorage_events.h>
#include <ydb/core/tx/scheme_cache/scheme_cache.h>
#include <ydb/public/api/protos/ydb_discovery.pb.h>

#include <ydb/library/actors/core/actor.h>
#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/core/hfunc.h>

#include <library/cpp/digest/md5/md5.h>

#include <util/generic/algorithm.h>
#include <util/generic/intrlist.h>
#include <util/generic/xrange.h>
#include <util/random/shuffle.h>

namespace NKikimr {

namespace NDiscovery {
    using TEndpointKey = std::pair<TString, ui32>;
    struct TEndpointState {
        int Index = -1;
        int Count = 0;
        float LoadFactor = 0;
        THashSet<TString> Locations;
        THashSet<TString> Services;
    };

    bool CheckServices(const TSet<TString> &req, const NKikimrStateStorage::TEndpointBoardEntry &entry) {
        if (req.empty())
            return true;

        for (const auto &x : entry.GetServices())
            if (req.count(x))
                return true;

        return false;
    }

    bool CheckEndpointId(const TString& endpointId, const NKikimrStateStorage::TEndpointBoardEntry &entry) {
        if (endpointId.empty() && !entry.HasEndpointId())
            return true;

        if (entry.HasEndpointId() && entry.GetEndpointId() == endpointId)
            return true;

        return false;
    }

    bool IsSafeLocationMarker(TStringBuf location) {
        const ui8* isrc = reinterpret_cast<const ui8*>(location.data());
        for (auto idx : xrange(location.size())) {
            if (isrc[idx] >= 0x80)
                return false;
        }
        return true;
    }

    void AddEndpoint(
            Ydb::Discovery::ListEndpointsResult& result,
            THashMap<TEndpointKey, TEndpointState>& states,
            const NKikimrStateStorage::TEndpointBoardEntry& entry) {
        Ydb::Discovery::EndpointInfo *xres;

        auto& state = states[TEndpointKey(entry.GetAddress(), entry.GetPort())];
        if (state.Index >= 0) {
            xres = result.mutable_endpoints(state.Index);
            ++state.Count;
            // FIXME: do we want a mean or a sum here?
            // xres->set_load_factor(xres->load_factor() + (entry.GetLoad() - xres->load_factor()) / state.Count);
            xres->set_load_factor(xres->load_factor() + entry.GetLoad());
        } else {
            state.Index = result.endpoints_size();
            state.Count = 1;
            xres = result.add_endpoints();
            xres->set_address(entry.GetAddress());
            xres->set_port(entry.GetPort());
            if (entry.GetSsl())
                xres->set_ssl(true);
            xres->set_load_factor(entry.GetLoad());
            xres->set_node_id(entry.GetNodeId());
            if (entry.AddressesV4Size()) {
                xres->mutable_ip_v4()->Reserve(entry.AddressesV4Size());
                for (const auto& addr : entry.GetAddressesV4()) {
                    xres->add_ip_v4(addr);
                }
            }
            if (entry.AddressesV6Size()) {
                xres->mutable_ip_v6()->Reserve(entry.AddressesV6Size());
                for (const auto& addr : entry.GetAddressesV6()) {
                    xres->add_ip_v6(addr);
                }
            }
            xres->set_ssl_target_name_override(entry.GetTargetNameOverride());
            xres->set_bridge_pile_name(entry.GetBridgePileName());
        }

        if (IsSafeLocationMarker(entry.GetDataCenter())) {
            if (state.Locations.insert(entry.GetDataCenter()).second) {
                if (xres->location().empty()) {
                    xres->set_location(entry.GetDataCenter());
                } else {
                    xres->set_location(xres->location() + "/" + entry.GetDataCenter());
                }
            }
        }

        for (auto &service : entry.GetServices()) {
            if (state.Services.insert(service).second) {
                xres->add_service(service);
            }
        }
    }

    void AddPileState(Ydb::Discovery::ListEndpointsResult& result, const TBridgeInfo::TPile& pile) {
        auto* pileInfo = result.add_pile_states();
        pileInfo->set_pile_name(pile.Name);
        if (pile.IsPrimary) {
            pileInfo->set_state(Ydb::Bridge::PileState::PRIMARY);
        } else if (pile.IsBeingPromoted) {
            pileInfo->set_state(Ydb::Bridge::PileState::PROMOTED);
        } else {
            switch (pile.State) {
                case NKikimrBridge::TClusterState::SYNCHRONIZED:
                    pileInfo->set_state(Ydb::Bridge::PileState::SYNCHRONIZED);
                    break;
                case NKikimrBridge::TClusterState::NOT_SYNCHRONIZED_1:
                case NKikimrBridge::TClusterState::NOT_SYNCHRONIZED_2:
                    pileInfo->set_state(Ydb::Bridge::PileState::NOT_SYNCHRONIZED);
                    break;
                case NKikimrBridge::TClusterState::DISCONNECTED:
                    pileInfo->set_state(Ydb::Bridge::PileState::DISCONNECTED);
                    break;
                case NKikimrBridge::TClusterState::SUSPENDED:
                    pileInfo->set_state(Ydb::Bridge::PileState::SUSPENDED);
                    break;
                case NKikimrBridge::TClusterState::HOT_STANDBY:
                    pileInfo->set_state(Ydb::Bridge::PileState::HOT_STANDBY);
                    break;
                case NKikimrBridge::TClusterState::INACTIVE:
                    pileInfo->set_state(Ydb::Bridge::PileState::INACTIVE);
                    break;
                case NKikimrBridge::TClusterState_EPileState_TClusterState_EPileState_INT_MIN_SENTINEL_DO_NOT_USE_:
                case NKikimrBridge::TClusterState_EPileState_TClusterState_EPileState_INT_MAX_SENTINEL_DO_NOT_USE_:
                    Y_ABORT("Unknown pile state");
            }
        }
    }

    TString SerializeResult(const Ydb::Discovery::ListEndpointsResult& result) {
        Ydb::Discovery::ListEndpointsResponse response;
        TString out;
        auto deferred = response.mutable_operation();
        deferred->set_ready(true);
        deferred->set_status(Ydb::StatusIds::SUCCESS);

        auto data = deferred->mutable_result();
        data->PackFrom(result);

        Y_PROTOBUF_SUPPRESS_NODISCARD response.SerializeToString(&out);
        return out;
    }

    void TCachedMessageData::UpdateEntries(TMap<TActorId, TEvStateStorage::TBoardInfoEntry>&& newInfoEntries) {
        for (auto& [actorId, info] : newInfoEntries) {
            if (info.Dropped) {
                InfoEntries.erase(actorId);
            } else {
                InfoEntries[actorId].Payload = std::move(info.Payload);
            }
        }
    }

    void TCachedMessageData::UpdateCache(const THolder<TEvInterconnect::TEvNodeInfo>& nameserviceResponse,
                                         const TBridgeInfo::TPtr& bridgeInfo,
                                         const TString& endpointId,
                                         const TSet<TString>& services, bool longPolling) {
        TStackVec<const TString*> entries;
        entries.reserve(InfoEntries.size());
        for (auto& xpair : InfoEntries) {
            entries.emplace_back(&xpair.second.Payload);
        }
        Shuffle(entries.begin(), entries.end());

        Ydb::Discovery::ListEndpointsResult cachedMessage;
        cachedMessage.mutable_endpoints()->Reserve(InfoEntries.size());
        cachedMessage.mutable_pile_states()->Reserve(BridgeInfo ? BridgeInfo->Piles.size() : 0);

        Ydb::Discovery::ListEndpointsResult cachedMessageSsl;
        cachedMessageSsl.mutable_endpoints()->Reserve(InfoEntries.size());
        cachedMessageSsl.mutable_pile_states()->Reserve(BridgeInfo ? BridgeInfo->Piles.size() : 0);

        THashMap<TEndpointKey, TEndpointState> states;
        THashMap<TEndpointKey, TEndpointState> statesSsl;

        NKikimrStateStorage::TEndpointBoardEntry entry;
        for (const TString *xpayload : entries) {
            Y_PROTOBUF_SUPPRESS_NODISCARD entry.ParseFromString(*xpayload);
            if (!CheckServices(services, entry)) {
                continue;
            }

            if (!CheckEndpointId(endpointId, entry)) {
                continue;
            }
            if (const auto implicitPileId = NBridge::GetImplicitPileId(bridgeInfo.get());
                    implicitPileId && entry.GetBridgePileName().empty()) {
                // single-pile cluster (converted from non-bridged one) may contain nodes without pile name
                entry.SetBridgePileName(bridgeInfo->GetPile(implicitPileId)->Name);
            }
            if (bridgeInfo) {
                const auto *pile = bridgeInfo->ResolvePile(entry.GetBridgePileName());
                if (pile && !NBridge::PileStateTraits(pile->State).RequiresConfigQuorum) {
                    // Match TGRpcServersManager: these piles don't accept client requests, even if their board
                    // publishers remain connected (as in HOT_STANDBY).
                    continue;
                }
            }
            if (entry.GetSsl()) {
                AddEndpoint(cachedMessageSsl, statesSsl, entry);
            } else {
                AddEndpoint(cachedMessage, states, entry);
            }
        }

        if (bridgeInfo) {
            for (const auto& pile : bridgeInfo->Piles) {
                if (pile.State == NKikimrBridge::TClusterState::INACTIVE) {
                    continue; // the pile is not part of the cluster, it has no endpoints for clients
                }
                AddPileState(cachedMessage, pile);
                AddPileState(cachedMessageSsl, pile);
            }
        }

        if (longPolling) {
            auto stamp = [](auto& result, const auto& states) {
                // Merged endpoints use the first shuffled publisher's node ID and IP addresses.
                if (AnyOf(states, [](const auto& endpoint) { return endpoint.second.Count > 1; })) {
                    return;
                }
                auto* endpoints = result.mutable_endpoints();
                Sort(endpoints->pointer_begin(), endpoints->pointer_end(), [](const auto* a, const auto* b) {
                    return a->address() == b->address() ? a->port() < b->port() : a->address() < b->address();
                });
                result.set_snapshot_hash(MD5::CalcRaw(result.SerializeAsString()));
                Shuffle(endpoints->pointer_begin(), endpoints->pointer_end());
            };
            stamp(cachedMessage, states);
            stamp(cachedMessageSsl, statesSsl);
        }
        LongPollingEnabled = longPolling;
        SnapshotHash = cachedMessage.snapshot_hash();
        SnapshotHashSsl = cachedMessageSsl.snapshot_hash();

        const auto &nodeInfo = nameserviceResponse->Node;
        if (nodeInfo && nodeInfo->Location.GetDataCenterId()) {
            const auto &location = nodeInfo->Location.GetDataCenterId();
            if (IsSafeLocationMarker(location)) {
                cachedMessage.set_self_location(location);
                cachedMessageSsl.set_self_location(location);
            }
        }

        CachedMessage = SerializeResult(cachedMessage);
        CachedMessageSsl = SerializeResult(cachedMessageSsl);
        BridgeInfo = bridgeInfo;
    }

    TEvDiscovery::TEvDiscoveryData* TCachedMessageData::ToEvent(bool returnSerializedMessage, bool allowEmpty) const {
        auto event = std::make_unique<TEvDiscovery::TEvDiscoveryData>();
        if (returnSerializedMessage && !CachedMessage.empty() && !CachedMessageSsl.empty()) {
            event->CachedMessage = CachedMessage;
            event->CachedMessageSsl = CachedMessageSsl;
        } else {
            event->InfoEntries = InfoEntries;
            event->BridgeInfo = BridgeInfo;
        }

        if (InfoEntries.empty() && !allowEmpty) {
            event->Status = TEvStateStorage::TEvBoardInfo::EStatus::Unknown;
        } else {
            event->Status = Status;
        }
        return event.release();
    }
}

bool IsDiscoveryLongPollingEnabled() {
    const auto& flags = AppData()->FeatureFlags;
    return flags.GetEnableDiscoveryLongPolling() && flags.GetEnableSubscriptionsInDiscovery();
}

struct NDiscovery::TDiscoveryPollStart {
    std::shared_ptr<const ui64> Generation;
};

namespace NDiscoveryPrivate {
    // The discoverer owns the token only while waiting on this lookup.
    using TPendingPoll = std::optional<std::weak_ptr<const NDiscovery::TDiscoveryPoll>>;

    struct TEvPrivate {
        enum EEv {
            EvRequest = EventSpaceBegin(TKikimrEvents::ES_PRIVATE),
            EvBeginPoll,
            EvEnd
        };

        struct TEvBeginPoll : TEventLocal<TEvBeginPoll, EvBeginPoll> {
            std::shared_ptr<NDiscovery::TDiscoveryPollStart> Start = std::make_shared<NDiscovery::TDiscoveryPollStart>();
        };

        struct TEvRequest: public TEventLocal<TEvRequest, EvRequest> {
            const TString Database;
            bool ReturnSerializedMessage = true;
            TPendingPoll Poll;
            std::shared_ptr<NDiscovery::TDiscoveryPollStart> Start;

            TEvRequest(const TString& db, bool returnSerializedMessage, TPendingPoll poll)
                : Database(db)
                , ReturnSerializedMessage(returnSerializedMessage)
                , Poll(std::move(poll))
            {
            }
        };
    };

    class TDiscoveryCache: public TActorBootstrapped<TDiscoveryCache> {
        THashMap<TString, std::shared_ptr<NDiscovery::TCachedMessageData>> CurrentCachedMessages;
        THashMap<TString, std::shared_ptr<NDiscovery::TCachedMessageData>> DirtyCachedMessages;

        THashMap<TString, std::shared_ptr<NDiscovery::TCachedMessageData>> OldCachedMessages; // when subscriptions are disabled
        THashMap<TString, std::shared_ptr<NDiscovery::TCachedMessageData>> CachedNotAvailable; // for subscriptions

        THolder<TEvInterconnect::TEvNodeInfo> NameserviceResponse;
        TBridgeInfo::TPtr BridgeInfo;

        struct TWaiter;
        struct TDatabasePolls {
            TIntrusiveList<TWaiter> Parked;
            ui64 LastReset = 0;
        };

        struct TWaiter : TIntrusiveListItem<TWaiter> {
            TActorId ActorId;
            ui64 Cookie;
            bool ReturnSerializedMessage;
            TPendingPoll Poll;
            bool PrefetchOnly;
            std::shared_ptr<TDatabasePolls> DatabasePolls;
            ui64 StartGeneration = 0;

            TWaiter(TEvPrivate::TEvRequest::TPtr& ev, TDiscoveryCache& cache)
                : ActorId(ev->Sender)
                , Cookie(ev->Cookie)
                , ReturnSerializedMessage(ev->Get()->ReturnSerializedMessage)
                , Poll(std::move(ev->Get()->Poll))
                , PrefetchOnly(ReturnSerializedMessage && Poll && !ev->Get()->Start)
            {
                const auto poll = Poll ? Poll->lock() : nullptr;
                if (ev->Get()->Start && poll && poll->DatabaseId) {
                    DatabasePolls = cache.GetDatabasePolls(poll->DatabaseId);
                    StartGeneration = *ev->Get()->Start->Generation;
                }
            }

            bool Cancelled() const { return Poll && Poll->expired(); }
        };

        struct TAwaitingRequest {
            TString Database;
            TWaiter Waiter;
        };

        THashMap<TPathId, std::shared_ptr<TDatabasePolls>> PollsByDatabase;
        std::shared_ptr<const ui64> Generation = std::make_shared<const ui64>(0);
        TVector<std::pair<ui64, std::weak_ptr<const ui64>>> ResolvingGenerations;
        THashMap<TString, TVector<TWaiter>> Requested;
        TVector<TAwaitingRequest> AwaitingRequests;

        TMaybe<TString> EndpointId;
        TMaybe<TActorId> NameserviceActorId;

        THashMap<ui64, TMonotonic> BoardLookupStartTime;
        ui64 LastCookie = 0;

        NMonitoring::TDynamicCounterPtr Counters;

        NMonitoring::THistogramPtr BoardLookupLatency;

        auto Request(const TString& database) {
            auto result = Requested.try_emplace(database);
            if (result.second) {
                auto mode = EBoardLookupMode::Second;
                if (AppData()->FeatureFlags.GetEnableSubscriptionsInDiscovery()) {
                    mode = EBoardLookupMode::Subscription;
                }
                auto cookie = ++LastCookie;
                BoardLookupStartTime[cookie] = TMonotonic::Now();
                YDB_LOG_DEBUG_COMP(NKikimrServices::DISCOVERY_CACHE, "Lookup",
                    {"path", database},
                    {"cookie", cookie});
                Register(CreateBoardLookupActor(database, SelfId(), mode, {}, cookie));
            }

            return result.first;
        }

        void Request(const TString& database, TWaiter&& waiter) {
            auto it = Request(database);
            if (!waiter.PrefetchOnly) {
                it->second.push_back(std::move(waiter));
            }
        }

        bool LongPolling() const {
            return EndpointId.GetOrElse({}).empty() && IsDiscoveryLongPollingEnabled();
        }

        std::shared_ptr<TDatabasePolls> GetDatabasePolls(TPathId id) {
            auto& polls = PollsByDatabase[id];
            if (!polls) {
                polls = std::make_shared<TDatabasePolls>();
            }
            return polls;
        }

        void Handle(TEvPrivate::TEvBeginPoll::TPtr& ev) {
            ev->Get()->Start->Generation = Generation;
        }

        void PruneDatabasePolls() {
            EraseIf(ResolvingGenerations, [](const auto& entry) { return entry.second.expired(); });
            const auto oldest = ResolvingGenerations.empty() ? *Generation : ResolvingGenerations.front().first;
            EraseNodesIf(PollsByDatabase, [&](const auto& entry) {
                return entry.second.use_count() == 1 && entry.second->LastReset <= oldest;
            });
        }

        void AbortPoll(TWaiter& waiter) {
            waiter.Poll->reset();
            Send(waiter.ActorId, new TEvDiscovery::TEvError(TEvDiscovery::TEvError::REDISCOVERY_REQUESTED,
                "Repeat ListEndpoints at the configured discovery address without a snapshot hash."), 0, waiter.Cookie);
        }

        void ReplyOrPark(TWaiter& waiter, const NDiscovery::TCachedMessageData& data) {
            waiter.Unlink();
            if (waiter.Poll) {
                const auto poll = waiter.Poll->lock();
                if (!poll) {
                    return;
                }
                if (waiter.DatabasePolls && data.Status == TEvStateStorage::TEvBoardInfo::EStatus::Ok
                        && poll->SnapshotHash == (poll->Ssl ? data.SnapshotHashSsl : data.SnapshotHash)) {
                    if (waiter.StartGeneration < waiter.DatabasePolls->LastReset) {
                        AbortPoll(waiter);
                    } else {
                        waiter.DatabasePolls->Parked.PushBack(&waiter);
                    }
                    return;
                }
            }
            Send(waiter.ActorId, data.ToEvent(waiter.ReturnSerializedMessage, waiter.Poll.has_value()), 0, waiter.Cookie);
        }

        void NotifyWaiters(const TString& path, const NDiscovery::TCachedMessageData& data) {
            if (auto it = Requested.find(path); it != Requested.end()) {
                for (auto& waiter : it->second) {
                    ReplyOrPark(waiter, data);
                }
                EraseIf(it->second, [](const TWaiter& waiter) { return waiter.Empty(); });
                if (it->second.empty()) {
                    Requested.erase(it);
                }
            }
        }

        void Handle(TEvDiscovery::TEvTriggerRediscovery::TPtr& ev) {
            if (Generation.use_count() > 1) {
                ResolvingGenerations.emplace_back(*Generation, Generation);
            }
            Generation = std::make_shared<const ui64>(*Generation + 1);
            auto group = GetDatabasePolls(ev->Get()->DatabaseId);
            group->LastReset = *Generation;
            while (!group->Parked.Empty()) {
                auto* waiter = group->Parked.PopFront();
                if (!waiter->Cancelled()) {
                    AbortPoll(*waiter);
                }
            }
            Send(ev->Sender, new TEvDiscovery::TEvRediscoveryComplete(), 0, ev->Cookie);
        }

        void Handle(TEvInterconnect::TEvNodeInfo::TPtr &ev) {
            NameserviceResponse.Reset(ev->Release().Release());
            TryFinishInitialization();
        }

        void Handle(TEvStateStorage::TEvBoardInfoUpdate::TPtr ev) {
            YDB_LOG_TRACE_COMP(NKikimrServices::DISCOVERY_CACHE, "Handle",
                {"ev", ev->Get()->ToString()});
            if (!AppData()->FeatureFlags.GetEnableSubscriptionsInDiscovery()) {
                return;
            }
            THolder<TEvStateStorage::TEvBoardInfoUpdate> msg = ev->Release();
            const auto& path = msg->Path;

            if (msg->Status != TEvStateStorage::TEvBoardInfo::EStatus::Ok) {
                if (auto* current = CurrentCachedMessages.FindPtr(path)) {
                    (*current)->Status = msg->Status;
                    NotifyWaiters(path, **current);
                }
                DirtyCachedMessages.erase(path);
                CurrentCachedMessages.erase(path);
                return;
            }

            auto& currentCachedMessage = CurrentCachedMessages[path];
            Y_ABORT_UNLESS(currentCachedMessage);

            if (!msg->Updates.empty()) {
                currentCachedMessage->UpdateEntries(std::move(msg->Updates));
                DirtyCachedMessages[path] = currentCachedMessage;
            }
        }

        void Handle(TEvStateStorage::TEvBoardInfo::TPtr ev) {
            YDB_LOG_TRACE_COMP(NKikimrServices::DISCOVERY_CACHE, "Handle",
                {"ev", ev->Get()->ToString()});

            THolder<TEvStateStorage::TEvBoardInfo> msg = ev->Release();

            if (auto it = BoardLookupStartTime.find(ev->Cookie); it != BoardLookupStartTime.end()) {
                auto duration = TMonotonic::Now() - it->second;
                BoardLookupStartTime.erase(it);

                BoardLookupLatency->Collect(duration.MicroSeconds());
            }

            const auto& path = msg->Path;

            Y_ABORT_UNLESS(NameserviceResponse);
            Y_ABORT_UNLESS(!IsBridgeMode(ActorContext()) || BridgeInfo);

            auto newCachedData = std::make_shared<NDiscovery::TCachedMessageData>(
                NDiscovery::TCachedMessageData(std::move(msg->InfoEntries), NameserviceResponse, BridgeInfo,
                EndpointId.GetOrElse({}), {}, msg->Status, LongPolling())
            );

            DirtyCachedMessages.erase(path);

            if (AppData()->FeatureFlags.GetEnableSubscriptionsInDiscovery()) {
                if (msg->Status != TEvStateStorage::TEvBoardInfo::EStatus::Ok) {
                    CurrentCachedMessages.erase(path);
                    CachedNotAvailable[path] = newCachedData;
                } else {
                    CurrentCachedMessages[path] = newCachedData;
                }
            } else {
                CurrentCachedMessages[path] = newCachedData;
                OldCachedMessages.erase(path);
            }

            NotifyWaiters(path, *newCachedData);
        }

        void Wakeup() {
            auto enableSubscriptions = AppData()->FeatureFlags.GetEnableSubscriptionsInDiscovery();

            const bool longPolling = LongPolling();
            EraseNodesIf(Requested, [&](auto& entry) {
                auto& [path, waiters] = entry;
                EraseIf(waiters, [](const TWaiter& waiter) { return waiter.Cancelled(); });
                auto* data = CurrentCachedMessages.FindPtr(path);
                if (data && (!longPolling || (*data)->BridgeInfo != BridgeInfo)) {
                    DirtyCachedMessages[path] = *data;
                }
                return data && waiters.empty(); // A cold path still has a board lookup in flight.
            });
            if (enableSubscriptions) {
                CachedNotAvailable.clear();
            } else {
                OldCachedMessages.swap(CurrentCachedMessages);
                CurrentCachedMessages.clear();
            }

            Y_ABORT_UNLESS(NameserviceResponse);
            Y_ABORT_UNLESS(!IsBridgeMode(ActorContext()) || BridgeInfo);

            for (auto& [path, cachedData] : DirtyCachedMessages) {
                cachedData->UpdateCache(NameserviceResponse, BridgeInfo, EndpointId.GetOrElse({}), {}, longPolling);
                NotifyWaiters(path, *cachedData);
            }

            DirtyCachedMessages.clear();
            PruneDatabasePolls();

            Schedule(TDuration::Seconds(1), new TEvents::TEvWakeup());
        }

        void HandleOnInitialization(TEvPrivate::TEvRequest::TPtr& ev) {
            YDB_LOG_TRACE_COMP(NKikimrServices::DISCOVERY_CACHE, "Handle on initialization",
                {"ev", ev->Get()->ToString()});

            const auto* msg = ev->Get();

            AwaitingRequests.push_back(TAwaitingRequest{msg->Database, TWaiter(ev, *this)});
        }

        void HandleOnWork(TEvPrivate::TEvRequest::TPtr& ev) {
            YDB_LOG_TRACE_COMP(NKikimrServices::DISCOVERY_CACHE, "Handle on work",
                {"ev", ev->Get()->ToString()});

            const auto* msg = ev->Get();

            auto enableSubscriptions = AppData()->FeatureFlags.GetEnableSubscriptionsInDiscovery();

            TWaiter waiter(ev, *this);
            if (waiter.Cancelled()) {
                return;
            }
            const auto* cachedData = CurrentCachedMessages.FindPtr(msg->Database);
            if (cachedData == nullptr) {
                if (enableSubscriptions) {
                    cachedData = CachedNotAvailable.FindPtr(msg->Database);
                    if (cachedData == nullptr) {
                        Request(msg->Database, std::move(waiter));
                        return;
                    }
                } else {
                    cachedData = OldCachedMessages.FindPtr(msg->Database);
                    if (cachedData == nullptr) {
                        Request(msg->Database, std::move(waiter));
                        return;
                    }
                    Request(msg->Database);
                }
            }

            if (waiter.PrefetchOnly) {
                return;
            }
            const bool longPolling = LongPolling();
            if ((*cachedData)->BridgeInfo != BridgeInfo || (*cachedData)->LongPollingEnabled != longPolling) {
                // A pile can stop serving requests without changing its endpoint-board entries.
                (*cachedData)->UpdateCache(NameserviceResponse, BridgeInfo, EndpointId.GetOrElse({}), {}, longPolling);
                if (CurrentCachedMessages.contains(msg->Database)) {
                    NotifyWaiters(msg->Database, **cachedData);
                }
            }
            ReplyOrPark(waiter, **cachedData);
            if (!waiter.Empty()) {
                Requested[msg->Database].push_back(std::move(waiter));
            }
        }

        void HandleOnInitialization(TEvNodeWardenStorageConfig::TPtr& ev) {
            YDB_LOG_TRACE_COMP(NKikimrServices::DISCOVERY_CACHE, "Handle on initialization",
                {"ev", ev->Get()->ToString()});
            BridgeInfo = ev->Get()->BridgeInfo;
            TryFinishInitialization();
        }

        void HandleOnWork(TEvNodeWardenStorageConfig::TPtr& ev) {
            YDB_LOG_TRACE_COMP(NKikimrServices::DISCOVERY_CACHE, "Handle on work",
                {"ev", ev->Get()->ToString()});
            BridgeInfo = ev->Get()->BridgeInfo;
        }

    public:
        TDiscoveryCache(const TString& endpointId, const TMaybe<TActorId>& nameserviceActorId)
            : EndpointId(endpointId)
            , NameserviceActorId(nameserviceActorId)
        {
        }
        static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
            return NKikimrServices::TActivity::DISCOVERY_CACHE_ACTOR;
        }

        void Bootstrap(const TActorContext& ctx) {
            Send(NameserviceActorId.GetOrElse(GetNameserviceActorId()), new TEvInterconnect::TEvGetNode(SelfId().NodeId()));
            if (IsBridgeMode(ctx)) {
                const TActorId wardenId = MakeBlobStorageNodeWardenID(SelfId().NodeId());
                Send(wardenId, new TEvNodeWardenQueryStorageConfig(true));
            }

            Counters = GetServiceCounters(AppData()->Counters, "grpc")->GetSubgroup("subsystem", "discovery");

            BoardLookupLatency = Counters->GetNamedHistogram("sensor", "BoardLookupLatency_us",
                NMonitoring::ExponentialHistogram(20, 2, 1));

            Become(&TThis::Initializing);
            Schedule(TDuration::Seconds(1), new TEvents::TEvWakeup());
        }

        void WakeupOnInitialization() {
            EraseIf(AwaitingRequests, [](const auto& request) { return request.Waiter.Cancelled(); });
            PruneDatabasePolls();
            Schedule(TDuration::Seconds(1), new TEvents::TEvWakeup());
        }

        void TryFinishInitialization() {
            if (!NameserviceResponse || (IsBridgeMode(ActorContext()) && !BridgeInfo)) {
                return;
            }

            YDB_LOG_DEBUG_COMP(NKikimrServices::DISCOVERY_CACHE, "Finish initialization",
                {"awaitingRequests", AwaitingRequests.size()});

            Become(&TThis::StateWork);

            for (auto& request : AwaitingRequests) {
                if (!request.Waiter.Cancelled()) {
                    Request(request.Database, std::move(request.Waiter));
                }
            }
            AwaitingRequests.clear();
        }

        STATEFN(Initializing) {
            switch (ev->GetTypeRewrite()) {
                sFunc(TEvents::TEvWakeup, WakeupOnInitialization);
                hFunc(TEvPrivate::TEvRequest, HandleOnInitialization);
                hFunc(TEvPrivate::TEvBeginPoll, Handle);
                hFunc(TEvDiscovery::TEvTriggerRediscovery, Handle);
                hFunc(TEvInterconnect::TEvNodeInfo, Handle);
                hFunc(TEvNodeWardenStorageConfig, HandleOnInitialization);
                sFunc(TEvents::TEvPoison, PassAway);
            }
        }

        STATEFN(StateWork) {
            switch (ev->GetTypeRewrite()) {
                hFunc(TEvPrivate::TEvRequest, HandleOnWork);
                hFunc(TEvPrivate::TEvBeginPoll, Handle);
                hFunc(TEvDiscovery::TEvTriggerRediscovery, Handle);
                hFunc(TEvStateStorage::TEvBoardInfo, Handle);
                hFunc(TEvStateStorage::TEvBoardInfoUpdate, Handle);
                hFunc(TEvNodeWardenStorageConfig, HandleOnWork);
                sFunc(TEvents::TEvWakeup, Wakeup);
                sFunc(TEvents::TEvPoison, PassAway);
            }
        }
    };
}

std::shared_ptr<NDiscovery::TDiscoveryPollStart> NDiscovery::BeginDiscoveryPoll(const TActorId& cacheId) {
    auto ev = std::make_unique<NDiscoveryPrivate::TEvPrivate::TEvBeginPoll>();
    auto start = ev->Start;
    TActivationContext::Send(cacheId, std::move(ev));
    return start;
}

class TDiscoverer: public TActorBootstrapped<TDiscoverer> {
    TLookupPathFunc MakeLookupPath;
    const TString Database;
    const bool ReturnSerializedMessage;
    const TActorId ReplyTo;
    const TActorId CacheId;
    NDiscovery::TDiscoveryPoll Poll;
    std::shared_ptr<const NDiscovery::TDiscoveryPoll> ActivePoll;

    THolder<TEvDiscovery::TEvDiscoveryData> LookupResponse;
    THolder<TEvTxProxySchemeCache::TEvNavigateKeySetResult> SchemeCacheResponse;

    bool ResolveResources = false;
    ui64 LookupCookie = 0;

    bool IsLongPoll() const {
        return ReturnSerializedMessage && !Poll.SnapshotHash.empty();
    }

    void Reply(IEventBase* ev) {
        Send(ReplyTo, ev);
        PassAway();
    }

public:
    static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
        return NKikimrServices::TActivity::DISCOVERY_ACTOR;
    }

    explicit TDiscoverer(
            TLookupPathFunc f, const TString& database,
            bool returnSerializedMessage,
            const TActorId& replyTo, const TActorId& cacheId, NDiscovery::TDiscoveryPoll poll)
        : MakeLookupPath(f)
        , Database(database)
        , ReturnSerializedMessage(returnSerializedMessage)
        , ReplyTo(replyTo)
        , CacheId(cacheId)
        , Poll(std::move(poll))
    {
    }

    void Bootstrap() {
        if (IsLongPoll() && !Poll.Start) {
            Poll.Start = NDiscovery::BeginDiscoveryPoll(CacheId);
        }
        Lookup(Database);
        Navigate(Database);

        Become(&TThis::StateWork);
    }

    STATEFN(StateWork) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvDiscovery::TEvDiscoveryData, Handle);
            hFunc(TEvDiscovery::TEvError, Handle);
            hFunc(TEvTxProxySchemeCache::TEvNavigateKeySetResult, Handle);
            sFunc(TEvents::TEvPoison, PassAway);
        }
    }

    void Handle(TEvDiscovery::TEvError::TPtr& ev) {
        if (ev->Cookie == LookupCookie) {
            Reply(ev->Release().Release());
        }
    }

    void Handle(TEvDiscovery::TEvDiscoveryData::TPtr& ev) {
        YDB_LOG_TRACE_COMP(NKikimrServices::DISCOVERY, "Handle",
            {"ev", ev->ToString()},
            {"cookie", ev->Cookie});

        if (ev->Cookie != LookupCookie) {
            YDB_LOG_DEBUG_COMP(NKikimrServices::DISCOVERY, "Stale lookup response",
                {"got", ev->Cookie},
                {"expected", LookupCookie});
            return;
        }

        ActivePoll.reset();
        LookupResponse.Reset(ev->Release().Release());

        MaybeReply();
    }

    void Handle(TEvTxProxySchemeCache::TEvNavigateKeySetResult::TPtr& ev) {
        SchemeCacheResponse.Reset(ev->Release().Release());

        const auto* response = SchemeCacheResponse.Get()->Request.Get();

        Y_ABORT_UNLESS(response->ResultSet.size() == 1);
        const auto& entry = response->ResultSet.front();

        YDB_LOG_TRACE_COMP(NKikimrServices::DISCOVERY, "Handle",
            {"ev", SchemeCacheResponse->ToString()},
            {"entry", entry.ToString()});

        if (response->ErrorCount > 0) {
            switch (entry.Status) {
            case NSchemeCache::TSchemeCacheNavigate::EStatus::PathErrorUnknown:
            case NSchemeCache::TSchemeCacheNavigate::EStatus::RootUnknown:
                return Reply(new TEvDiscovery::TEvError(TEvDiscovery::TEvError::DATABASE_NOT_EXIST,
                    "Requested database does not exist"));
            default:
                YDB_LOG_DEBUG_COMP(NKikimrServices::DISCOVERY, "Unexpected status",
                    {"entry", entry.ToString()});
                return Reply(new TEvDiscovery::TEvError(TEvDiscovery::TEvError::RESOLVE_ERROR,
                    "Database resolve failed with no certain result"));
            }
        }

        if (!entry.DomainInfo) {
            YDB_LOG_DEBUG_COMP(NKikimrServices::DISCOVERY, "Empty domain info",
                {"entry", entry.ToString()});
            return Reply(new TEvDiscovery::TEvError(TEvDiscovery::TEvError::RESOLVE_ERROR,
                "Database resolve failed with no certain result"));
        }

        const auto isDomain = entry.Path.size() == 1;
        const auto isSubDomain = entry.Kind == NSchemeCache::TSchemeCacheNavigate::KindSubdomain
            || entry.Kind == NSchemeCache::TSchemeCacheNavigate::KindExtSubdomain;

        if (!isDomain && !isSubDomain) {
            YDB_LOG_WARN_COMP(NKikimrServices::DISCOVERY, "Path is not database",
                {"path", CanonizePath(Database)});
            return Reply(new TEvDiscovery::TEvError(TEvDiscovery::TEvError::ACCESS_DENIED,
                "Requested path is not database name"));
        }

        auto info = entry.DomainInfo;
        if (IsLongPoll() && !ResolveResources) {
            Poll.DatabaseId = info->DomainKey;
        }
        if (NeedResolveResources(info)) {
            YDB_LOG_DEBUG_COMP(NKikimrServices::DISCOVERY, "Resolve resources domain",
                {"domainKey", info->DomainKey},
                {"resourcesDomainKey", info->ResourcesDomainKey});

            Navigate(info->ResourcesDomainKey);
            ResolveResources = true;
        } else if (ResolveResources || IsLongPoll()) {
            Lookup(CanonizePath(entry.Path));
        }

        MaybeReply();
    }

    static bool NeedResolveResources(TIntrusivePtr<NSchemeCache::TDomainInfo> domainInfo) {
        if (!domainInfo->IsServerless()) {
            return false;
        }

        if (domainInfo->ServerlessComputeResourcesMode.Empty()) {
            return true;
        }

        switch (*domainInfo->ServerlessComputeResourcesMode) {
            case NKikimrSubDomains::EServerlessComputeResourcesModeExclusive:
                return false;
            case NKikimrSubDomains::EServerlessComputeResourcesModeShared:
                return true;
            default:
                return true;
        }
    }

    void MaybeReply() {
        if (!LookupResponse || !SchemeCacheResponse) {
            return;
        }

        if (LookupResponse->Status != TEvStateStorage::TEvBoardInfo::EStatus::Ok) {
            YDB_LOG_DEBUG_COMP(NKikimrServices::DISCOVERY, "Lookup error",
                {"status", ui64(LookupResponse->Status)});
            return Reply(new TEvDiscovery::TEvError(TEvDiscovery::TEvError::RESOLVE_ERROR,
                "Database nodes resolve failed with no certain result"));
        }

        Reply(LookupResponse.Release());
    }

    void Lookup(const TString& db) {
        YDB_LOG_TRACE_COMP(NKikimrServices::DISCOVERY, "Lookup",
            {"path", db});

        const auto path = NKikimr::SplitPath(db);
        const auto domainName = path ? path[0] : TString();
        auto* domainInfo = AppData()->DomainsInfo->GetDomainByName(domainName);
        if (!domainInfo) {
            return Reply(new TEvDiscovery::TEvError(TEvDiscovery::TEvError::DATABASE_NOT_EXIST,
                "Database " + domainName + " does not exist"));
        }

        TString database;
        for (const auto& token : path) {
            if (token.size() > 4100) {
                return Reply(new TEvDiscovery::TEvError(TEvDiscovery::TEvError::KEY_PARSE_ERROR,
                    "Requested database name too long"));
            }

            database.append("/").append(token);
        }

        const auto reqPath = MakeLookupPath(database);

        NDiscoveryPrivate::TPendingPoll pending;
        auto start = IsLongPoll() && SchemeCacheResponse ? std::move(Poll.Start) : nullptr;
        if (!Poll.SnapshotHash.empty()) {
            ActivePoll = std::make_shared<const NDiscovery::TDiscoveryPoll>(Poll);
            pending = ActivePoll;
        }
        auto request = MakeHolder<NDiscoveryPrivate::TEvPrivate::TEvRequest>(reqPath, ReturnSerializedMessage, std::move(pending));
        request->Start = std::move(start);
        Send(CacheId, request.Release(), 0, ++LookupCookie);
        LookupResponse.Reset();
    }

    static void FillNavigateKey(const TString& path, NSchemeCache::TSchemeCacheNavigate::TEntry& entry) {
        entry.Path = NKikimr::SplitPath(path);
        entry.RequestType = NSchemeCache::TSchemeCacheNavigate::TEntry::ERequestType::ByPath;
    }

    static void FillNavigateKey(const TPathId& pathId, NSchemeCache::TSchemeCacheNavigate::TEntry& entry) {
        entry.TableId = TTableId(pathId.OwnerId, pathId.LocalPathId);
        entry.RequestType = NSchemeCache::TSchemeCacheNavigate::TEntry::ERequestType::ByTableId;
    }

    template <typename T>
    void Navigate(const T& id) {
        YDB_LOG_TRACE_COMP(NKikimrServices::DISCOVERY, "Navigate",
            {"path", id});

        auto request = MakeHolder<NSchemeCache::TSchemeCacheNavigate>();
        request->DatabaseName = AppData()->DomainsInfo->GetDomain()->Name;

        auto& entry = request->ResultSet.emplace_back();
        entry.Operation = NSchemeCache::TSchemeCacheNavigate::OpPath;
        entry.RedirectRequired = false;
        FillNavigateKey(id, entry);

        Send(MakeSchemeCacheID(), new TEvTxProxySchemeCache::TEvNavigateKeySet(request.Release()));
        SchemeCacheResponse.Reset();
    }
};

IActor* CreateDiscoverer(
        TLookupPathFunc f,
        const TString& database,
        bool returnSerializedMessage,
        const TActorId& replyTo,
        const TActorId& cacheId, NDiscovery::TDiscoveryPoll poll) {
    return new TDiscoverer(f, database, returnSerializedMessage, replyTo, cacheId, std::move(poll));
}

IActor* CreateDiscoveryCache(const TString& endpointId, const TMaybe<TActorId>& nameserviceActorId) {
    return new NDiscoveryPrivate::TDiscoveryCache(endpointId, nameserviceActorId);
}

}
