#include "discovery.h"

#include <ydb/core/base/appdata.h>
#include <ydb/core/base/counters.h>
#include <ydb/core/base/feature_flags.h>
#include <ydb/core/base/path.h>
#include <ydb/core/base/statestorage.h>
#include <ydb/core/blobstorage/base/blobstorage_events.h>
#include <ydb/core/tx/scheme_cache/scheme_cache.h>
#include <ydb/public/api/protos/ydb_discovery.pb.h>

#include <ydb/library/actors/core/actor.h>
#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/core/hfunc.h>

#include <library/cpp/digest/md5/md5.h>

#include <util/generic/algorithm.h>
#include <util/random/shuffle.h>

namespace NKikimr {

namespace NDiscovery {
    struct TFilteredSnapshot {
        std::tuple<TString, TSet<TString>> Filter;
        TCachedMessageData Data;
    };

    using TBoardEntry = NKikimrStateStorage::TEndpointBoardEntry;

    bool IsSafeLocationMarker(TStringBuf location) {
        return AllOf(location, [](unsigned char c) { return c < 0x80; });
    }

    struct TEndpointGroup {
        Ydb::Discovery::EndpointInfo* Endpoint = nullptr;
        const TString* FirstPayload = nullptr;
        THashSet<TString> Locations;
        THashSet<TString> Services;

        void Add(const TBoardEntry& entry, const TString& payload) {
            if (!FirstPayload) {
                FirstPayload = &payload;
                Endpoint->set_address(entry.GetAddress());
                Endpoint->set_port(entry.GetPort());
                Endpoint->set_ssl(entry.GetSsl());
                Endpoint->set_node_id(entry.GetNodeId());
                Endpoint->set_load_factor(entry.GetLoad());
                *Endpoint->mutable_ip_v4() = entry.GetAddressesV4();
                *Endpoint->mutable_ip_v6() = entry.GetAddressesV6();
                Endpoint->set_ssl_target_name_override(entry.GetTargetNameOverride());
                Endpoint->set_bridge_pile_name(entry.GetBridgePileName());
            } else {
                Endpoint->set_load_factor(Endpoint->load_factor() + entry.GetLoad());
            }
            const auto& location = entry.GetDataCenter();
            if (IsSafeLocationMarker(location) && Locations.insert(location).second) {
                Endpoint->set_location(Endpoint->location().empty() ? location : Endpoint->location() + "/" + location);
            }
            for (const auto& service : entry.GetServices()) {
                if (Services.insert(service).second) {
                    Endpoint->add_service(service);
                }
            }
        }
    };

    void NormalizeEndpoint(Ydb::Discovery::EndpointInfo& endpoint) {
        Sort(*endpoint.mutable_service());
        Sort(*endpoint.mutable_ip_v4());
        Sort(*endpoint.mutable_ip_v6());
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
        auto* op = response.mutable_operation();
        op->set_ready(true);
        op->set_status(Ydb::StatusIds::SUCCESS);
        op->mutable_result()->PackFrom(result);
        return response.SerializeAsString();
    }

    bool TCachedMessageData::UpdateEntries(TMap<TActorId, TEvStateStorage::TBoardInfoEntry>&& newInfoEntries) {
        bool changed = false;
        for (auto& [actorId, info] : newInfoEntries) {
            if (info.Dropped) {
                changed |= InfoEntries.erase(actorId) != 0;
            } else {
                auto [it, added] = InfoEntries.try_emplace(actorId);
                changed |= added || it->second.Payload != info.Payload;
                it->second.Payload = std::move(info.Payload);
            }
        }
        return changed;
    }

    void TCachedMessageData::UpdateCache(const TMap<TActorId, TEvStateStorage::TBoardInfoEntry>& infoEntries,
                                         const THolder<TEvInterconnect::TEvNodeInfo>& nameserviceResponse,
                                         const TBridgeInfo::TPtr& bridgeInfo,
                                         const TString& endpointId,
                                         const TSet<TString>& services, bool longPolling) {
        FilteredView.reset();
        TStackVec<const TString*> entries;
        entries.reserve(infoEntries.size());
        for (const auto& xpair : infoEntries) {
            entries.emplace_back(&xpair.second.Payload);
        }
        if (!longPolling) {
            Shuffle(entries.begin(), entries.end());
        }

        Ydb::Discovery::ListEndpointsResult results[2]; // plain and TLS
        THashMap<std::pair<TString, ui32>, TEndpointGroup> groups[2];
        THashMap<TEndpointGroup*, TVector<std::pair<TString, const TString*>>> duplicates;
        TBoardEntry entry;
        const auto implicitPileId = NBridge::GetImplicitPileId(bridgeInfo.get());
        auto parse = [&](const TString& payload) {
            Y_PROTOBUF_SUPPRESS_NODISCARD entry.ParseFromString(payload);
            if (implicitPileId && entry.GetBridgePileName().empty()) {
                entry.SetBridgePileName(bridgeInfo->GetPile(implicitPileId)->Name);
            }
        };
        for (const auto* payload : entries) {
            parse(*payload);
            if (entry.GetEndpointId() != endpointId || (!services.empty() &&
                    !AnyOf(entry.GetServices(), [&](const auto& service) { return services.contains(service); }))) {
                continue;
            }
            if (bridgeInfo) {
                const auto *pile = bridgeInfo->ResolvePile(entry.GetBridgePileName());
                if (pile && !NBridge::PileStateTraits(pile->State).RequiresConfigQuorum) {
                    // Match TGRpcServersManager: these piles don't accept client requests, even if their board
                    // publishers remain connected (as in HOT_STANDBY).
                    continue;
                }
            }
            auto& group = groups[entry.GetSsl()][std::pair{entry.GetAddress(), entry.GetPort()}];
            if (!group.Endpoint) {
                group.Endpoint = results[entry.GetSsl()].add_endpoints();
            } else if (longPolling) {
                // Duplicate publishers take some fields from the first record. Order them by
                // the public singleton they produce, ignoring invisible board fields.
                auto& publishers = duplicates[&group];
                if (publishers.empty()) {
                    NormalizeEndpoint(*group.Endpoint);
                    publishers.emplace_back(group.Endpoint->SerializeAsString(), group.FirstPayload);
                }
                Ydb::Discovery::EndpointInfo singleton;
                TEndpointGroup projection{.Endpoint = &singleton};
                projection.Add(entry, *payload);
                NormalizeEndpoint(singleton);
                publishers.emplace_back(singleton.SerializeAsString(), payload);
                continue;
            }
            group.Add(entry, *payload);
        }
        for (auto& [group, publishers] : duplicates) {
            SortBy(publishers, [](const auto& publisher) -> const auto& { return publisher.first; });
            group->Endpoint->Clear();
            TEndpointGroup merged{.Endpoint = group->Endpoint};
            for (const auto& [_, payload] : publishers) {
                parse(*payload);
                merged.Add(entry, *payload);
            }
        }

        const auto& node = nameserviceResponse->Node;
        const auto location = node ? node->Location.GetDataCenterId() : TString{};
        for (bool ssl : {false, true}) {
            auto& result = results[ssl];
            if (bridgeInfo) {
                for (const auto& pile : bridgeInfo->Piles) {
                    if (pile.State != NKikimrBridge::TClusterState::INACTIVE) {
                        AddPileState(result, pile);
                    }
                }
            }
            if (longPolling) {
                auto* endpoints = result.mutable_endpoints();
                Sort(*endpoints, [](const auto& a, const auto& b) {
                    return a.address() == b.address() ? a.port() < b.port() : a.address() < b.address();
                });
                for (auto& ep : *endpoints) {
                    NormalizeEndpoint(ep);
                }
                SortBy(*result.mutable_pile_states(), [](const auto& pile) -> const auto& { return pile.pile_name(); });
                auto& hash = ssl ? SnapshotHashSsl : SnapshotHash;
                hash = MD5::CalcRaw(result.SerializeAsString());
                result.set_snapshot_hash(hash);
                Shuffle(endpoints->pointer_begin(), endpoints->pointer_end());
            }
            // The serving node's location is local to this response and is excluded from the hash.
            if (IsSafeLocationMarker(location)) {
                result.set_self_location(location);
            }
            (ssl ? CachedMessageSsl : CachedMessage) = SerializeResult(result);
        }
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

namespace NDiscoveryPrivate {
    struct TEvPrivate {
        enum EEv {
            EvRequest = EventSpaceBegin(TKikimrEvents::ES_PRIVATE),
            EvEnd
        };

        struct TEvRequest: public TEventLocal<TEvRequest, EvRequest> {
            const TString Database;
            bool ReturnSerializedMessage = true;
            std::shared_ptr<const NDiscovery::TListEndpointsOptions> Options;

            TEvRequest(const TString& db, bool returnSerializedMessage, std::shared_ptr<const NDiscovery::TListEndpointsOptions> options = {})
                : Database(db)
                , ReturnSerializedMessage(returnSerializedMessage)
                , Options(std::move(options))
            {
            }
        };
    };

    class TDiscoveryCache: public TActorBootstrapped<TDiscoveryCache> {
        const bool SupportLongPolling;
        bool LongPolling = false;
        THashMap<TString, std::shared_ptr<NDiscovery::TCachedMessageData>> CurrentCachedMessages;
        THashMap<TString, TMap<TActorId, TEvStateStorage::TBoardInfoEntry>> DirtyCachedMessages;

        THashMap<TString, std::shared_ptr<NDiscovery::TCachedMessageData>> OldCachedMessages; // when subscriptions are disabled
        THashMap<TString, std::shared_ptr<NDiscovery::TCachedMessageData>> CachedNotAvailable; // for subscriptions

        THolder<TEvInterconnect::TEvNodeInfo> NameserviceResponse;
        TBridgeInfo::TPtr BridgeInfo;

        struct TWaiter {
            TActorId ActorId;
            ui64 Cookie;
            bool ReturnSerializedMessage;
            std::shared_ptr<const NDiscovery::TListEndpointsOptions> Options;
        };

        THashMap<TString, THashMap<TActorId, TWaiter>> Waiters;

        const TString EndpointId;
        TMaybe<TActorId> NameserviceActorId;

        THashMap<TString, TMonotonic> InFlightLookups; // board path to lookup start time
        THashMap<TActorId, TString> BoardActors;
        THashSet<TString> RecentlyUsed;
        ui64 LastCookie = 0;

        NMonitoring::THistogramPtr BoardLookupLatency;

        bool UseBoardSubscriptions() const {
            return LongPolling || AppData()->FeatureFlags.GetEnableSubscriptionsInDiscovery();
        }

        void MarkUsed(const TString& path) {
            if (LongPolling && !AppData()->FeatureFlags.GetEnableSubscriptionsInDiscovery()) {
                RecentlyUsed.insert(path);
            }
        }

        void Request(const TString& database) {
            if (CurrentStateFunc() == &TThis::StateWork && InFlightLookups.emplace(database, TMonotonic::Now()).second) {
                if (!LastCookie) {
                    Schedule(TDuration::Seconds(1), new TEvents::TEvWakeup());
                }
                const auto mode = UseBoardSubscriptions() ? EBoardLookupMode::Subscription : EBoardLookupMode::Second;
                auto cookie = ++LastCookie;
                YDB_LOG_DEBUG_COMP(NKikimrServices::DISCOVERY_CACHE, "Lookup",
                    {"path", database},
                    {"cookie", cookie});
                BoardActors.emplace(Register(CreateBoardLookupActor(database, SelfId(), mode, {}, cookie)), database);
            }
        }

        void UpdateMode() {
            const bool enabled = SupportLongPolling && AppData()->FeatureFlags.GetEnableDiscoveryLongPolling();
            if (LongPolling == enabled) {
                return;
            }

            LongPolling = enabled;
            for (const auto& [path, data] : CurrentCachedMessages) {
                if (Waiters.contains(path)) {
                    if (auto* dirty = DirtyCachedMessages.FindPtr(path)) {
                        data->UpdateEntries(std::move(*dirty));
                    }
                    RefreshSnapshot(*data);
                    NotifyWaiters(path, *data);
                }
            }
            StopLookups();
            CurrentCachedMessages.clear();
            DirtyCachedMessages.clear();
            OldCachedMessages.clear();
            CachedNotAvailable.clear();
            for (const auto& [path, _] : Waiters) {
                Request(path);
            }
        }

        void StopLookups() {
            for (const auto& [actor, _] : BoardActors) {
                Send(actor, new TEvents::TEvPoisonPill);
            }
            BoardActors.clear();
            InFlightLookups.clear();
            RecentlyUsed.clear();
        }

        void PassAway() override {
            StopLookups();
            TActorBootstrapped::PassAway();
        }

        bool ReplyIfChanged(NDiscovery::TCachedMessageData& data, const TWaiter& waiter) {
            const auto& options = waiter.Options;
            const bool hasHash = options && !options->SnapshotHash.empty();
            const auto* view = &data;
            if (data.Status == TEvStateStorage::TEvBoardInfo::EStatus::Ok && options && options->HasFilter()) {
                auto& filtered = data.FilteredView;
                if ((!LongPolling && !hasHash) || !filtered || filtered->Filter != options->FilterKey()) {
                    filtered = std::make_shared<NDiscovery::TFilteredSnapshot>(options->FilterKey(),
                        NDiscovery::TCachedMessageData({}, {}, {}, data.BridgeInfo, data.Status));
                    filtered->Data.UpdateCache(data.InfoEntries, NameserviceResponse, data.BridgeInfo,
                        options->EndpointId, options->Services, LongPolling);
                }
                view = &filtered->Data;
            }
            if (LongPolling && hasHash && data.Status == TEvStateStorage::TEvBoardInfo::EStatus::Ok &&
                options->SnapshotHash == (options->Ssl ? view->SnapshotHashSsl : view->SnapshotHash)) {
                if (!options->AllowWait) {
                    Send(waiter.ActorId, new TEvDiscovery::TEvError(TEvDiscovery::TEvError::OVERLOADED,
                        "Too many in-flight requests to wait for discovery"), 0, waiter.Cookie);
                    return true;
                }
                return false;
            }
            const auto& reply = waiter.ReturnSerializedMessage ? *view : data;
            Send(waiter.ActorId, reply.ToEvent(waiter.ReturnSerializedMessage, hasHash || !data.InfoEntries.empty()), 0, waiter.Cookie);
            return true;
        }

        void Handle(TEvDiscovery::TEvCancelPoll::TPtr& ev) {
            const auto& path = ev->Get()->Path;
            auto it = Waiters.find(path);
            if (it != Waiters.end() && it->second.erase(ev->Sender) && it->second.empty()) {
                Waiters.erase(it);
                MarkUsed(path);
            }
        }

        void NotifyWaiters(const TString& path, NDiscovery::TCachedMessageData& data) {
            if (auto it = Waiters.find(path); it != Waiters.end()) {
                auto& waiters = it->second;
                TVector<const TWaiter*> filtered;
                EraseNodesIf(waiters, [&](const auto& item) {
                    const auto& waiter = item.second;
                    const auto& options = waiter.Options;
                    if (options && options->HasFilter() && (LongPolling || !options->SnapshotHash.empty())) {
                        filtered.push_back(&waiter);
                        return false;
                    }
                    return ReplyIfChanged(data, waiter);
                });
                SortBy(filtered, [](const TWaiter* waiter) { return waiter->Options->FilterKey(); });
                for (const auto* waiter : filtered) {
                    if (ReplyIfChanged(data, *waiter)) {
                        waiters.erase(waiter->ActorId);
                    }
                }
                if (waiters.empty()) {
                    Waiters.erase(it);
                    MarkUsed(path);
                }
            }
        }

        void RefreshSnapshot(NDiscovery::TCachedMessageData& data) {
            data.UpdateCache(data.InfoEntries, NameserviceResponse, BridgeInfo, EndpointId, {}, LongPolling);
        }

        void Handle(TEvInterconnect::TEvNodeInfo::TPtr &ev) {
            NameserviceResponse.Reset(ev->Release().Release());
            TryFinishInitialization();
        }

        void Handle(TEvStateStorage::TEvBoardInfoUpdate::TPtr ev) {
            YDB_LOG_TRACE_COMP(NKikimrServices::DISCOVERY_CACHE, "Handle",
                {"ev", ev->Get()->ToString()});
            if (!UseBoardSubscriptions() || (ev->Cookie && !BoardActors.contains(ev->Sender))) {
                return;
            }
            THolder<TEvStateStorage::TEvBoardInfoUpdate> msg = ev->Release();
            const auto& path = msg->Path;

            if (msg->Status != TEvStateStorage::TEvBoardInfo::EStatus::Ok) {
                BoardActors.erase(ev->Sender);
                DirtyCachedMessages.erase(path);
                if (auto* current = CurrentCachedMessages.FindPtr(path)) {
                    (*current)->Status = msg->Status;
                    NotifyWaiters(path, **current);
                    CurrentCachedMessages.erase(path);
                }
                return;
            }

            auto* current = CurrentCachedMessages.FindPtr(path);
            if (!current) {
                return;
            }
            auto& currentCachedMessage = *current;

            if (LongPolling) {
                // Readers keep a consistent published snapshot until the next cache tick.
                auto& updates = DirtyCachedMessages[path];
                for (auto& [owner, entry] : msg->Updates) {
                    updates[owner] = std::move(entry);
                }
            } else if (currentCachedMessage->UpdateEntries(std::move(msg->Updates))) {
                currentCachedMessage->FilteredView.reset();
                DirtyCachedMessages.try_emplace(path);
            }

            Y_ABORT_UNLESS(!InFlightLookups.contains(path));
        }

        void Handle(TEvStateStorage::TEvBoardInfo::TPtr ev) {
            YDB_LOG_TRACE_COMP(NKikimrServices::DISCOVERY_CACHE, "Handle",
                {"ev", ev->Get()->ToString()});

            if (ev->Cookie && !BoardActors.contains(ev->Sender)) {
                return;
            }
            THolder<TEvStateStorage::TEvBoardInfo> msg = ev->Release();

            const auto& path = msg->Path;
            if (auto it = InFlightLookups.find(path); it != InFlightLookups.end()) {
                auto duration = TMonotonic::Now() - it->second;
                InFlightLookups.erase(it);

                BoardLookupLatency->Collect(duration.MicroSeconds());
            }

            if (!UseBoardSubscriptions() || msg->Status != TEvStateStorage::TEvBoardInfo::EStatus::Ok) {
                BoardActors.erase(ev->Sender);
            }
            Y_ABORT_UNLESS(NameserviceResponse);
            Y_ABORT_UNLESS(!IsBridgeMode(ActorContext()) || BridgeInfo);

            auto newCachedData = std::make_shared<NDiscovery::TCachedMessageData>(std::move(msg->InfoEntries),
                NameserviceResponse, BridgeInfo, EndpointId, TSet<TString>{}, msg->Status, LongPolling);

            DirtyCachedMessages.erase(path);

            if (UseBoardSubscriptions() && msg->Status != TEvStateStorage::TEvBoardInfo::EStatus::Ok) {
                CurrentCachedMessages.erase(path);
                CachedNotAvailable[path] = newCachedData;
            } else {
                CurrentCachedMessages[path] = newCachedData;
                OldCachedMessages.erase(path);
            }

            NotifyWaiters(path, *newCachedData);
        }

        void Wakeup() {
            Y_ABORT_UNLESS(NameserviceResponse);
            Y_ABORT_UNLESS(!IsBridgeMode(ActorContext()) || BridgeInfo);

            for (auto& [path, updates] : DirtyCachedMessages) {
                auto& data = *CurrentCachedMessages.at(path);
                if (data.UpdateEntries(std::move(updates)) || !LongPolling || data.BridgeInfo != BridgeInfo) {
                    RefreshSnapshot(data);
                    NotifyWaiters(path, data);
                }
            }

            DirtyCachedMessages.clear();

            if (LongPolling && !AppData()->FeatureFlags.GetEnableSubscriptionsInDiscovery()) {
                // A subscription created for long polling can be released once no RPC needs it.
                // Keep it warm for the next poll across at least one cache tick.
                EraseNodesIf(BoardActors, [&](const auto& lookup) {
                    const auto& [actor, path] = lookup;
                    if (Waiters.contains(path) || RecentlyUsed.contains(path)) {
                        return false;
                    }
                    Send(actor, new TEvents::TEvPoisonPill);
                    InFlightLookups.erase(path);
                    CurrentCachedMessages.erase(path);
                    return true;
                });
                RecentlyUsed.clear();
            }
            if (UseBoardSubscriptions()) {
                CachedNotAvailable.clear();
            } else {
                OldCachedMessages.swap(CurrentCachedMessages);
                CurrentCachedMessages.clear();
            }
            Schedule(TDuration::Seconds(1), new TEvents::TEvWakeup());
        }

        void Handle(TEvPrivate::TEvRequest::TPtr& ev) {
            YDB_LOG_TRACE_COMP(NKikimrServices::DISCOVERY_CACHE, "Handle",
                {"ev", ev->ToString()});

            const auto* msg = ev->Get();
            TWaiter waiter{ev->Sender, ev->Cookie, msg->ReturnSerializedMessage, msg->Options};
            MarkUsed(msg->Database);

            const auto* cachedData = CurrentCachedMessages.FindPtr(msg->Database);
            if (!cachedData) {
                const bool subscribed = UseBoardSubscriptions();
                cachedData = (subscribed ? CachedNotAvailable : OldCachedMessages).FindPtr(msg->Database);
                if (!cachedData || !subscribed) {
                    Request(msg->Database);
                }
            }

            if (cachedData && (*cachedData)->BridgeInfo != BridgeInfo) {
                RefreshSnapshot(**cachedData);
                NotifyWaiters(msg->Database, **cachedData);
            }
            if (!cachedData || !ReplyIfChanged(**cachedData, waiter)) {
                Waiters[msg->Database][ev->Sender] = std::move(waiter);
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
            if (BridgeInfo != ev->Get()->BridgeInfo) {
                BridgeInfo = ev->Get()->BridgeInfo;
                for (const auto& [path, _] : CurrentCachedMessages) {
                    DirtyCachedMessages.try_emplace(path);
                }
            }
        }

    public:
        TDiscoveryCache(const TString& endpointId, const TMaybe<TActorId>& nameserviceActorId, bool longPolling)
            : SupportLongPolling(longPolling)
            , EndpointId(endpointId)
            , NameserviceActorId(nameserviceActorId)
        {
        }
        static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
            return NKikimrServices::TActivity::DISCOVERY_CACHE_ACTOR;
        }

        void Bootstrap(const TActorContext& ctx) {
            UpdateMode();
            Send(NameserviceActorId.GetOrElse(GetNameserviceActorId()), new TEvInterconnect::TEvGetNode(SelfId().NodeId()));
            if (IsBridgeMode(ctx)) {
                const TActorId wardenId = MakeBlobStorageNodeWardenID(SelfId().NodeId());
                Send(wardenId, new TEvNodeWardenQueryStorageConfig(true));
            }

            const auto counters = GetServiceCounters(AppData()->Counters, "grpc")->GetSubgroup("subsystem", "discovery");

            BoardLookupLatency = counters->GetNamedHistogram("sensor", "BoardLookupLatency_us",
                NMonitoring::ExponentialHistogram(20, 2, 1));

            Become(&TThis::Initializing);
        }

        void TryFinishInitialization() {
            if (!NameserviceResponse || (IsBridgeMode(ActorContext()) && !BridgeInfo)) {
                return;
            }

            YDB_LOG_DEBUG_COMP(NKikimrServices::DISCOVERY_CACHE, "Finish initialization",
                {"awaitingPaths", Waiters.size()});

            Become(&TThis::StateWork);

            for (const auto& [path, _] : Waiters) {
                Request(path);
            }
        }

        STATEFN(Initializing) {
            if (ev->InterconnectSession) {
                return;
            }
            switch (ev->GetTypeRewrite()) {
                hFunc(TEvDiscovery::TEvCancelPoll, Handle);
                hFunc(TEvPrivate::TEvRequest, Handle);
                hFunc(TEvInterconnect::TEvNodeInfo, Handle);
                hFunc(TEvNodeWardenStorageConfig, HandleOnInitialization);
                sFunc(TEvents::TEvPoison, PassAway);
            }
        }

        STATEFN(StateWork) {
            if (ev->InterconnectSession) {
                return;
            }
            UpdateMode();
            switch (ev->GetTypeRewrite()) {
                hFunc(TEvDiscovery::TEvCancelPoll, Handle);
                hFunc(TEvPrivate::TEvRequest, Handle);
                hFunc(TEvStateStorage::TEvBoardInfo, Handle);
                hFunc(TEvStateStorage::TEvBoardInfoUpdate, Handle);
                hFunc(TEvNodeWardenStorageConfig, HandleOnWork);
                sFunc(TEvents::TEvWakeup, Wakeup);
                sFunc(TEvents::TEvPoison, PassAway);
            }
        }
    };
}

class TDiscoverer: public TActorBootstrapped<TDiscoverer> {
    TLookupPathFunc MakeLookupPath;
    const TString Database;
    const bool ReturnSerializedMessage;
    const TActorId ReplyTo;
    const TActorId CacheId;
    std::shared_ptr<const NDiscovery::TListEndpointsOptions> Options;
    const bool WaitForChange;
    TString PollPath;
    TMaybe<TPathId> PolledDomain;

    THolder<TEvDiscovery::TEvDiscoveryData> LookupResponse;
    bool Resolved = false;

    bool ResolveResources = false;
    ui64 LookupCookie = 0;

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
            const TActorId& replyTo, const TActorId& cacheId, std::shared_ptr<const NDiscovery::TListEndpointsOptions> options)
        : MakeLookupPath(f)
        , Database(database)
        , ReturnSerializedMessage(returnSerializedMessage)
        , ReplyTo(replyTo)
        , CacheId(cacheId)
        , Options(std::move(options))
        , WaitForChange(Options && !Options->SnapshotHash.empty())
    {
    }

    void CancelPoll() {
        if (!PollPath.empty()) {
            Send(CacheId, new TEvDiscovery::TEvCancelPoll(PollPath));
            PollPath.clear();
        }
    }

    void PassAway() override {
        if (PolledDomain) {
            Send(MakeSchemeCacheID(), new TEvTxProxySchemeCache::TEvWatchRemove());
        }
        CancelPoll();
        TActorBootstrapped<TDiscoverer>::PassAway();
    }

    void Bootstrap() {
        const auto path = NKikimr::SplitPath(Database);
        const auto domainName = path ? path[0] : TString();
        if (!AppData()->DomainsInfo->GetDomainByName(domainName)) {
            return Reply(new TEvDiscovery::TEvError(TEvDiscovery::TEvError::DATABASE_NOT_EXIST,
                "Database " + domainName + " does not exist"));
        }
        if (AnyOf(path, [](const TString& token) { return token.size() > 4100; })) {
            return Reply(new TEvDiscovery::TEvError(TEvDiscovery::TEvError::KEY_PARSE_ERROR,
                "Requested database name too long"));
        }
        if (!WaitForChange) {
            Lookup(path);
        }
        Navigate();

        Become(&TThis::StateWork);
    }

    STATEFN(StateWork) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvDiscovery::TEvDiscoveryData, Handle);
            hFunc(TEvDiscovery::TEvError, Handle);
            hFunc(TEvTxProxySchemeCache::TEvNavigateKeySetResult, Handle);
            hFunc(TEvTxProxySchemeCache::TEvWatchNotifyUpdated, Handle);
            sFunc(TEvTxProxySchemeCache::TEvWatchNotifyDeleted, ReplyDatabaseNotFound);
            sFunc(TEvTxProxySchemeCache::TEvWatchNotifyUnavailable, ReplyDatabaseUnavailable);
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

        PollPath.clear();
        LookupResponse.Reset(ev->Release().Release());

        MaybeReply();
    }

    void ReplyDatabaseNotFound() {
        Reply(new TEvDiscovery::TEvError(TEvDiscovery::TEvError::DATABASE_NOT_EXIST, "Requested database does not exist"));
    }

    void ReplyDatabaseUnavailable() {
        Reply(new TEvDiscovery::TEvError(TEvDiscovery::TEvError::RESOLVE_ERROR, "Database resolve failed with no certain result"));
    }

    void Handle(TEvTxProxySchemeCache::TEvWatchNotifyUpdated::TPtr& ev) {
        const auto& desc = ev->Get()->Result->GetPathDescription().GetDomainDescription();
        if (!PolledDomain) {
            return;
        }
        if (!desc.HasDomainKey()) {
            return ReplyDatabaseUnavailable();
        }
        const auto db = TPathId::FromDomainKey(desc.GetDomainKey());
        const auto resources = desc.HasResourcesDomainKey() ? TPathId::FromDomainKey(desc.GetResourcesDomainKey()) : db;
        const auto domain = GetEndpointsDomain(db, resources, desc.GetServerlessComputeResourcesMode());
        if (*PolledDomain != domain) {
            PolledDomain = domain;
            CancelPoll();
            ++LookupCookie; // Discard board or navigation replies for the previous domain.
            // Confirm the route with a fresh navigation in case the watch replayed an older description.
            ResolveResources = false;
            Navigate(ev->Get()->PathId, true);
        }
    }

    void Handle(TEvTxProxySchemeCache::TEvNavigateKeySetResult::TPtr& ev) {
        if (ev->Get()->Request->Cookie != LookupCookie) {
            return;
        }
        const auto* response = ev->Get()->Request.Get();

        Y_ABORT_UNLESS(response->ResultSet.size() == 1);
        const auto& entry = response->ResultSet.front();

        YDB_LOG_TRACE_COMP(NKikimrServices::DISCOVERY, "Handle",
            {"ev", ev->Get()->ToString()},
            {"entry", entry.ToString()});

        if (response->ErrorCount > 0) {
            switch (entry.Status) {
            case NSchemeCache::TSchemeCacheNavigate::EStatus::PathErrorUnknown:
            case NSchemeCache::TSchemeCacheNavigate::EStatus::RootUnknown:
                return ReplyDatabaseNotFound();
            default:
                YDB_LOG_DEBUG_COMP(NKikimrServices::DISCOVERY, "Unexpected status",
                    {"entry", entry.ToString()});
                return ReplyDatabaseUnavailable();
            }
        }

        if (!entry.DomainInfo) {
            YDB_LOG_DEBUG_COMP(NKikimrServices::DISCOVERY, "Empty domain info",
                {"entry", entry.ToString()});
            return ReplyDatabaseUnavailable();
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

        Resolved = true;
        const auto& info = entry.DomainInfo;
        const auto domain = GetEndpointsDomain(info->DomainKey, info->ResourcesDomainKey,
            info->ServerlessComputeResourcesMode.GetOrElse(NKikimrSubDomains::EServerlessComputeResourcesModeUnspecified));
        if (WaitForChange && !ResolveResources && info->IsServerless()) {
            if (!PolledDomain) {
                Send(MakeSchemeCacheID(), new TEvTxProxySchemeCache::TEvWatchPathId(info->DomainKey));
            }
            PolledDomain = domain;
        }
        if (!ResolveResources && domain != info->DomainKey) {
            YDB_LOG_DEBUG_COMP(NKikimrServices::DISCOVERY, "Resolve resources domain",
                {"domainKey", info->DomainKey},
                {"resourcesDomainKey", info->ResourcesDomainKey});

            Navigate(domain);
            ResolveResources = true;
        } else if (ResolveResources || WaitForChange) {
            Lookup(entry.Path);
        }

        MaybeReply();
    }

    static TPathId GetEndpointsDomain(TPathId db, TPathId resources, NKikimrSubDomains::EServerlessComputeResourcesMode mode) {
        return mode == NKikimrSubDomains::EServerlessComputeResourcesModeExclusive ? db : resources;
    }

    void MaybeReply() {
        if (!LookupResponse || !Resolved) {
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

    void Lookup(const TVector<TString>& path) {
        const auto db = CanonizePath(path);
        YDB_LOG_TRACE_COMP(NKikimrServices::DISCOVERY, "Lookup",
            {"path", db});

        const auto reqPath = MakeLookupPath(db);
        if (WaitForChange) {
            PollPath = reqPath;
        }
        Send(CacheId, new NDiscoveryPrivate::TEvPrivate::TEvRequest(reqPath, ReturnSerializedMessage, Options), 0, ++LookupCookie);
        LookupResponse.Reset();
    }

    void Navigate(TPathId pathId = {}, bool syncVersion = false) {
        YDB_LOG_TRACE_COMP(NKikimrServices::DISCOVERY, "Navigate",
            {"database", Database}, {"pathId", pathId});

        auto request = MakeHolder<NSchemeCache::TSchemeCacheNavigate>();
        request->DatabaseName = AppData()->DomainsInfo->GetDomain()->Name;
        request->Cookie = LookupCookie;

        auto& entry = request->ResultSet.emplace_back();
        entry.Operation = NSchemeCache::TSchemeCacheNavigate::OpPath;
        entry.RedirectRequired = false;
        entry.SyncVersion = syncVersion;
        if (pathId) {
            entry.RequestType = NSchemeCache::TSchemeCacheNavigate::TEntry::ERequestType::ByTableId;
            entry.TableId = TTableId(pathId);
        } else {
            entry.Path = NKikimr::SplitPath(Database);
        }

        Send(MakeSchemeCacheID(), new TEvTxProxySchemeCache::TEvNavigateKeySet(request.Release()));
        Resolved = false;
    }
};

IActor* CreateDiscoverer(
        TLookupPathFunc f,
        const TString& database,
        bool returnSerializedMessage,
        const TActorId& replyTo,
        const TActorId& cacheId, std::shared_ptr<const NDiscovery::TListEndpointsOptions> options) {
    return new TDiscoverer(f, database, returnSerializedMessage, replyTo, cacheId, std::move(options));
}

IActor* CreateDiscoveryCache(const TString& endpointId, const TMaybe<TActorId>& nameserviceActorId, bool longPolling) {
    return new NDiscoveryPrivate::TDiscoveryCache(endpointId, nameserviceActorId, longPolling);
}

}
