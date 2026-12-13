#include "statestorage_impl.h"
#include "tabletid.h"

#include <ydb/core/base/appdata.h>
#include <ydb/library/services/services.pb.h>
#include <ydb/library/actors/core/interconnect.h>
#include <ydb/core/blobstorage/nodewarden/node_warden_events.h>

#include <library/cpp/random_provider/random_provider.h>
#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/core/log.h>
#include <ydb/library/actors/core/hfunc.h>

#include <util/generic/xrange.h>
#include <util/string/join.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::BOARD_LOOKUP

namespace NKikimr {

class TBoardLookupActor : public TActorBootstrapped<TBoardLookupActor> {
    const TString Path;
    const TActorId Owner;
    const ui64 Cookie;
    const EBoardLookupMode Mode;
    const bool Subscriber;
    TBoardRetrySettings BoardRetrySettings;
    const TDuration LookupTimeout;
    ui64 ClusterStateGeneration;
    ui64 ClusterStateGuid;

    static constexpr int MAX_REPLICAS_COUNT_EXP = 32; // ReplicaGroups[i].Replicas.size() <= 2**MAX_REPLICAS_GROUP_COUNT_EXP
    static constexpr int MAX_REPLICAS_GROUP_COUNT_EXP = 16; // ReplicaGroups.size() <= 2**MAX_REPLICAS_COUNT_EXP

    struct TEvPrivate {
        enum EEv {
            EvReconnectReplicas = EventSpaceBegin(TEvents::ES_PRIVATE),
        };

        struct TEvReconnectReplicas :
                public TEventLocal<TEvReconnectReplicas, EEv::EvReconnectReplicas> {
            ui32 GroupIdx;
            ui32 ReplicaIdx;

            TEvReconnectReplicas(ui32 groupIdx, ui32 replicaIdx) : GroupIdx(groupIdx), ReplicaIdx(replicaIdx) {
            }
        };
    };

    enum class EReplicaState {
        Unknown,
        NotAvailable,
        NoInfo,
        Ready,
        Reconnect,
    };

    struct TReplica {
        TActorId Replica;
        EReplicaState State = EReplicaState::Unknown;
        THashSet<TActorId> Infos;
        bool IsScheduled = false;
        ui32 ReconnectNumber = 0;
        NMonotonic::TMonotonic LastReconnectAt = TMonotonic::Zero();
        TDuration CurrentDelay = TDuration::Zero();
    };

    struct TReplicaGroup {
        TVector<TReplica> Replicas = {};
        ui32 WaitForReplicasToSuccess = 0;

        TString ToString() {
            TStringStream str;
            str << "{ WaitForReplicasToSuccess: " << WaitForReplicasToSuccess
                << " Replicas: [" << JoinSeq(",", Replicas) << "] }";
            return str.Str();
        }
    };

    TVector<TReplicaGroup> ReplicaGroups;

    TMap<TActorId, TEvStateStorage::TBoardInfoEntry> Info;
    THashMap<TActorId, THashSet<ui64>> InfoReplicas;

    const TDuration& GetCurrentDelay(TReplica& replica) {
        if (replica.CurrentDelay == TDuration::Zero()) {
            replica.CurrentDelay = BoardRetrySettings.StartDelayMs;
        }
        return replica.CurrentDelay;
    }

    TDuration GetReconnectDelayForReplica(TReplica& replica) {
        auto newDelay = replica.CurrentDelay;
        newDelay *= 2;
        if (newDelay > BoardRetrySettings.MaxDelayMs) {
            newDelay = BoardRetrySettings.MaxDelayMs;
        }
        newDelay *= AppData()->RandomProvider->Uniform(50, 200);
        newDelay /= 100;
        replica.CurrentDelay = newDelay;
        return replica.CurrentDelay;
    }

    struct TStats {
        ui32 Replied = 0;
        ui32 NoInfo = 0;
        ui32 HasInfo = 0;
        ui32 NotAvailable = 0;
    };

    TVector<TStats> Stats;
    bool CollectingReplies = false;

    bool CheckConfigVersion(const TActorId &sender, const auto *msg) {
        ui64 msgGeneration = msg->Record.GetClusterStateGeneration();
        ui64 msgGuid = msg->Record.GetClusterStateGuid();
        if (ClusterStateGeneration < msgGeneration || (ClusterStateGeneration == msgGeneration && ClusterStateGuid != msgGuid)) {
            YDB_LOG_DEBUG("LookupReplica TEvNodeWardenNotifyConfigMismatch",
                {"clusterStateGeneration", ClusterStateGeneration},
                {"msgGeneration", msgGeneration},
                {"clusterStateGuid", ClusterStateGuid},
                {"msgGuid", msgGuid});
            Send(MakeBlobStorageNodeWardenID(SelfId().NodeId()),
                new NStorage::TEvNodeWardenNotifyConfigMismatch(sender.NodeId(), msgGeneration, msgGuid));
            NotAvailable();
            return false;
        }
        return true;
    }

    void PassAway() override {
        YDB_LOG_DEBUG("TBoardLookupActor::PassAway");
        if (Subscriber) {
            TActivationContext::Send(new IEventHandle(TEvents::TSystem::Unsubscribe, 0, MakeStateStorageProxyID(), SelfId(),
                nullptr, 0));
        }
        for (const auto &rg : ReplicaGroups)
            for (const auto &replica : rg.Replicas) {
                if (Subscriber) {
                    Send(replica.Replica, new TEvStateStorage::TEvReplicaBoardUnsubscribe(ClusterStateGeneration, ClusterStateGuid));
                }
                if (replica.Replica.NodeId() != SelfId().NodeId()) {
                    Send(TActivationContext::InterconnectProxy(replica.Replica.NodeId()), new TEvents::TEvUnsubscribe());
                }
            }
        TActor::PassAway();
    }

    void NotAvailable() {
        if (CurrentStateFunc() != &TThis::StateSubscribe) {
            Send(Owner, new TEvStateStorage::TEvBoardInfo(
                TEvStateStorage::TEvBoardInfo::EStatus::NotAvailable, Path), 0, Cookie);
        } else {
            Send(Owner,
                new TEvStateStorage::TEvBoardInfoUpdate(
                    TEvStateStorage::TEvBoardInfo::EStatus::NotAvailable, Path
                ), 0, Cookie
            );
        }
        return PassAway();
    }

    bool AnyGroupStatsHasInfo() {
        for (auto groupIdx : xrange(ReplicaGroups.size())) {
            if (Stats[groupIdx].HasInfo >= ReplicaGroups[groupIdx].WaitForReplicasToSuccess)
                return true;
        }
        return false;
    }

    bool AllStatsHasAndHasNoInfo() {
        for (auto groupIdx : xrange(ReplicaGroups.size())) {
            if (Stats[groupIdx].HasInfo + Stats[groupIdx].NoInfo < ReplicaGroups[groupIdx].WaitForReplicasToSuccess)
                return false;
        }
        return true;
    }

    bool AllStatsReplied() {
        for (auto groupIdx : xrange(ReplicaGroups.size())) {
            if (Stats[groupIdx].Replied != ReplicaGroups[groupIdx].Replicas.size())
                return false;
        }
        return true;
    }

    bool AnyGroupStatsNotAvailable() {
        for (auto groupIdx : xrange(ReplicaGroups.size())) {
            if (Stats[groupIdx].NotAvailable > (ReplicaGroups[groupIdx].Replicas.size() - ReplicaGroups[groupIdx].WaitForReplicasToSuccess))
                return true;
        }
        return false;
    }

    void CheckCompletion(bool collectionTimedOut = false) {
        if (CurrentStateFunc() != &TThis::StateSubscribe) {
            if ((!Subscriber && AnyGroupStatsHasInfo()) ||
                    (Subscriber && AllStatsHasAndHasNoInfo())) {
                if (Mode == EBoardLookupMode::SecondWithAllReplies && !AllStatsReplied() && !collectionTimedOut) {
                    if (!LookupTimeout && !CollectingReplies) {
                        CollectingReplies = true;
                        Schedule(TDuration::Seconds(1), new TEvents::TEvWakeup());
                    }
                    return;
                }
                auto reply = MakeHolder<TEvStateStorage::TEvBoardInfo>(
                    TEvStateStorage::TEvBoardInfo::EStatus::Ok, Path, collectionTimedOut);
                reply->InfoEntries = std::move(Info);
                Send(Owner, std::move(reply), 0, Cookie);
                if (Subscriber) {
                    Become(&TThis::StateSubscribe);
                    return;
                }
                return PassAway();
            }

            if (!Subscriber) {
                if (AllStatsReplied() || collectionTimedOut) {
                    return NotAvailable();
                }
            } else {
                if (AnyGroupStatsNotAvailable()) {
                    return NotAvailable();
                }
            }
        } else {
            if (AnyGroupStatsNotAvailable()) {
                return NotAvailable();
            }
        }
    }

    void FinishCollectingReplies() {
        CheckCompletion(true);
    }

    void Handle(TEvStateStorage::TEvResolveReplicasList::TPtr &ev) {
        auto *msg = ev->Get();

        if (msg->ReplicaGroups.empty()) {
            YDB_LOG_ERROR("Lookup on unconfigured statestorage board service");
            return NotAvailable();
        }
        ClusterStateGeneration = msg->ClusterStateGeneration;
        ClusterStateGuid = msg->ClusterStateGuid;
        ReplicaGroups.clear();
        Stats.clear();
        Stats.reserve(msg->ReplicaGroups.size());
        ReplicaGroups.reserve(msg->ReplicaGroups.size());
        for (const auto &msgReplicaGroups : msg->ReplicaGroups) {
            if (msgReplicaGroups.WriteOnly || msgReplicaGroups.State == ERingGroupState::DISCONNECTED)
                continue;
            const ui32 replicaGroupIdx = ReplicaGroups.size();
            auto &replicaGroups = ReplicaGroups.emplace_back();
            Stats.emplace_back();
            replicaGroups.Replicas.resize(msgReplicaGroups.Replicas.size());
            for (auto idx : xrange(msgReplicaGroups.Replicas.size())) {
                const TActorId &msgReplica = msgReplicaGroups.Replicas[idx];
                Send(msgReplica,
                    new TEvStateStorage::TEvReplicaBoardLookup(Path, Subscriber, ClusterStateGeneration, ClusterStateGuid),
                    IEventHandle::FlagTrackDelivery | IEventHandle::FlagSubscribeOnSession,
                    EncodeCookie(replicaGroupIdx, idx, 0));
                replicaGroups.Replicas[idx].Replica = msgReplica;
                replicaGroups.Replicas[idx].State = EReplicaState::Unknown;
            }
            switch (Mode) {
            case EBoardLookupMode::First:
            case EBoardLookupMode::FirstNonEmptyDoubleTime:
                replicaGroups.WaitForReplicasToSuccess = 1;
                break;
            case EBoardLookupMode::Second:
            case EBoardLookupMode::SecondWithAllReplies:
            case EBoardLookupMode::SecondNonEmptyDoubleTime:
                replicaGroups.WaitForReplicasToSuccess = Min<ui32>(2, msgReplicaGroups.Replicas.size());
                break;
            case EBoardLookupMode::Majority:
            case EBoardLookupMode::MajorityDoubleTime:
            case EBoardLookupMode::Subscription:
                replicaGroups.WaitForReplicasToSuccess = (msgReplicaGroups.Replicas.size() / 2 + 1);
                break;
            default:
                Y_ABORT("unsupported mode");
            }
            YDB_LOG_DEBUG("Handle TEvResolveReplicasList",
                {"mode", (ui32)Mode},
                {"groupIdx", replicaGroupIdx},
                {"group", replicaGroups.ToString()},
                {"path", Path});
        }
        if (ReplicaGroups.empty()) {
            YDB_LOG_ERROR("Lookup without readable statestorage board replicas");
            return NotAvailable();
        }
        Become(&TThis::StateLookup);
    }

    void Handle(TEvStateStorage::TEvReplicaBoardInfoUpdate::TPtr &ev) {
        const auto [groupIdx, idx, reconnectNumber] = DecodeCookie(ev->Cookie);

        if (!CheckConfigVersion(ev->Sender, ev->Get()) || groupIdx >= ReplicaGroups.size() || idx >= ReplicaGroups[groupIdx].Replicas.size())
            return;
        auto &replica = ReplicaGroups[groupIdx].Replicas[idx];

        if (reconnectNumber != replica.ReconnectNumber) {
            return;
        }
        if (replica.State != EReplicaState::Ready && replica.State != EReplicaState::NoInfo) {
            return;
        }

        const auto &record = ev->Get()->Record;
        auto& info = record.GetInfo();
        const TActorId oid = ActorIdFromProto(info.GetOwner());

        auto& replicas = InfoReplicas[oid];
        const ui64 replicaId = EncodeCookie(groupIdx, idx, 0);
        if (info.GetDropped()) {
            replicas.erase(replicaId);
            replica.Infos.erase(oid);
        } else {
            replicas.insert(replicaId);
            replica.Infos.insert(oid);
        }
        if (CurrentStateFunc() == &TThis::StateSubscribe) {
            std::optional<TEvStateStorage::TBoardInfoEntry> update;
            if (info.GetDropped()) {
                if (!replicas.empty()) {
                    return;
                }
                InfoReplicas.erase(oid);
                Info.erase(oid);
                update = { "", true };
            } else {
                const auto [it, inserted] = Info.try_emplace(oid);
                auto& currentInfo = it->second;
                if (inserted || currentInfo.Payload != info.GetPayload()) {
                    currentInfo.Payload = info.GetPayload();
                    update = { info.GetPayload(), false };
                }
            }
            if (update.has_value()) {
                auto reply = MakeHolder<TEvStateStorage::TEvBoardInfoUpdate>(
                    TEvStateStorage::TEvBoardInfo::EStatus::Ok, Path);
                reply->Updates = { { oid, std::move(update.value()) } };
                Send(Owner, std::move(reply), 0, Cookie);
            }
        } else {
            if (info.GetDropped()) {
                if (!replicas.empty()) {
                    return;
                }
                InfoReplicas.erase(oid);
                Info.erase(oid);
            } else {
                Info[oid].Payload = info.GetPayload();
            }
        }
    }

    void Handle(TEvStateStorage::TEvReplicaBoardInfo::TPtr &ev) {
        const auto [groupIdx, idx, reconnectNumber] = DecodeCookie(ev->Cookie);

        if (!CheckConfigVersion(ev->Sender, ev->Get()) || groupIdx >= ReplicaGroups.size() || idx >= ReplicaGroups[groupIdx].Replicas.size()) {
            return;
        }

        auto &replica = ReplicaGroups[groupIdx].Replicas[idx];
        YDB_LOG_DEBUG("Handle TEvReplicaBoardInfo",
            {"groupIdx", groupIdx},
            {"idx", idx},
            {"reconnectNumber", reconnectNumber},
            {"replica.ReconnectNumber", replica.ReconnectNumber});
        if (reconnectNumber != replica.ReconnectNumber) {
            return;
        }
        if (replica.State != EReplicaState::Unknown && replica.State != EReplicaState::Reconnect) {
            return;
        }

        const auto &record = ev->Get()->Record;

        if (replica.State == EReplicaState::Unknown) {
            Stats[groupIdx].Replied++;
        } else {
            Y_ABORT_UNLESS(Stats[groupIdx].NotAvailable);
            Stats[groupIdx].NotAvailable--;
        }

        if (record.GetDropped()) {
            replica.State = EReplicaState::NoInfo;
            ++Stats[groupIdx].NoInfo;
        } else {
            Y_DEBUG_ABORT_UNLESS(record.GetInfo().size());
            replica.State = EReplicaState::Ready;
            ++Stats[groupIdx].HasInfo;

            bool isStateSubscribe = (CurrentStateFunc() == &TThis::StateSubscribe);
            TMap<TActorId, TEvStateStorage::TBoardInfoEntry> updates;

            for (const auto &x : record.GetInfo()) {
                const TActorId oid = ActorIdFromProto(x.GetOwner());

                const auto [it, inserted] = Info.try_emplace(oid);
                auto& currentInfo = it->second;
                if (inserted || currentInfo.Payload != x.GetPayload()) {
                    currentInfo.Payload = x.GetPayload();
                    if (isStateSubscribe) {
                        updates[oid] = {x.GetPayload(), false};
                    }
                }

                InfoReplicas[oid].insert(EncodeCookie(groupIdx, idx, 0));
                replica.Infos.insert(oid);
            }

            if (isStateSubscribe && !updates.empty()) {
                auto reply = MakeHolder<TEvStateStorage::TEvBoardInfoUpdate>(
                    TEvStateStorage::TEvBoardInfo::EStatus::Ok, Path);
                reply->Updates = std::move(updates);
                Send(Owner, std::move(reply), 0, Cookie);
            }
        }
        CheckCompletion();
    }

    void Handle(TEvInterconnect::TEvNodeDisconnected::TPtr &ev) {
        const ui32 nodeId = ev->Get()->NodeId;

        for (ui32 groupIdx = 0; groupIdx < ReplicaGroups.size(); groupIdx++) {
            auto &group = ReplicaGroups[groupIdx];
            for (ui32 idx = 0; idx < group.Replicas.size(); idx++) {
                auto& replica = group.Replicas[idx];
                if (replica.Replica.NodeId() != nodeId) {
                    continue;
                }
                if (replica.State == EReplicaState::Unknown) {
                    ++Stats[groupIdx].Replied;
                }
                if (replica.State != EReplicaState::NotAvailable) {
                    if (replica.State == EReplicaState::Ready) {
                        Y_ABORT_UNLESS(Stats[groupIdx].HasInfo);
                        Stats[groupIdx].HasInfo--;
                    } else if (replica.State == EReplicaState::NoInfo) {
                        Y_ABORT_UNLESS(Stats[groupIdx].NoInfo);
                        Stats[groupIdx].NoInfo--;
                    }
                    if (replica.State != EReplicaState::Reconnect) {
                        ++Stats[groupIdx].NotAvailable;
                    }
                    replica.State = EReplicaState::NotAvailable;
                }

                ClearInfosByReplica(groupIdx, idx);
                replica.Infos.clear();

                ReconnectReplica(groupIdx, idx);
            }
        }
        CheckCompletion();
    }

    void Handle(TEvStateStorage::TEvReplicaShutdown::TPtr &ev) {
        const auto [groupIdx, idx, reconnectNumber] = DecodeCookie(ev->Cookie);

        if (groupIdx >= ReplicaGroups.size() || idx >= ReplicaGroups[groupIdx].Replicas.size())
            return;
        auto &replica = ReplicaGroups[groupIdx].Replicas[idx];

        if (reconnectNumber != replica.ReconnectNumber) {
            return;
        }

        if (replica.State != EReplicaState::Ready && replica.State != EReplicaState::NoInfo) {
            return;
        }

        if (replica.State == EReplicaState::Ready) {
            Y_ABORT_UNLESS(Stats[groupIdx].HasInfo);
            --Stats[groupIdx].HasInfo;
        } else if (replica.State == EReplicaState::NoInfo) {
            Y_ABORT_UNLESS(Stats[groupIdx].NoInfo);
            --Stats[groupIdx].NoInfo;
        }

        replica.State = EReplicaState::NotAvailable;
        ++Stats[groupIdx].NotAvailable;

        ClearInfosByReplica(groupIdx, idx);
        replica.Infos.clear();
        // the replica may get back without the node disconnecting, so the subscription keeps trying it
        ReconnectReplica(groupIdx, idx);
        CheckCompletion();
    }

    void Handle(TEvents::TEvUndelivered::TPtr &ev) {
        auto *msg = ev->Get();
        if (msg->SourceType != TEvStateStorage::TEvReplicaBoardLookup::EventType)
            return;

        const auto [groupIdx, idx, reconnectNumber] = DecodeCookie(ev->Cookie);

        if (groupIdx >= ReplicaGroups.size() || idx >= ReplicaGroups[groupIdx].Replicas.size())
            return;
        auto &replica = ReplicaGroups[groupIdx].Replicas[idx];

        if (reconnectNumber != replica.ReconnectNumber) {
            return;
        }
        if (replica.State != EReplicaState::Reconnect && replica.State != EReplicaState::Unknown) {
            return;
        }

        if (replica.State == EReplicaState::Unknown) {
            ++Stats[groupIdx].Replied;
            ++Stats[groupIdx].NotAvailable;
        }

        replica.State = EReplicaState::NotAvailable;

        ClearInfosByReplica(groupIdx, idx);
        replica.Infos.clear();

        // the replica actor may be registered later on a node that stays connected, so try it again
        ReconnectReplica(groupIdx, idx);
        CheckCompletion();
    }

    void ReconnectReplica(ui32 groupIdx, ui32 replicaIdx, bool fromReconnect = false) {
        auto& replica = ReplicaGroups[groupIdx].Replicas[replicaIdx];

        if (!Subscriber) {
            return;
        }
        if (replica.IsScheduled || replica.State != EReplicaState::NotAvailable) {
            return;
        }

        auto now = TlsActivationContext->Monotonic();
        if (now - replica.LastReconnectAt < GetCurrentDelay(replica)) {
            auto at = replica.LastReconnectAt + GetReconnectDelayForReplica(replica);
            replica.IsScheduled = true;
            Schedule(at - now, new TEvPrivate::TEvReconnectReplicas(groupIdx, replicaIdx));
            return;
        }
        if (!fromReconnect) {
            auto delay = TDuration::Seconds(1);
            delay *= AppData()->RandomProvider->Uniform(10, 200);
            delay /= 100;
            replica.IsScheduled = true;
            Schedule(delay, new TEvPrivate::TEvReconnectReplicas(groupIdx, replicaIdx));
            return;
        }

        replica.ReconnectNumber++;
        replica.State = EReplicaState::Reconnect;
        Send(replica.Replica,
            new TEvStateStorage::TEvReplicaBoardLookup(Path, Subscriber, ClusterStateGeneration, ClusterStateGuid),
            IEventHandle::FlagTrackDelivery | IEventHandle::FlagSubscribeOnSession,
            EncodeCookie(groupIdx, replicaIdx, replica.ReconnectNumber));

        replica.LastReconnectAt = now;
    }

    void Handle(TEvPrivate::TEvReconnectReplicas::TPtr& ev) {
        const auto& idx = ev->Get()->ReplicaIdx;
        const auto& groupIdx = ev->Get()->GroupIdx;
        ReplicaGroups[groupIdx].Replicas[idx].IsScheduled = false;
        ReconnectReplica(groupIdx, idx, true);
    }

    std::tuple<ui64, ui64, ui64> DecodeCookie(ui64 cookie) {
        ui64 groupAndIdx = ((1ULL << MAX_REPLICAS_COUNT_EXP) - 1) & cookie;
        ui64 idx = ((1ULL << MAX_REPLICAS_GROUP_COUNT_EXP) - 1) & groupAndIdx;
        ui64 groupIdx = groupAndIdx >> MAX_REPLICAS_GROUP_COUNT_EXP;
        ui64 retries = cookie >> MAX_REPLICAS_COUNT_EXP;
        return {groupIdx, idx, retries};
    }

    ui64 EncodeCookie(ui64 groupIdx, ui64 idx, ui64 reconnectNumber) {
        return idx | (groupIdx << MAX_REPLICAS_GROUP_COUNT_EXP) | (reconnectNumber << MAX_REPLICAS_COUNT_EXP);
    }

    void ClearInfosByReplica(ui32 groupIdx, ui32 replicaIdx) {
        bool isStateSubscribe = (CurrentStateFunc() == &TThis::StateSubscribe);
        TMap<TActorId, TEvStateStorage::TBoardInfoEntry> updates;

        const auto& replica = ReplicaGroups[groupIdx].Replicas[replicaIdx];
        for (auto infoId : replica.Infos) {
            auto infoReplicasIt = InfoReplicas.find(infoId);
            if (infoReplicasIt == InfoReplicas.end()) {
                continue;
            }
            infoReplicasIt->second.erase(EncodeCookie(groupIdx, replicaIdx, 0));
            if (infoReplicasIt->second.empty()) {
                if (isStateSubscribe) {
                    auto& update = updates[infoId];
                    update.Dropped = true;
                }
                InfoReplicas.erase(infoId);
                Info.erase(infoId);
            }
        }
        if (isStateSubscribe && !updates.empty()) {
            auto reply = MakeHolder<TEvStateStorage::TEvBoardInfoUpdate>(
                TEvStateStorage::TEvBoardInfo::EStatus::Ok, Path);
            reply->Updates = std::move(updates);
            Send(Owner, std::move(reply), 0, Cookie);
        }
    }

public:
    static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
        return NKikimrServices::TActivity::BOARD_LOOKUP_ACTOR;
    }

    TBoardLookupActor(
        const TString &path, TActorId owner, EBoardLookupMode mode,
        TBoardRetrySettings boardRetrySettings, ui64 cookie, TDuration lookupTimeout)
        : Path(path)
        , Owner(owner)
        , Cookie(cookie)
        , Mode(mode)
        , Subscriber(Mode == EBoardLookupMode::Subscription)
        , BoardRetrySettings(std::move(boardRetrySettings))
        , LookupTimeout(mode == EBoardLookupMode::SecondWithAllReplies ? lookupTimeout : TDuration{})
    {}

    void Bootstrap() {
        const TActorId proxyId = MakeStateStorageProxyID();
        Send(proxyId, new TEvStateStorage::TEvResolveBoard(Path, Subscriber), IEventHandle::FlagTrackDelivery);
        if (LookupTimeout) {
            Schedule(LookupTimeout, new TEvents::TEvWakeup());
        }
        Become(&TThis::StateResolve);
    }

    STATEFN(StateResolve) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvStateStorage::TEvResolveReplicasList, Handle);
            cFunc(TEvents::TEvWakeup::EventType, NotAvailable);
            cFunc(TEvents::TEvPoisonPill::EventType, PassAway);
            cFunc(TEvents::TEvUndelivered::EventType, NotAvailable);
        }
    }

    STATEFN(StateLookup) {
        switch (ev->GetTypeRewrite()) {
            cFunc(TEvents::TEvWakeup::EventType, FinishCollectingReplies);
            hFunc(TEvStateStorage::TEvReplicaBoardInfo, Handle);
            hFunc(TEvStateStorage::TEvReplicaBoardInfoUpdate, Handle);
            hFunc(TEvents::TEvUndelivered, Handle);
            hFunc(TEvInterconnect::TEvNodeDisconnected, Handle);
            hFunc(TEvStateStorage::TEvReplicaShutdown, Handle);
            hFunc(TEvPrivate::TEvReconnectReplicas, Handle);
            cFunc(TEvStateStorage::TEvResolveReplicasList::EventType, NotAvailable);
            cFunc(TEvents::TEvPoisonPill::EventType, PassAway);
        }
    }

    STATEFN(StateSubscribe) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvStateStorage::TEvReplicaBoardInfo, Handle);
            hFunc(TEvStateStorage::TEvReplicaBoardInfoUpdate, Handle);
            hFunc(TEvents::TEvUndelivered, Handle);
            hFunc(TEvInterconnect::TEvNodeDisconnected, Handle);
            hFunc(TEvStateStorage::TEvReplicaShutdown, Handle);
            hFunc(TEvPrivate::TEvReconnectReplicas, Handle);
            cFunc(TEvStateStorage::TEvResolveReplicasList::EventType, NotAvailable);
            cFunc(TEvents::TEvPoisonPill::EventType, PassAway);
        }
    }
};

IActor* CreateBoardLookupActor(
        const TString &path, const TActorId &owner, EBoardLookupMode mode,
        TBoardRetrySettings boardRetrySettings, ui64 cookie, TDuration lookupTimeout) {
    return new TBoardLookupActor(path, owner, mode, std::move(boardRetrySettings), cookie, lookupTimeout);
}

}

Y_DECLARE_OUT_SPEC(, NKikimr::TBoardLookupActor::TReplica, stream, value) {
    stream << value.Replica.ToString();
}
