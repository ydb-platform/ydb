#include "board_reset.h"
#include "appdata.h"
#include "statestorage_impl.h"
#include "tabletid.h"

#include <ydb/core/protos/config.pb.h>
#include <ydb/library/actors/async/wait_for_event.h>
#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/core/actorsystem.h>
#include <ydb/library/actors/core/interconnect.h>

#include <util/digest/city.h>
#include <util/generic/algorithm.h>
#include <util/string/builder.h>

namespace NKikimr {

TVector<TActorId> SelectBoardResetReplicas(const TStateStorageInfo& info, const TString& path, EBoardResetSelection mode) {
    TVector<TActorId> services;
    const auto hash = CityHash64(path);
    for (size_t i = 0; i < info.RingGroups.size(); ++i) {
        const auto& group = info.RingGroups[i];
        if (mode != EBoardResetSelection::Bootstrap && (group.State == DISCONNECTED || (group.WriteOnly && mode == EBoardResetSelection::Watch))) {
            continue;
        }
        if (!group.NToSelect || group.NToSelect > group.Rings.size()) {
            return {};
        }
        TStateStorageInfo::TSelection selected;
        info.SelectReplicas(hash, &selected, i);
        services.insert(services.end(), selected.begin(), selected.end());
    }
    if (AnyOf(services, [](TActorId id) { return !id.IsService() || !id.NodeId(); })) {
        return {};
    }
    SortUnique(services);
    return services;
}

namespace {

using TBoard = TEvStateStorage;

const NKikimrConfig::TStateStorageConfig* BootstrapBoardConfig() {
    const auto& domains = AppData()->DomainsConfig;
    const auto& config = !domains.HasExplicitStateStorageBoardConfig() && domains.StateStorageSize() == 1
        ? domains.GetStateStorage(0)
        : domains.GetExplicitStateStorageBoardConfig();
    return config.GetSSId() == 1 && config.HasRing() != (config.RingGroupsSize() > 0) ? &config : nullptr;
}

class TBoardResetActor : public TActorBootstrapped<TBoardResetActor> {
    enum class EState { Pending, Accepted, Lost };
    struct TReplica {
        TActorId Service, Instance, Session;
        EState State = EState::Pending;
    };

    const TString Path;
    const TActorId Owner;
    const bool Watch;
    const TDuration Timeout;
    TIntrusiveConstPtr<TStateStorageInfo> Info;
    TVector<TReplica> Replicas;
    size_t Quorum = 0;
    bool Ready = false;

    void PassAway() override {
        Send(MakeStateStorageProxyID(), new TEvents::TEvUnsubscribe());
        if (Watch) {
            for (size_t i = 0; i < Replicas.size(); ++i) {
                const auto& replica = Replicas[i];
                auto msg = MakeHolder<TBoard::TEvReplicaBoardUnsubscribe>(Info->ClusterStateGeneration, Info->ClusterStateGuid);
                msg->Record.SetResetWatch(true);
                SendBoardResetOnSession(replica.Service, replica.Session, msg.Release(), 0, i + 1);
                if (replica.Service.NodeId() != SelfId().NodeId()) {
                    Send(TActivationContext::InterconnectProxy(replica.Service.NodeId()), new TEvents::TEvUnsubscribe());
                }
            }
        }
        TActor::PassAway();
    }

    void Report(bool success) {
        Send(Owner, new TEvBoardReset::TEvResult(Path, success));
        Ready = Watch && success;
        if (!Ready) {
            PassAway();
        }
    }

    void RecordAck(TReplica& replica, IEventHandle& ev) {
        const auto& ack = ev.Get<TBoard::TEvReplicaBoardResetAck>()->Record;
        const bool local = replica.Service.NodeId() == SelfId().NodeId();
        if (!ack.HasReplica() || ActorIdFromProto(ack.GetReplica()) != replica.Service
                || !ev.Sender || ev.Sender.IsService() || ev.Sender.NodeId() != replica.Service.NodeId()
                || bool(ev.InterconnectSession) == local
                || (local && ev.Sender != TActivationContext::ActorSystem()->LookupLocalService(replica.Service))) {
            return;
        }
        const bool accepted = ack.GetApplied() && !AnyOf(Replicas, [&](const auto& other) {
            return other.State == EState::Accepted && other.Instance == ev.Sender;
        });
        replica.Instance = ev.Sender;
        replica.Session = ev.InterconnectSession;
        replica.State = accepted ? EState::Accepted : EState::Lost;
    }

    bool IsProxyReply(const IEventHandle& ev) const {
        return !ev.Cookie && ev.Sender == TActivationContext::ActorSystem()->LookupLocalService(MakeStateStorageProxyID());
    }

    STFUNC(StateWork) {
        const auto type = ev->GetTypeRewrite();
        if (type == TEvents::TEvPoisonPill::EventType) {
            return PassAway();
        }
        if ((type == TEvents::TEvWakeup::EventType && !Ready) || (type == TBoard::EvListBoardResult && IsProxyReply(*ev))) {
            return Report(false);
        }

        const auto source = type == TEvents::TEvUndelivered::EventType ? ev->Get<TEvents::TEvUndelivered>()->SourceType : 0;
        if (source == TBoard::EvListBoard && !ev->Cookie && ev->Sender == MakeStateStorageProxyID()) {
            return Report(false);
        }
        if (!Quorum) {
            return;
        }
        if (type == TEvInterconnect::EvNodeDisconnected && Watch) {
            const auto node = ev->Get<TEvInterconnect::TEvNodeDisconnected>()->NodeId;
            for (auto& replica : Replicas) {
                if (replica.Service.NodeId() == node && (!replica.Session || replica.Session == ev->Sender)) {
                    replica.State = EState::Lost;
                }
            }
        } else {
            if (!ev->Cookie || ev->Cookie > Replicas.size()) {
                return;
            }
            auto& r = Replicas[ev->Cookie - 1];
            if (type == TBoard::EvReplicaBoardResetAck && !Ready && r.State == EState::Pending) {
                RecordAck(r, *ev);
            } else if (Watch && type == TBoard::EvReplicaShutdown && r.Service.NodeId() == ev->Sender.NodeId()
                    && (!r.Instance || (r.Instance == ev->Sender && r.Session == ev->InterconnectSession))) {
                r.State = EState::Lost;
            } else if (r.State == EState::Pending && r.Service == ev->Sender
                    && source == (Watch ? TBoard::EvReplicaBoardLookup : TBoard::EvReplicaBoardReset)) {
                r.State = EState::Lost;
            } else {
                return;
            }
        }

        const size_t accepted = CountIf(Replicas, [](const auto& r) { return r.State == EState::Accepted; });
        const size_t available = Ready ? accepted : CountIf(Replicas, [](const auto& r) { return r.State != EState::Lost; });
        if (available < Quorum) {
            Report(false);
        } else if (!Ready && accepted >= Quorum) {
            Report(true);
        }
    }

public:
    TBoardResetActor(const TString& path, TActorId owner, bool watch, TDuration timeout)
        : Path(path), Owner(owner), Watch(watch), Timeout(timeout)
    {}

    void Bootstrap() {
        Become(&TThis::StateWork, Timeout, new TEvents::TEvWakeup());
        Send(MakeStateStorageProxyID(), new TBoard::TEvListBoard(true), IEventHandle::FlagTrackDelivery);
        TBoard::TEvListBoardResult::TPtr topology;
        do {
            topology = co_await ActorWaitForEvent<TBoard::TEvListBoardResult>(0);
        } while (!IsProxyReply(*topology));
        Info = topology->Get()->Info;
        const auto* bootstrap = BootstrapBoardConfig();
        if (!Info || !bootstrap) {
            co_return Report(false);
        }
        const auto voters = SelectBoardResetReplicas(*BuildStateStorageBoardInfo(*bootstrap), Path, EBoardResetSelection::Bootstrap);
        const auto eligible = SelectBoardResetReplicas(*Info, Path, Watch ? EBoardResetSelection::Watch : EBoardResetSelection::Reset);
        // Current roles and reachability never shrink the bootstrap denominator.
        Quorum = voters.size() / 2 + 1;
        TVector<TActorId> targets;
        std::set_intersection(voters.begin(), voters.end(), eligible.begin(), eligible.end(), std::back_inserter(targets));
        if (targets.size() < Quorum) {
            co_return Report(false);
        }
        for (auto service : targets) {
            Replicas.push_back({service, {}, {}});
            const ui64 cookie = Replicas.size();
            if (Watch) {
                auto msg = MakeHolder<TBoard::TEvReplicaBoardLookup>(Path, false, Info->ClusterStateGeneration, Info->ClusterStateGuid);
                msg->Record.SetResetWatch(true);
                Send(service, std::move(msg), IEventHandle::FlagTrackDelivery | IEventHandle::FlagSubscribeOnSession, cookie);
            } else {
                Send(service, new TBoard::TEvReplicaBoardReset(Path, Info->ClusterStateGeneration, Info->ClusterStateGuid),
                    IEventHandle::FlagTrackDelivery, cookie);
            }
        }
    }
};

} // namespace

bool HasBoardResetQuorum() {
    return BootstrapBoardConfig() != nullptr;
}

TString MakeRediscoveryBoardPath(const TPathId& database) {
    return TStringBuilder() << "rediscovery+" << database.OwnerId << "/" << database.LocalPathId;
}

IActor* CreateBoardResetWatch(const TString& path, TActorId owner) {
    return new TBoardResetActor(path, owner, true, TDuration::Seconds(5));
}

IActor* CreateBoardReset(const TString& path, TActorId owner, TDuration timeout) {
    return new TBoardResetActor(path, owner, false, timeout);
}

} // namespace NKikimr
