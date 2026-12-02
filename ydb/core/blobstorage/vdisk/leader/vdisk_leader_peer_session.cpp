#include "vdisk_leader_peer_session.h"

#include <ydb/core/blobstorage/groupinfo/blobstorage_groupinfo.h>
#include <ydb/core/blobstorage/vdisk/common/vdisk_events.h>
#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/core/hfunc.h>
#include <ydb/library/actors/core/interconnect.h>
#include <util/random/random.h>

#include <type_traits>

namespace NKikimr {
namespace {

using namespace NActors;

enum class EState {
    Initial,
    ReadinessSent,
    HelloSent,
    Connected,
};

enum EVDiskLeaderPeerSessionEvent {
    EvVDiskLeaderPeerRetry = EventSpaceBegin(TEvents::ES_PRIVATE),
};

struct TEvVDiskLeaderPeerRetry : TEventLocal<TEvVDiskLeaderPeerRetry, EvVDiskLeaderPeerRetry> {
    ui64 ConnectionEpoch;
    EState ExpectedState;

    TEvVDiskLeaderPeerRetry(ui64 connectionEpoch, EState expectedState)
        : ConnectionEpoch(connectionEpoch)
        , ExpectedState(expectedState)
    {}
};

class TVDiskLeaderPeerSession : public TActorBootstrapped<TVDiskLeaderPeerSession> {
    const TActorId Parent;
    TIntrusivePtr<TBlobStorageGroupInfo> Info;
    const TVDiskIdShort SelfShort;
    const TVDiskIdShort TargetShort;
    const ui64 RunGuid;
    const TDuration RetryTimeout;
    TVDiskID SelfVDiskId;
    TVDiskID TargetVDiskId;
    TActorId TargetActorId;
    EState State = EState::Initial;
    ui64 ConnectionEpoch = 1;
    ui64 ConnectionCookie;
    TActorId SessionId;
    ui64 RemoteRunGuid = 0;
    ui64 StateSeq;
    google::protobuf::Any LocalState;

    ui64 MakeConnectionCookie() const {
        ui64 cookie;
        do {
            cookie = RandomNumber<ui64>();
        } while (!cookie || cookie == ConnectionCookie);
        return cookie;
    }

    template<typename T>
    bool CheckReply(const TAutoPtr<TEventHandle<T>>& ev) const {
        return ev->Sender == TargetActorId && ev->InterconnectSession == SessionId
            && ev->Cookie == ConnectionEpoch;
    }

    template<typename T>
    bool CheckLeaderReply(const TAutoPtr<TEventHandle<T>>& ev) const {
        return ev->Sender.NodeId() == TargetActorId.NodeId() && ev->InterconnectSession == SessionId
            && ev->Cookie == ConnectionEpoch;
    }

    void SendToTarget(std::unique_ptr<IEventBase> event, const TActorContext& ctx) {
        const ui32 flags = IEventHandle::MakeFlags(TInterconnectChannels::IC_BLOBSTORAGE_SMALL_MSG,
            IEventHandle::FlagTrackDelivery | IEventHandle::FlagSubscribeOnSession);
        auto handle = std::make_unique<IEventHandle>(TargetActorId, SelfId(), event.release(), flags,
            ConnectionEpoch);
        if (SessionId) {
            handle->Rewrite(TEvInterconnect::EvForward, SessionId);
        }
        ctx.Send(handle.release());
    }

    void RequestReadiness(const TActorContext& ctx) {
        if (State != EState::Initial) {
            return;
        }
        auto event = std::make_unique<TEvBlobStorage::TEvVCheckReadiness>(true);
        VDiskIDFromVDiskID(TargetVDiskId, event->Record.MutableVDiskID());
        if (Info->Group) {
            event->Record.MutableRecentGroup()->CopyFrom(*Info->Group);
        }
        SendToTarget(std::move(event), ctx);
        State = EState::ReadinessSent;
        ScheduleRetry(ctx);
    }

    void ScheduleRetry(const TActorContext& ctx) {
        ctx.Schedule(RetryTimeout, new TEvVDiskLeaderPeerRetry(ConnectionEpoch, State));
    }

    void ResetConnection(const TActorContext& ctx) {
        if (State == EState::Connected) {
            ctx.Send(Parent, new TEvVDiskLeaderVDiskDisconnected(TargetVDiskId, RemoteRunGuid, ConnectionEpoch));
        }
        State = EState::Initial;
        RemoteRunGuid = 0;
        ++ConnectionEpoch;
        ConnectionCookie = MakeConnectionCookie();
        ScheduleRetry(ctx);
    }

    void SendHello(const TActorContext& ctx) {
        auto event = std::make_unique<TEvBlobStorage::TEvVDiskLeaderElectionHello>();
        auto& record = event->Record;
        record.SetProtocolVersion(VDiskLeaderElectionProtocolVersion);
        VDiskIDFromVDiskID(SelfVDiskId, record.MutableSourceVDiskID());
        VDiskIDFromVDiskID(TargetVDiskId, record.MutableTargetVDiskID());
        record.SetRunGuid(RunGuid);
        record.SetCookie(ConnectionCookie);
        record.MutableState()->CopyFrom(LocalState);
        record.SetStateSeq(StateSeq);
        SendToTarget(std::move(event), ctx);
        State = EState::HelloSent;
        ScheduleRetry(ctx);
    }

    template<typename T>
    bool ValidateRemoteRecord(const T& record) const {
        return record.GetProtocolVersion() == VDiskLeaderElectionProtocolVersion
            && TargetVDiskId.SameDisk(record.GetSourceVDiskID())
            && SelfVDiskId.SameDisk(record.GetTargetVDiskID())
            && RemoteRunGuid && record.GetRunGuid() == RemoteRunGuid
            && record.HasCookie();
    }

    void HandleReadiness(TEvBlobStorage::TEvVCheckReadinessResult::TPtr& ev, const TActorContext& ctx) {
        if (State != EState::ReadinessSent || !CheckReply(ev)) {
            return;
        }
        const auto& record = ev->Get()->Record;
        if (!record.HasStatus() || record.GetStatus() != NKikimrProto::OK
                || record.GetLeaderElectionProtocolVersion() < VDiskLeaderElectionProtocolVersion) {
            ResetConnection(ctx);
            return;
        }
        SendHello(ctx);
    }

    void HandleHelloResult(TEvBlobStorage::TEvVDiskLeaderElectionHelloResult::TPtr& ev,
            const TActorContext& ctx) {
        if (State != EState::HelloSent || ev->Cookie != ConnectionEpoch) {
            return;
        }
        if (!CheckLeaderReply(ev)) {
            ResetConnection(ctx);
            return;
        }
        const auto& record = ev->Get()->Record;
        const bool valid = record.GetProtocolVersion() == VDiskLeaderElectionProtocolVersion
            && TargetVDiskId.SameDisk(record.GetSourceVDiskID())
            && SelfVDiskId.SameDisk(record.GetTargetVDiskID())
            && record.GetRunGuid() && record.GetRunGuid() != RunGuid
            && record.GetPeerRunGuid() == RunGuid
            && record.GetCookie() == ConnectionCookie
            && record.HasState() && record.HasStateSeq();
        if (!valid) {
            ResetConnection(ctx);
            return;
        }
        RemoteRunGuid = record.GetRunGuid();
        State = EState::Connected;
        ctx.Send(Parent, new TEvVDiskLeaderVDiskConnected(TargetVDiskId, RemoteRunGuid, ConnectionEpoch,
            record.GetStateSeq(), record.GetState(), ConnectionCookie));
    }

    void HandleReadyNotify(TEvBlobStorage::TEvVReadyNotify::TPtr& ev, const TActorContext& ctx) {
        if (ev->Sender == TargetActorId && State == EState::Initial) {
            RequestReadiness(ctx);
        }
    }

    void HandleRetry(TEvVDiskLeaderPeerRetry::TPtr& ev, const TActorContext& ctx) {
        if (ev->Get()->ConnectionEpoch != ConnectionEpoch || ev->Get()->ExpectedState != State) {
            return;
        }
        if (State == EState::ReadinessSent || State == EState::HelloSent) {
            ResetConnection(ctx);
        } else {
            RequestReadiness(ctx);
        }
    }

    void HandleUndelivered(TEvents::TEvUndelivered::TPtr& ev, const TActorContext& ctx) {
        if (ev->Sender == TargetActorId && ev->Cookie == ConnectionEpoch) {
            ResetConnection(ctx);
        }
    }

    void HandleConnected(TEvInterconnect::TEvNodeConnected::TPtr& ev, const TActorContext& ctx) {
        if (ev->Get()->NodeId != TargetActorId.NodeId()) {
            return;
        }
        if (SessionId && SessionId != ev->Sender) {
            ResetConnection(ctx);
        }
        SessionId = ev->Sender;
    }

    void HandleDisconnected(TEvInterconnect::TEvNodeDisconnected::TPtr& ev, const TActorContext& ctx) {
        if (ev->Get()->NodeId != TargetActorId.NodeId() || (SessionId && SessionId != ev->Sender)) {
            return;
        }
        SessionId = {};
        ResetConnection(ctx);
    }

    void HandleGenerationChange(TEvVGenerationChange::TPtr& ev, const TActorContext& ctx) {
        const auto& newInfo = ev->Get()->NewInfo;
        if (newInfo->GroupGeneration <= SelfVDiskId.GroupGeneration) {
            return;
        }
        const ui32 oldNodeId = TargetActorId.NodeId();
        ctx.Send(ctx.ActorSystem()->InterconnectProxy(oldNodeId), new TEvents::TEvUnsubscribe);
        SessionId = {};
        ResetConnection(ctx);
        Info = newInfo;
        SelfVDiskId = ev->Get()->NewVDiskId;
        TargetVDiskId = Info->GetVDiskId(TargetShort);
        TargetActorId = Info->GetActorId(TargetShort);
    }

    void HandleUpdateState(TEvVDiskLeaderPeerUpdateState::TPtr& ev) {
        StateSeq = ev->Get()->StateSeq;
        LocalState = std::move(ev->Get()->State);
    }

    void HandleReset(TEvVDiskLeaderPeerReset::TPtr& ev, const TActorContext& ctx) {
        if (ev->Get()->ConnectionEpoch == ConnectionEpoch) {
            ResetConnection(ctx);
        }
    }

    void HandleSend(TEvVDiskLeaderPeerSend::TPtr& ev, const TActorContext& ctx) {
        if (State != EState::Connected || !ev->Get()->Event) {
            return;
        }
        switch (ev->Get()->Event->Type()) {
            case TEvBlobStorage::EvVDiskLeaderElectionRequestVote:
            case TEvBlobStorage::EvVDiskLeaderElectionHeartbeat:
            case TEvBlobStorage::EvVDiskLeaderElectionLeaderRemoved:
            case TEvBlobStorage::EvVDiskLeaderElectionStateReport:
                SendToTarget(std::move(ev->Get()->Event), ctx);
                break;
            default:
                break;
        }
    }

    template<typename T>
    void HandlePeerMessage(TAutoPtr<TEventHandle<T>>& ev, const TActorContext& ctx) {
        if (State != EState::Connected || !CheckLeaderReply(ev) || !ValidateRemoteRecord(ev->Get()->Record)) {
            return;
        }
        const auto& record = ev->Get()->Record;
        if constexpr (std::is_same_v<T, TEvBlobStorage::TEvVDiskLeaderElectionLeaderRemoved>
                || std::is_same_v<T, TEvBlobStorage::TEvVDiskLeaderElectionStateReport>) {
            if (record.GetCookie() != ConnectionCookie) {
                return;
            }
        }
        const ui64 cookie = record.GetCookie();
        auto event = std::unique_ptr<IEventBase>(ev->ReleaseBase().Release());
        ctx.Send(Parent, new TEvVDiskLeaderPeerMessage(TargetVDiskId, RemoteRunGuid, ConnectionEpoch,
            ConnectionCookie, cookie, std::move(event)));
    }

    void Die(const TActorContext& ctx) override {
        ctx.Send(ctx.ActorSystem()->InterconnectProxy(TargetActorId.NodeId()), new TEvents::TEvUnsubscribe);
        TActor::Die(ctx);
    }

public:
    TVDiskLeaderPeerSession(const TActorId& parent, TIntrusivePtr<TBlobStorageGroupInfo> info,
            TVDiskIdShort self, TVDiskIdShort target, ui64 runGuid, ui64 stateSeq,
            google::protobuf::Any state, TDuration retryTimeout)
        : TActorBootstrapped<TVDiskLeaderPeerSession>("VDISK_LEADER_PEER_SESSION")
        , Parent(parent)
        , Info(std::move(info))
        , SelfShort(self)
        , TargetShort(target)
        , RunGuid(runGuid)
        , RetryTimeout(retryTimeout)
        , ConnectionCookie(RandomNumber<ui64>())
        , StateSeq(stateSeq)
        , LocalState(std::move(state))
    {
        Y_ABORT_UNLESS(Info && RunGuid);
        SelfVDiskId = Info->GetVDiskId(SelfShort);
        TargetVDiskId = Info->GetVDiskId(TargetShort);
        TargetActorId = Info->GetActorId(TargetShort);
        if (!ConnectionCookie) {
            ConnectionCookie = 1;
        }
    }

    void Bootstrap(const TActorContext& ctx) {
        Become(&TVDiskLeaderPeerSession::StateFunc);
        RequestReadiness(ctx);
    }

    STRICT_STFUNC(StateFunc,
        HFunc(TEvBlobStorage::TEvVCheckReadinessResult, HandleReadiness)
        HFunc(TEvBlobStorage::TEvVDiskLeaderElectionHelloResult, HandleHelloResult)
        HFunc(TEvBlobStorage::TEvVReadyNotify, HandleReadyNotify)
        HFunc(TEvVDiskLeaderPeerRetry, HandleRetry)
        HFunc(TEvents::TEvUndelivered, HandleUndelivered)
        HFunc(TEvInterconnect::TEvNodeConnected, HandleConnected)
        HFunc(TEvInterconnect::TEvNodeDisconnected, HandleDisconnected)
        HFunc(TEvVGenerationChange, HandleGenerationChange)
        hFunc(TEvVDiskLeaderPeerUpdateState, HandleUpdateState)
        HFunc(TEvVDiskLeaderPeerReset, HandleReset)
        HFunc(TEvVDiskLeaderPeerSend, HandleSend)
        HFunc(TEvBlobStorage::TEvVDiskLeaderElectionRequestVoteResult, HandlePeerMessage)
        HFunc(TEvBlobStorage::TEvVDiskLeaderElectionHeartbeatResult, HandlePeerMessage)
        HFunc(TEvBlobStorage::TEvVDiskLeaderElectionLeaderRemoved, HandlePeerMessage)
        HFunc(TEvBlobStorage::TEvVDiskLeaderElectionStateReport, HandlePeerMessage)
        CFunc(TEvents::TSystem::PoisonPill, Die)
    )
};

} // namespace

IActor* CreateVDiskLeaderPeerSession(const TActorId& parent, TIntrusivePtr<TBlobStorageGroupInfo> info,
        TVDiskIdShort self, TVDiskIdShort target, ui64 runGuid, ui64 stateSeq,
        google::protobuf::Any state, TDuration retryTimeout) {
    return new TVDiskLeaderPeerSession(parent, std::move(info), self, target, runGuid, stateSeq,
        std::move(state), retryTimeout);
}

} // namespace NKikimr
