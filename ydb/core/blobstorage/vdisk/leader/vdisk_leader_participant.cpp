#include "vdisk_leader_participant.h"

#include "vdisk_leader_peer_session.h"
#include "vdisk_leader_quorum.h"

#include <ydb/core/blobstorage/groupinfo/blobstorage_groupinfo.h>
#include <ydb/core/blobstorage/vdisk/common/vdisk_events.h>
#include <ydb/core/blobstorage/vdisk/metadata/metadata_actor.h>
#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/core/hfunc.h>
#include <util/random/random.h>

#include <optional>

namespace NKikimr {
namespace {

using namespace NActors;

using TElectionState = NKikimrVDiskData::TElectionState;
using TRequestVote = TEvBlobStorage::TEvVDiskLeaderElectionRequestVote;
using TRequestVoteResult = TEvBlobStorage::TEvVDiskLeaderElectionRequestVoteResult;

enum EVDiskLeaderParticipantEvent {
    EvVDiskLeaderElectionTimeout = EventSpaceBegin(TEvents::ES_PRIVATE),
};

struct TEvVDiskLeaderElectionTimeout : TEventLocal<TEvVDiskLeaderElectionTimeout, EvVDiskLeaderElectionTimeout> {
    ui64 TimeoutEpoch;

    explicit TEvVDiskLeaderElectionTimeout(ui64 timeoutEpoch)
        : TimeoutEpoch(timeoutEpoch)
    {}
};

class TVDiskLeaderElectionParticipant : public TActorBootstrapped<TVDiskLeaderElectionParticipant> {
    struct TPeer {
        ui32 OrderNumber;
        TVDiskID VDiskId;
        TActorId ActorId{};
        bool Connected = false;
        ui64 RemoteRunGuid = 0;
        ui64 ConnectionEpoch = 0;
        ui64 ConnectionCookie = 0;
        ui64 OutstandingVoteCookie = 0;
        bool VoteGranted = false;
    };

    enum class EMetadataOperation {
        GenerationReset,
        SelfVote,
        VoteGrant,
    };

    struct TPendingMetadata {
        EMetadataOperation Operation;
        ui64 Cookie;
        ui32 Generation;
        ui64 Term = 0;
        TVDiskID VotedFor{};
        ui64 CandidateRunGuid = 0;
        TActorId ReplyTo{};
        ui64 ReplyEnvelopeCookie = 0;
        ui64 RequestCookie = 0;
    };

    TIntrusivePtr<TBlobStorageGroupInfo> Info;
    TVDiskID SelfVDiskId;
    const TActorId Skeleton;
    const TActorId MetadataActor;
    const TVDiskLeaderElectionSettings Settings;
    const ui64 RunGuid;
    TVector<TPeer> Peers;

    TMaybe<TElectionState> RecoveredElection;
    bool RecoveryOutstanding;
    bool RecoveryInvalid = false;
    bool GenerationDurable = false;
    ui64 CurrentTerm = 0;
    bool HasVotedFor = false;
    TVDiskID VotedFor;
    ui64 CandidateRunGuid = 0;
    std::optional<TPendingMetadata> PendingMetadata;

    ui64 StateSeq;
    google::protobuf::Any State;
    ui64 TimeoutEpoch = 0;
    ui64 LastCookie;
    bool CampaignActive = false;
    bool Leader = false;

    static ui64 MakeNonzeroRandom() {
        ui64 value;
        do {
            value = RandomNumber<ui64>();
        } while (!value);
        return value;
    }

    ui64 MakeCookie() {
        do {
            ++LastCookie;
        } while (!LastCookie);
        return LastCookie;
    }

    static bool IsEligible(const google::protobuf::Any& state) {
        NKikimrBlobStorage::TVDiskOperatingState operatingState;
        if (!state.UnpackTo(&operatingState)) {
            return false;
        }
        return operatingState.GetStatus() == NKikimrBlobStorage::EVDiskStatus::READY
            || operatingState.GetStatus() == NKikimrBlobStorage::EVDiskStatus::REPLICATING;
    }

    bool IsEligible() const {
        return IsEligible(State) && !Info->IsFailRealmExcluded(SelfVDiskId.FailRealm);
    }

    bool IsCurrentMember(const TVDiskID& id) const {
        return id.SameGroupAndGeneration(SelfVDiskId) && Info->IsValidId(id)
            && Info->GetVDiskId(TVDiskIdShort(id)) == id;
    }

    bool CanParticipate() const {
        return GenerationDurable && !RecoveryOutstanding && !RecoveryInvalid && IsEligible();
    }

    TElectionState MakeElectionState(ui64 term, const TVDiskID* votedFor, ui64 candidateRunGuid) const {
        TElectionState state;
        state.SetGroupId(SelfVDiskId.GroupID.GetRawId());
        state.SetGroupGeneration(SelfVDiskId.GroupGeneration);
        state.SetCurrentTerm(term);
        if (votedFor) {
            VDiskIDFromVDiskID(*votedFor, state.MutableVotedFor());
            state.SetCandidateRunGuid(candidateRunGuid);
        }
        return state;
    }

    bool RestoreElection(const TElectionState& recovered) {
        if (recovered.GetGroupId() != SelfVDiskId.GroupID.GetRawId()
                || recovered.GetGroupGeneration() != SelfVDiskId.GroupGeneration) {
            return false;
        }
        CurrentTerm = recovered.GetCurrentTerm();
        HasVotedFor = recovered.HasVotedFor();
        CandidateRunGuid = recovered.GetCandidateRunGuid();
        if (!HasVotedFor) {
            VotedFor = {};
            return CandidateRunGuid == 0;
        }
        VotedFor = VDiskIDFromVDiskID(recovered.GetVotedFor());
        if (!CurrentTerm || !CandidateRunGuid || !IsCurrentMember(VotedFor)) {
            HasVotedFor = false;
            VotedFor = {};
            CandidateRunGuid = 0;
            return false;
        }
        return true;
    }

    void ResetVotingState() {
        CurrentTerm = 0;
        HasVotedFor = false;
        VotedFor = {};
        CandidateRunGuid = 0;
    }

    void ResetElectionTimeout(const TActorContext& ctx) {
        ++TimeoutEpoch;
        if (PendingMetadata || !CanParticipate() || Leader) {
            return;
        }
        const TDuration spread = Settings.ElectionTimeoutMax - Settings.ElectionTimeoutMin;
        const TDuration timeout = Settings.ElectionTimeoutMin
            + TDuration::FromValue(RandomNumber<ui64>(spread.GetValue() + 1));
        ctx.Schedule(timeout, new TEvVDiskLeaderElectionTimeout(TimeoutEpoch));
    }

    void InvalidateCampaign() {
        CampaignActive = false;
        for (auto& peer : Peers) {
            peer.OutstandingVoteCookie = 0;
            peer.VoteGranted = false;
        }
    }

    void CreatePeers(const TActorContext& ctx) {
        Y_ABORT_UNLESS(Peers.empty());
        for (const auto& disk : Info->GetVDisks()) {
            const TVDiskID id = Info->GetVDiskId(disk.OrderNumber);
            if (id == SelfVDiskId) {
                continue;
            }
            TPeer peer{
                .OrderNumber = disk.OrderNumber,
                .VDiskId = id,
            };
            peer.ActorId = ctx.Register(CreateVDiskLeaderPeerSession(SelfId(), Info,
                TVDiskIdShort(SelfVDiskId), TVDiskIdShort(id), RunGuid, StateSeq, State,
                Settings.PeerRetryTimeout));
            Peers.push_back(std::move(peer));
        }
    }

    void ActivateGeneration(const TActorContext& ctx) {
        if (Peers.empty()) {
            CreatePeers(ctx);
        } else {
            for (const auto& peer : Peers) {
                ctx.Send(peer.ActorId, new TEvVGenerationChange(SelfVDiskId, Info));
            }
        }
        ResetElectionTimeout(ctx);
    }

    void StartMetadata(TPendingMetadata pending, const TActorContext& ctx) {
        Y_ABORT_UNLESS(!PendingMetadata);
        const TVDiskID* votedFor = pending.Operation == EMetadataOperation::GenerationReset ? nullptr : &pending.VotedFor;
        auto event = std::make_unique<TEvCommitVDiskMetadata>(
            MakeElectionState(pending.Term, votedFor, pending.CandidateRunGuid));
        const ui64 cookie = pending.Cookie;
        PendingMetadata = std::move(pending);
        ctx.Send(new IEventHandle(MetadataActor, SelfId(), event.release(), 0, cookie));
    }

    void StartGenerationReset(const TActorContext& ctx) {
        if (PendingMetadata || GenerationDurable || RecoveryOutstanding || RecoveryInvalid) {
            return;
        }
        TPendingMetadata pending{
            .Operation = EMetadataOperation::GenerationReset,
            .Cookie = MakeCookie(),
            .Generation = SelfVDiskId.GroupGeneration,
        };
        StartMetadata(std::move(pending), ctx);
    }

    void ResolveElectionState(const TActorContext& ctx) {
        if (PendingMetadata) {
            return;
        }
        if (RecoveryOutstanding) {
            if (!RecoveredElection) {
                RecoveryOutstanding = false;
                ResetVotingState();
                GenerationDurable = true;
            } else {
                const ui32 recoveredGeneration = RecoveredElection->GetGroupGeneration();
                if (SelfVDiskId.GroupGeneration < recoveredGeneration) {
                    return;
                }
                if (SelfVDiskId.GroupGeneration == recoveredGeneration) {
                    RecoveryOutstanding = false;
                    if (!RestoreElection(*RecoveredElection)) {
                        RecoveryInvalid = true;
                        return;
                    }
                    GenerationDurable = true;
                } else {
                    RecoveryOutstanding = false;
                }
            }
        }
        if (!GenerationDurable) {
            StartGenerationReset(ctx);
            return;
        }
        ActivateGeneration(ctx);
    }

    void StartCampaign(const TActorContext& ctx) {
        if (PendingMetadata || !CanParticipate() || Leader || CurrentTerm == Max<ui64>()) {
            return;
        }
        InvalidateCampaign();
        TPendingMetadata pending{
            .Operation = EMetadataOperation::SelfVote,
            .Cookie = MakeCookie(),
            .Generation = SelfVDiskId.GroupGeneration,
            .Term = CurrentTerm + 1,
            .VotedFor = SelfVDiskId,
            .CandidateRunGuid = RunGuid,
        };
        StartMetadata(std::move(pending), ctx);
    }

    void SendRequestVote(TPeer& peer, const TActorContext& ctx) {
        if (!CampaignActive || !peer.Connected || !peer.RemoteRunGuid || peer.OutstandingVoteCookie) {
            return;
        }
        const ui64 cookie = MakeCookie();
        peer.OutstandingVoteCookie = cookie;
        auto event = std::make_unique<TRequestVote>();
        auto& record = event->Record;
        record.SetProtocolVersion(VDiskLeaderElectionProtocolVersion);
        VDiskIDFromVDiskID(SelfVDiskId, record.MutableSourceVDiskID());
        VDiskIDFromVDiskID(peer.VDiskId, record.MutableTargetVDiskID());
        record.SetRunGuid(RunGuid);
        record.SetCookie(cookie);
        record.SetTerm(CurrentTerm);
        ctx.Send(peer.ActorId, new TEvVDiskLeaderPeerSend(std::move(event)));
    }

    void EvaluateVotes(const TActorContext& ctx) {
        if (!CampaignActive || Leader || !CanParticipate()) {
            return;
        }
        TBlobStorageGroupInfo::TGroupVDisks votes(&Info->GetTopology());
        votes += TBlobStorageGroupInfo::TGroupVDisks(&Info->GetTopology(), SelfVDiskId);
        for (const auto& peer : Peers) {
            if (peer.VoteGranted) {
                votes += TBlobStorageGroupInfo::TGroupVDisks(&Info->GetTopology(), peer.VDiskId);
            }
        }
        if (!HasVDiskLeaderQuorum(*Info, votes)) {
            return;
        }
        Leader = true;
        CampaignActive = false;
        ++TimeoutEpoch;
        for (auto& peer : Peers) {
            peer.OutstandingVoteCookie = 0;
        }
        ctx.Send(Skeleton, new TEvVDiskLeaderElected(SelfVDiskId, CurrentTerm, RunGuid));
    }

    std::unique_ptr<TRequestVoteResult> MakeVoteResult(const TVDiskID& target, ui64 requestCookie,
            ui64 term, bool granted) const {
        auto result = std::make_unique<TRequestVoteResult>();
        auto& record = result->Record;
        record.SetProtocolVersion(VDiskLeaderElectionProtocolVersion);
        VDiskIDFromVDiskID(SelfVDiskId, record.MutableSourceVDiskID());
        VDiskIDFromVDiskID(target, record.MutableTargetVDiskID());
        record.SetRunGuid(RunGuid);
        record.SetCookie(requestCookie);
        record.SetTerm(term);
        record.SetVoteGranted(granted);
        record.MutableState()->CopyFrom(State);
        record.SetStateSeq(StateSeq);
        return result;
    }

    void SendVoteResult(const TActorId& recipient, const TVDiskID& target, ui64 requestCookie,
            ui64 envelopeCookie, ui64 term, bool granted, const TActorContext& ctx) {
        ctx.Send(recipient, MakeVoteResult(target, requestCookie, term, granted).release(), 0, envelopeCookie);
    }

    void HandleHello(TEvBlobStorage::TEvVDiskLeaderElectionHello::TPtr& ev, const TActorContext& ctx) {
        if (!CanParticipate()) {
            return;
        }
        const auto& record = ev->Get()->Record;
        const TVDiskID source = VDiskIDFromVDiskID(record.GetSourceVDiskID());
        if (record.GetProtocolVersion() != VDiskLeaderElectionProtocolVersion
                || source == SelfVDiskId || !IsCurrentMember(source)
                || !SelfVDiskId.SameDisk(record.GetTargetVDiskID())
                || !record.GetRunGuid() || record.GetRunGuid() == RunGuid
                || !record.HasCookie() || !record.GetCookie()
                || !record.HasState() || !record.HasStateSeq()) {
            return;
        }
        auto result = std::make_unique<TEvBlobStorage::TEvVDiskLeaderElectionHelloResult>();
        auto& reply = result->Record;
        reply.SetProtocolVersion(VDiskLeaderElectionProtocolVersion);
        VDiskIDFromVDiskID(SelfVDiskId, reply.MutableSourceVDiskID());
        VDiskIDFromVDiskID(source, reply.MutableTargetVDiskID());
        reply.SetRunGuid(RunGuid);
        reply.SetCookie(record.GetCookie());
        reply.SetPeerRunGuid(record.GetRunGuid());
        reply.MutableState()->CopyFrom(State);
        reply.SetStateSeq(StateSeq);
        ctx.Send(ev->Sender, result.release(), 0, ev->Cookie);
    }

    void HandleRequestVote(TRequestVote::TPtr& ev, const TActorContext& ctx) {
        if (PendingMetadata) {
            return;
        }
        const auto& record = ev->Get()->Record;
        const TVDiskID source = VDiskIDFromVDiskID(record.GetSourceVDiskID());
        if (!GenerationDurable || RecoveryOutstanding || RecoveryInvalid) {
            return;
        }
        auto reject = [&] {
            SendVoteResult(ev->Sender, source, record.GetCookie(), ev->Cookie, CurrentTerm, false, ctx);
        };
        if (record.GetProtocolVersion() != VDiskLeaderElectionProtocolVersion
                || source == SelfVDiskId || !IsCurrentMember(source)
                || !SelfVDiskId.SameDisk(record.GetTargetVDiskID())
                || !record.GetRunGuid() || record.GetRunGuid() == RunGuid
                || !record.HasCookie() || !record.GetCookie() || !record.GetTerm()) {
            reject();
            return;
        }
        if (!IsEligible() || record.GetTerm() < CurrentTerm) {
            reject();
            return;
        }
        const bool sameCandidate = HasVotedFor && VotedFor == source && CandidateRunGuid == record.GetRunGuid();
        if (record.GetTerm() == CurrentTerm && sameCandidate) {
            SendVoteResult(ev->Sender, source, record.GetCookie(), ev->Cookie, CurrentTerm, true, ctx);
            ResetElectionTimeout(ctx);
            return;
        }
        if (record.GetTerm() == CurrentTerm && HasVotedFor) {
            reject();
            return;
        }
        TPendingMetadata pending{
            .Operation = EMetadataOperation::VoteGrant,
            .Cookie = MakeCookie(),
            .Generation = SelfVDiskId.GroupGeneration,
            .Term = record.GetTerm(),
            .VotedFor = source,
            .CandidateRunGuid = record.GetRunGuid(),
            .ReplyTo = ev->Sender,
            .ReplyEnvelopeCookie = ev->Cookie,
            .RequestCookie = record.GetCookie(),
        };
        StartMetadata(std::move(pending), ctx);
    }

    TPeer* FindPeer(const TActorId& actorId) {
        for (auto& peer : Peers) {
            if (peer.ActorId == actorId) {
                return &peer;
            }
        }
        return nullptr;
    }

    void HandleConnected(TEvVDiskLeaderVDiskConnected::TPtr& ev, const TActorContext& ctx) {
        auto* peer = FindPeer(ev->Sender);
        if (!peer || ev->Get()->VDiskId != peer->VDiskId || !ev->Get()->RunGuid
                || ev->Get()->RunGuid == RunGuid || !ev->Get()->ConnectionEpoch
                || !ev->Get()->ConnectionCookie) {
            return;
        }
        peer->Connected = true;
        peer->RemoteRunGuid = ev->Get()->RunGuid;
        peer->ConnectionEpoch = ev->Get()->ConnectionEpoch;
        peer->ConnectionCookie = ev->Get()->ConnectionCookie;
        peer->VoteGranted = false;
        peer->OutstandingVoteCookie = 0;
        SendRequestVote(*peer, ctx);
    }

    void HandleDisconnected(TEvVDiskLeaderVDiskDisconnected::TPtr& ev) {
        auto* peer = FindPeer(ev->Sender);
        if (!peer || !peer->Connected || !ev->Get()->VDiskId.SameExceptGeneration(peer->VDiskId)
                || ev->Get()->RunGuid != peer->RemoteRunGuid
                || ev->Get()->ConnectionEpoch != peer->ConnectionEpoch) {
            return;
        }
        peer->Connected = false;
        peer->VoteGranted = false;
        peer->OutstandingVoteCookie = 0;
        peer->RemoteRunGuid = 0;
    }

    void HandlePeerMessage(TEvVDiskLeaderPeerMessage::TPtr& ev, const TActorContext& ctx) {
        auto* peer = FindPeer(ev->Sender);
        auto* result = dynamic_cast<TRequestVoteResult*>(ev->Get()->Event.get());
        if (!peer || !result || !CampaignActive || Leader || !CanParticipate()) {
            return;
        }
        const auto& message = *ev->Get();
        const auto& record = result->Record;
        if (!peer->Connected || message.VDiskId != peer->VDiskId
                || message.RunGuid != peer->RemoteRunGuid || !message.RunGuid
                || message.ConnectionEpoch != peer->ConnectionEpoch
                || message.ConnectionCookie != peer->ConnectionCookie
                || !peer->OutstandingVoteCookie
                || message.Cookie != peer->OutstandingVoteCookie
                || record.GetProtocolVersion() != VDiskLeaderElectionProtocolVersion
                || !peer->VDiskId.SameDisk(record.GetSourceVDiskID())
                || !SelfVDiskId.SameDisk(record.GetTargetVDiskID())
                || record.GetRunGuid() != peer->RemoteRunGuid
                || record.GetCookie() != peer->OutstandingVoteCookie
                || record.GetTerm() != CurrentTerm) {
            return;
        }
        if (!record.HasState() || !record.HasStateSeq() || !IsEligible(record.GetState())
                || Info->IsFailRealmExcluded(peer->VDiskId.FailRealm)) {
            return;
        }
        peer->OutstandingVoteCookie = 0;
        if (!record.GetVoteGranted()) {
            return;
        }
        peer->VoteGranted = true;
        EvaluateVotes(ctx);
    }

    void HandleMetadataDone(TEvCommitVDiskMetadataDone::TPtr& ev, const TActorContext& ctx) {
        if (ev->Sender != MetadataActor || !PendingMetadata || ev->Cookie != PendingMetadata->Cookie) {
            return;
        }
        const auto pending = std::move(*PendingMetadata);
        PendingMetadata.reset();
        if (pending.Generation != SelfVDiskId.GroupGeneration) {
            ResolveElectionState(ctx);
            return;
        }
        if (pending.Operation == EMetadataOperation::GenerationReset) {
            if (ev->Get()->Status == NKikimrProto::OK) {
                GenerationDurable = true;
                ResetVotingState();
                ActivateGeneration(ctx);
            }
            return;
        }
        if (ev->Get()->Status != NKikimrProto::OK) {
            if (pending.Operation == EMetadataOperation::VoteGrant) {
                SendVoteResult(pending.ReplyTo, pending.VotedFor, pending.RequestCookie,
                    pending.ReplyEnvelopeCookie, CurrentTerm, false, ctx);
            }
            ResetElectionTimeout(ctx);
            return;
        }
        CurrentTerm = pending.Term;
        HasVotedFor = true;
        VotedFor = pending.VotedFor;
        CandidateRunGuid = pending.CandidateRunGuid;
        if (pending.Operation == EMetadataOperation::VoteGrant) {
            SendVoteResult(pending.ReplyTo, pending.VotedFor, pending.RequestCookie,
                pending.ReplyEnvelopeCookie, CurrentTerm, IsEligible(), ctx);
            ResetElectionTimeout(ctx);
            return;
        }
        if (!CanParticipate()) {
            return;
        }
        CampaignActive = true;
        for (auto& peer : Peers) {
            peer.VoteGranted = false;
            SendRequestVote(peer, ctx);
        }
        EvaluateVotes(ctx);
        ResetElectionTimeout(ctx);
    }

    void HandleTimeout(TEvVDiskLeaderElectionTimeout::TPtr& ev, const TActorContext& ctx) {
        if (ev->Get()->TimeoutEpoch != TimeoutEpoch) {
            return;
        }
        StartCampaign(ctx);
    }

    void HandleGenerationChange(TEvVGenerationChange::TPtr& ev, const TActorContext& ctx) {
        const auto& newInfo = ev->Get()->NewInfo;
        if (newInfo->GroupGeneration <= SelfVDiskId.GroupGeneration) {
            return;
        }
        Info = newInfo;
        SelfVDiskId = ev->Get()->NewVDiskId;
        Y_ABORT_UNLESS(SelfVDiskId == Info->GetVDiskId(TVDiskIdShort(SelfVDiskId)));
        ++TimeoutEpoch;
        InvalidateCampaign();
        Leader = false;
        ResetVotingState();
        GenerationDurable = false;
        RecoveryInvalid = false;
        for (auto& peer : Peers) {
            peer.VDiskId = Info->GetVDiskId(peer.OrderNumber);
            peer.Connected = false;
            peer.RemoteRunGuid = 0;
            peer.ConnectionEpoch = 0;
            peer.ConnectionCookie = 0;
        }
        ResolveElectionState(ctx);
    }

    void HandleUpdateState(TEvVDiskLeaderUpdateState::TPtr& ev, const TActorContext& ctx) {
        if (ev->Get()->StateSeq <= StateSeq) {
            return;
        }
        StateSeq = ev->Get()->StateSeq;
        State = std::move(ev->Get()->State);
        for (const auto& peer : Peers) {
            ctx.Send(peer.ActorId, new TEvVDiskLeaderPeerUpdateState(StateSeq, State));
        }
        if (!IsEligible()) {
            ++TimeoutEpoch;
            InvalidateCampaign();
            return;
        }
        ResetElectionTimeout(ctx);
    }

    void Die(const TActorContext& ctx) override {
        for (const auto& peer : Peers) {
            ctx.Send(peer.ActorId, new TEvents::TEvPoisonPill);
        }
        TActor::Die(ctx);
    }

public:
    TVDiskLeaderElectionParticipant(TIntrusivePtr<TBlobStorageGroupInfo> info, TVDiskID selfVDiskId,
            TMaybe<TElectionState> recoveredElection, const TActorId& skeleton, const TActorId& metadataActor,
            ui64 stateSeq, google::protobuf::Any state, TVDiskLeaderElectionSettings settings)
        : TActorBootstrapped<TVDiskLeaderElectionParticipant>("VDISK_LEADER_ELECTION")
        , Info(std::move(info))
        , SelfVDiskId(selfVDiskId)
        , Skeleton(skeleton)
        , MetadataActor(metadataActor)
        , Settings(settings)
        , RunGuid(MakeNonzeroRandom())
        , RecoveredElection(std::move(recoveredElection))
        , RecoveryOutstanding(true)
        , StateSeq(stateSeq)
        , State(std::move(state))
        , LastCookie(MakeNonzeroRandom())
    {
        Y_ABORT_UNLESS(Info && MetadataActor);
        Y_ABORT_UNLESS(SelfVDiskId == Info->GetVDiskId(TVDiskIdShort(SelfVDiskId)));
        Y_ABORT_UNLESS(Settings.ElectionTimeoutMin > TDuration::Zero()
            && Settings.ElectionTimeoutMax >= Settings.ElectionTimeoutMin);
    }

    void Bootstrap(const TActorContext& ctx) {
        Become(&TVDiskLeaderElectionParticipant::StateFunc);
        ResolveElectionState(ctx);
    }

    STRICT_STFUNC(StateFunc,
        HFunc(TEvBlobStorage::TEvVDiskLeaderElectionHello, HandleHello)
        HFunc(TRequestVote, HandleRequestVote)
        HFunc(TEvVDiskLeaderVDiskConnected, HandleConnected)
        hFunc(TEvVDiskLeaderVDiskDisconnected, HandleDisconnected)
        HFunc(TEvVDiskLeaderPeerMessage, HandlePeerMessage)
        HFunc(TEvCommitVDiskMetadataDone, HandleMetadataDone)
        HFunc(TEvVDiskLeaderElectionTimeout, HandleTimeout)
        HFunc(TEvVGenerationChange, HandleGenerationChange)
        HFunc(TEvVDiskLeaderUpdateState, HandleUpdateState)
        CFunc(TEvents::TSystem::PoisonPill, Die)
    )
};

} // namespace

IActor* CreateVDiskLeaderElectionParticipant(TIntrusivePtr<TBlobStorageGroupInfo> info,
        TVDiskID selfVDiskId, TMaybe<TElectionState> recoveredElection, const TActorId& skeleton,
        const TActorId& metadataActor, ui64 stateSeq, google::protobuf::Any state,
        TVDiskLeaderElectionSettings settings) {
    return new TVDiskLeaderElectionParticipant(std::move(info), selfVDiskId, std::move(recoveredElection),
        skeleton, metadataActor, stateSeq, std::move(state), settings);
}

} // namespace NKikimr
