#include "vdisk_leader_participant.h"

#include "vdisk_leader_peer_session.h"
#include "vdisk_leader_quorum.h"

#include <ydb/core/blobstorage/groupinfo/blobstorage_groupinfo.h>
#include <ydb/core/blobstorage/vdisk/common/vdisk_events.h>
#include <ydb/core/blobstorage/vdisk/metadata/metadata_actor.h>
#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/core/hfunc.h>
#include <util/random/random.h>

#include <algorithm>
#include <deque>
#include <optional>
#include <vector>

namespace NKikimr {
namespace {

using namespace NActors;

using TElectionState = NKikimrVDiskData::TElectionState;
using TRequestVote = TEvBlobStorage::TEvVDiskLeaderElectionRequestVote;
using TRequestVoteResult = TEvBlobStorage::TEvVDiskLeaderElectionRequestVoteResult;
using THeartbeat = TEvBlobStorage::TEvVDiskLeaderElectionHeartbeat;
using THeartbeatResult = TEvBlobStorage::TEvVDiskLeaderElectionHeartbeatResult;
using TLeaderRemoved = TEvBlobStorage::TEvVDiskLeaderElectionLeaderRemoved;
using TStateReport = TEvBlobStorage::TEvVDiskLeaderElectionStateReport;
using TRemovalReason = NKikimrBlobStorage::TEvVDiskLeaderElectionLeaderRemoved::EReason;

enum EVDiskLeaderParticipantEvent {
    EvVDiskLeaderElectionTimeout = EventSpaceBegin(TEvents::ES_PRIVATE),
    EvVDiskLeaderHeartbeat,
};

struct TEvVDiskLeaderElectionTimeout : TEventLocal<TEvVDiskLeaderElectionTimeout, EvVDiskLeaderElectionTimeout> {
    ui64 TimeoutEpoch;

    explicit TEvVDiskLeaderElectionTimeout(ui64 timeoutEpoch)
        : TimeoutEpoch(timeoutEpoch)
    {}
};

struct TEvVDiskLeaderHeartbeat : TEventLocal<TEvVDiskLeaderHeartbeat, EvVDiskLeaderHeartbeat> {
    ui64 LeaderEpoch;

    explicit TEvVDiskLeaderHeartbeat(ui64 leaderEpoch)
        : LeaderEpoch(leaderEpoch)
    {}
};

class TVDiskLeaderElectionParticipant : public TActorBootstrapped<TVDiskLeaderElectionParticipant> {
    struct THeartbeatCorrelation {
        ui64 Cookie;
        ui64 Seq;
        TMonotonic Deadline;
    };

    struct TPeer {
        ui32 OrderNumber;
        TVDiskID VDiskId;
        TActorId ActorId{};
        bool Connected = false;
        ui64 RemoteRunGuid = 0;
        ui64 ConnectionEpoch = 0;
        ui64 ConnectionCookie = 0;
        std::optional<ui64> RunGuidProbeAfterEpoch;
        TActorId IncomingActorId{};
        ui64 IncomingRunGuid = 0;
        ui64 IncomingConnectionEpoch = 0;
        ui64 IncomingConnectionCookie = 0;
        ui64 OutstandingVoteCookie = 0;
        bool VoteGranted = false;
        bool LeaderConnected = false;
        ui64 StateSeq = 0;
        google::protobuf::Any State;
        TMonotonic LeaseDeadline;
        std::deque<THeartbeatCorrelation> OutstandingHeartbeats;
    };

    struct TRemoteLeader {
        TVDiskID LeaderId;
        ui64 Term;
        ui64 LeaderRunGuid;
        TActorId PeerActorId;
        ui64 ConnectionEpoch;
        ui64 ConnectionCookie = 0;
        ui64 QuorumEpoch = 0;
    };

    enum class EMetadataOperation {
        GenerationReset,
        SelfVote,
        VoteGrant,
        LeaderAccept,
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
        std::optional<NKikimrBlobStorage::TEvVDiskLeaderElectionHeartbeat> Heartbeat;
    };

    TIntrusivePtr<TBlobStorageGroupInfo> Info;
    TVDiskID SelfVDiskId;
    const TActorId Skeleton;
    const TActorId MetadataActor;
    const TVDiskLeaderElectionSettings Settings;
    const ui64 RunGuid;
    std::vector<TPeer> Peers;

    std::optional<TElectionState> RecoveredElection;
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
    ui64 LeaderEpoch = 0;
    ui64 HeartbeatSeq = 0;
    ui64 LeaderQuorumEpoch = 0;
    std::vector<TVDiskID> LeaderConnectedVDisks;
    bool LeaderHasQuorum = false;
    std::optional<TRemoteLeader> RemoteLeader;
    std::optional<TRemoteLeader> RemovedRemoteLeader;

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

    TPeer* FindPeer(const TActorId& actorId) {
        for (auto& peer : Peers) {
            if (peer.ActorId == actorId) {
                return &peer;
            }
        }
        return nullptr;
    }

    TPeer* FindPeer(const TVDiskID& vdiskId) {
        for (auto& peer : Peers) {
            if (peer.VDiskId == vdiskId) {
                return &peer;
            }
        }
        return nullptr;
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
        const bool hasVote = pending.Operation == EMetadataOperation::SelfVote
            || pending.Operation == EMetadataOperation::VoteGrant;
        auto event = std::make_unique<TEvCommitVDiskMetadata>(
            MakeElectionState(pending.Term, hasVote ? &pending.VotedFor : nullptr, pending.CandidateRunGuid));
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

    std::vector<TVDiskID> CollectLeaderConnectedVDisks() const {
        std::vector<TVDiskID> connected{SelfVDiskId};
        for (const auto& peer : Peers) {
            if (peer.LeaderConnected) {
                connected.push_back(peer.VDiskId);
            }
        }
        return connected;
    }

    bool CheckLeaderQuorum(const std::vector<TVDiskID>& connected) const {
        TBlobStorageGroupInfo::TGroupVDisks disks(&Info->GetTopology());
        for (const auto& id : connected) {
            disks += TBlobStorageGroupInfo::TGroupVDisks(&Info->GetTopology(), id);
        }
        return HasVDiskLeaderQuorum(*Info, disks);
    }

    NKikimrBlobStorage::TVDiskLeaderElectionQuorumSnapshot MakeLeaderSnapshot() const {
        NKikimrBlobStorage::TVDiskLeaderElectionQuorumSnapshot snapshot;
        snapshot.SetQuorumEpoch(LeaderQuorumEpoch);
        for (const auto& id : LeaderConnectedVDisks) {
            VDiskIDFromVDiskID(id, snapshot.AddConnectedVDisks());
        }
        snapshot.SetHasQuorum(LeaderHasQuorum);
        return snapshot;
    }

    void SendLeaderQuorumChanged(const TActorContext& ctx) {
        ctx.Send(Skeleton, new TEvVDiskLeaderQuorumChanged(SelfVDiskId, CurrentTerm, RunGuid,
            LeaderQuorumEpoch, LeaderConnectedVDisks, LeaderHasQuorum));
    }

    void DiscardExpiredHeartbeats(TPeer& peer, TMonotonic now) {
        while (!peer.OutstandingHeartbeats.empty() && peer.OutstandingHeartbeats.front().Deadline <= now) {
            peer.OutstandingHeartbeats.pop_front();
        }
    }

    void BroadcastHeartbeat(const TActorContext& ctx) {
        if (!Leader) {
            return;
        }
        ++HeartbeatSeq;
        const auto snapshot = MakeLeaderSnapshot();
        const TMonotonic now = ctx.Monotonic();
        for (auto& peer : Peers) {
            if (!peer.Connected) {
                continue;
            }
            const ui64 cookie = MakeCookie();
            DiscardExpiredHeartbeats(peer, now);
            peer.OutstandingHeartbeats.push_back({cookie, HeartbeatSeq, now + Settings.PeerLeaseTimeout});
            auto event = std::make_unique<THeartbeat>();
            auto& record = event->Record;
            record.SetProtocolVersion(VDiskLeaderElectionProtocolVersion);
            VDiskIDFromVDiskID(SelfVDiskId, record.MutableSourceVDiskID());
            VDiskIDFromVDiskID(peer.VDiskId, record.MutableTargetVDiskID());
            record.SetRunGuid(RunGuid);
            record.SetCookie(cookie);
            record.SetTerm(CurrentTerm);
            record.SetLeaderRunGuid(RunGuid);
            record.SetHeartbeatSeq(HeartbeatSeq);
            record.MutableQuorumSnapshot()->CopyFrom(snapshot);
            ctx.Send(peer.ActorId, new TEvVDiskLeaderPeerSend(std::move(event)));
        }
    }

    void BroadcastLeaderRemoved(TRemovalReason reason, const TActorContext& ctx) {
        const auto snapshot = MakeLeaderSnapshot();
        for (auto& peer : Peers) {
            if (!peer.Connected) {
                continue;
            }
            auto event = std::make_unique<TLeaderRemoved>();
            auto& record = event->Record;
            record.SetProtocolVersion(VDiskLeaderElectionProtocolVersion);
            VDiskIDFromVDiskID(SelfVDiskId, record.MutableSourceVDiskID());
            VDiskIDFromVDiskID(peer.VDiskId, record.MutableTargetVDiskID());
            record.SetRunGuid(RunGuid);
            record.SetCookie(peer.ConnectionCookie);
            record.SetTerm(CurrentTerm);
            record.SetLeaderRunGuid(RunGuid);
            record.MutableQuorumSnapshot()->CopyFrom(snapshot);
            record.SetReason(reason);
            ctx.Send(peer.ActorId, new TEvVDiskLeaderPeerSend(std::move(event)));
        }
    }

    void StopSelfLeader(TRemovalReason reason, const TActorContext& ctx) {
        if (!Leader) {
            return;
        }
        BroadcastLeaderRemoved(reason, ctx);
        Leader = false;
        CampaignActive = false;
        ++LeaderEpoch;
        ++TimeoutEpoch;
        for (auto& peer : Peers) {
            peer.OutstandingVoteCookie = 0;
            peer.VoteGranted = false;
            peer.LeaderConnected = false;
            peer.LeaseDeadline = {};
            peer.OutstandingHeartbeats.clear();
        }
        ctx.Send(Skeleton, new TEvVDiskLeaderRemoved(SelfVDiskId, CurrentTerm, RunGuid, reason));
    }

    static bool SameToken(const TRemoteLeader& leader, const TVDiskID& id, ui64 term, ui64 runGuid) {
        return leader.LeaderId == id && leader.Term == term && leader.LeaderRunGuid == runGuid;
    }

    void ClearRemoteLeader(TRemovalReason reason, const TActorContext& ctx) {
        if (!RemoteLeader) {
            return;
        }
        RemovedRemoteLeader = TRemoteLeader{
            .LeaderId = RemoteLeader->LeaderId,
            .Term = RemoteLeader->Term,
            .LeaderRunGuid = RemoteLeader->LeaderRunGuid,
            .PeerActorId = RemoteLeader->PeerActorId,
            .ConnectionEpoch = RemoteLeader->ConnectionEpoch,
        };
        ctx.Send(Skeleton, new TEvVDiskLeaderRemoved(RemoteLeader->LeaderId, RemoteLeader->Term,
            RemoteLeader->LeaderRunGuid, reason));
        RemoteLeader.reset();
        ++TimeoutEpoch;
    }

    void RemoveCurrentLeader(TRemovalReason selfReason, TRemovalReason remoteReason, const TActorContext& ctx) {
        if (Leader) {
            StopSelfLeader(selfReason, ctx);
        } else {
            ClearRemoteLeader(remoteReason, ctx);
        }
    }

    void ActivateLeader(const TActorContext& ctx) {
        Leader = true;
        CampaignActive = false;
        ++LeaderEpoch;
        ++TimeoutEpoch;
        HeartbeatSeq = 0;
        for (auto& peer : Peers) {
            peer.OutstandingVoteCookie = 0;
            peer.LeaderConnected = peer.Connected && peer.VoteGranted;
            peer.LeaseDeadline = peer.LeaderConnected ? ctx.Monotonic() + Settings.PeerLeaseTimeout : TMonotonic();
        }
        ctx.Send(Skeleton, new TEvVDiskLeaderElected(SelfVDiskId, CurrentTerm, RunGuid));
        ctx.Send(Skeleton, new TEvVDiskLeaderVDiskConnected(SelfVDiskId, RunGuid, LeaderEpoch,
            StateSeq, State, 0));
        for (const auto& peer : Peers) {
            if (peer.LeaderConnected) {
                ctx.Send(Skeleton, new TEvVDiskLeaderVDiskConnected(peer.VDiskId, peer.RemoteRunGuid,
                    peer.ConnectionEpoch, peer.StateSeq, peer.State, peer.ConnectionCookie));
            }
        }
        LeaderQuorumEpoch = 1;
        LeaderConnectedVDisks = CollectLeaderConnectedVDisks();
        LeaderHasQuorum = CheckLeaderQuorum(LeaderConnectedVDisks);
        Y_ABORT_UNLESS(LeaderHasQuorum);
        SendLeaderQuorumChanged(ctx);
        BroadcastHeartbeat(ctx);
        ctx.Schedule(Settings.HeartbeatInterval, new TEvVDiskLeaderHeartbeat(LeaderEpoch));
    }

    void UpdateLeaderQuorum(const TActorContext& ctx) {
        if (!Leader) {
            return;
        }
        ++LeaderQuorumEpoch;
        LeaderConnectedVDisks = CollectLeaderConnectedVDisks();
        LeaderHasQuorum = CheckLeaderQuorum(LeaderConnectedVDisks);
        SendLeaderQuorumChanged(ctx);
        if (LeaderHasQuorum) {
            BroadcastHeartbeat(ctx);
        } else {
            StopSelfLeader(NKikimrBlobStorage::TEvVDiskLeaderElectionLeaderRemoved::QUORUM_LOST, ctx);
            ResetElectionTimeout(ctx);
        }
    }

    void RemoveLeaderPeer(TPeer& peer, const TActorContext& ctx) {
        if (!peer.LeaderConnected) {
            return;
        }
        peer.LeaderConnected = false;
        peer.LeaseDeadline = {};
        peer.OutstandingHeartbeats.clear();
        ctx.Send(Skeleton, new TEvVDiskLeaderVDiskDisconnected(peer.VDiskId, peer.RemoteRunGuid,
            peer.ConnectionEpoch));
        UpdateLeaderQuorum(ctx);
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
        if (HasVDiskLeaderQuorum(*Info, votes)) {
            ActivateLeader(ctx);
        }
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

    void SendHeartbeatResult(const NKikimrBlobStorage::TEvVDiskLeaderElectionHeartbeat& request,
            const TActorId& recipient, ui64 envelopeCookie, const TActorContext& ctx) {
        auto result = std::make_unique<THeartbeatResult>();
        auto& record = result->Record;
        record.SetProtocolVersion(VDiskLeaderElectionProtocolVersion);
        record.MutableSourceVDiskID()->CopyFrom(request.GetTargetVDiskID());
        record.MutableTargetVDiskID()->CopyFrom(request.GetSourceVDiskID());
        record.SetRunGuid(RunGuid);
        record.SetCookie(request.GetCookie());
        record.SetTerm(request.GetTerm());
        record.SetLeaderRunGuid(request.GetLeaderRunGuid());
        record.SetHeartbeatSeq(request.GetHeartbeatSeq());
        record.MutableState()->CopyFrom(State);
        record.SetStateSeq(StateSeq);
        ctx.Send(recipient, result.release(), 0, envelopeCookie);
    }

    void SendStateReport(const TActorContext& ctx) {
        if (!RemoteLeader) {
            return;
        }
        auto* peer = FindPeer(RemoteLeader->LeaderId);
        if (!peer || !peer->Connected || peer->RemoteRunGuid != RemoteLeader->LeaderRunGuid) {
            return;
        }
        auto event = std::make_unique<TStateReport>();
        auto& record = event->Record;
        record.SetProtocolVersion(VDiskLeaderElectionProtocolVersion);
        VDiskIDFromVDiskID(SelfVDiskId, record.MutableSourceVDiskID());
        VDiskIDFromVDiskID(RemoteLeader->LeaderId, record.MutableTargetVDiskID());
        record.SetRunGuid(RunGuid);
        record.SetCookie(peer->ConnectionCookie);
        record.SetTerm(RemoteLeader->Term);
        record.SetLeaderRunGuid(RemoteLeader->LeaderRunGuid);
        record.MutableState()->CopyFrom(State);
        record.SetStateSeq(StateSeq);
        ctx.Send(peer->ActorId, new TEvVDiskLeaderPeerSend(std::move(event)));
    }

    bool AcceptRemoteHeartbeat(const NKikimrBlobStorage::TEvVDiskLeaderElectionHeartbeat& record,
            const TActorId& peerActorId, ui64 connectionEpoch, const TActorContext& ctx) {
        if (!CanParticipate()) {
            return false;
        }
        const TVDiskID source = VDiskIDFromVDiskID(record.GetSourceVDiskID());
        const bool same = RemoteLeader && SameToken(*RemoteLeader, source, record.GetTerm(), record.GetLeaderRunGuid());
        if (RemoteLeader && !same) {
            ClearRemoteLeader(NKikimrBlobStorage::TEvVDiskLeaderElectionLeaderRemoved::LEADER_REPLACED, ctx);
        }
        if (!same) {
            InvalidateCampaign();
            RemoteLeader = TRemoteLeader{
                .LeaderId = source,
                .Term = record.GetTerm(),
                .LeaderRunGuid = record.GetLeaderRunGuid(),
                .PeerActorId = peerActorId,
                .ConnectionEpoch = connectionEpoch,
            };
            if (RemovedRemoteLeader && SameToken(*RemovedRemoteLeader, source, record.GetTerm(),
                    record.GetLeaderRunGuid())) {
                RemovedRemoteLeader.reset();
            }
            ctx.Send(Skeleton, new TEvVDiskLeaderElected(source, record.GetTerm(), record.GetLeaderRunGuid()));
        } else {
            RemoteLeader->PeerActorId = peerActorId;
            RemoteLeader->ConnectionEpoch = connectionEpoch;
        }
        if (auto* peer = FindPeer(source); peer && peer->IncomingActorId == peerActorId
                && peer->IncomingRunGuid == record.GetRunGuid()
                && peer->IncomingConnectionEpoch == connectionEpoch) {
            RemoteLeader->ConnectionCookie = peer->IncomingConnectionCookie;
        }
        const auto& snapshot = record.GetQuorumSnapshot();
        if (RemoteLeader->QuorumEpoch < snapshot.GetQuorumEpoch()) {
            std::vector<TVDiskID> connected;
            connected.reserve(snapshot.ConnectedVDisksSize());
            for (const auto& id : snapshot.GetConnectedVDisks()) {
                connected.push_back(VDiskIDFromVDiskID(id));
            }
            RemoteLeader->QuorumEpoch = snapshot.GetQuorumEpoch();
            ctx.Send(Skeleton, new TEvVDiskLeaderQuorumChanged(source, record.GetTerm(),
                record.GetLeaderRunGuid(), snapshot.GetQuorumEpoch(), std::move(connected), snapshot.GetHasQuorum()));
        }
        if (!same) {
            SendStateReport(ctx);
        }
        return true;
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
        if (auto* peer = FindPeer(source)) {
            if (peer->Connected && peer->RemoteRunGuid != record.GetRunGuid()) {
                peer->RunGuidProbeAfterEpoch = peer->ConnectionEpoch;
                ctx.Send(peer->ActorId, new TEvVDiskLeaderPeerReset(peer->ConnectionEpoch));
            }
            peer->IncomingActorId = ev->Sender;
            peer->IncomingRunGuid = record.GetRunGuid();
            peer->IncomingConnectionEpoch = ev->Cookie;
            peer->IncomingConnectionCookie = record.GetCookie();
            if (RemoteLeader && SameToken(*RemoteLeader, source, RemoteLeader->Term, record.GetRunGuid())
                    && RemoteLeader->PeerActorId == ev->Sender
                    && RemoteLeader->ConnectionEpoch == ev->Cookie) {
                RemoteLeader->ConnectionCookie = record.GetCookie();
            }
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
        if (record.GetTerm() > CurrentTerm) {
            RemoveCurrentLeader(NKikimrBlobStorage::TEvVDiskLeaderElectionLeaderRemoved::HIGHER_TERM,
                NKikimrBlobStorage::TEvVDiskLeaderElectionLeaderRemoved::HIGHER_TERM, ctx);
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

    void HandleHeartbeat(THeartbeat::TPtr& ev, const TActorContext& ctx) {
        if (PendingMetadata || !CanParticipate()) {
            return;
        }
        const auto& record = ev->Get()->Record;
        const TVDiskID source = VDiskIDFromVDiskID(record.GetSourceVDiskID());
        if (record.GetProtocolVersion() != VDiskLeaderElectionProtocolVersion
                || source == SelfVDiskId || !IsCurrentMember(source)
                || !SelfVDiskId.SameDisk(record.GetTargetVDiskID())
                || !record.GetRunGuid() || record.GetRunGuid() == RunGuid
                || record.GetLeaderRunGuid() != record.GetRunGuid()
                || !record.GetCookie() || !record.GetTerm() || !record.GetHeartbeatSeq() || !ev->Cookie
                || !record.HasQuorumSnapshot() || !record.GetQuorumSnapshot().GetQuorumEpoch()
                || record.GetTerm() < CurrentTerm) {
            return;
        }
        const bool same = RemoteLeader && SameToken(*RemoteLeader, source, record.GetTerm(), record.GetLeaderRunGuid());
        if ((RemoteLeader && !same && record.GetTerm() <= RemoteLeader->Term)
                || (Leader && record.GetTerm() <= CurrentTerm)
                || (record.GetTerm() == CurrentTerm && HasVotedFor
                    && (VotedFor != source || CandidateRunGuid != record.GetRunGuid()))
                || (RemovedRemoteLeader && SameToken(*RemovedRemoteLeader, source, record.GetTerm(),
                        record.GetLeaderRunGuid())
                    && RemovedRemoteLeader->PeerActorId == ev->Sender
                    && ev->Cookie <= RemovedRemoteLeader->ConnectionEpoch)
                || (RemovedRemoteLeader && !SameToken(*RemovedRemoteLeader, source, record.GetTerm(),
                        record.GetLeaderRunGuid()) && record.GetTerm() == RemovedRemoteLeader->Term)
                || (same && (RemoteLeader->PeerActorId != ev->Sender
                    || ev->Cookie < RemoteLeader->ConnectionEpoch))) {
            return;
        }
        for (const auto& id : record.GetQuorumSnapshot().GetConnectedVDisks()) {
            if (!IsCurrentMember(VDiskIDFromVDiskID(id))) {
                return;
            }
        }
        if (record.GetTerm() > CurrentTerm) {
            RemoveCurrentLeader(NKikimrBlobStorage::TEvVDiskLeaderElectionLeaderRemoved::HIGHER_TERM,
                NKikimrBlobStorage::TEvVDiskLeaderElectionLeaderRemoved::LEADER_REPLACED, ctx);
            TPendingMetadata pending{
                .Operation = EMetadataOperation::LeaderAccept,
                .Cookie = MakeCookie(),
                .Generation = SelfVDiskId.GroupGeneration,
                .Term = record.GetTerm(),
                .VotedFor = source,
                .CandidateRunGuid = record.GetLeaderRunGuid(),
                .ReplyTo = ev->Sender,
                .ReplyEnvelopeCookie = ev->Cookie,
                .RequestCookie = record.GetCookie(),
                .Heartbeat = record,
            };
            StartMetadata(std::move(pending), ctx);
            return;
        }
        if (!AcceptRemoteHeartbeat(record, ev->Sender, ev->Cookie, ctx)) {
            return;
        }
        SendHeartbeatResult(record, ev->Sender, ev->Cookie, ctx);
        ResetElectionTimeout(ctx);
    }

    void HandleLeaderRemoved(TLeaderRemoved::TPtr& ev, const TActorContext& ctx) {
        if (!RemoteLeader) {
            return;
        }
        const auto& record = ev->Get()->Record;
        const TVDiskID source = VDiskIDFromVDiskID(record.GetSourceVDiskID());
        if (record.GetProtocolVersion() != VDiskLeaderElectionProtocolVersion
                || !SameToken(*RemoteLeader, source, record.GetTerm(), record.GetLeaderRunGuid())
                || !SelfVDiskId.SameDisk(record.GetTargetVDiskID())
                || record.GetRunGuid() != record.GetLeaderRunGuid()
                || !record.GetCookie() || !record.HasQuorumSnapshot()
                || RemoteLeader->PeerActorId != ev->Sender
                || RemoteLeader->ConnectionEpoch != ev->Cookie
                || (RemoteLeader->ConnectionCookie
                    && RemoteLeader->ConnectionCookie != record.GetCookie())) {
            return;
        }
        ClearRemoteLeader(record.GetReason(), ctx);
        ResetElectionTimeout(ctx);
    }

    void HandleConnected(TEvVDiskLeaderVDiskConnected::TPtr& ev, const TActorContext& ctx) {
        auto* peer = FindPeer(ev->Sender);
        if (!peer || ev->Get()->VDiskId != peer->VDiskId || !ev->Get()->RunGuid
                || ev->Get()->RunGuid == RunGuid || !ev->Get()->ConnectionEpoch
                || !ev->Get()->ConnectionCookie) {
            return;
        }
        if (peer->RunGuidProbeAfterEpoch) {
            if (ev->Get()->ConnectionEpoch <= *peer->RunGuidProbeAfterEpoch) {
                ctx.Send(peer->ActorId, new TEvVDiskLeaderPeerReset(ev->Get()->ConnectionEpoch));
                return;
            }
            if (peer->IncomingRunGuid != ev->Get()->RunGuid) {
                peer->IncomingActorId = {};
                peer->IncomingConnectionEpoch = 0;
                peer->IncomingConnectionCookie = 0;
            }
            peer->IncomingRunGuid = ev->Get()->RunGuid;
            peer->RunGuidProbeAfterEpoch = std::nullopt;
        } else if (peer->IncomingRunGuid && peer->IncomingRunGuid != ev->Get()->RunGuid) {
            peer->RunGuidProbeAfterEpoch = ev->Get()->ConnectionEpoch;
            ctx.Send(peer->ActorId, new TEvVDiskLeaderPeerReset(ev->Get()->ConnectionEpoch));
            return;
        }
        peer->Connected = true;
        peer->RemoteRunGuid = ev->Get()->RunGuid;
        peer->ConnectionEpoch = ev->Get()->ConnectionEpoch;
        peer->ConnectionCookie = ev->Get()->ConnectionCookie;
        peer->StateSeq = ev->Get()->StateSeq;
        peer->State = ev->Get()->State;
        peer->VoteGranted = false;
        peer->OutstandingVoteCookie = 0;
        SendRequestVote(*peer, ctx);
    }

    void DisconnectPeer(TPeer& peer, const TActorContext& ctx) {
        peer.Connected = false;
        peer.VoteGranted = false;
        peer.OutstandingVoteCookie = 0;
        peer.OutstandingHeartbeats.clear();
        RemoveLeaderPeer(peer, ctx);
        peer.RemoteRunGuid = 0;
    }

    void HandleDisconnected(TEvVDiskLeaderVDiskDisconnected::TPtr& ev, const TActorContext& ctx) {
        auto* peer = FindPeer(ev->Sender);
        if (!peer || !peer->Connected || !ev->Get()->VDiskId.SameExceptGeneration(peer->VDiskId)
                || ev->Get()->RunGuid != peer->RemoteRunGuid
                || ev->Get()->ConnectionEpoch != peer->ConnectionEpoch) {
            return;
        }
        DisconnectPeer(*peer, ctx);
    }

    bool CheckPeerMessage(const TPeer& peer, const TEvVDiskLeaderPeerMessage& message) const {
        return peer.Connected && message.VDiskId == peer.VDiskId
            && message.RunGuid == peer.RemoteRunGuid && message.RunGuid
            && message.ConnectionEpoch == peer.ConnectionEpoch
            && message.ConnectionCookie == peer.ConnectionCookie;
    }

    void HandleVoteResult(TPeer& peer, const TEvVDiskLeaderPeerMessage& message,
            const TRequestVoteResult& result, const TActorContext& ctx) {
        if (!CampaignActive || Leader || !CanParticipate()) {
            return;
        }
        const auto& record = result.Record;
        if (!peer.OutstandingVoteCookie || message.Cookie != peer.OutstandingVoteCookie
                || record.GetProtocolVersion() != VDiskLeaderElectionProtocolVersion
                || !peer.VDiskId.SameDisk(record.GetSourceVDiskID())
                || !SelfVDiskId.SameDisk(record.GetTargetVDiskID())
                || record.GetRunGuid() != peer.RemoteRunGuid
                || record.GetCookie() != peer.OutstandingVoteCookie
                || record.GetTerm() != CurrentTerm) {
            return;
        }
        if (!record.HasState() || !record.HasStateSeq() || record.GetStateSeq() < peer.StateSeq
                || !IsEligible(record.GetState()) || Info->IsFailRealmExcluded(peer.VDiskId.FailRealm)) {
            return;
        }
        peer.OutstandingVoteCookie = 0;
        if (!record.GetVoteGranted()) {
            return;
        }
        peer.StateSeq = record.GetStateSeq();
        peer.State = record.GetState();
        peer.VoteGranted = true;
        EvaluateVotes(ctx);
    }

    void HandleHeartbeatResult(TPeer& peer, const TEvVDiskLeaderPeerMessage& message,
            const THeartbeatResult& result, const TActorContext& ctx) {
        if (!Leader) {
            return;
        }
        const auto& record = result.Record;
        if (record.GetProtocolVersion() != VDiskLeaderElectionProtocolVersion
                || !peer.VDiskId.SameDisk(record.GetSourceVDiskID())
                || !SelfVDiskId.SameDisk(record.GetTargetVDiskID())
                || record.GetRunGuid() != peer.RemoteRunGuid
                || record.GetTerm() != CurrentTerm || record.GetLeaderRunGuid() != RunGuid
                || message.Cookie != record.GetCookie()
                || !record.HasState() || !record.HasStateSeq()
                || record.GetStateSeq() < peer.StateSeq) {
            return;
        }
        DiscardExpiredHeartbeats(peer, ctx.Monotonic());
        auto heartbeat = std::find_if(peer.OutstandingHeartbeats.begin(), peer.OutstandingHeartbeats.end(),
            [&](const THeartbeatCorrelation& item) {
                return item.Cookie == record.GetCookie() && item.Seq == record.GetHeartbeatSeq();
            });
        if (heartbeat == peer.OutstandingHeartbeats.end()) {
            return;
        }
        peer.OutstandingHeartbeats.erase(heartbeat);
        peer.LeaseDeadline = ctx.Monotonic() + Settings.PeerLeaseTimeout;
        const bool added = !peer.LeaderConnected;
        const bool changed = peer.StateSeq < record.GetStateSeq();
        peer.StateSeq = record.GetStateSeq();
        peer.State = record.GetState();
        if (added) {
            peer.LeaderConnected = true;
            ctx.Send(Skeleton, new TEvVDiskLeaderVDiskConnected(peer.VDiskId, peer.RemoteRunGuid,
                peer.ConnectionEpoch, peer.StateSeq, peer.State, peer.ConnectionCookie));
            UpdateLeaderQuorum(ctx);
        } else if (changed) {
            ctx.Send(Skeleton, new TEvVDiskLeaderVDiskStateChanged(peer.VDiskId, peer.RemoteRunGuid,
                peer.ConnectionEpoch, peer.StateSeq, peer.State));
        }
    }

    void HandlePeerMessage(TEvVDiskLeaderPeerMessage::TPtr& ev, const TActorContext& ctx) {
        auto* peer = FindPeer(ev->Sender);
        if (!peer || !CheckPeerMessage(*peer, *ev->Get())) {
            return;
        }
        if (auto* result = dynamic_cast<TRequestVoteResult*>(ev->Get()->Event.get())) {
            HandleVoteResult(*peer, *ev->Get(), *result, ctx);
        } else if (auto* result = dynamic_cast<THeartbeatResult*>(ev->Get()->Event.get())) {
            HandleHeartbeatResult(*peer, *ev->Get(), *result, ctx);
        }
    }

    void HandleStateReport(TStateReport::TPtr& ev, const TActorContext& ctx) {
        if (!Leader) {
            return;
        }
        const auto& record = ev->Get()->Record;
        const TVDiskID source = VDiskIDFromVDiskID(record.GetSourceVDiskID());
        auto* peer = FindPeer(source);
        if (record.GetProtocolVersion() != VDiskLeaderElectionProtocolVersion
                || !peer || !IsCurrentMember(source) || !SelfVDiskId.SameDisk(record.GetTargetVDiskID())
                || record.GetTerm() != CurrentTerm || record.GetLeaderRunGuid() != RunGuid
                || !peer->LeaderConnected || record.GetRunGuid() != peer->RemoteRunGuid
                || peer->IncomingActorId != ev->Sender
                || peer->IncomingRunGuid != record.GetRunGuid()
                || peer->IncomingConnectionEpoch != ev->Cookie
                || !peer->IncomingConnectionCookie
                || record.GetCookie() != peer->IncomingConnectionCookie
                || !record.HasState() || !record.HasStateSeq()
                || record.GetStateSeq() <= peer->StateSeq) {
            return;
        }
        peer->StateSeq = record.GetStateSeq();
        peer->State = record.GetState();
        ctx.Send(Skeleton, new TEvVDiskLeaderVDiskStateChanged(peer->VDiskId, peer->RemoteRunGuid,
            peer->ConnectionEpoch, peer->StateSeq, peer->State));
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
        if (pending.Operation == EMetadataOperation::LeaderAccept) {
            HasVotedFor = false;
            VotedFor = {};
            CandidateRunGuid = 0;
            if (AcceptRemoteHeartbeat(*pending.Heartbeat, pending.ReplyTo, pending.ReplyEnvelopeCookie, ctx)) {
                SendHeartbeatResult(*pending.Heartbeat, pending.ReplyTo, pending.ReplyEnvelopeCookie, ctx);
            }
            ResetElectionTimeout(ctx);
            return;
        }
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
        if (RemoteLeader) {
            ClearRemoteLeader(NKikimrBlobStorage::TEvVDiskLeaderElectionLeaderRemoved::HEARTBEAT_TIMEOUT, ctx);
        }
        StartCampaign(ctx);
    }

    void HandleHeartbeatTimer(TEvVDiskLeaderHeartbeat::TPtr& ev, const TActorContext& ctx) {
        if (!Leader || ev->Get()->LeaderEpoch != LeaderEpoch) {
            return;
        }
        const TMonotonic now = ctx.Monotonic();
        for (auto& peer : Peers) {
            if (!peer.Connected || !peer.LeaderConnected || now < peer.LeaseDeadline) {
                continue;
            }
            ctx.Send(peer.ActorId, new TEvVDiskLeaderPeerReset(peer.ConnectionEpoch));
            DisconnectPeer(peer, ctx);
            if (!Leader) {
                break;
            }
        }
        if (Leader) {
            BroadcastHeartbeat(ctx);
            ctx.Schedule(Settings.HeartbeatInterval, new TEvVDiskLeaderHeartbeat(LeaderEpoch));
        }
    }

    void HandleGenerationChange(TEvVGenerationChange::TPtr& ev, const TActorContext& ctx) {
        const auto& newInfo = ev->Get()->NewInfo;
        if (newInfo->GroupGeneration <= SelfVDiskId.GroupGeneration) {
            return;
        }
        RemoveCurrentLeader(NKikimrBlobStorage::TEvVDiskLeaderElectionLeaderRemoved::GENERATION_CHANGED,
            NKikimrBlobStorage::TEvVDiskLeaderElectionLeaderRemoved::GENERATION_CHANGED, ctx);
        Info = newInfo;
        SelfVDiskId = ev->Get()->NewVDiskId;
        Y_ABORT_UNLESS(SelfVDiskId == Info->GetVDiskId(TVDiskIdShort(SelfVDiskId)));
        ++TimeoutEpoch;
        InvalidateCampaign();
        RemoteLeader.reset();
        RemovedRemoteLeader.reset();
        ResetVotingState();
        GenerationDurable = false;
        RecoveryInvalid = false;
        for (auto& peer : Peers) {
            peer.VDiskId = Info->GetVDiskId(peer.OrderNumber);
            peer.Connected = false;
            peer.RemoteRunGuid = 0;
            peer.ConnectionEpoch = 0;
            peer.ConnectionCookie = 0;
            peer.RunGuidProbeAfterEpoch = std::nullopt;
            peer.IncomingActorId = {};
            peer.IncomingRunGuid = 0;
            peer.IncomingConnectionEpoch = 0;
            peer.IncomingConnectionCookie = 0;
            peer.LeaderConnected = false;
            peer.LeaseDeadline = {};
            peer.StateSeq = 0;
            peer.State.Clear();
            peer.OutstandingHeartbeats.clear();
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
            RemoveCurrentLeader(NKikimrBlobStorage::TEvVDiskLeaderElectionLeaderRemoved::STEP_DOWN,
                NKikimrBlobStorage::TEvVDiskLeaderElectionLeaderRemoved::STEP_DOWN, ctx);
            ++TimeoutEpoch;
            InvalidateCampaign();
            return;
        }
        if (Leader) {
            ctx.Send(Skeleton, new TEvVDiskLeaderVDiskStateChanged(SelfVDiskId, RunGuid, LeaderEpoch,
                StateSeq, State));
        } else {
            SendStateReport(ctx);
        }
        if (!RemoteLeader) {
            ResetElectionTimeout(ctx);
        }
    }

    void Die(const TActorContext& ctx) override {
        for (const auto& peer : Peers) {
            ctx.Send(peer.ActorId, new TEvents::TEvPoisonPill);
        }
        TActor::Die(ctx);
    }

public:
    TVDiskLeaderElectionParticipant(TIntrusivePtr<TBlobStorageGroupInfo> info, TVDiskID selfVDiskId,
            std::optional<TElectionState> recoveredElection, const TActorId& skeleton, const TActorId& metadataActor,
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
        Y_ABORT_UNLESS(Settings.HeartbeatInterval > TDuration::Zero()
            && Settings.PeerLeaseTimeout > TDuration::Zero());
    }

    void Bootstrap(const TActorContext& ctx) {
        Become(&TVDiskLeaderElectionParticipant::StateFunc);
        ResolveElectionState(ctx);
    }

    STRICT_STFUNC(StateFunc,
        HFunc(TEvBlobStorage::TEvVDiskLeaderElectionHello, HandleHello)
        HFunc(TRequestVote, HandleRequestVote)
        HFunc(THeartbeat, HandleHeartbeat)
        HFunc(TLeaderRemoved, HandleLeaderRemoved)
        HFunc(TStateReport, HandleStateReport)
        HFunc(TEvVDiskLeaderVDiskConnected, HandleConnected)
        HFunc(TEvVDiskLeaderVDiskDisconnected, HandleDisconnected)
        HFunc(TEvVDiskLeaderPeerMessage, HandlePeerMessage)
        HFunc(TEvCommitVDiskMetadataDone, HandleMetadataDone)
        HFunc(TEvVDiskLeaderElectionTimeout, HandleTimeout)
        HFunc(TEvVDiskLeaderHeartbeat, HandleHeartbeatTimer)
        HFunc(TEvVGenerationChange, HandleGenerationChange)
        HFunc(TEvVDiskLeaderUpdateState, HandleUpdateState)
        CFunc(TEvents::TSystem::PoisonPill, Die)
    )
};

} // namespace

IActor* CreateVDiskLeaderElectionParticipant(TIntrusivePtr<TBlobStorageGroupInfo> info,
        TVDiskID selfVDiskId, std::optional<TElectionState> recoveredElection, const TActorId& skeleton,
        const TActorId& metadataActor, ui64 stateSeq, google::protobuf::Any state,
        TVDiskLeaderElectionSettings settings) {
    return new TVDiskLeaderElectionParticipant(std::move(info), selfVDiskId, std::move(recoveredElection),
        skeleton, metadataActor, stateSeq, std::move(state), settings);
}

} // namespace NKikimr
