#include <ydb/core/blobstorage/groupinfo/blobstorage_groupinfo.h>
#include <ydb/core/blobstorage/vdisk/common/vdisk_events.h>
#include <ydb/core/blobstorage/vdisk/leader/vdisk_leader_participant.h>
#include <ydb/core/blobstorage/vdisk/leader/vdisk_leader_peer_session.h>
#include <ydb/core/blobstorage/vdisk/metadata/metadata_actor.h>
#include <ydb/core/testlib/actors/test_runtime.h>
#include <ydb/core/testlib/basics/appdata.h>
#include <ydb/library/actors/core/interconnect.h>

#include <library/cpp/testing/unittest/registar.h>

#include <functional>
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

constexpr TGroupId GroupId = TGroupId::FromValue(42);
constexpr ui64 InitialStateSeq = 7;
const TDuration WaitTimeout = TDuration::Seconds(5);
const TDuration ElectionTimeout = TDuration::MilliSeconds(20);
const TDuration HeartbeatInterval = TDuration::MilliSeconds(20);
const TDuration PeerLeaseTimeout = TDuration::MilliSeconds(60);

google::protobuf::Any MakeState(NKikimrBlobStorage::EVDiskStatus status) {
    NKikimrBlobStorage::TVDiskOperatingState state;
    state.SetStatus(status);
    google::protobuf::Any result;
    result.PackFrom(state);
    return result;
}

void CheckState(const google::protobuf::Any& any, NKikimrBlobStorage::EVDiskStatus status) {
    NKikimrBlobStorage::TVDiskOperatingState state;
    UNIT_ASSERT(any.UnpackTo(&state));
    UNIT_ASSERT_VALUES_EQUAL(static_cast<int>(state.GetStatus()), static_cast<int>(status));
}

void CheckRemovalReason(EVDiskLeaderRemovalReason actual, EVDiskLeaderRemovalReason expected) {
    UNIT_ASSERT_VALUES_EQUAL(static_cast<int>(actual), static_cast<int>(expected));
}

TIntrusivePtr<TBlobStorageGroupInfo> MakeInfo(ui32 generation, const std::vector<TActorId>& actors) {
    TBlobStorageGroupInfo::TTopology topology(TBlobStorageGroupType::Erasure4Plus2Block, 1, 6, 1);
    TBlobStorageGroupInfo::TDynamicInfo dynamic(GroupId, generation);
    for (const auto& actor : actors) {
        dynamic.PushBackActorId(actor);
    }
    auto info = MakeIntrusive<TBlobStorageGroupInfo>(std::move(topology), std::move(dynamic), "");
    info->Group.emplace();
    info->Group->SetGroupID(GroupId.GetRawId());
    info->Group->SetGroupGeneration(generation);
    return info;
}

TElectionState MakeElection(ui32 generation, ui64 term, ui32 votedFor, ui64 runGuid) {
    TElectionState state;
    state.SetGroupId(GroupId.GetRawId());
    state.SetGroupGeneration(generation);
    state.SetCurrentTerm(term);
    auto info = MakeInfo(generation, std::vector<TActorId>(6));
    VDiskIDFromVDiskID(info->GetVDiskId(votedFor), state.MutableVotedFor());
    state.SetCandidateRunGuid(runGuid);
    return state;
}

struct TParticipantFixture {
    TTestActorRuntime Runtime;
    std::vector<TActorId> ServiceIds;
    std::vector<TActorId> RemoteParticipants;
    std::vector<TActorId> PeerActors = std::vector<TActorId>(6);
    std::vector<ui64> PeerEpochs = std::vector<ui64>(6, 0);
    std::vector<ui64> ConnectionCookies = std::vector<ui64>(6, 0);
    TIntrusivePtr<TBlobStorageGroupInfo> Info;
    TActorId Skeleton;
    TActorId Metadata;
    TActorId Participant;
    ui64 ParticipantRunGuid = 0;
    NKikimrBlobStorage::TEvVDiskLeaderElectionHello LastHello;

    explicit TParticipantFixture(std::optional<TElectionState> recovered = std::nullopt, ui32 generation = 2,
            NKikimrBlobStorage::EVDiskStatus status = NKikimrBlobStorage::EVDiskStatus::READY) {
        Runtime.Initialize(TAppPrepare().Unwrap());
        Runtime.SetScheduledEventFilter([](TTestActorRuntimeBase&, TAutoPtr<IEventHandle>&, TDuration, TInstant&) {
            return false;
        });
        for (ui32 i = 0; i < 6; ++i) {
            ServiceIds.push_back(Runtime.AllocateEdgeActor());
            RemoteParticipants.push_back(Runtime.AllocateEdgeActor());
        }
        Skeleton = Runtime.AllocateEdgeActor();
        Metadata = Runtime.AllocateEdgeActor();
        Info = MakeInfo(generation, ServiceIds);
        Participant = RegisterParticipant(Info->GetVDiskId(0), std::move(recovered), Skeleton, Metadata,
            MakeState(status));
    }

    static TVDiskLeaderElectionSettings Settings() {
        return {
            .ElectionTimeoutMin = ElectionTimeout,
            .ElectionTimeoutMax = ElectionTimeout,
            .PeerRetryTimeout = TDuration::Hours(1),
            .HeartbeatInterval = HeartbeatInterval,
            .PeerLeaseTimeout = PeerLeaseTimeout,
        };
    }

    static ui64 RemoteRunGuid(ui32 orderNumber) {
        return 1000 + orderNumber;
    }

    TActorId RegisterParticipant(const TVDiskID& selfVDiskId, std::optional<TElectionState> recovered,
            const TActorId& skeleton, const TActorId& metadata, google::protobuf::Any state) {
        const auto participant = Runtime.Register(CreateVDiskLeaderElectionParticipant(Info, selfVDiskId,
            std::move(recovered), skeleton, metadata, InitialStateSeq, std::move(state), Settings()));
        TDispatchOptions options;
        options.OnlyMailboxes.emplace_back(participant.NodeId(), participant.Hint());
        options.FinalEvents.emplace_back(TEvents::TSystem::Bootstrap);
        UNIT_ASSERT(Runtime.DispatchEvents(options, WaitTimeout));
        return participant;
    }

    TEvBlobStorage::TEvVCheckReadiness::TPtr GrabReadiness(ui32 orderNumber) {
        auto event = Runtime.GrabEdgeEventRethrow<TEvBlobStorage::TEvVCheckReadiness>(
            ServiceIds[orderNumber], WaitTimeout);
        UNIT_ASSERT(event);
        PeerActors[orderNumber] = event->Sender;
        PeerEpochs[orderNumber] = event->Cookie;
        return event;
    }

    TEvBlobStorage::TEvVDiskLeaderElectionHello::TPtr PrepareConnection(ui32 orderNumber) {
        auto readiness = GrabReadiness(orderNumber);
        Runtime.Send(IEventHandle::Create(readiness->Sender, ServiceIds[orderNumber],
            new TEvBlobStorage::TEvVCheckReadinessResult(NKikimrProto::OK, false,
                VDiskLeaderElectionProtocolVersion), 0, readiness->Cookie));
        auto hello = Runtime.GrabEdgeEventRethrow<TEvBlobStorage::TEvVDiskLeaderElectionHello>(
            ServiceIds[orderNumber], WaitTimeout);
        UNIT_ASSERT(hello);
        PeerActors[orderNumber] = hello->Sender;
        PeerEpochs[orderNumber] = hello->Cookie;
        ConnectionCookies[orderNumber] = hello->Get()->Record.GetCookie();
        ParticipantRunGuid = hello->Get()->Record.GetRunGuid();
        UNIT_ASSERT(ParticipantRunGuid);
        LastHello = hello->Get()->Record;
        return hello;
    }

    void CompleteConnection(const TEvBlobStorage::TEvVDiskLeaderElectionHello::TPtr& hello, ui32 orderNumber) {
        auto result = std::make_unique<TEvBlobStorage::TEvVDiskLeaderElectionHelloResult>();
        auto& record = result->Record;
        record.SetProtocolVersion(VDiskLeaderElectionProtocolVersion);
        record.MutableSourceVDiskID()->CopyFrom(hello->Get()->Record.GetTargetVDiskID());
        record.MutableTargetVDiskID()->CopyFrom(hello->Get()->Record.GetSourceVDiskID());
        record.SetRunGuid(RemoteRunGuid(orderNumber));
        record.SetPeerRunGuid(hello->Get()->Record.GetRunGuid());
        record.SetCookie(hello->Get()->Record.GetCookie());
        record.MutableState()->CopyFrom(MakeState(NKikimrBlobStorage::EVDiskStatus::READY));
        record.SetStateSeq(70 + orderNumber);
        Runtime.SendAsync(IEventHandle::Create(hello->Sender, RemoteParticipants[orderNumber], result.release(),
            0, hello->Cookie));
        TDispatchOptions options;
        options.OnlyMailboxes.emplace_back(hello->Sender.NodeId(), hello->Sender.Hint());
        options.FinalEvents.emplace_back(TEvBlobStorage::EvVDiskLeaderElectionHelloResult);
        UNIT_ASSERT(Runtime.DispatchEvents(options, WaitTimeout));
    }

    void Connect(ui32 orderNumber) {
        CompleteConnection(PrepareConnection(orderNumber), orderNumber);
    }

    void DispatchConnected() {
        TDispatchOptions options;
        options.OnlyMailboxes.emplace_back(Participant.NodeId(), Participant.Hint());
        options.FinalEvents.emplace_back(TEvBlobStorage::EvVDiskLeaderVDiskConnected);
        UNIT_ASSERT(Runtime.DispatchEvents(options, WaitTimeout));
    }

    void Reconnect(ui32 orderNumber) {
        Runtime.SendAsync(IEventHandle::Create(PeerActors[orderNumber], ServiceIds[orderNumber],
            NActors::NewEvent<TEvInterconnect::TEvNodeDisconnected>(ServiceIds[orderNumber].NodeId())));
        TDispatchOptions options;
        options.OnlyMailboxes.emplace_back(PeerActors[orderNumber].NodeId(), PeerActors[orderNumber].Hint());
        options.FinalEvents.emplace_back(TEvInterconnect::EvNodeDisconnected);
        UNIT_ASSERT(Runtime.DispatchEvents(options, WaitTimeout));
        Runtime.Send(IEventHandle::Create(PeerActors[orderNumber], ServiceIds[orderNumber],
            new TEvBlobStorage::TEvVReadyNotify()));
        Connect(orderNumber);
    }

    void AdvanceElection() {
        Runtime.AdvanceCurrentTime(ElectionTimeout);
    }

    TEvCommitVDiskMetadata::TPtr GrabMetadata(const TActorId& metadata = {}) {
        return Runtime.GrabEdgeEventRethrow<TEvCommitVDiskMetadata>(metadata ? metadata : Metadata, WaitTimeout);
    }

    void CompleteMetadata(const TEvCommitVDiskMetadata::TPtr& request,
            NKikimrProto::EReplyStatus status = NKikimrProto::OK, const TActorId& participant = {}) {
        Runtime.Send(IEventHandle::Create(participant ? participant : Participant, Metadata,
            NActors::NewEvent<TEvCommitVDiskMetadataDone>(status), 0, request->Cookie));
    }

    std::unique_ptr<TRequestVote> MakeRequest(ui32 source, ui64 term, ui64 runGuid, ui64 cookie,
            ui32 generation = 0, ui32 target = 0) const {
        auto request = std::make_unique<TRequestVote>();
        auto& record = request->Record;
        record.SetProtocolVersion(VDiskLeaderElectionProtocolVersion);
        VDiskIDFromVDiskID(Info->GetVDiskId(source), record.MutableSourceVDiskID());
        VDiskIDFromVDiskID(Info->GetVDiskId(target), record.MutableTargetVDiskID());
        if (generation) {
            record.MutableSourceVDiskID()->SetGroupGeneration(generation);
            record.MutableTargetVDiskID()->SetGroupGeneration(generation);
        }
        record.SetRunGuid(runGuid);
        record.SetCookie(cookie);
        record.SetTerm(term);
        return request;
    }

    std::unique_ptr<TEvBlobStorage::TEvVDiskLeaderElectionHello> MakeHello(ui32 source, ui64 runGuid,
            ui64 cookie) const {
        auto hello = std::make_unique<TEvBlobStorage::TEvVDiskLeaderElectionHello>();
        auto& record = hello->Record;
        record.SetProtocolVersion(VDiskLeaderElectionProtocolVersion);
        VDiskIDFromVDiskID(Info->GetVDiskId(source), record.MutableSourceVDiskID());
        VDiskIDFromVDiskID(Info->GetVDiskId(0), record.MutableTargetVDiskID());
        record.SetRunGuid(runGuid);
        record.SetCookie(cookie);
        record.MutableState()->CopyFrom(MakeState(NKikimrBlobStorage::EVDiskStatus::READY));
        record.SetStateSeq(70 + source);
        return hello;
    }

    void SendHello(std::unique_ptr<TEvBlobStorage::TEvVDiskLeaderElectionHello> hello, ui32 replyTo,
            ui64 envelopeCookie) {
        Runtime.Send(IEventHandle::Create(Participant, RemoteParticipants[replyTo], hello.release(), 0, envelopeCookie));
    }

    void SendRequest(std::unique_ptr<TRequestVote> request, ui32 replyTo, ui64 envelopeCookie,
            const TActorId& participant = {}) {
        Runtime.Send(IEventHandle::Create(participant ? participant : Participant, RemoteParticipants[replyTo],
            request.release(), 0, envelopeCookie));
    }

    TRequestVoteResult::TPtr GrabVoteResult(ui32 recipient, const TActorId& edge = {}) {
        auto event = Runtime.GrabEdgeEventRethrow<TRequestVoteResult>(
            edge ? edge : RemoteParticipants[recipient], WaitTimeout);
        UNIT_ASSERT(event);
        return event;
    }

    TRequestVote::TPtr GrabOutboundVote(ui32 orderNumber) {
        auto event = Runtime.GrabEdgeEventRethrow<TRequestVote>(ServiceIds[orderNumber], WaitTimeout);
        UNIT_ASSERT(event);
        return event;
    }

    std::unique_ptr<TRequestVoteResult> MakeVoteResult(const TRequestVote::TPtr& request,
            ui32 voter, bool granted = true) const {
        auto result = std::make_unique<TRequestVoteResult>();
        auto& record = result->Record;
        record.SetProtocolVersion(VDiskLeaderElectionProtocolVersion);
        record.MutableSourceVDiskID()->CopyFrom(request->Get()->Record.GetTargetVDiskID());
        record.MutableTargetVDiskID()->CopyFrom(request->Get()->Record.GetSourceVDiskID());
        record.SetRunGuid(RemoteRunGuid(voter));
        record.SetCookie(request->Get()->Record.GetCookie());
        record.SetTerm(request->Get()->Record.GetTerm());
        record.SetVoteGranted(granted);
        record.MutableState()->CopyFrom(MakeState(NKikimrBlobStorage::EVDiskStatus::READY));
        record.SetStateSeq(80 + voter);
        return result;
    }

    void SendVoteResult(const TRequestVote::TPtr& request, ui32 voter,
            const std::function<void(NKikimrBlobStorage::TEvVDiskLeaderElectionRequestVoteResult&)>& mutate = {}) {
        auto result = MakeVoteResult(request, voter);
        if (mutate) {
            mutate(result->Record);
        }
        Runtime.Send(IEventHandle::Create(request->Sender, RemoteParticipants[voter], result.release(),
            0, request->Cookie));
    }

    void SendWrappedVoteResult(const TRequestVote::TPtr& request, ui32 voter, ui64 runGuid, ui64 epoch) {
        auto result = MakeVoteResult(request, voter);
        Runtime.Send(IEventHandle::Create(Participant, PeerActors[voter],
            NActors::NewEvent<TEvVDiskLeaderPeerMessage>(Info->GetVDiskId(voter), runGuid, epoch,
                ConnectionCookies[voter], std::move(result))));
    }

    THeartbeat::TPtr GrabHeartbeat(ui32 orderNumber) {
        auto event = Runtime.GrabEdgeEventRethrow<THeartbeat>(ServiceIds[orderNumber], WaitTimeout);
        UNIT_ASSERT(event);
        return event;
    }

    std::unique_ptr<THeartbeatResult> MakeHeartbeatResult(const THeartbeat::TPtr& request, ui32 orderNumber,
            ui64 stateSeq = 0, NKikimrBlobStorage::EVDiskStatus status = NKikimrBlobStorage::EVDiskStatus::READY) const {
        auto result = std::make_unique<THeartbeatResult>();
        auto& record = result->Record;
        record.SetProtocolVersion(VDiskLeaderElectionProtocolVersion);
        record.MutableSourceVDiskID()->CopyFrom(request->Get()->Record.GetTargetVDiskID());
        record.MutableTargetVDiskID()->CopyFrom(request->Get()->Record.GetSourceVDiskID());
        record.SetRunGuid(RemoteRunGuid(orderNumber));
        record.SetCookie(request->Get()->Record.GetCookie());
        record.SetTerm(request->Get()->Record.GetTerm());
        record.SetLeaderRunGuid(request->Get()->Record.GetRunGuid());
        record.SetHeartbeatSeq(request->Get()->Record.GetHeartbeatSeq());
        record.MutableState()->CopyFrom(MakeState(status));
        record.SetStateSeq(stateSeq ? stateSeq : 90 + orderNumber);
        return result;
    }

    void SendHeartbeatResult(const THeartbeat::TPtr& request, ui32 orderNumber, ui64 stateSeq = 0,
            NKikimrBlobStorage::EVDiskStatus status = NKikimrBlobStorage::EVDiskStatus::READY,
            const std::function<void(NKikimrBlobStorage::TEvVDiskLeaderElectionHeartbeatResult&)>& mutate = {}) {
        auto result = MakeHeartbeatResult(request, orderNumber, stateSeq, status);
        if (mutate) {
            mutate(result->Record);
        }
        Runtime.Send(IEventHandle::Create(request->Sender, RemoteParticipants[orderNumber], result.release(),
            0, request->Cookie));
    }

    void SendWrappedHeartbeatResult(const THeartbeat::TPtr& request, ui32 orderNumber, ui64 runGuid,
            ui64 epoch, ui64 connectionCookie) {
        auto result = MakeHeartbeatResult(request, orderNumber);
        Runtime.Send(IEventHandle::Create(Participant, PeerActors[orderNumber],
            NActors::NewEvent<TEvVDiskLeaderPeerMessage>(Info->GetVDiskId(orderNumber), runGuid, epoch,
                connectionCookie, std::move(result))));
    }

    TEvVDiskLeaderElected::TPtr GrabLeader(const TActorId& skeleton = {}) {
        auto event = Runtime.GrabEdgeEventRethrow<TEvVDiskLeaderElected>(skeleton ? skeleton : Skeleton, WaitTimeout);
        UNIT_ASSERT(event);
        return event;
    }

    TEvVDiskLeaderRemoved::TPtr GrabRemoved(const TActorId& skeleton = {}) {
        auto event = Runtime.GrabEdgeEventRethrow<TEvVDiskLeaderRemoved>(skeleton ? skeleton : Skeleton, WaitTimeout);
        UNIT_ASSERT(event);
        return event;
    }

    TEvVDiskLeaderQuorumChanged::TPtr GrabQuorum(const TActorId& skeleton = {}) {
        auto event = Runtime.GrabEdgeEventRethrow<TEvVDiskLeaderQuorumChanged>(
            skeleton ? skeleton : Skeleton, WaitTimeout);
        UNIT_ASSERT(event);
        return event;
    }

    TEvVDiskLeaderVDiskConnected::TPtr GrabConnected(const TActorId& skeleton = {}) {
        auto event = Runtime.GrabEdgeEventRethrow<TEvVDiskLeaderVDiskConnected>(
            skeleton ? skeleton : Skeleton, WaitTimeout);
        UNIT_ASSERT(event);
        return event;
    }

    TEvVDiskLeaderVDiskDisconnected::TPtr GrabDisconnected(const TActorId& skeleton = {}) {
        auto event = Runtime.GrabEdgeEventRethrow<TEvVDiskLeaderVDiskDisconnected>(
            skeleton ? skeleton : Skeleton, WaitTimeout);
        UNIT_ASSERT(event);
        return event;
    }

    TEvVDiskLeaderVDiskStateChanged::TPtr GrabStateChanged(const TActorId& skeleton = {}) {
        auto event = Runtime.GrabEdgeEventRethrow<TEvVDiskLeaderVDiskStateChanged>(
            skeleton ? skeleton : Skeleton, WaitTimeout);
        UNIT_ASSERT(event);
        return event;
    }

    void CheckSelfElection(const std::vector<ui32>& voters) {
        auto elected = GrabLeader();
        UNIT_ASSERT(elected->Get()->Token.LeaderId == Info->GetVDiskId(0));
        UNIT_ASSERT_VALUES_EQUAL(elected->Get()->Token.Term, 1u);
        UNIT_ASSERT_VALUES_EQUAL(elected->Get()->Token.LeaderRunGuid, ParticipantRunGuid);

        auto connected = GrabConnected();
        UNIT_ASSERT(connected->Get()->VDiskId == Info->GetVDiskId(0));
        UNIT_ASSERT_VALUES_EQUAL(connected->Get()->RunGuid, ParticipantRunGuid);
        UNIT_ASSERT_VALUES_EQUAL(connected->Get()->StateSeq, InitialStateSeq);
        CheckState(connected->Get()->State, NKikimrBlobStorage::EVDiskStatus::READY);
        for (ui32 voter : voters) {
            connected = GrabConnected();
            UNIT_ASSERT(connected->Get()->VDiskId == Info->GetVDiskId(voter));
            UNIT_ASSERT_VALUES_EQUAL(connected->Get()->RunGuid, RemoteRunGuid(voter));
            UNIT_ASSERT_VALUES_EQUAL(connected->Get()->ConnectionEpoch, PeerEpochs[voter]);
            UNIT_ASSERT_VALUES_EQUAL(connected->Get()->StateSeq, 80 + voter);
            CheckState(connected->Get()->State, NKikimrBlobStorage::EVDiskStatus::READY);
        }
        auto quorum = GrabQuorum();
        UNIT_ASSERT_VALUES_EQUAL(quorum->Get()->QuorumEpoch, 1u);
        UNIT_ASSERT(quorum->Get()->HasQuorum);
        UNIT_ASSERT_VALUES_EQUAL(quorum->Get()->ConnectedVDisks.size(), voters.size() + 1);
        for (ui32 voter : voters) {
            GrabHeartbeat(voter);
        }
    }

    void ElectSelf(const std::vector<ui32>& voters = {1, 2, 3}) {
        for (ui32 voter : voters) {
            Connect(voter);
        }
        AdvanceElection();
        auto commit = GrabMetadata();
        CompleteMetadata(commit);
        std::vector<TRequestVote::TPtr> requests;
        for (ui32 voter : voters) {
            requests.push_back(GrabOutboundVote(voter));
        }
        for (ui32 i = 0; i < voters.size(); ++i) {
            SendVoteResult(requests[i], voters[i]);
        }
        CheckSelfElection(voters);
    }

    std::unique_ptr<THeartbeat> MakeRemoteHeartbeat(ui32 source, ui32 target, ui64 term, ui64 leaderRunGuid,
            ui64 cookie, ui64 heartbeatSeq, ui64 quorumEpoch, const std::vector<ui32>& connected, bool hasQuorum) const {
        auto request = std::make_unique<THeartbeat>();
        auto& record = request->Record;
        record.SetProtocolVersion(VDiskLeaderElectionProtocolVersion);
        VDiskIDFromVDiskID(Info->GetVDiskId(source), record.MutableSourceVDiskID());
        VDiskIDFromVDiskID(Info->GetVDiskId(target), record.MutableTargetVDiskID());
        record.SetRunGuid(leaderRunGuid);
        record.SetCookie(cookie);
        record.SetTerm(term);
        record.SetHeartbeatSeq(heartbeatSeq);
        auto* snapshot = record.MutableQuorumSnapshot();
        snapshot->SetQuorumEpoch(quorumEpoch);
        for (ui32 orderNumber : connected) {
            VDiskIDFromVDiskID(Info->GetVDiskId(orderNumber), snapshot->AddConnectedVDisks());
        }
        snapshot->SetHasQuorum(hasQuorum);
        return request;
    }

    void SendRemoteHeartbeat(std::unique_ptr<THeartbeat> request, ui32 source,
            ui64 connectionEpoch, const TActorId& participant = {}) {
        const auto recipient = participant ? participant : Participant;
        Runtime.Send(IEventHandle::Create(recipient, RemoteParticipants[source], request.release(), 0, connectionEpoch));
    }

    THeartbeatResult::TPtr GrabHeartbeatResult(ui32 source) {
        auto event = Runtime.GrabEdgeEventRethrow<THeartbeatResult>(RemoteParticipants[source], WaitTimeout);
        UNIT_ASSERT(event);
        return event;
    }

    void AcceptRemoteLeader(ui32 source, ui32 target, ui64 term, ui64 leaderRunGuid, ui64 quorumEpoch,
            const TActorId& participant = {}, const TActorId& skeleton = {}, const TActorId& metadata = {},
            ui64 connectionEpoch = 500) {
        auto request = MakeRemoteHeartbeat(source, target, term, leaderRunGuid, 900 + quorumEpoch,
            100 + quorumEpoch, quorumEpoch, {source, target}, true);
        SendRemoteHeartbeat(std::move(request), source, connectionEpoch, participant);
        auto commit = GrabMetadata(metadata);
        UNIT_ASSERT_VALUES_EQUAL(commit->Get()->ElectionState->GetCurrentTerm(), term);
        UNIT_ASSERT(!commit->Get()->ElectionState->HasVotedFor());
        AssertNoEvents(RemoteParticipants[source]);
        AssertNoEvents(skeleton ? skeleton : Skeleton);
        Runtime.Send(IEventHandle::Create(participant ? participant : Participant, metadata ? metadata : Metadata,
            NActors::NewEvent<TEvCommitVDiskMetadataDone>(NKikimrProto::OK), 0, commit->Cookie));
        auto elected = GrabLeader(skeleton);
        UNIT_ASSERT(elected->Get()->Token.LeaderId == Info->GetVDiskId(source));
        UNIT_ASSERT_VALUES_EQUAL(elected->Get()->Token.Term, term);
        UNIT_ASSERT_VALUES_EQUAL(elected->Get()->Token.LeaderRunGuid, leaderRunGuid);
        auto quorum = GrabQuorum(skeleton);
        UNIT_ASSERT_VALUES_EQUAL(quorum->Get()->QuorumEpoch, quorumEpoch);
        UNIT_ASSERT(quorum->Get()->HasQuorum);
        auto result = GrabHeartbeatResult(source);
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->Record.GetTerm(), term);
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->Record.GetLeaderRunGuid(), leaderRunGuid);
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->Record.GetStateSeq(), InitialStateSeq);
    }

    void Disconnect(ui32 voter) {
        Runtime.Send(IEventHandle::Create(Participant, PeerActors[voter],
            NActors::NewEvent<TEvVDiskLeaderVDiskDisconnected>(Info->GetVDiskId(voter), RemoteRunGuid(voter), PeerEpochs[voter])));
    }

    void AdvanceHeartbeat() {
        Runtime.AdvanceCurrentTime(HeartbeatInterval);
    }

    void AssertNoEvents(const TActorId& actor) {
        auto events = Runtime.CaptureMailboxEvents(actor.Hint(), actor.NodeId());
        UNIT_ASSERT_C(events.empty(), "Unexpected " << events.front()->GetTypeName() << " for " << actor);
    }
};

Y_UNIT_TEST_SUITE(VDiskLeaderParticipant) {

Y_UNIT_TEST(DirectHelloValidatesIdentityCookiesAndState) {
    TParticipantFixture fixture;
    fixture.SendHello(fixture.MakeHello(1, TParticipantFixture::RemoteRunGuid(1), 501), 1, 601);
    auto result = fixture.Runtime.GrabEdgeEventRethrow<TEvBlobStorage::TEvVDiskLeaderElectionHelloResult>(
        fixture.RemoteParticipants[1], WaitTimeout);
    UNIT_ASSERT(result);
    const auto& record = result->Get()->Record;
    UNIT_ASSERT(VDiskIDFromVDiskID(record.GetSourceVDiskID()) == fixture.Info->GetVDiskId(0));
    UNIT_ASSERT(VDiskIDFromVDiskID(record.GetTargetVDiskID()) == fixture.Info->GetVDiskId(1));
    UNIT_ASSERT(record.GetRunGuid());
    UNIT_ASSERT_VALUES_EQUAL(record.GetPeerRunGuid(), TParticipantFixture::RemoteRunGuid(1));
    UNIT_ASSERT_VALUES_EQUAL(record.GetCookie(), 501u);
    UNIT_ASSERT_VALUES_EQUAL(result->Cookie, 601u);
    UNIT_ASSERT_VALUES_EQUAL(record.GetStateSeq(), InitialStateSeq);
    CheckState(record.GetState(), NKikimrBlobStorage::EVDiskStatus::READY);

    auto stale = fixture.MakeHello(1, TParticipantFixture::RemoteRunGuid(1), 502);
    stale->Record.MutableSourceVDiskID()->SetGroupGeneration(1);
    stale->Record.MutableTargetVDiskID()->SetGroupGeneration(1);
    fixture.SendHello(std::move(stale), 1, 602);
    fixture.AssertNoEvents(fixture.RemoteParticipants[1]);
}

Y_UNIT_TEST(ReplacementRunHelloResetsOutgoingSession) {
    TParticipantFixture fixture;
    fixture.Connect(1);
    fixture.DispatchConnected();
    const ui64 oldEpoch = fixture.PeerEpochs[1];
    const ui64 replacementRunGuid = TParticipantFixture::RemoteRunGuid(1) + 1000;

    fixture.SendHello(fixture.MakeHello(1, replacementRunGuid, 777), 1, 901);
    auto result = fixture.Runtime.GrabEdgeEventRethrow<TEvBlobStorage::TEvVDiskLeaderElectionHelloResult>(
        fixture.RemoteParticipants[1], WaitTimeout);
    UNIT_ASSERT(result);
    UNIT_ASSERT_VALUES_EQUAL(result->Get()->Record.GetPeerRunGuid(), replacementRunGuid);

    fixture.Runtime.Send(IEventHandle::Create(fixture.PeerActors[1], fixture.ServiceIds[1],
        new TEvBlobStorage::TEvVReadyNotify()));
    fixture.GrabReadiness(1);
    UNIT_ASSERT(fixture.PeerEpochs[1] > oldEpoch);
}

Y_UNIT_TEST(ReverseHelloBeforeOldOutgoingCompletionResetsSession) {
    TParticipantFixture fixture;
    auto outgoing = fixture.PrepareConnection(1);
    const ui64 replacementRunGuid = TParticipantFixture::RemoteRunGuid(1) + 1000;

    fixture.SendHello(fixture.MakeHello(1, replacementRunGuid, 777), 1, 901);
    auto result = fixture.Runtime.GrabEdgeEventRethrow<TEvBlobStorage::TEvVDiskLeaderElectionHelloResult>(
        fixture.RemoteParticipants[1], WaitTimeout);
    UNIT_ASSERT(result);
    UNIT_ASSERT_VALUES_EQUAL(result->Get()->Record.GetPeerRunGuid(), replacementRunGuid);

    fixture.CompleteConnection(outgoing, 1);
    fixture.DispatchConnected();
    fixture.Runtime.Send(IEventHandle::Create(fixture.PeerActors[1], fixture.ServiceIds[1],
        new TEvBlobStorage::TEvVReadyNotify()));
    fixture.GrabReadiness(1);
    UNIT_ASSERT(fixture.PeerEpochs[1] > outgoing->Cookie);
}

Y_UNIT_TEST(LateOldReverseHelloDoesNotPinReplacementSession) {
    TParticipantFixture fixture;
    fixture.Connect(1);
    fixture.DispatchConnected();
    const ui64 replacementRunGuid = TParticipantFixture::RemoteRunGuid(1);

    fixture.SendHello(fixture.MakeHello(1, replacementRunGuid, 501), 1, 601);
    auto result = fixture.Runtime.GrabEdgeEventRethrow<TEvBlobStorage::TEvVDiskLeaderElectionHelloResult>(
        fixture.RemoteParticipants[1], WaitTimeout);
    UNIT_ASSERT(result);

    const ui64 oldRunGuid = replacementRunGuid + 1000;
    fixture.SendHello(fixture.MakeHello(1, oldRunGuid, 502), 1, 602);
    result = fixture.Runtime.GrabEdgeEventRethrow<TEvBlobStorage::TEvVDiskLeaderElectionHelloResult>(
        fixture.RemoteParticipants[1], WaitTimeout);
    UNIT_ASSERT(result);
    UNIT_ASSERT_VALUES_EQUAL(result->Get()->Record.GetPeerRunGuid(), oldRunGuid);

    fixture.Runtime.Send(IEventHandle::Create(fixture.PeerActors[1], fixture.ServiceIds[1],
        new TEvBlobStorage::TEvVReadyNotify()));
    fixture.Connect(1);
    fixture.DispatchConnected();

    fixture.AdvanceElection();
    auto commit = fixture.GrabMetadata();
    fixture.CompleteMetadata(commit);
    fixture.GrabOutboundVote(1);
}

Y_UNIT_TEST(UpdateStateIsForwardedAcrossReconnectAndRejectsStaleSequences) {
    TParticipantFixture fixture;
    fixture.Connect(1);
    UNIT_ASSERT_VALUES_EQUAL(fixture.LastHello.GetStateSeq(), InitialStateSeq);
    CheckState(fixture.LastHello.GetState(), NKikimrBlobStorage::EVDiskStatus::READY);

    fixture.Runtime.Send(IEventHandle::Create(fixture.Participant, fixture.Skeleton,
        NActors::NewEvent<TEvVDiskLeaderUpdateState>(InitialStateSeq + 1,
            MakeState(NKikimrBlobStorage::EVDiskStatus::REPLICATING))));
    TDispatchOptions options;
    options.OnlyMailboxes.emplace_back(fixture.PeerActors[1].NodeId(), fixture.PeerActors[1].Hint());
    options.FinalEvents.emplace_back(TEvBlobStorage::EvVDiskLeaderUpdateState);
    UNIT_ASSERT(fixture.Runtime.DispatchEvents(options, WaitTimeout));

    fixture.Runtime.Send(IEventHandle::Create(fixture.Participant, fixture.Skeleton,
        NActors::NewEvent<TEvVDiskLeaderUpdateState>(InitialStateSeq + 1, MakeState(NKikimrBlobStorage::EVDiskStatus::ERROR))));
    fixture.Runtime.Send(IEventHandle::Create(fixture.Participant, fixture.Skeleton,
        NActors::NewEvent<TEvVDiskLeaderUpdateState>(InitialStateSeq, MakeState(NKikimrBlobStorage::EVDiskStatus::ERROR))));
    const ui64 oldEpoch = fixture.PeerEpochs[1];
    fixture.Reconnect(1);
    UNIT_ASSERT(fixture.PeerEpochs[1] > oldEpoch);
    UNIT_ASSERT_VALUES_EQUAL(fixture.LastHello.GetStateSeq(), InitialStateSeq + 1);
    CheckState(fixture.LastHello.GetState(), NKikimrBlobStorage::EVDiskStatus::REPLICATING);
}

Y_UNIT_TEST(IneligibleStateUpdatesCancelPendingCampaigns) {
    for (const auto status : {NKikimrBlobStorage::EVDiskStatus::INIT_PENDING,
            NKikimrBlobStorage::EVDiskStatus::ERROR}) {
        TParticipantFixture fixture;
        fixture.Connect(1);
        fixture.AdvanceElection();
        auto commit = fixture.GrabMetadata();
        fixture.Runtime.Send(IEventHandle::Create(fixture.Participant, fixture.Skeleton,
            NActors::NewEvent<TEvVDiskLeaderUpdateState>(InitialStateSeq + 1, MakeState(status))));
        fixture.CompleteMetadata(commit);
        fixture.AssertNoEvents(fixture.ServiceIds[1]);
        fixture.AssertNoEvents(fixture.Skeleton);
    }
}

Y_UNIT_TEST(RecoveredSameTermVoteRejectsCompetitorAndSameRunRetriesAreIdempotent) {
    TParticipantFixture fixture(MakeElection(2, 9, 1, TParticipantFixture::RemoteRunGuid(1)));

    fixture.SendRequest(fixture.MakeRequest(2, 9, TParticipantFixture::RemoteRunGuid(2), 11), 2, 21);
    auto result = fixture.GrabVoteResult(2);
    UNIT_ASSERT(!result->Get()->Record.GetVoteGranted());
    UNIT_ASSERT_VALUES_EQUAL(result->Get()->Record.GetTerm(), 9u);
    UNIT_ASSERT_VALUES_EQUAL(result->Get()->Record.GetCookie(), 11u);
    UNIT_ASSERT_VALUES_EQUAL(result->Cookie, 21u);
    UNIT_ASSERT_VALUES_EQUAL(result->Get()->Record.GetStateSeq(), InitialStateSeq);
    UNIT_ASSERT(result->Get()->Record.GetState().Is<NKikimrBlobStorage::TVDiskOperatingState>());
    fixture.AssertNoEvents(fixture.Metadata);

    fixture.SendRequest(fixture.MakeRequest(1, 9, TParticipantFixture::RemoteRunGuid(1), 12), 1, 22);
    result = fixture.GrabVoteResult(1);
    UNIT_ASSERT(result->Get()->Record.GetVoteGranted());
    fixture.SendRequest(fixture.MakeRequest(1, 9, TParticipantFixture::RemoteRunGuid(1), 13), 1, 23);
    result = fixture.GrabVoteResult(1);
    UNIT_ASSERT(result->Get()->Record.GetVoteGranted());
    UNIT_ASSERT_VALUES_EQUAL(result->Get()->Record.GetCookie(), 13u);
    UNIT_ASSERT_VALUES_EQUAL(result->Cookie, 23u);
    fixture.AssertNoEvents(fixture.Metadata);
}

Y_UNIT_TEST(HigherTermGrantWaitsForDurableVoteAndIgnoresStaleCompletion) {
    TParticipantFixture fixture;
    fixture.SendRequest(fixture.MakeRequest(1, 4, TParticipantFixture::RemoteRunGuid(1), 31), 1, 41);
    auto commit = fixture.GrabMetadata();
    UNIT_ASSERT_VALUES_EQUAL(commit->Get()->ElectionState->GetCurrentTerm(), 4u);
    UNIT_ASSERT_VALUES_EQUAL(commit->Get()->ElectionState->GetCandidateRunGuid(),
        TParticipantFixture::RemoteRunGuid(1));
    fixture.AssertNoEvents(fixture.RemoteParticipants[1]);

    fixture.SendRequest(fixture.MakeRequest(1, 4, TParticipantFixture::RemoteRunGuid(1), 31), 1, 41);
    fixture.AssertNoEvents(fixture.RemoteParticipants[1]);
    fixture.AssertNoEvents(fixture.Metadata);
    fixture.Runtime.Send(IEventHandle::Create(fixture.Participant, fixture.Metadata,
        NActors::NewEvent<TEvCommitVDiskMetadataDone>(NKikimrProto::OK), 0, commit->Cookie + 1));
    fixture.AssertNoEvents(fixture.RemoteParticipants[1]);

    fixture.CompleteMetadata(commit);
    auto result = fixture.GrabVoteResult(1);
    UNIT_ASSERT(result->Get()->Record.GetVoteGranted());
    UNIT_ASSERT_VALUES_EQUAL(result->Get()->Record.GetTerm(), 4u);
    UNIT_ASSERT_VALUES_EQUAL(result->Get()->Record.GetCookie(), 31u);
    UNIT_ASSERT_VALUES_EQUAL(result->Cookie, 41u);

    fixture.SendRequest(fixture.MakeRequest(1, 4, TParticipantFixture::RemoteRunGuid(1), 32), 1, 42);
    result = fixture.GrabVoteResult(1);
    UNIT_ASSERT(result->Get()->Record.GetVoteGranted());
    fixture.AssertNoEvents(fixture.Metadata);

    fixture.SendRequest(fixture.MakeRequest(2, 5, TParticipantFixture::RemoteRunGuid(2), 33), 2, 43);
    commit = fixture.GrabMetadata();
    fixture.CompleteMetadata(commit, NKikimrProto::ERROR);
    result = fixture.GrabVoteResult(2);
    UNIT_ASSERT(!result->Get()->Record.GetVoteGranted());
    UNIT_ASSERT_VALUES_EQUAL(result->Get()->Record.GetTerm(), 4u);
}

Y_UNIT_TEST(NewGenerationSupersedesInflightResetAndStaleDone) {
    TParticipantFixture fixture(MakeElection(1, 7, 1, TParticipantFixture::RemoteRunGuid(1)), 2);
    auto firstReset = fixture.GrabMetadata();
    UNIT_ASSERT_VALUES_EQUAL(firstReset->Get()->ElectionState->GetGroupGeneration(), 2u);
    UNIT_ASSERT_VALUES_EQUAL(firstReset->Get()->ElectionState->GetCurrentTerm(), 0u);
    UNIT_ASSERT(!firstReset->Get()->ElectionState->HasVotedFor());

    auto newInfo = MakeInfo(3, fixture.ServiceIds);
    fixture.Runtime.Send(IEventHandle::Create(fixture.Participant, fixture.Skeleton,
        NActors::NewEvent<TEvVGenerationChange>(newInfo->GetVDiskId(0), newInfo)));
    fixture.AssertNoEvents(fixture.Metadata);
    fixture.CompleteMetadata(firstReset);
    auto secondReset = fixture.GrabMetadata();
    UNIT_ASSERT_VALUES_EQUAL(secondReset->Get()->ElectionState->GetGroupGeneration(), 3u);
    UNIT_ASSERT(secondReset->Cookie != firstReset->Cookie);

    fixture.Runtime.Send(IEventHandle::Create(fixture.Participant, fixture.Metadata,
        NActors::NewEvent<TEvCommitVDiskMetadataDone>(NKikimrProto::OK), 0, firstReset->Cookie));
    fixture.AssertNoEvents(fixture.Metadata);
    fixture.AssertNoEvents(fixture.ServiceIds[1]);
    fixture.CompleteMetadata(secondReset);
    auto readiness = fixture.GrabReadiness(1);
    UNIT_ASSERT_VALUES_EQUAL(readiness->Get()->Record.GetVDiskID().GetGroupGeneration(), 3u);
}

Y_UNIT_TEST(NewerRecoveredGenerationRemainsPassive) {
    TParticipantFixture fixture(MakeElection(3, 7, 1, TParticipantFixture::RemoteRunGuid(1)), 2);
    fixture.AdvanceElection();
    fixture.SendRequest(fixture.MakeRequest(1, 1, TParticipantFixture::RemoteRunGuid(1), 51), 1, 61);
    fixture.AssertNoEvents(fixture.Metadata);
    fixture.AssertNoEvents(fixture.RemoteParticipants[1]);
    fixture.AssertNoEvents(fixture.ServiceIds[1]);
}

Y_UNIT_TEST(CampaignDoesNotSendRequestVoteBeforeDurableSelfVote) {
    TParticipantFixture fixture;
    fixture.Connect(1);
    fixture.AdvanceElection();
    auto commit = fixture.GrabMetadata();
    UNIT_ASSERT_VALUES_EQUAL(commit->Get()->ElectionState->GetCurrentTerm(), 1u);
    UNIT_ASSERT(commit->Get()->ElectionState->HasVotedFor());
    UNIT_ASSERT_VALUES_EQUAL(commit->Get()->ElectionState->GetVotedFor().GetDomain(), 0u);
    UNIT_ASSERT(commit->Get()->ElectionState->GetCandidateRunGuid());
    fixture.AssertNoEvents(fixture.ServiceIds[1]);

    fixture.CompleteMetadata(commit, NKikimrProto::ERROR);
    fixture.AssertNoEvents(fixture.ServiceIds[1]);
    fixture.AssertNoEvents(fixture.Skeleton);

    fixture.AdvanceElection();
    commit = fixture.GrabMetadata();
    UNIT_ASSERT_VALUES_EQUAL(commit->Get()->ElectionState->GetCurrentTerm(), 1u);
    fixture.CompleteMetadata(commit);
    auto request = fixture.GrabOutboundVote(1);
    UNIT_ASSERT_VALUES_EQUAL(request->Get()->Record.GetTerm(), 1u);
    UNIT_ASSERT_VALUES_EQUAL(request->Get()->Record.GetRunGuid(), fixture.ParticipantRunGuid);
    UNIT_ASSERT(request->Get()->Record.GetCookie());
}

Y_UNIT_TEST(CompetingSameTermCandidatesCannotBothWin) {
    TParticipantFixture fixture;
    const auto secondSkeleton = fixture.Runtime.AllocateEdgeActor();
    const auto secondMetadata = fixture.Runtime.AllocateEdgeActor();
    const auto second = fixture.RegisterParticipant(fixture.Info->GetVDiskId(2), std::nullopt, secondSkeleton,
        secondMetadata, MakeState(NKikimrBlobStorage::EVDiskStatus::READY));

    fixture.AdvanceElection();
    auto firstCommit = fixture.GrabMetadata();
    auto secondCommit = fixture.GrabMetadata(secondMetadata);
    UNIT_ASSERT_VALUES_EQUAL(firstCommit->Get()->ElectionState->GetCurrentTerm(), 1u);
    UNIT_ASSERT_VALUES_EQUAL(secondCommit->Get()->ElectionState->GetCurrentTerm(), 1u);
    const ui64 firstRun = firstCommit->Get()->ElectionState->GetCandidateRunGuid();
    const ui64 secondRun = secondCommit->Get()->ElectionState->GetCandidateRunGuid();
    fixture.CompleteMetadata(firstCommit);
    fixture.Runtime.Send(IEventHandle::Create(second, secondMetadata,
        NActors::NewEvent<TEvCommitVDiskMetadataDone>(NKikimrProto::OK), 0, secondCommit->Cookie));

    fixture.SendRequest(fixture.MakeRequest(2, 1, secondRun, 71), 2, 81);
    auto firstResult = fixture.GrabVoteResult(2);
    UNIT_ASSERT(!firstResult->Get()->Record.GetVoteGranted());
    fixture.SendRequest(fixture.MakeRequest(0, 1, firstRun, 72, 0, 2), 0, 82, second);
    auto secondResult = fixture.GrabVoteResult(0);
    UNIT_ASSERT(!secondResult->Get()->Record.GetVoteGranted());
    fixture.AssertNoEvents(fixture.Skeleton);
    fixture.AssertNoEvents(secondSkeleton);
}

Y_UNIT_TEST(HigherTermInvalidatesVotesBeforeTheMetadataWriteCompletes) {
    for (bool heartbeat : {false, true}) {
        TParticipantFixture fixture;
        for (ui32 i : {1, 2, 3}) {
            fixture.Connect(i);
        }
        fixture.AdvanceElection();
        fixture.CompleteMetadata(fixture.GrabMetadata());
        for (ui32 i : {1, 2}) {
            auto request = fixture.GrabOutboundVote(i);
            fixture.SendWrappedVoteResult(request, i, TParticipantFixture::RemoteRunGuid(i), fixture.PeerEpochs[i]);
        }
        auto decidingVote = fixture.GrabOutboundVote(3);
        const ui64 run = TParticipantFixture::RemoteRunGuid(4);
        if (heartbeat) {
            fixture.SendRemoteHeartbeat(fixture.MakeRemoteHeartbeat(4, 0, 2, run, 91, 1, 1, {1, 2, 4, 5}, true),
                4, 81);
        } else {
            fixture.SendRequest(fixture.MakeRequest(4, 2, run, 91), 4, 81);
        }
        auto commit = fixture.GrabMetadata();
        UNIT_ASSERT_VALUES_EQUAL(commit->Get()->ElectionState->GetCurrentTerm(), 2u);
        fixture.SendWrappedVoteResult(decidingVote, 3, TParticipantFixture::RemoteRunGuid(3), fixture.PeerEpochs[3]);
        fixture.AssertNoEvents(fixture.Skeleton);
        fixture.CompleteMetadata(commit);
        if (heartbeat) {
            UNIT_ASSERT(fixture.GrabLeader()->Get()->Token.LeaderId == fixture.Info->GetVDiskId(4));
            fixture.GrabQuorum();
            fixture.GrabHeartbeatResult(4);
        } else {
            UNIT_ASSERT(fixture.GrabVoteResult(4)->Get()->Record.GetVoteGranted());
        }
        fixture.Connect(5);
        fixture.DispatchConnected();
        fixture.AssertNoEvents(fixture.PeerActors[5]);
        fixture.AssertNoEvents(fixture.Skeleton);
    }
}

Y_UNIT_TEST(SplitVoteLoserAndItsVoterFollowTheSameTermLeader) {
    for (bool selfVote : {false, true}) {
        TParticipantFixture fixture;
        if (selfVote) {
            fixture.AdvanceElection();
        } else {
            fixture.SendRequest(fixture.MakeRequest(1, 1, TParticipantFixture::RemoteRunGuid(1), 71), 1, 81);
        }
        fixture.CompleteMetadata(fixture.GrabMetadata());
        if (!selfVote) {
            UNIT_ASSERT(fixture.GrabVoteResult(1)->Get()->Record.GetVoteGranted());
        }

        const ui32 winner = 2;
        const ui64 run = TParticipantFixture::RemoteRunGuid(winner);
        for (ui64 seq = 1; seq <= 4; ++seq) {
            auto heartbeat = fixture.MakeRemoteHeartbeat(winner, 0, 1, run, 90 + seq, seq, 1, {2, 3, 4, 5}, true);
            fixture.Runtime.Schedule(IEventHandle::Create(fixture.Participant, fixture.RemoteParticipants[winner],
                heartbeat.release(), 0, 81), ElectionTimeout / 2);
            UNIT_ASSERT_VALUES_EQUAL(fixture.GrabHeartbeatResult(winner)->Get()->Record.GetHeartbeatSeq(), seq);
            if (seq == 1) {
                UNIT_ASSERT(fixture.GrabLeader()->Get()->Token.LeaderId == fixture.Info->GetVDiskId(winner));
                fixture.GrabQuorum();
            }
        }
        fixture.SendRequest(fixture.MakeRequest(winner, 1, run, 99), winner, 81);
        UNIT_ASSERT(!fixture.GrabVoteResult(winner)->Get()->Record.GetVoteGranted());
        fixture.AssertNoEvents(fixture.Metadata);
        fixture.AssertNoEvents(fixture.Skeleton);
    }
}

Y_UNIT_TEST(StaleDisconnectedAndIneligibleVotesDoNotCountAndQuorumElectsOnce) {
    TParticipantFixture fixture;
    fixture.Connect(1);
    fixture.Connect(2);
    fixture.Connect(3);
    fixture.Connect(4);
    fixture.AdvanceElection();
    auto commit = fixture.GrabMetadata();
    fixture.CompleteMetadata(commit);
    auto firstRequest = fixture.GrabOutboundVote(1);
    auto secondRequest = fixture.GrabOutboundVote(2);
    auto thirdRequest = fixture.GrabOutboundVote(3);
    auto fourthRequest = fixture.GrabOutboundVote(4);

    fixture.SendVoteResult(firstRequest, 1, [](auto& record) {
        record.SetRunGuid(record.GetRunGuid() + 1);
    });
    fixture.AssertNoEvents(fixture.Skeleton);
    fixture.SendWrappedVoteResult(firstRequest, 1, TParticipantFixture::RemoteRunGuid(1),
        fixture.PeerEpochs[1] + 1);
    fixture.AssertNoEvents(fixture.Skeleton);
    fixture.SendVoteResult(firstRequest, 1, [](auto& record) {
        record.SetTerm(record.GetTerm() - 1);
    });
    fixture.AssertNoEvents(fixture.Skeleton);
    fixture.SendVoteResult(firstRequest, 1, [](auto& record) {
        record.SetCookie(record.GetCookie() + 1);
    });
    fixture.AssertNoEvents(fixture.Skeleton);
    fixture.SendVoteResult(firstRequest, 1, [](auto& record) {
        record.MutableState()->CopyFrom(MakeState(NKikimrBlobStorage::EVDiskStatus::INIT_PENDING));
    });
    fixture.AssertNoEvents(fixture.Skeleton);

    fixture.Disconnect(1);
    fixture.SendVoteResult(firstRequest, 1);
    fixture.AssertNoEvents(fixture.Skeleton);
    fixture.SendVoteResult(secondRequest, 2);
    fixture.AssertNoEvents(fixture.Skeleton);
    fixture.SendVoteResult(thirdRequest, 3);
    fixture.AssertNoEvents(fixture.Skeleton);
    fixture.SendVoteResult(fourthRequest, 4);
    fixture.CheckSelfElection({2, 3, 4});

    fixture.SendVoteResult(fourthRequest, 4);
    fixture.AssertNoEvents(fixture.Skeleton);
}

Y_UNIT_TEST(VoteQuorumInitializesLeadershipConnectionsAndStates) {
    TParticipantFixture fixture;
    fixture.ElectSelf();
    fixture.AssertNoEvents(fixture.Skeleton);
}

Y_UNIT_TEST(HeartbeatResultAddsPeerAndTrueToTrueChangesPreserveLeadership) {
    TParticipantFixture fixture;
    fixture.ElectSelf();
    fixture.Connect(4);
    fixture.AdvanceHeartbeat();
    auto heartbeat = fixture.GrabHeartbeat(4);
    fixture.GrabHeartbeat(1);
    fixture.GrabHeartbeat(2);
    fixture.GrabHeartbeat(3);
    UNIT_ASSERT_VALUES_EQUAL(heartbeat->Get()->Record.GetQuorumSnapshot().GetQuorumEpoch(), 1u);
    UNIT_ASSERT(heartbeat->Get()->Record.GetHeartbeatSeq());
    UNIT_ASSERT(heartbeat->Get()->Record.GetCookie());

    fixture.SendHeartbeatResult(heartbeat, 4);
    auto connected = fixture.GrabConnected();
    UNIT_ASSERT(connected->Get()->VDiskId == fixture.Info->GetVDiskId(4));
    UNIT_ASSERT_VALUES_EQUAL(connected->Get()->StateSeq, 94u);
    auto quorum = fixture.GrabQuorum();
    UNIT_ASSERT_VALUES_EQUAL(quorum->Get()->QuorumEpoch, 2u);
    UNIT_ASSERT(quorum->Get()->HasQuorum);
    UNIT_ASSERT_VALUES_EQUAL(quorum->Get()->ConnectedVDisks.size(), 5u);
    heartbeat = fixture.GrabHeartbeat(1);
    UNIT_ASSERT_VALUES_EQUAL(heartbeat->Get()->Record.GetQuorumSnapshot().GetQuorumEpoch(), 2u);
    UNIT_ASSERT_VALUES_EQUAL(heartbeat->Get()->Record.GetQuorumSnapshot().ConnectedVDisksSize(), 5);
    fixture.GrabHeartbeat(2);
    fixture.GrabHeartbeat(3);
    fixture.GrabHeartbeat(4);

    fixture.Disconnect(4);
    auto disconnected = fixture.GrabDisconnected();
    UNIT_ASSERT(disconnected->Get()->VDiskId == fixture.Info->GetVDiskId(4));
    quorum = fixture.GrabQuorum();
    UNIT_ASSERT_VALUES_EQUAL(quorum->Get()->QuorumEpoch, 3u);
    UNIT_ASSERT(quorum->Get()->HasQuorum);
    UNIT_ASSERT_VALUES_EQUAL(quorum->Get()->ConnectedVDisks.size(), 4u);
    heartbeat = fixture.GrabHeartbeat(2);
    UNIT_ASSERT_VALUES_EQUAL(heartbeat->Get()->Record.GetQuorumSnapshot().GetQuorumEpoch(), 3u);
    UNIT_ASSERT(heartbeat->Get()->Record.GetQuorumSnapshot().GetHasQuorum());
    fixture.AssertNoEvents(fixture.Skeleton);
}

Y_UNIT_TEST(OneBroadcastBehindHeartbeatResultsRenewLeases) {
    TParticipantFixture fixture;
    fixture.ElectSelf();
    std::vector<THeartbeat::TPtr> previous(6);

    for (ui32 round = 0; round != 4; ++round) {
        fixture.AdvanceHeartbeat();
        std::vector<THeartbeat::TPtr> current(6);
        for (ui32 orderNumber : {1, 2, 3}) {
            current[orderNumber] = fixture.GrabHeartbeat(orderNumber);
        }
        if (round) {
            for (ui32 orderNumber : {1, 2, 3}) {
                fixture.SendHeartbeatResult(previous[orderNumber], orderNumber);
            }
            if (round == 1) {
                for (ui32 i = 0; i != 3; ++i) {
                    fixture.GrabStateChanged();
                }
            }
        }
        previous = std::move(current);
    }

    fixture.AssertNoEvents(fixture.Skeleton);
}

Y_UNIT_TEST(MembershipBurstKeepsHeartbeatRepliesWithinLease) {
    TParticipantFixture fixture;
    fixture.ElectSelf();
    fixture.Connect(4);
    fixture.Connect(5);
    fixture.AdvanceHeartbeat();

    std::vector<THeartbeat::TPtr> earliest(6);
    for (ui32 orderNumber : {1, 2, 3, 4, 5}) {
        earliest[orderNumber] = fixture.GrabHeartbeat(orderNumber);
    }

    fixture.SendHeartbeatResult(earliest[4], 4);
    fixture.GrabConnected();
    fixture.GrabQuorum();
    for (ui32 orderNumber : {1, 2, 3, 4}) {
        fixture.GrabHeartbeat(orderNumber);
    }
    auto latest = fixture.GrabHeartbeat(5);

    fixture.SendHeartbeatResult(latest, 5);
    fixture.GrabConnected();
    fixture.GrabQuorum();
    for (ui32 orderNumber : {1, 2, 3, 4, 5}) {
        fixture.GrabHeartbeat(orderNumber);
    }

    fixture.Disconnect(4);
    fixture.GrabDisconnected();
    fixture.GrabQuorum();
    for (ui32 orderNumber : {1, 2, 3, 5}) {
        fixture.GrabHeartbeat(orderNumber);
    }
    fixture.Disconnect(5);
    fixture.GrabDisconnected();
    fixture.GrabQuorum();
    for (ui32 orderNumber : {1, 2, 3}) {
        fixture.GrabHeartbeat(orderNumber);
    }

    fixture.AdvanceHeartbeat();
    for (ui32 orderNumber : {1, 2, 3}) {
        fixture.GrabHeartbeat(orderNumber);
    }
    for (ui32 orderNumber : {1, 2, 3}) {
        fixture.SendHeartbeatResult(earliest[orderNumber], orderNumber);
        fixture.GrabStateChanged();
    }
    fixture.AssertNoEvents(fixture.Skeleton);
}

Y_UNIT_TEST(RequiredPeerLossEmitsFinalSnapshotAndImmediateRemoval) {
    TParticipantFixture fixture;
    fixture.ElectSelf();
    fixture.Disconnect(2);

    auto disconnected = fixture.GrabDisconnected();
    UNIT_ASSERT(disconnected->Get()->VDiskId == fixture.Info->GetVDiskId(2));
    auto quorum = fixture.GrabQuorum();
    UNIT_ASSERT_VALUES_EQUAL(quorum->Get()->QuorumEpoch, 2u);
    UNIT_ASSERT(!quorum->Get()->HasQuorum);
    auto removed = fixture.GrabRemoved();
    UNIT_ASSERT(removed->Get()->Token.LeaderId == fixture.Info->GetVDiskId(0));
    CheckRemovalReason(removed->Get()->Reason,
        NKikimrBlobStorage::TEvVDiskLeaderElectionLeaderRemoved::QUORUM_LOST);

    for (ui32 orderNumber : {1, 3}) {
        auto event = fixture.Runtime.GrabEdgeEventRethrow<TLeaderRemoved>(
            fixture.ServiceIds[orderNumber], WaitTimeout);
        UNIT_ASSERT(event);
        UNIT_ASSERT_VALUES_EQUAL(event->Get()->Record.GetTerm(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(event->Get()->Record.GetRunGuid(), fixture.ParticipantRunGuid);
        CheckRemovalReason(event->Get()->Record.GetReason(),
            NKikimrBlobStorage::TEvVDiskLeaderElectionLeaderRemoved::QUORUM_LOST);
    }
    fixture.AssertNoEvents(fixture.Skeleton);
}

Y_UNIT_TEST(PeerLeaseExpiryResetsConnectionAndRemovesLeaderOnce) {
    TParticipantFixture fixture;
    fixture.ElectSelf();
    for (ui32 round = 0; round < 2; ++round) {
        fixture.AdvanceHeartbeat();
        for (ui32 orderNumber : {1, 2, 3}) {
            fixture.GrabHeartbeat(orderNumber);
        }
    }
    fixture.AdvanceHeartbeat();
    auto disconnected = fixture.GrabDisconnected();
    UNIT_ASSERT(disconnected->Get()->VDiskId == fixture.Info->GetVDiskId(1));
    auto quorum = fixture.GrabQuorum();
    UNIT_ASSERT(!quorum->Get()->HasQuorum);
    fixture.GrabRemoved();
    fixture.Disconnect(1);
    fixture.AssertNoEvents(fixture.Skeleton);
}

Y_UNIT_TEST(RemoteLeaderPropagatesNewerQuorumEpochs) {
    TParticipantFixture fixture;
    const auto skeleton = fixture.Runtime.AllocateEdgeActor();
    const auto metadata = fixture.Runtime.AllocateEdgeActor();
    const auto participant = fixture.RegisterParticipant(fixture.Info->GetVDiskId(5), std::nullopt, skeleton,
        metadata, MakeState(NKikimrBlobStorage::EVDiskStatus::READY));
    fixture.AcceptRemoteLeader(1, 5, 3, 3001, 4, participant, skeleton, metadata, 700);

    fixture.SendRemoteHeartbeat(fixture.MakeRemoteHeartbeat(1, 5, 2, 3001, 1000, 104, 5, {1, 5}, true),
        1, 700, participant);
    fixture.AssertNoEvents(skeleton);
    fixture.AssertNoEvents(fixture.RemoteParticipants[1]);
    auto request = fixture.MakeRemoteHeartbeat(1, 5, 3, 3001, 1001, 105, 5, {0, 1, 2, 5}, true);
    fixture.SendRemoteHeartbeat(std::move(request), 1, 700, participant);
    auto quorum = fixture.GrabQuorum(skeleton);
    UNIT_ASSERT_VALUES_EQUAL(quorum->Get()->QuorumEpoch, 5u);
    UNIT_ASSERT(quorum->Get()->HasQuorum);
    UNIT_ASSERT_VALUES_EQUAL(quorum->Get()->ConnectedVDisks.size(), 4u);
    auto result = fixture.GrabHeartbeatResult(1);
    UNIT_ASSERT_VALUES_EQUAL(result->Get()->Record.GetHeartbeatSeq(), 105u);
    fixture.AssertNoEvents(skeleton);
    fixture.AssertNoEvents(metadata);
}

Y_UNIT_TEST(ExplicitRemovalTimeoutAndDelayedHeartbeatAreFenced) {
    TParticipantFixture fixture;
    fixture.AcceptRemoteLeader(1, 0, 3, 3001, 2);

    auto removal = std::make_unique<TLeaderRemoved>();
    auto& record = removal->Record;
    record.SetProtocolVersion(VDiskLeaderElectionProtocolVersion);
    VDiskIDFromVDiskID(fixture.Info->GetVDiskId(1), record.MutableSourceVDiskID());
    VDiskIDFromVDiskID(fixture.Info->GetVDiskId(0), record.MutableTargetVDiskID());
    record.SetRunGuid(3001);
    record.SetCookie(777);
    record.SetTerm(3);
    record.SetReason(NKikimrBlobStorage::TEvVDiskLeaderElectionLeaderRemoved::QUORUM_LOST);
    fixture.Runtime.Send(IEventHandle::Create(fixture.Participant, fixture.RemoteParticipants[1], removal.release(), 0, 500));
    auto removed = fixture.GrabRemoved();
    CheckRemovalReason(removed->Get()->Reason,
        NKikimrBlobStorage::TEvVDiskLeaderElectionLeaderRemoved::QUORUM_LOST);

    fixture.SendRemoteHeartbeat(fixture.MakeRemoteHeartbeat(1, 0, 3, 3001, 1002, 106, 4, {0, 1}, true),
        1, 500);
    fixture.AssertNoEvents(fixture.Skeleton);
    fixture.AssertNoEvents(fixture.RemoteParticipants[1]);

    fixture.SendRemoteHeartbeat(fixture.MakeRemoteHeartbeat(1, 0, 3, 3001, 1003, 107, 4, {0, 1}, true),
        1, 501);
    fixture.GrabLeader();
    fixture.GrabQuorum();
    fixture.GrabHeartbeatResult(1);
    fixture.AdvanceElection();
    removed = fixture.GrabRemoved();
    CheckRemovalReason(removed->Get()->Reason,
        NKikimrBlobStorage::TEvVDiskLeaderElectionLeaderRemoved::HEARTBEAT_TIMEOUT);
    auto commit = fixture.GrabMetadata();
    UNIT_ASSERT_VALUES_EQUAL(commit->Get()->ElectionState->GetCurrentTerm(), 4u);
}

Y_UNIT_TEST(RemoteReplacementRemovesOldLeaderBeforeDurableNewTermAcceptance) {
    TParticipantFixture fixture;
    fixture.AcceptRemoteLeader(1, 0, 3, 3001, 1);

    fixture.SendRemoteHeartbeat(fixture.MakeRemoteHeartbeat(2, 0, 4, 3002, 1004, 108, 1, {0, 2}, true),
        2, 600);
    auto removed = fixture.GrabRemoved();
    UNIT_ASSERT(removed->Get()->Token.LeaderId == fixture.Info->GetVDiskId(1));
    CheckRemovalReason(removed->Get()->Reason,
        NKikimrBlobStorage::TEvVDiskLeaderElectionLeaderRemoved::LEADER_REPLACED);
    auto commit = fixture.GrabMetadata();
    UNIT_ASSERT_VALUES_EQUAL(commit->Get()->ElectionState->GetCurrentTerm(), 4u);
    fixture.AssertNoEvents(fixture.RemoteParticipants[2]);
    fixture.CompleteMetadata(commit);
    auto elected = fixture.GrabLeader();
    UNIT_ASSERT(elected->Get()->Token.LeaderId == fixture.Info->GetVDiskId(2));
    fixture.GrabQuorum();
    fixture.GrabHeartbeatResult(2);
}

Y_UNIT_TEST(StaleHeartbeatResultsAndStateSequencesAreIgnored) {
    TParticipantFixture fixture;
    fixture.ElectSelf();
    fixture.AdvanceHeartbeat();
    auto request = fixture.GrabHeartbeat(1);
    fixture.GrabHeartbeat(2);
    fixture.GrabHeartbeat(3);

    fixture.SendHeartbeatResult(request, 1, 100, NKikimrBlobStorage::EVDiskStatus::REPLICATING,
        [](auto& record) { record.SetRunGuid(record.GetRunGuid() + 1); });
    fixture.SendHeartbeatResult(request, 1, 100, NKikimrBlobStorage::EVDiskStatus::REPLICATING,
        [](auto& record) { record.SetCookie(record.GetCookie() + 1); });
    fixture.SendHeartbeatResult(request, 1, 100, NKikimrBlobStorage::EVDiskStatus::REPLICATING,
        [](auto& record) { record.SetHeartbeatSeq(record.GetHeartbeatSeq() + 1); });
    fixture.SendWrappedHeartbeatResult(request, 1, TParticipantFixture::RemoteRunGuid(1),
        fixture.PeerEpochs[1] + 1, fixture.ConnectionCookies[1]);
    fixture.SendWrappedHeartbeatResult(request, 1, TParticipantFixture::RemoteRunGuid(1),
        fixture.PeerEpochs[1], fixture.ConnectionCookies[1] + 1);
    fixture.AssertNoEvents(fixture.Skeleton);

    fixture.SendHeartbeatResult(request, 1, 100, NKikimrBlobStorage::EVDiskStatus::REPLICATING);
    auto changed = fixture.GrabStateChanged();
    UNIT_ASSERT(changed->Get()->VDiskId == fixture.Info->GetVDiskId(1));
    UNIT_ASSERT_VALUES_EQUAL(changed->Get()->StateSeq, 100u);
    CheckState(changed->Get()->State, NKikimrBlobStorage::EVDiskStatus::REPLICATING);
    fixture.SendHeartbeatResult(request, 1, 101);
    fixture.AssertNoEvents(fixture.Skeleton);

    fixture.AdvanceHeartbeat();
    request = fixture.GrabHeartbeat(1);
    fixture.GrabHeartbeat(2);
    fixture.GrabHeartbeat(3);
    fixture.SendHeartbeatResult(request, 1, 99);
    fixture.AssertNoEvents(fixture.Skeleton);
    fixture.SendHeartbeatResult(request, 1, 101, NKikimrBlobStorage::EVDiskStatus::READY);
    changed = fixture.GrabStateChanged();
    UNIT_ASSERT_VALUES_EQUAL(changed->Get()->StateSeq, 101u);
    CheckState(changed->Get()->State, NKikimrBlobStorage::EVDiskStatus::READY);
}

Y_UNIT_TEST(StateReportsAreFencedAndDoNotCreateConnections) {
    TParticipantFixture fixture;
    fixture.ElectSelf();
    fixture.SendHello(fixture.MakeHello(1, TParticipantFixture::RemoteRunGuid(1), 777), 1, 901);
    fixture.Runtime.GrabEdgeEventRethrow<TEvBlobStorage::TEvVDiskLeaderElectionHelloResult>(
        fixture.RemoteParticipants[1], WaitTimeout);

    auto makeReport = [&](ui32 source, ui64 runGuid, ui64 cookie, ui64 stateSeq) {
        auto report = std::make_unique<TStateReport>();
        auto& record = report->Record;
        record.SetProtocolVersion(VDiskLeaderElectionProtocolVersion);
        VDiskIDFromVDiskID(fixture.Info->GetVDiskId(source), record.MutableSourceVDiskID());
        VDiskIDFromVDiskID(fixture.Info->GetVDiskId(0), record.MutableTargetVDiskID());
        record.SetRunGuid(runGuid);
        record.SetCookie(cookie);
        record.SetTerm(1);
        record.SetLeaderRunGuid(fixture.ParticipantRunGuid);
        record.MutableState()->CopyFrom(MakeState(NKikimrBlobStorage::EVDiskStatus::REPLICATING));
        record.SetStateSeq(stateSeq);
        return report;
    };
    auto sendReport = [&](std::unique_ptr<TStateReport> report, ui32 source, ui64 epoch) {
        fixture.Runtime.Send(IEventHandle::Create(fixture.Participant, fixture.RemoteParticipants[source],
            report.release(), 0, epoch));
    };

    sendReport(makeReport(1, TParticipantFixture::RemoteRunGuid(1), 778, 100), 1, 901);
    sendReport(makeReport(1, TParticipantFixture::RemoteRunGuid(1), 777, 100), 1, 902);
    sendReport(makeReport(1, TParticipantFixture::RemoteRunGuid(1) + 1, 777, 100), 1, 901);
    fixture.AssertNoEvents(fixture.Skeleton);
    sendReport(makeReport(1, TParticipantFixture::RemoteRunGuid(1), 777, 100), 1, 901);
    auto changed = fixture.GrabStateChanged();
    UNIT_ASSERT_VALUES_EQUAL(changed->Get()->StateSeq, 100u);
    CheckState(changed->Get()->State, NKikimrBlobStorage::EVDiskStatus::REPLICATING);
    sendReport(makeReport(1, TParticipantFixture::RemoteRunGuid(1), 777, 100), 1, 901);
    sendReport(makeReport(1, TParticipantFixture::RemoteRunGuid(1), 777, 99), 1, 901);
    fixture.AssertNoEvents(fixture.Skeleton);

    fixture.Connect(4);
    fixture.SendHello(fixture.MakeHello(4, TParticipantFixture::RemoteRunGuid(4), 778), 4, 902);
    fixture.Runtime.GrabEdgeEventRethrow<TEvBlobStorage::TEvVDiskLeaderElectionHelloResult>(
        fixture.RemoteParticipants[4], WaitTimeout);
    sendReport(makeReport(4, TParticipantFixture::RemoteRunGuid(4), 778, 100), 4, 902);
    fixture.AssertNoEvents(fixture.Skeleton);
}

Y_UNIT_TEST(FollowerReportsStateOnLeaderAcceptanceAndLocalChanges) {
    TParticipantFixture fixture;
    fixture.Connect(1);
    fixture.DispatchConnected();
    fixture.AcceptRemoteLeader(1, 0, 3, TParticipantFixture::RemoteRunGuid(1), 1);
    auto report = fixture.Runtime.GrabEdgeEventRethrow<TStateReport>(fixture.ServiceIds[1], WaitTimeout);
    UNIT_ASSERT(report);
    UNIT_ASSERT_VALUES_EQUAL(report->Get()->Record.GetStateSeq(), InitialStateSeq);
    UNIT_ASSERT_VALUES_EQUAL(report->Get()->Record.GetTerm(), 3u);
    UNIT_ASSERT_VALUES_EQUAL(report->Get()->Record.GetLeaderRunGuid(), TParticipantFixture::RemoteRunGuid(1));
    UNIT_ASSERT_VALUES_EQUAL(report->Get()->Record.GetCookie(), fixture.ConnectionCookies[1]);

    fixture.Runtime.Send(IEventHandle::Create(fixture.Participant, fixture.Skeleton,
        NActors::NewEvent<TEvVDiskLeaderUpdateState>(InitialStateSeq + 1,
            MakeState(NKikimrBlobStorage::EVDiskStatus::REPLICATING))));
    report = fixture.Runtime.GrabEdgeEventRethrow<TStateReport>(fixture.ServiceIds[1], WaitTimeout);
    UNIT_ASSERT(report);
    UNIT_ASSERT_VALUES_EQUAL(report->Get()->Record.GetStateSeq(), InitialStateSeq + 1);
    CheckState(report->Get()->Record.GetState(), NKikimrBlobStorage::EVDiskStatus::REPLICATING);
}

Y_UNIT_TEST(HigherTermAndIneligibleStateRemoveSelfLeader) {
    {
        TParticipantFixture fixture;
        fixture.ElectSelf();
        fixture.SendRequest(fixture.MakeRequest(4, 2, TParticipantFixture::RemoteRunGuid(4), 2001), 4, 2002);
        auto removed = fixture.GrabRemoved();
        CheckRemovalReason(removed->Get()->Reason,
            NKikimrBlobStorage::TEvVDiskLeaderElectionLeaderRemoved::HIGHER_TERM);
        auto commit = fixture.GrabMetadata();
        UNIT_ASSERT_VALUES_EQUAL(commit->Get()->ElectionState->GetCurrentTerm(), 2u);
        fixture.AssertNoEvents(fixture.RemoteParticipants[4]);
        fixture.CompleteMetadata(commit);
        auto result = fixture.GrabVoteResult(4);
        UNIT_ASSERT(result->Get()->Record.GetVoteGranted());
    }
    {
        TParticipantFixture fixture;
        fixture.ElectSelf();
        fixture.Runtime.Send(IEventHandle::Create(fixture.Participant, fixture.Skeleton,
            NActors::NewEvent<TEvVDiskLeaderUpdateState>(InitialStateSeq + 1,
                MakeState(NKikimrBlobStorage::EVDiskStatus::ERROR))));
        auto removed = fixture.GrabRemoved();
        CheckRemovalReason(removed->Get()->Reason,
            NKikimrBlobStorage::TEvVDiskLeaderElectionLeaderRemoved::STEP_DOWN);
        fixture.AssertNoEvents(fixture.Skeleton);
    }
}

Y_UNIT_TEST(GenerationChangeRemovesRemoteLeaderBeforeReset) {
    TParticipantFixture fixture;
    fixture.AcceptRemoteLeader(1, 0, 3, 3001, 1);
    auto newInfo = MakeInfo(3, fixture.ServiceIds);
    fixture.Runtime.Send(IEventHandle::Create(fixture.Participant, fixture.Skeleton,
        NActors::NewEvent<TEvVGenerationChange>(newInfo->GetVDiskId(0), newInfo)));
    auto removed = fixture.GrabRemoved();
    CheckRemovalReason(removed->Get()->Reason,
        NKikimrBlobStorage::TEvVDiskLeaderElectionLeaderRemoved::GENERATION_CHANGED);
    auto reset = fixture.GrabMetadata();
    UNIT_ASSERT_VALUES_EQUAL(reset->Get()->ElectionState->GetGroupGeneration(), 3u);
    UNIT_ASSERT_VALUES_EQUAL(reset->Get()->ElectionState->GetCurrentTerm(), 0u);
}

Y_UNIT_TEST(IneligibleStateRejectsVotesAndDoesNotCampaign) {
    TParticipantFixture fixture(std::nullopt, 2, NKikimrBlobStorage::EVDiskStatus::INIT_PENDING);
    fixture.SendRequest(fixture.MakeRequest(1, 1, TParticipantFixture::RemoteRunGuid(1), 91), 1, 101);
    auto result = fixture.GrabVoteResult(1);
    UNIT_ASSERT(!result->Get()->Record.GetVoteGranted());
    fixture.AdvanceElection();
    fixture.AssertNoEvents(fixture.Metadata);
    fixture.AssertNoEvents(fixture.Skeleton);
}

} // Y_UNIT_TEST_SUITE(VDiskLeaderParticipant)
} // namespace
} // namespace NKikimr
