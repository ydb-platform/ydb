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

namespace NKikimr {
namespace {

using namespace NActors;

using TElectionState = NKikimrVDiskData::TElectionState;
using TRequestVote = TEvBlobStorage::TEvVDiskLeaderElectionRequestVote;
using TRequestVoteResult = TEvBlobStorage::TEvVDiskLeaderElectionRequestVoteResult;

constexpr TGroupId GroupId = TGroupId::FromValue(42);
constexpr ui64 InitialStateSeq = 7;
const TDuration WaitTimeout = TDuration::Seconds(5);
const TDuration ElectionTimeout = TDuration::MilliSeconds(20);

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

TIntrusivePtr<TBlobStorageGroupInfo> MakeInfo(ui32 generation, const TVector<TActorId>& actors) {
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
    auto info = MakeInfo(generation, TVector<TActorId>(6));
    VDiskIDFromVDiskID(info->GetVDiskId(votedFor), state.MutableVotedFor());
    state.SetCandidateRunGuid(runGuid);
    return state;
}

struct TParticipantFixture {
    TTestActorRuntime Runtime;
    TVector<TActorId> ServiceIds;
    TVector<TActorId> RemoteParticipants;
    TVector<TActorId> PeerActors = TVector<TActorId>(6);
    TVector<ui64> PeerEpochs = TVector<ui64>(6, 0);
    TVector<ui64> ConnectionCookies = TVector<ui64>(6, 0);
    TIntrusivePtr<TBlobStorageGroupInfo> Info;
    TActorId Skeleton;
    TActorId Metadata;
    TActorId Participant;
    ui64 ParticipantRunGuid = 0;
    NKikimrBlobStorage::TEvVDiskLeaderElectionHello LastHello;

    explicit TParticipantFixture(TMaybe<TElectionState> recovered = Nothing(), ui32 generation = 2,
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
        };
    }

    static ui64 RemoteRunGuid(ui32 orderNumber) {
        return 1000 + orderNumber;
    }

    TActorId RegisterParticipant(const TVDiskID& selfVDiskId, TMaybe<TElectionState> recovered,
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

    void Connect(ui32 orderNumber) {
        auto readiness = GrabReadiness(orderNumber);
        Runtime.Send(new IEventHandle(readiness->Sender, ServiceIds[orderNumber],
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
        Runtime.SendAsync(new IEventHandle(hello->Sender, RemoteParticipants[orderNumber], result.release(),
            0, hello->Cookie));
        TDispatchOptions options;
        options.OnlyMailboxes.emplace_back(hello->Sender.NodeId(), hello->Sender.Hint());
        options.FinalEvents.emplace_back(TEvBlobStorage::EvVDiskLeaderElectionHelloResult);
        UNIT_ASSERT(Runtime.DispatchEvents(options, WaitTimeout));
    }

    void Reconnect(ui32 orderNumber) {
        Runtime.SendAsync(new IEventHandle(PeerActors[orderNumber], ServiceIds[orderNumber],
            new TEvInterconnect::TEvNodeDisconnected(ServiceIds[orderNumber].NodeId())));
        TDispatchOptions options;
        options.OnlyMailboxes.emplace_back(PeerActors[orderNumber].NodeId(), PeerActors[orderNumber].Hint());
        options.FinalEvents.emplace_back(TEvInterconnect::EvNodeDisconnected);
        UNIT_ASSERT(Runtime.DispatchEvents(options, WaitTimeout));
        Runtime.Send(new IEventHandle(PeerActors[orderNumber], ServiceIds[orderNumber],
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
        Runtime.Send(new IEventHandle(participant ? participant : Participant, Metadata,
            new TEvCommitVDiskMetadataDone(status), 0, request->Cookie));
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
        Runtime.Send(new IEventHandle(Participant, RemoteParticipants[replyTo], hello.release(), 0, envelopeCookie));
    }

    void SendRequest(std::unique_ptr<TRequestVote> request, ui32 replyTo, ui64 envelopeCookie,
            const TActorId& participant = {}) {
        Runtime.Send(new IEventHandle(participant ? participant : Participant, RemoteParticipants[replyTo],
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
        Runtime.Send(new IEventHandle(request->Sender, RemoteParticipants[voter], result.release(),
            0, request->Cookie));
    }

    void SendWrappedVoteResult(const TRequestVote::TPtr& request, ui32 voter, ui64 runGuid, ui64 epoch) {
        auto result = MakeVoteResult(request, voter);
        const ui64 cookie = result->Record.GetCookie();
        auto message = std::make_unique<TEvVDiskLeaderPeerMessage>(Info->GetVDiskId(voter), runGuid, epoch,
            ConnectionCookies[voter], cookie, std::move(result));
        Runtime.Send(new IEventHandle(Participant, PeerActors[voter], message.release()));
    }

    void Disconnect(ui32 voter) {
        Runtime.Send(new IEventHandle(Participant, PeerActors[voter],
            new TEvVDiskLeaderVDiskDisconnected(Info->GetVDiskId(voter), RemoteRunGuid(voter), PeerEpochs[voter])));
    }

    TEvVDiskLeaderElected::TPtr GrabLeader(const TActorId& skeleton = {}) {
        auto event = Runtime.GrabEdgeEventRethrow<TEvVDiskLeaderElected>(skeleton ? skeleton : Skeleton, WaitTimeout);
        UNIT_ASSERT(event);
        return event;
    }

    void AssertNoEvents(const TActorId& actor) {
        auto events = Runtime.CaptureMailboxEvents(actor.Hint(), actor.NodeId());
        UNIT_ASSERT_VALUES_EQUAL(events.size(), 0u);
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

Y_UNIT_TEST(UpdateStateIsForwardedAcrossReconnectAndRejectsStaleSequences) {
    TParticipantFixture fixture;
    fixture.Connect(1);
    UNIT_ASSERT_VALUES_EQUAL(fixture.LastHello.GetStateSeq(), InitialStateSeq);
    CheckState(fixture.LastHello.GetState(), NKikimrBlobStorage::EVDiskStatus::READY);

    fixture.Runtime.SendAsync(new IEventHandle(fixture.Participant, fixture.Skeleton,
        new TEvVDiskLeaderUpdateState(InitialStateSeq + 1,
            MakeState(NKikimrBlobStorage::EVDiskStatus::REPLICATING))));
    TDispatchOptions options;
    options.OnlyMailboxes.emplace_back(fixture.Participant.NodeId(), fixture.Participant.Hint());
    options.OnlyMailboxes.emplace_back(fixture.PeerActors[1].NodeId(), fixture.PeerActors[1].Hint());
    options.FinalEvents.emplace_back(TEvBlobStorage::EvVDiskLeaderPeerUpdateState);
    UNIT_ASSERT(fixture.Runtime.DispatchEvents(options, WaitTimeout));

    fixture.Runtime.Send(new IEventHandle(fixture.Participant, fixture.Skeleton,
        new TEvVDiskLeaderUpdateState(InitialStateSeq + 1, MakeState(NKikimrBlobStorage::EVDiskStatus::ERROR))));
    fixture.Runtime.Send(new IEventHandle(fixture.Participant, fixture.Skeleton,
        new TEvVDiskLeaderUpdateState(InitialStateSeq, MakeState(NKikimrBlobStorage::EVDiskStatus::ERROR))));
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
        fixture.Runtime.Send(new IEventHandle(fixture.Participant, fixture.Skeleton,
            new TEvVDiskLeaderUpdateState(InitialStateSeq + 1, MakeState(status))));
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
    fixture.Runtime.Send(new IEventHandle(fixture.Participant, fixture.Metadata,
        new TEvCommitVDiskMetadataDone(NKikimrProto::OK), 0, commit->Cookie + 1));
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
    fixture.Runtime.Send(new IEventHandle(fixture.Participant, fixture.Skeleton,
        new TEvVGenerationChange(newInfo->GetVDiskId(0), newInfo)));
    fixture.AssertNoEvents(fixture.Metadata);
    fixture.CompleteMetadata(firstReset);
    auto secondReset = fixture.GrabMetadata();
    UNIT_ASSERT_VALUES_EQUAL(secondReset->Get()->ElectionState->GetGroupGeneration(), 3u);
    UNIT_ASSERT(secondReset->Cookie != firstReset->Cookie);

    fixture.Runtime.Send(new IEventHandle(fixture.Participant, fixture.Metadata,
        new TEvCommitVDiskMetadataDone(NKikimrProto::OK), 0, firstReset->Cookie));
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
    const auto second = fixture.RegisterParticipant(fixture.Info->GetVDiskId(2), Nothing(), secondSkeleton,
        secondMetadata, MakeState(NKikimrBlobStorage::EVDiskStatus::READY));

    fixture.AdvanceElection();
    auto firstCommit = fixture.GrabMetadata();
    auto secondCommit = fixture.GrabMetadata(secondMetadata);
    UNIT_ASSERT_VALUES_EQUAL(firstCommit->Get()->ElectionState->GetCurrentTerm(), 1u);
    UNIT_ASSERT_VALUES_EQUAL(secondCommit->Get()->ElectionState->GetCurrentTerm(), 1u);
    const ui64 firstRun = firstCommit->Get()->ElectionState->GetCandidateRunGuid();
    const ui64 secondRun = secondCommit->Get()->ElectionState->GetCandidateRunGuid();
    fixture.CompleteMetadata(firstCommit);
    fixture.Runtime.Send(new IEventHandle(second, secondMetadata,
        new TEvCommitVDiskMetadataDone(NKikimrProto::OK), 0, secondCommit->Cookie));

    fixture.SendRequest(fixture.MakeRequest(2, 1, secondRun, 71), 2, 81);
    auto firstResult = fixture.GrabVoteResult(2);
    UNIT_ASSERT(!firstResult->Get()->Record.GetVoteGranted());
    fixture.SendRequest(fixture.MakeRequest(0, 1, firstRun, 72, 0, 2), 0, 82, second);
    auto secondResult = fixture.GrabVoteResult(0);
    UNIT_ASSERT(!secondResult->Get()->Record.GetVoteGranted());
    fixture.AssertNoEvents(fixture.Skeleton);
    fixture.AssertNoEvents(secondSkeleton);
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
    auto elected = fixture.GrabLeader();
    UNIT_ASSERT(elected->Get()->LeaderId == fixture.Info->GetVDiskId(0));
    UNIT_ASSERT_VALUES_EQUAL(elected->Get()->Term, 1u);
    UNIT_ASSERT_VALUES_EQUAL(elected->Get()->LeaderRunGuid, fixture.ParticipantRunGuid);

    fixture.SendVoteResult(fourthRequest, 4);
    fixture.AssertNoEvents(fixture.Skeleton);
}

Y_UNIT_TEST(IneligibleStateRejectsVotesAndDoesNotCampaign) {
    TParticipantFixture fixture(Nothing(), 2, NKikimrBlobStorage::EVDiskStatus::INIT_PENDING);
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
