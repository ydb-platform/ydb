#include <ydb/core/blobstorage/groupinfo/blobstorage_groupinfo.h>
#include <ydb/core/blobstorage/vdisk/common/vdisk_events.h>
#include <ydb/core/blobstorage/vdisk/leader/vdisk_leader_peer_session.h>
#include <ydb/core/testlib/actors/test_runtime.h>
#include <ydb/core/testlib/basics/appdata.h>
#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/core/hfunc.h>

#include <library/cpp/testing/unittest/registar.h>

#include <functional>

namespace NKikimr {
namespace {

using namespace NActors;

constexpr ui64 LocalRunGuid = 100;
constexpr ui64 RemoteRunGuid = 200;
const TDuration WaitTimeout = TDuration::Seconds(5);
const TDuration RetryInterval = TDuration::MilliSeconds(10);

TIntrusivePtr<TBlobStorageGroupInfo> MakeInfo(ui32 generation, const TActorId& target, ui32 selfNodeId) {
    TBlobStorageGroupInfo::TTopology topology(TBlobStorageGroupType::ErasureNone, 1, 2, 1);
    TBlobStorageGroupInfo::TDynamicInfo dynamic(TGroupId::FromValue(42), generation);
    dynamic.PushBackActorId(TActorId(selfNodeId, "self"));
    dynamic.PushBackActorId(target);
    auto info = MakeIntrusive<TBlobStorageGroupInfo>(std::move(topology), std::move(dynamic), "");
    info->Group.emplace();
    info->Group->SetGroupID(42);
    info->Group->SetGroupGeneration(generation);
    return info;
}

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

class TSessionForwarder : public TActorBootstrapped<TSessionForwarder> {
    const TActorId Target;

    void HandleForward(TAutoPtr<IEventHandle>& ev, const TActorContext& ctx) {
        ctx.Send(ev->Forward(Target));
    }

public:
    explicit TSessionForwarder(const TActorId& target)
        : Target(target)
    {}

    void Bootstrap(const TActorContext&) {
        Become(&TSessionForwarder::StateFunc);
    }

    STRICT_STFUNC(StateFunc,
        FFunc(TEvInterconnect::EvForward, HandleForward)
    )
};

struct TPeerSessionFixture {
    using THelloRecord = NKikimrBlobStorage::TEvVDiskLeaderElectionHello;
    using THelloResultRecord = NKikimrBlobStorage::TEvVDiskLeaderElectionHelloResult;

    TTestActorRuntime Runtime;
    TActorId Parent;
    TActorId Target;
    TIntrusivePtr<TBlobStorageGroupInfo> Info;
    TVDiskID SelfVDiskId;
    TVDiskID TargetVDiskId;
    TActorId Peer;
    TActorId ActiveSession;
    THelloRecord LastHello;
    ui64 LastHelloEnvelopeCookie = 0;

    TPeerSessionFixture() {
        Runtime.Initialize(TAppPrepare().Unwrap());
        Runtime.SetScheduledEventFilter([](TTestActorRuntimeBase&, TAutoPtr<IEventHandle>&, TDuration, TInstant&) {
            return false;
        });
        Parent = Runtime.AllocateEdgeActor();
        Target = Runtime.AllocateEdgeActor();
        Info = MakeInfo(1, Target, Parent.NodeId());
        SelfVDiskId = Info->GetVDiskId(0);
        TargetVDiskId = Info->GetVDiskId(1);
        Peer = Runtime.Register(CreateVDiskLeaderPeerSession(Parent, Info, TVDiskIdShort(SelfVDiskId),
            TVDiskIdShort(TargetVDiskId), LocalRunGuid, 7, MakeState(NKikimrBlobStorage::EVDiskStatus::READY),
            RetryInterval));
    }

    TEvBlobStorage::TEvVCheckReadiness::TPtr GrabReadiness() {
        auto event = Runtime.GrabEdgeEventRethrow<TEvBlobStorage::TEvVCheckReadiness>(Target, WaitTimeout);
        UNIT_ASSERT(event);
        UNIT_ASSERT_VALUES_EQUAL(static_cast<ui32>(event->GetChannel()),
            static_cast<ui32>(TInterconnectChannels::IC_BLOBSTORAGE_SMALL_MSG));
        UNIT_ASSERT(event->Flags & IEventHandle::FlagTrackDelivery);
        UNIT_ASSERT(event->Flags & IEventHandle::FlagSubscribeOnSession);
        UNIT_ASSERT(VDiskIDFromVDiskID(event->Get()->Record.GetVDiskID()).SameExceptGeneration(TargetVDiskId));
        UNIT_ASSERT(event->Get()->Record.HasRecentGroup());
        return event;
    }

    TEvBlobStorage::TEvVDiskLeaderElectionHello::TPtr GrabHello() {
        auto event = Runtime.GrabEdgeEventRethrow<TEvBlobStorage::TEvVDiskLeaderElectionHello>(Target, WaitTimeout);
        UNIT_ASSERT(event);
        UNIT_ASSERT_VALUES_EQUAL(static_cast<ui32>(event->GetChannel()),
            static_cast<ui32>(TInterconnectChannels::IC_BLOBSTORAGE_SMALL_MSG));
        UNIT_ASSERT(event->Flags & IEventHandle::FlagTrackDelivery);
        UNIT_ASSERT(event->Flags & IEventHandle::FlagSubscribeOnSession);
        return event;
    }

    void StartSession() {
        ActiveSession = Runtime.Register(new TSessionForwarder(Target));
        Runtime.SendAsync(new IEventHandle(Peer, ActiveSession, new TEvInterconnect::TEvNodeConnected(Target.NodeId())));
        TDispatchOptions options;
        options.OnlyMailboxes.emplace_back(Peer.NodeId(), Peer.Hint());
        options.FinalEvents.emplace_back(TEvInterconnect::EvNodeConnected);
        UNIT_ASSERT(Runtime.DispatchEvents(options, WaitTimeout));
    }

    void SendFromRemote(IEventBase* event, ui64 cookie, const TActorId& session = {},
            const TActorId& sender = {}) {
        const TActorId replySession = session ? session : ActiveSession;
        const TActorId replySender = sender ? sender : Target;
        auto handle = std::make_unique<IEventHandle>(Peer, replySender, event, 0, cookie);
        if (replySession) {
            const ui32 type = handle->Type;
            const ui32 flags = handle->Flags;
            auto buffer = handle->ReleaseChainBuffer();
            handle = std::make_unique<IEventHandle>(replySession, type, flags, Peer, replySender, std::move(buffer),
                cookie, TScopeId::LocallyGenerated, NWilson::TTraceId());
        }
        Runtime.Send(handle.release());
    }

    void ReplyReadiness(const TEvBlobStorage::TEvVCheckReadiness::TPtr& request,
            NKikimrProto::EReplyStatus status = NKikimrProto::OK,
            ui32 protocolVersion = VDiskLeaderElectionProtocolVersion, const TActorId& sender = {}) {
        SendFromRemote(new TEvBlobStorage::TEvVCheckReadinessResult(status, false, protocolVersion),
            request->Cookie, {}, sender);
    }

    THelloResultRecord MakeHelloResult(const THelloRecord& hello) {
        THelloResultRecord result;
        result.SetProtocolVersion(VDiskLeaderElectionProtocolVersion);
        result.MutableSourceVDiskID()->CopyFrom(hello.GetTargetVDiskID());
        result.MutableTargetVDiskID()->CopyFrom(hello.GetSourceVDiskID());
        result.SetRunGuid(RemoteRunGuid);
        result.SetPeerRunGuid(hello.GetRunGuid());
        result.SetCookie(hello.GetCookie());
        result.MutableState()->CopyFrom(MakeState(NKikimrBlobStorage::EVDiskStatus::REPLICATING));
        result.SetStateSeq(70);
        return result;
    }

    void ReplyHello(const THelloRecord& hello, ui64 envelopeCookie,
            const std::function<void(THelloResultRecord&)>& mutate = {}, const TActorId& session = {},
            const TActorId& sender = {}) {
        auto result = std::make_unique<TEvBlobStorage::TEvVDiskLeaderElectionHelloResult>();
        result->Record = MakeHelloResult(hello);
        if (mutate) {
            mutate(result->Record);
        }
        SendFromRemote(result.release(), envelopeCookie, session, sender);
    }

    TEvBlobStorage::TEvVDiskLeaderElectionHello::TPtr PrepareHello() {
        auto readiness = GrabReadiness();
        StartSession();
        ReplyReadiness(readiness);
        return GrabHello();
    }

    TEvVDiskLeaderVDiskConnected::TPtr Connect() {
        auto hello = PrepareHello();
        UNIT_ASSERT_VALUES_EQUAL(hello->Get()->Record.GetStateSeq(), 7u);
        CheckState(hello->Get()->Record.GetState(), NKikimrBlobStorage::EVDiskStatus::READY);
        LastHello = hello->Get()->Record;
        LastHelloEnvelopeCookie = hello->Cookie;
        ReplyHello(hello->Get()->Record, hello->Cookie);
        auto event = Runtime.GrabEdgeEventRethrow<TEvVDiskLeaderVDiskConnected>(Parent, WaitTimeout);
        UNIT_ASSERT(event);
        return event;
    }

    void AssertNoEvents(const TActorId& actor) {
        auto events = Runtime.CaptureMailboxEvents(actor.Hint(), actor.NodeId());
        UNIT_ASSERT_VALUES_EQUAL(events.size(), 0u);
    }

    void AdvanceTime() {
        Runtime.AdvanceCurrentTime(RetryInterval);
    }

    void Disconnect() {
        Runtime.Send(new IEventHandle(Peer, ActiveSession,
            new TEvInterconnect::TEvNodeDisconnected(Target.NodeId())));
    }
};

Y_UNIT_TEST_SUITE(VDiskLeaderPeerSession) {

Y_UNIT_TEST(MissingCapabilityDoesNotSendHello) {
    TPeerSessionFixture fixture;
    auto readiness = fixture.GrabReadiness();
    UNIT_ASSERT_VALUES_EQUAL(readiness->Get()->Record.GetRecentGroup().GetGroupGeneration(), 1u);
    fixture.ReplyReadiness(readiness, NKikimrProto::OK, 0);
    fixture.AdvanceTime();
    readiness = fixture.GrabReadiness();
    UNIT_ASSERT_VALUES_EQUAL(readiness->Get()->Record.GetRecentGroup().GetGroupGeneration(), 1u);
    fixture.AssertNoEvents(fixture.Parent);
    fixture.AssertNoEvents(fixture.Target);
}

Y_UNIT_TEST(ExactGenerationHelloConnectsAndCarriesState) {
    TPeerSessionFixture fixture;
    auto connected = fixture.Connect();
    UNIT_ASSERT(connected->Get()->VDiskId == fixture.TargetVDiskId);
    UNIT_ASSERT_VALUES_EQUAL(connected->Get()->RunGuid, RemoteRunGuid);
    UNIT_ASSERT_VALUES_EQUAL(connected->Get()->ConnectionEpoch, 1u);
    UNIT_ASSERT_VALUES_EQUAL(connected->Get()->StateSeq, 70u);
    CheckState(connected->Get()->State, NKikimrBlobStorage::EVDiskStatus::REPLICATING);

    auto request = std::make_unique<TEvBlobStorage::TEvVDiskLeaderElectionRequestVote>();
    request->Record.SetProtocolVersion(VDiskLeaderElectionProtocolVersion);
    VDiskIDFromVDiskID(fixture.SelfVDiskId, request->Record.MutableSourceVDiskID());
    VDiskIDFromVDiskID(fixture.TargetVDiskId, request->Record.MutableTargetVDiskID());
    request->Record.SetRunGuid(LocalRunGuid);
    request->Record.SetCookie(55);
    request->Record.SetTerm(3);
    fixture.Runtime.Send(fixture.Peer, fixture.Parent,
        new TEvVDiskLeaderPeerSend(std::unique_ptr<IEventBase>(request.release())));
    auto sent = fixture.Runtime.GrabEdgeEventRethrow<TEvBlobStorage::TEvVDiskLeaderElectionRequestVote>(
        fixture.Target, WaitTimeout);
    UNIT_ASSERT(sent);
    UNIT_ASSERT_VALUES_EQUAL(sent->Get()->Record.GetCookie(), 55u);

    auto response = std::make_unique<TEvBlobStorage::TEvVDiskLeaderElectionRequestVoteResult>();
    response->Record.SetProtocolVersion(VDiskLeaderElectionProtocolVersion);
    response->Record.MutableSourceVDiskID()->CopyFrom(sent->Get()->Record.GetTargetVDiskID());
    response->Record.MutableTargetVDiskID()->CopyFrom(sent->Get()->Record.GetSourceVDiskID());
    response->Record.SetRunGuid(RemoteRunGuid);
    response->Record.SetCookie(55);
    response->Record.SetTerm(3);
    response->Record.SetVoteGranted(true);
    fixture.SendFromRemote(response.release(), sent->Cookie);
    auto message = fixture.Runtime.GrabEdgeEventRethrow<TEvVDiskLeaderPeerMessage>(fixture.Parent, WaitTimeout);
    UNIT_ASSERT(message);
    UNIT_ASSERT_VALUES_EQUAL(message->Get()->RunGuid, RemoteRunGuid);
    UNIT_ASSERT_VALUES_EQUAL(message->Get()->ConnectionEpoch, connected->Get()->ConnectionEpoch);
    UNIT_ASSERT_VALUES_EQUAL(message->Get()->ConnectionCookie, fixture.LastHello.GetCookie());
    UNIT_ASSERT_VALUES_EQUAL(message->Get()->Cookie, 55u);
    UNIT_ASSERT_VALUES_EQUAL(message->Get()->Event->Type(),
        static_cast<ui32>(TEvBlobStorage::EvVDiskLeaderElectionRequestVoteResult));

    auto report = std::make_unique<TEvBlobStorage::TEvVDiskLeaderElectionStateReport>();
    report->Record.SetProtocolVersion(VDiskLeaderElectionProtocolVersion);
    report->Record.MutableSourceVDiskID()->CopyFrom(sent->Get()->Record.GetTargetVDiskID());
    report->Record.MutableTargetVDiskID()->CopyFrom(sent->Get()->Record.GetSourceVDiskID());
    report->Record.SetRunGuid(RemoteRunGuid);
    report->Record.SetCookie(fixture.LastHello.GetCookie());
    report->Record.SetStateSeq(71);
    report->Record.MutableState()->CopyFrom(MakeState(NKikimrBlobStorage::EVDiskStatus::READY));
    fixture.SendFromRemote(report.release(), sent->Cookie);
    message = fixture.Runtime.GrabEdgeEventRethrow<TEvVDiskLeaderPeerMessage>(fixture.Parent, WaitTimeout);
    UNIT_ASSERT(message);
    UNIT_ASSERT_VALUES_EQUAL(message->Get()->ConnectionEpoch, connected->Get()->ConnectionEpoch);
    UNIT_ASSERT_VALUES_EQUAL(message->Get()->ConnectionCookie, fixture.LastHello.GetCookie());
    UNIT_ASSERT_VALUES_EQUAL(message->Get()->Cookie, fixture.LastHello.GetCookie());
    UNIT_ASSERT_VALUES_EQUAL(message->Get()->Event->Type(),
        static_cast<ui32>(TEvBlobStorage::EvVDiskLeaderElectionStateReport));
}

Y_UNIT_TEST(FrontActorOnTargetNodeCanCompleteReadiness) {
    TPeerSessionFixture fixture;
    auto readiness = fixture.GrabReadiness();
    fixture.StartSession();
    const auto front = fixture.Runtime.AllocateEdgeActor();
    UNIT_ASSERT(front != fixture.Target);
    UNIT_ASSERT_VALUES_EQUAL(front.NodeId(), fixture.Target.NodeId());
    fixture.ReplyReadiness(readiness, NKikimrProto::OK, VDiskLeaderElectionProtocolVersion, front);
    auto hello = fixture.GrabHello();
    UNIT_ASSERT(hello);
}

Y_UNIT_TEST(ParticipantSenderOnTargetNodeCanCompleteHello) {
    TPeerSessionFixture fixture;
    auto hello = fixture.PrepareHello();
    const auto participant = fixture.Runtime.AllocateEdgeActor();
    UNIT_ASSERT(participant != fixture.Target);
    UNIT_ASSERT_VALUES_EQUAL(participant.NodeId(), fixture.Target.NodeId());
    fixture.ReplyHello(hello->Get()->Record, hello->Cookie, {}, {}, participant);
    auto connected = fixture.Runtime.GrabEdgeEventRethrow<TEvVDiskLeaderVDiskConnected>(
        fixture.Parent, WaitTimeout);
    UNIT_ASSERT(connected);
    UNIT_ASSERT_VALUES_EQUAL(connected->Get()->RunGuid, RemoteRunGuid);
    UNIT_ASSERT_VALUES_EQUAL(connected->Get()->ConnectionCookie, hello->Get()->Record.GetCookie());
}

Y_UNIT_TEST(InvalidHelloResultsRetryWithoutConnecting) {
    for (int kind = 0; kind < 6; ++kind) {
        TPeerSessionFixture fixture;
        auto hello = fixture.PrepareHello();
        std::function<void(TPeerSessionFixture::THelloResultRecord&)> mutate;
        TActorId replySession;
        switch (kind) {
            case 0:
                mutate = [](auto& record) { record.SetProtocolVersion(VDiskLeaderElectionProtocolVersion + 1); };
                break;
            case 1:
                mutate = [](auto& record) { record.MutableSourceVDiskID()->SetGroupGeneration(2); };
                break;
            case 2:
                mutate = [](auto& record) { record.SetRunGuid(LocalRunGuid); };
                break;
            case 3:
                mutate = [](auto& record) { record.SetPeerRunGuid(LocalRunGuid + 1); };
                break;
            case 4:
                mutate = [](auto& record) { record.SetCookie(record.GetCookie() + 1); };
                break;
            case 5:
                replySession = TActorId(fixture.Peer.NodeId(), 0, 1001, 0);
                break;
        }
        fixture.ReplyHello(hello->Get()->Record, hello->Cookie, mutate, replySession);
        fixture.AdvanceTime();
        fixture.GrabReadiness();
        fixture.AssertNoEvents(fixture.Parent);
    }
}

Y_UNIT_TEST(DisconnectReconnectHasOneEdgeAndDropsOldSession) {
    TPeerSessionFixture fixture;
    auto firstConnected = fixture.Connect();
    const ui64 firstEpoch = firstConnected->Get()->ConnectionEpoch;
    fixture.Disconnect();
    auto disconnected = fixture.Runtime.GrabEdgeEventRethrow<TEvVDiskLeaderVDiskDisconnected>(
        fixture.Parent, WaitTimeout);
    UNIT_ASSERT(disconnected);
    UNIT_ASSERT(disconnected->Get()->VDiskId == fixture.TargetVDiskId);
    UNIT_ASSERT_VALUES_EQUAL(disconnected->Get()->RunGuid, RemoteRunGuid);
    UNIT_ASSERT_VALUES_EQUAL(disconnected->Get()->ConnectionEpoch, firstEpoch);
    fixture.Disconnect();

    auto dropped = std::make_unique<TEvBlobStorage::TEvVDiskLeaderElectionRequestVote>();
    fixture.Runtime.Send(fixture.Peer, fixture.Parent,
        new TEvVDiskLeaderPeerSend(std::unique_ptr<IEventBase>(dropped.release())));
    fixture.AdvanceTime();
    auto readiness = fixture.GrabReadiness();
    fixture.AssertNoEvents(fixture.Target);
    fixture.AssertNoEvents(fixture.Parent);

    fixture.StartSession();
    fixture.ReplyReadiness(readiness);
    auto hello = fixture.GrabHello();
    UNIT_ASSERT(hello->Get()->Record.GetCookie() != fixture.LastHello.GetCookie());
    fixture.ReplyHello(fixture.LastHello, fixture.LastHelloEnvelopeCookie);
    fixture.ReplyHello(hello->Get()->Record, hello->Cookie);
    auto secondConnected = fixture.Runtime.GrabEdgeEventRethrow<TEvVDiskLeaderVDiskConnected>(
        fixture.Parent, WaitTimeout);
    UNIT_ASSERT(secondConnected);
    UNIT_ASSERT(secondConnected->Get()->ConnectionEpoch > firstEpoch);
    UNIT_ASSERT_VALUES_EQUAL(secondConnected->Get()->RunGuid, RemoteRunGuid);
    fixture.AssertNoEvents(fixture.Parent);
}

Y_UNIT_TEST(NotReadyNonOkAndUndeliveredRequestsRetry) {
    TPeerSessionFixture fixture;
    auto readiness = fixture.GrabReadiness();
    fixture.ReplyReadiness(readiness, NKikimrProto::NOTREADY);
    fixture.AdvanceTime();
    readiness = fixture.GrabReadiness();
    fixture.AssertNoEvents(fixture.Parent);

    fixture.ReplyReadiness(readiness, NKikimrProto::ERROR);
    fixture.AdvanceTime();
    readiness = fixture.GrabReadiness();
    fixture.AssertNoEvents(fixture.Parent);

    fixture.ReplyReadiness(readiness, NKikimrProto::RACE);
    fixture.AdvanceTime();
    readiness = fixture.GrabReadiness();
    UNIT_ASSERT_VALUES_EQUAL(readiness->Get()->Record.GetRecentGroup().GetGroupGeneration(), 1u);
    fixture.AssertNoEvents(fixture.Parent);

    fixture.Runtime.Send(new IEventHandle(fixture.Peer, fixture.Target,
        new TEvents::TEvUndelivered(TEvBlobStorage::EvVCheckReadiness, TEvents::TEvUndelivered::Disconnected),
        0, readiness->Cookie));
    fixture.AdvanceTime();
    readiness = fixture.GrabReadiness();
    fixture.ReplyReadiness(readiness);
    auto hello = fixture.GrabHello();
    fixture.Runtime.Send(new IEventHandle(fixture.Peer, fixture.Target,
        new TEvents::TEvUndelivered(TEvBlobStorage::EvVDiskLeaderElectionHello,
            TEvents::TEvUndelivered::ReasonActorUnknown), 0, hello->Cookie));
    fixture.AdvanceTime();
    fixture.GrabReadiness();
    fixture.AssertNoEvents(fixture.Parent);
}

Y_UNIT_TEST(UnansweredReadinessAndHelloTimeOut) {
    TPeerSessionFixture fixture;
    auto firstReadiness = fixture.GrabReadiness();
    fixture.AdvanceTime();
    fixture.AdvanceTime();
    auto secondReadiness = fixture.GrabReadiness();
    UNIT_ASSERT(secondReadiness->Cookie != firstReadiness->Cookie);
    fixture.AssertNoEvents(fixture.Parent);

    fixture.ReplyReadiness(secondReadiness);
    auto hello = fixture.GrabHello();
    fixture.AdvanceTime();
    fixture.AdvanceTime();
    auto thirdReadiness = fixture.GrabReadiness();
    const ui64 thirdEpoch = thirdReadiness->Cookie;
    UNIT_ASSERT(thirdReadiness->Cookie != secondReadiness->Cookie);
    fixture.AssertNoEvents(fixture.Parent);

    fixture.ReplyReadiness(thirdReadiness);
    auto nextHello = fixture.GrabHello();
    UNIT_ASSERT(nextHello->Get()->Record.GetCookie() != hello->Get()->Record.GetCookie());
    fixture.ReplyHello(nextHello->Get()->Record, nextHello->Cookie);
    auto connected = fixture.Runtime.GrabEdgeEventRethrow<TEvVDiskLeaderVDiskConnected>(
        fixture.Parent, WaitTimeout);
    UNIT_ASSERT(connected);
    UNIT_ASSERT_VALUES_EQUAL(connected->Get()->ConnectionEpoch, thirdEpoch);
}

Y_UNIT_TEST(SameTargetGenerationChangeResetsAndUsesUpdatedState) {
    TPeerSessionFixture fixture;
    auto firstConnected = fixture.Connect();
    const ui64 firstEpoch = firstConnected->Get()->ConnectionEpoch;
    auto newInfo = MakeInfo(2, fixture.Target, fixture.Parent.NodeId());
    const TVDiskID newSelf = newInfo->GetVDiskId(0);
    fixture.Runtime.Send(fixture.Peer, fixture.Parent,
        new TEvVDiskLeaderPeerUpdateState(9, MakeState(NKikimrBlobStorage::EVDiskStatus::INIT_PENDING)));
    fixture.Runtime.SendAsync(new IEventHandle(fixture.Peer, fixture.Parent,
        new TEvVGenerationChange(newSelf, newInfo)));
    auto disconnected = fixture.Runtime.GrabEdgeEventRethrow<TEvVDiskLeaderVDiskDisconnected>(
        fixture.Parent, WaitTimeout);
    UNIT_ASSERT(disconnected);
    UNIT_ASSERT(disconnected->Get()->VDiskId == fixture.TargetVDiskId);
    UNIT_ASSERT_VALUES_EQUAL(disconnected->Get()->ConnectionEpoch, firstEpoch);

    fixture.AdvanceTime();
    auto readiness = fixture.GrabReadiness();
    UNIT_ASSERT_VALUES_EQUAL(readiness->Get()->Record.GetVDiskID().GetGroupGeneration(), 2u);
    UNIT_ASSERT_VALUES_EQUAL(readiness->Get()->Record.GetRecentGroup().GetGroupGeneration(), 2u);
    fixture.StartSession();
    fixture.ReplyReadiness(readiness);
    auto hello = fixture.GrabHello();
    UNIT_ASSERT_VALUES_EQUAL(hello->Get()->Record.GetSourceVDiskID().GetGroupGeneration(), 2u);
    UNIT_ASSERT_VALUES_EQUAL(hello->Get()->Record.GetTargetVDiskID().GetGroupGeneration(), 2u);
    UNIT_ASSERT_VALUES_EQUAL(hello->Get()->Record.GetStateSeq(), 9u);
    CheckState(hello->Get()->Record.GetState(), NKikimrBlobStorage::EVDiskStatus::INIT_PENDING);
    UNIT_ASSERT(hello->Get()->Record.GetCookie() != fixture.LastHello.GetCookie());
    fixture.ReplyHello(hello->Get()->Record, hello->Cookie);
    auto secondConnected = fixture.Runtime.GrabEdgeEventRethrow<TEvVDiskLeaderVDiskConnected>(
        fixture.Parent, WaitTimeout);
    UNIT_ASSERT(secondConnected);
    UNIT_ASSERT(secondConnected->Get()->ConnectionEpoch > firstEpoch);
    UNIT_ASSERT_VALUES_EQUAL(secondConnected->Get()->VDiskId.GroupGeneration, 2u);
    fixture.AssertNoEvents(fixture.Parent);
}

Y_UNIT_TEST(TeardownDiesWithoutDisconnectNotification) {
    TPeerSessionFixture fixture;
    fixture.Connect();
    fixture.Runtime.SendAsync(new IEventHandle(fixture.Peer, fixture.Parent, new TEvents::TEvPoisonPill));
    TDispatchOptions options;
    options.OnlyMailboxes.emplace_back(fixture.Peer.NodeId(), fixture.Peer.Hint());
    options.CustomFinalCondition = [&] { return !fixture.Runtime.FindActor(fixture.Peer); };
    fixture.Runtime.DispatchEvents(options, WaitTimeout);
    UNIT_ASSERT(!fixture.Runtime.FindActor(fixture.Peer));
    fixture.AssertNoEvents(fixture.Parent);
}

} // Y_UNIT_TEST_SUITE(VDiskLeaderPeerSession)
} // namespace
} // namespace NKikimr
