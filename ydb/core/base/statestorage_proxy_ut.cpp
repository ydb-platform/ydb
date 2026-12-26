#include "statestorage_impl.h"
#include "tablet.h"
#include "tabletid.h"

#include <ydb/core/protos/config.pb.h>
#include <ydb/library/actors/core/mon.h>
#include <ydb/library/actors/interconnect/interconnect.h>
#include <ydb/library/actors/testlib/test_runtime.h>
#include <ydb/library/services/services.pb.h>

#include <library/cpp/testing/unittest/registar.h>
#include <util/generic/maybe.h>
#include <util/stream/str.h>

namespace NKikimr {
namespace {

void InitializeStateStorageRuntime(TTestActorRuntimeBase& runtime) {
    runtime.Initialize();
    for (ui32 nodeIndex = 0; nodeIndex < runtime.GetNodeCount(); ++nodeIndex) {
        runtime.GetLogSettings(nodeIndex)->Append(NKikimrServices::EServiceKikimr_MIN,
            NKikimrServices::EServiceKikimr_MAX,
            [](int component) -> const TString& { return NKikimrServices::EServiceKikimr_Name(component); });
    }
    runtime.SetDispatchTimeout(TDuration::Seconds(5));
}

// Exercise the real proxy with controlled replica replies and nondelivery.
// Pending replicas stay silent until the test explicitly responds for them.
class TLookupFixture {
public:
    using TOptions = TEvStateStorage::TProxyOptions;
    enum class ERequest { Lookup, Lock, Update };
    static constexpr ui64 TabletId = 100;
    static constexpr ui64 Cookie = 42;

    TTestActorRuntimeBase Runtime{1};
    TActorId Edge;
    TActorId Leader;
    TActorId OtherLeader;
    TVector<TActorId> Requests;
    TVector<TActorId> Replicas;
    TVector<ui64> ReplicaCookies;
    THashSet<TActorId> DropChildRepliesFrom;
    bool DropChildPassAway = false;
    ui32 DroppedChildReplyCount = 0;
    ui32 RequestEventType = 0;
    ui32 ReplyCount = 0;
    ui32 SignatureUpdateCount = 0;
    NKikimrProto::EReplyStatus Status = NKikimrProto::UNKNOWN;
    TActorId ReplyLeader;
    TActorId ReplyLeaderTablet;
    ui64 ReplyClusterStateGeneration = Max<ui64>();
    ui64 ReplyClusterStateGuid = Max<ui64>();
    TEvStateStorage::TSignature Signatures;
    TVector<TEvStateStorage::TEvInfo::TFollowerInfo> Followers;

    explicit TLookupFixture(TOptions::ESigWaitMode mode = TOptions::SigNone, ui32 ringGroupCount = 1,
            const TVector<ERingGroupState>& ringGroupStates = {}, bool waitForAllRingGroups = false,
            ui64 clusterStateGeneration = 0, ui64 clusterStateGuid = 0, ERequest kind = ERequest::Lookup,
            bool useServiceIds = false) {
        InitializeStateStorageRuntime(Runtime);
        Runtime.SetScheduledEventFilter([](TTestActorRuntimeBase&, TAutoPtr<IEventHandle>&,
                                           TDuration, TInstant&) { return false; });
        Edge = Runtime.AllocateEdgeActor();
        Leader = Runtime.AllocateEdgeActor();
        OtherLeader = Runtime.AllocateEdgeActor();

        auto info = MakeIntrusive<TStateStorageInfo>();
        info->ClusterStateGeneration = clusterStateGeneration;
        info->ClusterStateGuid = clusterStateGuid;
        info->RingGroups.resize(ringGroupCount);
        TEvStateStorage::TSignature signature;
        for (ui32 ringGroupIndex = 0; ringGroupIndex < info->RingGroups.size(); ++ringGroupIndex) {
            auto& group = info->RingGroups[ringGroupIndex];
            group.State = ringGroupStates.empty() ? ERingGroupState::PRIMARY : ringGroupStates.at(ringGroupIndex);
            group.NToSelect = 5;
            group.Rings.resize(5);
            for (auto& ring : group.Rings) {
                Replicas.push_back(Runtime.AllocateEdgeActor());
                auto replica = Replicas.back();
                if (useServiceIds) {
                    replica = MakeStateStorageReplicaID(Runtime.GetNodeId(), Replicas.size());
                    Runtime.RegisterService(replica, Replicas.back());
                }
                ring.Replicas.push_back(replica);
                signature.SetReplicaSignature(replica, Replicas.size());
            }
        }
        auto proxy = Runtime.Register(CreateStateStorageProxy(info, nullptr, nullptr));
        Runtime.SetObserverFunc([this](TAutoPtr<IEventHandle>& event) {
            if (event->Recipient != Edge) {
                if (event->GetTypeRewrite() == TEvStateStorage::TEvInfo::EventType
                        && DropChildRepliesFrom.contains(event->Sender)) {
                    ++DroppedChildReplyCount;
                    return TTestActorRuntimeBase::EEventAction::DROP;
                }
                if (event->GetTypeRewrite() == TEvStateStorage::TEvRingGroupPassAway::EventType
                        && DropChildPassAway) {
                    return TTestActorRuntimeBase::EEventAction::DROP;
                }
            }
            if (event->Recipient == Edge) {
                if (event->GetTypeRewrite() == TEvStateStorage::TEvInfo::EventType) {
                    auto* reply = event->Get<TEvStateStorage::TEvInfo>();
                    UNIT_ASSERT_VALUES_EQUAL(reply->TabletID, TabletId);
                    UNIT_ASSERT_VALUES_EQUAL(reply->Cookie, Cookie);
                    ++ReplyCount;
                    Status = reply->Status;
                    ReplyLeader = reply->CurrentLeader;
                    ReplyLeaderTablet = reply->CurrentLeaderTablet;
                    ReplyClusterStateGeneration = reply->ClusterStateGeneration;
                    ReplyClusterStateGuid = reply->ClusterStateGuid;
                    Signatures = reply->Signature;
                    Followers = reply->Followers;
                    return TTestActorRuntimeBase::EEventAction::DROP;
                } else if (event->GetTypeRewrite() == TEvStateStorage::TEvUpdateSignature::EventType) {
                    auto* reply = event->Get<TEvStateStorage::TEvUpdateSignature>();
                    for (const auto& replica : Replicas) {
                        if (Signatures.HasReplicaSignature(replica)) {
                            UNIT_ASSERT(reply->Signature.HasReplicaSignature(replica));
                            UNIT_ASSERT_VALUES_EQUAL(reply->Signature.GetReplicaSignature(replica),
                                Signatures.GetReplicaSignature(replica));
                        }
                    }
                    ++SignatureUpdateCount;
                    Signatures = reply->Signature;
                    return TTestActorRuntimeBase::EEventAction::DROP;
                }
            }
            return TTestActorRuntimeBase::EEventAction::PROCESS;
        });
        TOptions options(mode);
        options.WaitForAllRingGroups = waitForAllRingGroups;
        IEventBase* event = nullptr;
        switch (kind) {
        case ERequest::Lookup:
            event = NActors::NewEvent<TEvStateStorage::TEvLookup>(TabletId, Cookie, options);
            RequestEventType = TEvStateStorage::TEvReplicaLookup::EventType;
            break;
        case ERequest::Lock:
            event = NActors::NewEvent<TEvStateStorage::TEvLock>(TabletId, Cookie, Leader, 100, signature, options);
            RequestEventType = TEvStateStorage::TEvReplicaLock::EventType;
            break;
        case ERequest::Update:
            event = NActors::NewEvent<TEvStateStorage::TEvUpdate>(TabletId, Cookie, Leader, TActorId(), 100, 0, signature, options);
            RequestEventType = TEvStateStorage::TEvReplicaUpdate::EventType;
            break;
        }
        Runtime.SendAsync(IEventHandle::Create(proxy, Edge, event));
        Requests.resize(Replicas.size());
        ReplicaCookies.resize(Replicas.size());
        for (ui32 i = 0; i < Replicas.size(); ++i) {
            switch (kind) {
            case ERequest::Lookup: CaptureRequest<TEvStateStorage::TEvReplicaLookup>(i, clusterStateGeneration, clusterStateGuid); break;
            case ERequest::Lock: CaptureRequest<TEvStateStorage::TEvReplicaLock>(i, clusterStateGeneration, clusterStateGuid); break;
            case ERequest::Update: CaptureRequest<TEvStateStorage::TEvReplicaUpdate>(i, clusterStateGeneration, clusterStateGuid); break;
            }
        }
    }

    template<typename TEvent>
    void CaptureRequest(ui32 index, ui64 clusterStateGeneration, ui64 clusterStateGuid) {
        auto request = Runtime.GrabEdgeEvent<TEvent>(Replicas[index]);
        UNIT_ASSERT(request);
        UNIT_ASSERT_VALUES_EQUAL(request->Get()->Record.GetClusterStateGeneration(), clusterStateGeneration);
        UNIT_ASSERT_VALUES_EQUAL(request->Get()->Record.GetClusterStateGuid(), clusterStateGuid);
        Requests[index] = request->Sender;
        ReplicaCookies[index] = request->Get()->Record.GetCookie();
    }

    void Reply(ui32 index, THolder<TEvStateStorage::TEvReplicaInfo> reply) {
        reply->Record.SetCookie(ReplicaCookies[index]);
        reply->Record.SetSignature(index + 1);
        Runtime.SendAsync(new IEventHandle(Requests[index], Replicas[index], reply.Release()));
    }

    void Empty(ui32 index, NKikimrProto::EReplyStatus status = NKikimrProto::ERROR) {
        // Legacy replicas use ERROR for an absent tablet, newer ones may use NODATA.
        Reply(index, MakeHolder<TEvStateStorage::TEvReplicaInfo>(TabletId, status, 0, 0));
    }

    void KnownLeader(ui32 index) {
        KnownLeader(index, Leader, 100);
    }

    void KnownLeader(ui32 index, const TActorId& leader, ui32 generation) {
        Reply(index, MakeHolder<TEvStateStorage::TEvReplicaInfo>(TabletId, leader, TActorId(), generation, 0, false, 0, 0, 0));
    }

    void KnownLeaderWithFollower(ui32 index, const TActorId& follower, const TActorId& followerTablet, ui32 followerId) {
        auto reply = MakeHolder<TEvStateStorage::TEvReplicaInfo>(TabletId, Leader, TActorId(), 100, 0, false, 0, 0, 0);
        auto* info = reply->Record.AddFollowerInfo();
        ActorIdToProto(follower, info->MutableFollower());
        ActorIdToProto(followerTablet, info->MutableFollowerTablet());
        info->SetFollowerId(followerId);
        Reply(index, std::move(reply));
    }

    void Fail(ui32 index) {
        Runtime.SendAsync(new IEventHandle(Requests[index], Replicas[index], new TEvents::TEvUndelivered(
            RequestEventType, TEvents::TEvUndelivered::Disconnected, true),
            0, ReplicaCookies[index]));
    }

    void Elapse(TDuration duration = TDuration::MilliSeconds(1)) {
        Runtime.Schedule(IEventHandle::Create(Edge, Edge, NActors::NewEvent<TEvents::TEvWakeup>()), duration);
        UNIT_ASSERT(Runtime.GrabEdgeEvent<TEvents::TEvWakeup>(Edge, duration + TDuration::Seconds(1)));
    }

    void ExpectPending() {
        Elapse();
        UNIT_ASSERT_VALUES_EQUAL(ReplyCount, 0);
    }

    void ExpectReply(NKikimrProto::EReplyStatus status) {
        Elapse();
        UNIT_ASSERT_VALUES_EQUAL(ReplyCount, 1);
        UNIT_ASSERT_VALUES_EQUAL(Status, status);
    }
};

class TLockFixture {
public:
    static constexpr ui64 TabletId = 100;
    static constexpr ui64 Cookie = 42;
    static constexpr ui32 Generation = 100;

    TTestActorRuntimeBase Runtime{1};
    TActorId Edge;
    TActorId Leader;
    TActorId OtherLeader;
    TVector<TActorId> Requests;
    TVector<TActorId> Replicas;
    TVector<ui64> ReplicaCookies;
    THashSet<TActorId> DropChildRepliesFrom;
    bool DropChildPassAway = false;
    ui32 DroppedChildReplyCount = 0;
    ui32 ReplyCount = 0;
    NKikimrProto::EReplyStatus Status = NKikimrProto::UNKNOWN;

    explicit TLockFixture(TEvStateStorage::TProxyOptions::ESigWaitMode mode = TEvStateStorage::TProxyOptions::SigNone) {
        InitializeStateStorageRuntime(Runtime);
        Runtime.SetScheduledEventFilter([](TTestActorRuntimeBase&, TAutoPtr<IEventHandle>&,
                                           TDuration, TInstant&) { return false; });
        Edge = Runtime.AllocateEdgeActor();
        Leader = Runtime.AllocateEdgeActor();
        OtherLeader = Runtime.AllocateEdgeActor();

        auto info = MakeIntrusive<TStateStorageInfo>();
        info->RingGroups.resize(2);
        info->RingGroups[0].State = ERingGroupState::PRIMARY;
        info->RingGroups[1].State = ERingGroupState::SYNCHRONIZED;
        for (auto& group : info->RingGroups) {
            group.NToSelect = 3;
            group.Rings.resize(3);
            for (auto& ring : group.Rings) {
                Replicas.push_back(Runtime.AllocateEdgeActor());
                ring.Replicas.push_back(Replicas.back());
            }
        }

        auto proxy = Runtime.Register(CreateStateStorageProxy(info, nullptr, nullptr));
        Runtime.SetObserverFunc([this](TAutoPtr<IEventHandle>& event) {
            if (event->Recipient != Edge) {
                if (event->GetTypeRewrite() == TEvStateStorage::TEvInfo::EventType
                        && DropChildRepliesFrom.contains(event->Sender)) {
                    ++DroppedChildReplyCount;
                    return TTestActorRuntimeBase::EEventAction::DROP;
                }
                if (event->GetTypeRewrite() == TEvStateStorage::TEvRingGroupPassAway::EventType
                        && DropChildPassAway) {
                    return TTestActorRuntimeBase::EEventAction::DROP;
                }
            }
            if (event->Recipient == Edge && event->GetTypeRewrite() == TEvStateStorage::TEvInfo::EventType) {
                auto* reply = event->Get<TEvStateStorage::TEvInfo>();
                ++ReplyCount;
                Status = reply->Status;
                return TTestActorRuntimeBase::EEventAction::DROP;
            }
            return TTestActorRuntimeBase::EEventAction::PROCESS;
        });

        Runtime.SendAsync(IEventHandle::Create(proxy, Edge,
            NActors::NewEvent<TEvStateStorage::TEvLock>(TabletId, Cookie, Leader, Generation, TEvStateStorage::TSignature{}, mode)));
        for (const auto& replica : Replicas) {
            auto request = Runtime.GrabEdgeEvent<TEvStateStorage::TEvReplicaLock>(replica);
            UNIT_ASSERT(request);
            Requests.push_back(request->Sender);
            ReplicaCookies.push_back(request->Get()->Record.GetCookie());
        }
    }

    void Reply(ui32 index, const TActorId& leader, ui32 generation) {
        auto reply = MakeHolder<TEvStateStorage::TEvReplicaInfo>(
            TabletId, leader, TActorId(), generation, 0, true, 0, 0, 0);
        reply->Record.SetCookie(ReplicaCookies[index]);
        reply->Record.SetSignature(index + 1);
        Runtime.SendAsync(new IEventHandle(Requests[index], Replicas[index], reply.Release()));
    }

    void Elapse(TDuration duration = TDuration::MilliSeconds(1)) {
        Runtime.Schedule(IEventHandle::Create(Edge, Edge, NActors::NewEvent<TEvents::TEvWakeup>()), duration);
        UNIT_ASSERT(Runtime.GrabEdgeEvent<TEvents::TEvWakeup>(Edge, duration + TDuration::Seconds(1)));
    }
};

void CheckEmptyQuorum(TEvStateStorage::TProxyOptions::ESigWaitMode mode) {
    TLookupFixture f(mode);
    f.Empty(0);
    f.Empty(1, NKikimrProto::NODATA);
    f.ExpectPending();
    f.Empty(2);
    f.ExpectReply(NKikimrProto::NODATA);
    UNIT_ASSERT(!f.ReplyLeader);
    UNIT_ASSERT_VALUES_EQUAL(f.Signatures.Size(), 3);
    UNIT_ASSERT_VALUES_EQUAL(f.Signatures.GetReplicaSignature(f.Replicas[3]), 0);
    UNIT_ASSERT_VALUES_EQUAL(f.Signatures.GetReplicaSignature(f.Replicas[4]), 0);
}

void CheckEarlyLookup(TEvStateStorage::TProxyOptions::ESigWaitMode mode, NKikimrProto::EReplyStatus status) {
    TLookupFixture f(mode, 2, {ERingGroupState::PRIMARY, ERingGroupState::SYNCHRONIZED});
    if (status == NKikimrProto::OK) {
        f.KnownLeader(5);
        f.KnownLeader(6);
        f.ExpectPending();
        f.KnownLeader(7);
    } else {
        f.Empty(5);
        f.Empty(6);
        f.KnownLeader(7);
        f.ExpectPending();
        f.Empty(8);
    }
    f.ExpectReply(status);
    UNIT_ASSERT_VALUES_EQUAL(f.ReplyLeader, f.Leader);
    UNIT_ASSERT_VALUES_EQUAL(f.SignatureUpdateCount, 0);

    f.KnownLeader(0);
    f.KnownLeader(1);
    f.KnownLeader(2);
    f.Elapse();
    UNIT_ASSERT_VALUES_EQUAL(f.ReplyCount, 1);
    if (mode == TEvStateStorage::TProxyOptions::SigNone) {
        UNIT_ASSERT_VALUES_EQUAL(f.SignatureUpdateCount, 0);
        return;
    }

    UNIT_ASSERT(f.SignatureUpdateCount > 0);
    for (ui32 i = 0; i < 3; ++i) {
        UNIT_ASSERT_VALUES_EQUAL(f.Signatures.GetReplicaSignature(f.Replicas[i]), i + 1);
    }
    auto updateCount = f.SignatureUpdateCount;
    f.KnownLeader(3);
    f.KnownLeader(4);
    f.Elapse();
    UNIT_ASSERT(f.SignatureUpdateCount > updateCount);
    for (ui32 i = 0; i < 5; ++i) {
        UNIT_ASSERT_VALUES_EQUAL(f.Signatures.GetReplicaSignature(f.Replicas[i]), i + 1);
    }

    updateCount = f.SignatureUpdateCount;
    if (status == NKikimrProto::OK) {
        f.KnownLeader(8);
    }
    f.KnownLeader(9);
    f.Elapse();
    UNIT_ASSERT(f.SignatureUpdateCount > updateCount);
    UNIT_ASSERT_VALUES_EQUAL(f.ReplyCount, 1);
    UNIT_ASSERT_VALUES_EQUAL(f.Signatures.Size(), 10);
    for (ui32 i = 0; i < 10; ++i) {
        UNIT_ASSERT_VALUES_EQUAL(f.Signatures.GetReplicaSignature(f.Replicas[i]), i + 1);
    }
}

void CheckSuccessfulLockWaits(TEvStateStorage::TProxyOptions::ESigWaitMode mode) {
    TLockFixture f(mode);
    f.Reply(3, f.Leader, TLockFixture::Generation);
    f.Reply(4, f.Leader, TLockFixture::Generation);
    f.Elapse();
    UNIT_ASSERT_VALUES_EQUAL(f.ReplyCount, 0);

    f.Reply(0, f.Leader, TLockFixture::Generation);
    f.Reply(1, f.Leader, TLockFixture::Generation);
    f.Elapse();
    UNIT_ASSERT_VALUES_EQUAL(f.ReplyCount, 1);
    UNIT_ASSERT_VALUES_EQUAL(f.Status, NKikimrProto::OK);
}

void CheckIncompleteLockShutdown(bool safetyTimeout, bool partialSuccess, bool race = false) {
    TLockFixture f;
    // Suppress child exit notifications to exercise the parent's safety timer.
    f.DropChildPassAway = safetyTimeout;
    f.DropChildRepliesFrom.insert(f.Requests[3]);
    if (partialSuccess) {
        const auto& leader = race ? f.OtherLeader : f.Leader;
        const ui32 generation = TLockFixture::Generation + (race ? 1 : 0);
        f.Reply(0, leader, generation);
        f.Reply(1, leader, generation);
        f.Elapse();
        UNIT_ASSERT_VALUES_EQUAL(f.ReplyCount, 0);
    } else {
        f.DropChildRepliesFrom.insert(f.Requests[0]);
    }

    f.Elapse(TDuration::Seconds(30));
    f.Elapse();
    UNIT_ASSERT_VALUES_EQUAL(f.DroppedChildReplyCount, partialSuccess ? 1 : 2);
    if (safetyTimeout) {
        UNIT_ASSERT_VALUES_EQUAL(f.ReplyCount, 0);
        f.Elapse(TDuration::Seconds(30));
        f.Elapse();
    }
    UNIT_ASSERT_VALUES_EQUAL(f.ReplyCount, 1);
    UNIT_ASSERT_VALUES_EQUAL(f.Status, race ? NKikimrProto::RACE : NKikimrProto::TIMEOUT);
}

void CheckLookupReplyClusterStateVersion(ui32 ringGroupCount) {
    for (ui64 generation : {0ull, 2ull}) {
        const ui64 guid = generation ? 22 : 0;
        for (bool hasLeader : {false, true}) {
            TLookupFixture f(TEvStateStorage::TProxyOptions::SigNone, ringGroupCount, {}, false, generation, guid);
            for (ui32 group = 0; group < ringGroupCount; ++group) {
                for (ui32 replica = 0; replica < 3; ++replica) {
                    if (hasLeader) {
                        f.KnownLeader(group * 5 + replica);
                    } else {
                        f.Empty(group * 5 + replica);
                    }
                }
            }
            f.ExpectReply(hasLeader ? NKikimrProto::OK : NKikimrProto::NODATA);
            // Check the real proxy result, not an injected TEvInfo. The input
            // replicas use legacy (0,0) tags, so the result must carry the
            // immutable request configuration rather than a replica's tags.
            UNIT_ASSERT_VALUES_EQUAL(f.ReplyClusterStateGeneration, generation);
            UNIT_ASSERT_VALUES_EQUAL(f.ReplyClusterStateGuid, guid);
        }
    }
}

void CheckLateReply(TEvStateStorage::TProxyOptions::ESigWaitMode mode) {
    TLookupFixture f(mode);
    f.Empty(0);
    f.Fail(1);
    f.Fail(2);
    f.ExpectPending();
    f.Empty(1);
    f.ExpectPending();
    f.Fail(3);
    // Four distinct replicas have completed; the fifth can still give a quorum.
    f.ExpectPending();
    f.Empty(4);
    f.ExpectReply(NKikimrProto::NODATA);
}

} // namespace

Y_UNIT_TEST_SUITE(TStateStorageProxyLookup) {
    Y_UNIT_TEST(LookupReplyCarriesClusterStateVersionSingleRingGroup) {
        CheckLookupReplyClusterStateVersion(1);
    }

    Y_UNIT_TEST(LookupReplyCarriesClusterStateVersionMultipleRingGroups) {
        CheckLookupReplyClusterStateVersion(2);
    }

    Y_UNIT_TEST(NodataQuorumSigNone) {
        CheckEmptyQuorum(TEvStateStorage::TProxyOptions::SigNone);
    }

    Y_UNIT_TEST(NodataQuorumSigAsync) {
        CheckEmptyQuorum(TEvStateStorage::TProxyOptions::SigAsync);
    }

    Y_UNIT_TEST(DeliveryFailuresDoNotCountAsEmptyReplies) {
        TLookupFixture f;
        f.Empty(0);
        f.Fail(1);
        f.Fail(2);
        f.ExpectPending();
        f.Empty(3);
        f.ExpectPending();
        f.Empty(4);
        f.ExpectReply(NKikimrProto::NODATA);
    }

    Y_UNIT_TEST(AllRepliesWithoutNegativeQuorumReturnError) {
        TLookupFixture f;
        f.KnownLeader(0);
        f.Empty(1);
        f.Empty(2);
        f.Fail(3);
        f.ExpectPending();
        f.Fail(4);
        f.ExpectReply(NKikimrProto::ERROR);
        UNIT_ASSERT_VALUES_EQUAL(f.ReplyLeader, f.Leader);
    }

    Y_UNIT_TEST(FollowersSurviveErrorsWithoutQuorumInEveryRingGroup) {
        TLookupFixture f(TEvStateStorage::TProxyOptions::SigNone, 2,
            {ERingGroupState::PRIMARY, ERingGroupState::SYNCHRONIZED});
        const TVector<TActorId> followers = {f.Runtime.AllocateEdgeActor(), f.Runtime.AllocateEdgeActor()};
        const TVector<TActorId> followerTablets = {f.Runtime.AllocateEdgeActor(), f.Runtime.AllocateEdgeActor()};
        for (ui32 group = 0; group < 2; ++group) {
            const ui32 first = group * 5;
            f.KnownLeaderWithFollower(first, followers[group], followerTablets[group], group + 1);
            f.Empty(first + 1);
            f.Empty(first + 2);
            f.Fail(first + 3);
            f.ExpectPending();
            f.Fail(first + 4);
            if (group == 0) {
                f.ExpectPending();
            }
        }
        f.ExpectReply(NKikimrProto::ERROR);
        UNIT_ASSERT_VALUES_EQUAL(f.Followers.size(), 2);
        for (const auto& info : f.Followers) {
            UNIT_ASSERT(info.FollowerId.Defined());
            const ui32 group = info.FollowerId.Get() - 1;
            UNIT_ASSERT(group < followers.size());
            UNIT_ASSERT_VALUES_EQUAL(info.Follower, followers[group]);
            UNIT_ASSERT_VALUES_EQUAL(info.FollowerTablet, followerTablets[group]);
        }
    }

    Y_UNIT_TEST(TimeoutWithoutNegativeQuorum) {
        TLookupFixture f;
        f.Empty(0);
        f.Fail(1);
        f.Fail(2);
        f.ExpectPending();
        f.Elapse(TDuration::Seconds(30));
        f.ExpectReply(NKikimrProto::TIMEOUT);
    }

    Y_UNIT_TEST(SigSyncStillWaitsForAllResults) {
        TLookupFixture f(TEvStateStorage::TProxyOptions::SigSync);
        f.Empty(0);
        f.Empty(1);
        f.Empty(2);
        f.ExpectPending();
        f.Empty(3);
        f.ExpectPending();
        f.Fail(4);
        f.ExpectReply(NKikimrProto::NODATA);
        UNIT_ASSERT_VALUES_EQUAL(f.Signatures.GetReplicaSignature(f.Replicas[4]), 0);
    }

    Y_UNIT_TEST(SigAsyncCollectsLateSignatures) {
        TLookupFixture f(TEvStateStorage::TProxyOptions::SigAsync);
        f.Empty(0);
        f.Empty(1);
        f.Empty(2);
        f.ExpectReply(NKikimrProto::NODATA);
        f.KnownLeader(3);
        f.Fail(4);
        f.Elapse();
        UNIT_ASSERT_VALUES_EQUAL(f.ReplyCount, 1);
        UNIT_ASSERT_VALUES_EQUAL(f.SignatureUpdateCount, 1);
        for (ui32 i = 0; i < 4; ++i) {
            UNIT_ASSERT_VALUES_EQUAL(f.Signatures.GetReplicaSignature(f.Replicas[i]), i + 1);
        }
        UNIT_ASSERT_VALUES_EQUAL(f.Signatures.GetReplicaSignature(f.Replicas[4]), 0);
    }

    Y_UNIT_TEST(SigAsyncCountsRepeatedReplicaFailureOnce) {
        TLookupFixture f(TEvStateStorage::TProxyOptions::SigAsync);
        f.Empty(0);
        f.Empty(1);
        f.Empty(2);
        f.ExpectReply(NKikimrProto::NODATA);

        f.Fail(3);
        f.Fail(3);
        f.Elapse();
        UNIT_ASSERT_VALUES_EQUAL(f.SignatureUpdateCount, 0);

        f.KnownLeader(4);
        f.Elapse();
        UNIT_ASSERT_VALUES_EQUAL(f.SignatureUpdateCount, 1);
        UNIT_ASSERT_VALUES_EQUAL(f.Signatures.GetReplicaSignature(f.Replicas[4]), 5);
    }

    Y_UNIT_TEST(EachRingGroupRequiresItsOwnNegativeQuorum) {
        TLookupFixture f(TEvStateStorage::TProxyOptions::SigNone, 2);
        f.Empty(0);
        f.Empty(1);
        f.Empty(5);
        f.ExpectPending();
        f.Empty(2);
        f.ExpectPending();
        f.Empty(6);
        f.ExpectPending();
        f.Empty(7);
        f.ExpectReply(NKikimrProto::NODATA);
        UNIT_ASSERT_VALUES_EQUAL(f.Signatures.Size(), 6);
    }

    Y_UNIT_TEST(EmptyPrimaryWaitsForSynchronizedState) {
        TLookupFixture f(TEvStateStorage::TProxyOptions::SigNone, 2,
            {ERingGroupState::PRIMARY, ERingGroupState::SYNCHRONIZED});
        f.Empty(0);
        f.Empty(1);
        f.Empty(2);
        f.ExpectPending();
        f.KnownLeader(5);
        f.KnownLeader(6);
        f.KnownLeader(7);
        f.ExpectReply(NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(f.ReplyLeader, f.Leader);
    }

    Y_UNIT_TEST(SigSyncWaitsForEveryRingGroupBeforeReturningState) {
        TLookupFixture f(TEvStateStorage::TProxyOptions::SigSync, 2,
            {ERingGroupState::PRIMARY, ERingGroupState::SYNCHRONIZED});
        f.KnownLeader(5);
        f.KnownLeader(6);
        f.KnownLeader(7);
        f.KnownLeader(8);
        f.KnownLeader(9);
        f.ExpectPending();

        f.Empty(0);
        f.Empty(1);
        f.Empty(2);
        f.Empty(3);
        f.Empty(4);
        f.ExpectReply(NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(f.ReplyLeader, f.Leader);
        UNIT_ASSERT_VALUES_EQUAL(f.SignatureUpdateCount, 0);
        UNIT_ASSERT_VALUES_EQUAL(f.Signatures.Size(), 10);
    }

    Y_UNIT_TEST(SigSyncWaitsForEveryRingGroupBeforeReturningRace) {
        TLookupFixture f(TEvStateStorage::TProxyOptions::SigSync, 2,
            {ERingGroupState::PRIMARY, ERingGroupState::SYNCHRONIZED});
        f.Empty(5);
        f.Empty(6);
        f.KnownLeader(7);
        f.Empty(8);
        f.Empty(9);
        f.ExpectPending();

        for (ui32 i = 0; i < 5; ++i) {
            f.Empty(i);
        }
        f.ExpectReply(NKikimrProto::RACE);
        UNIT_ASSERT_VALUES_EQUAL(f.ReplyLeader, f.Leader);
        UNIT_ASSERT_VALUES_EQUAL(f.Signatures.Size(), 10);
        UNIT_ASSERT_VALUES_EQUAL(f.SignatureUpdateCount, 0);
    }

    Y_UNIT_TEST(SigNoneReturnsOkWithoutWaitingForOtherRingGroups) {
        CheckEarlyLookup(TEvStateStorage::TProxyOptions::SigNone, NKikimrProto::OK);
    }

    Y_UNIT_TEST(SigNoneReturnsRaceWithoutWaitingForOtherRingGroups) {
        CheckEarlyLookup(TEvStateStorage::TProxyOptions::SigNone, NKikimrProto::RACE);
    }

    Y_UNIT_TEST(SigAsyncReturnsOkWithoutWaitingForOtherRingGroups) {
        CheckEarlyLookup(TEvStateStorage::TProxyOptions::SigAsync, NKikimrProto::OK);
    }

    Y_UNIT_TEST(SigAsyncReturnsRaceWithoutWaitingForOtherRingGroups) {
        CheckEarlyLookup(TEvStateStorage::TProxyOptions::SigAsync, NKikimrProto::RACE);
    }

    Y_UNIT_TEST(SigAsyncPublishesLastRingGroupSignaturesWithoutFurtherUpdates) {
        TLookupFixture f(TEvStateStorage::TProxyOptions::SigAsync, 2,
            {ERingGroupState::PRIMARY, ERingGroupState::SYNCHRONIZED});
        f.KnownLeader(0);
        f.KnownLeader(1);
        f.KnownLeader(2);
        f.ExpectReply(NKikimrProto::OK);
        f.KnownLeader(3);
        f.KnownLeader(4);
        f.Elapse();
        UNIT_ASSERT_VALUES_EQUAL(f.Signatures.Size(), 5);
        const ui32 updateCount = f.SignatureUpdateCount;

        f.Empty(5);
        f.Empty(6);
        f.Fail(7);
        f.Fail(8);
        f.Fail(9);
        f.Elapse();
        UNIT_ASSERT_VALUES_EQUAL(f.ReplyCount, 1);
        UNIT_ASSERT_VALUES_EQUAL(f.SignatureUpdateCount, updateCount + 1);
        UNIT_ASSERT_VALUES_EQUAL(f.Signatures.Size(), 7);
        for (ui32 i = 0; i < 7; ++i) {
            UNIT_ASSERT_VALUES_EQUAL(f.Signatures.GetReplicaSignature(f.Replicas[i]), i + 1);
        }
        for (ui32 i = 7; i < 10; ++i) {
            UNIT_ASSERT_VALUES_EQUAL(f.Signatures.GetReplicaSignature(f.Replicas[i]), 0);
        }
    }

    Y_UNIT_TEST(SigAsyncCanWaitForQuorumSignaturesInEveryRingGroup) {
        TLookupFixture f(TEvStateStorage::TProxyOptions::SigAsync, 2,
            {ERingGroupState::PRIMARY, ERingGroupState::SYNCHRONIZED}, true);
        f.KnownLeader(5);
        f.KnownLeader(6);
        f.KnownLeader(7);
        f.ExpectPending();

        f.KnownLeader(0);
        f.KnownLeader(1);
        f.ExpectPending();
        f.KnownLeader(2);
        f.ExpectReply(NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(f.Signatures.Size(), 6);
        UNIT_ASSERT_VALUES_EQUAL(f.SignatureUpdateCount, 0);
        for (ui32 i : {0u, 1u, 2u, 5u, 6u, 7u}) {
            UNIT_ASSERT_VALUES_EQUAL(f.Signatures.GetReplicaSignature(f.Replicas[i]), i + 1);
        }

        f.KnownLeader(3);
        f.KnownLeader(4);
        f.KnownLeader(8);
        f.KnownLeader(9);
        f.Elapse();
        UNIT_ASSERT_VALUES_EQUAL(f.ReplyCount, 1);
        UNIT_ASSERT(f.SignatureUpdateCount > 0);
        UNIT_ASSERT_VALUES_EQUAL(f.Signatures.Size(), 10);
        for (ui32 i = 0; i < 10; ++i) {
            UNIT_ASSERT_VALUES_EQUAL(f.Signatures.GetReplicaSignature(f.Replicas[i]), i + 1);
        }
    }

    Y_UNIT_TEST(DifferentStateIsDiagnosticOnly) {
        TLookupFixture f(TEvStateStorage::TProxyOptions::SigNone, 2,
            {ERingGroupState::PRIMARY, ERingGroupState::SYNCHRONIZED});
        f.KnownLeader(5);
        f.KnownLeader(6);
        f.KnownLeader(7);
        f.ExpectReply(NKikimrProto::OK);

        f.KnownLeader(0, f.OtherLeader, 101);
        f.KnownLeader(1, f.OtherLeader, 101);
        f.KnownLeader(2, f.OtherLeader, 101);
        f.ExpectReply(NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(f.ReplyCount, 1);
        UNIT_ASSERT_VALUES_EQUAL(f.ReplyLeader, f.Leader);
    }

    Y_UNIT_TEST(InvalidRepliesLeaveReplicaPending) {
        TLookupFixture f;
        f.Empty(0);
        f.Empty(1);
        f.Empty(2, NKikimrProto::TIMEOUT);
        auto missingStatus = MakeHolder<TEvStateStorage::TEvReplicaInfo>();
        missingStatus->Record.SetTabletID(f.TabletId);
        f.Reply(2, std::move(missingStatus));
        auto unpaired = MakeHolder<TEvStateStorage::TEvReplicaInfo>(f.TabletId, NKikimrProto::ERROR, 0, 0);
        ActorIdToProto(f.Leader, unpaired->Record.AddFollower());
        f.Reply(2, std::move(unpaired));
        f.Reply(2, MakeHolder<TEvStateStorage::TEvReplicaInfo>(f.TabletId + 1, NKikimrProto::ERROR, 0, 0));
        const auto cookie = f.ReplicaCookies[2];
        f.ReplicaCookies[2] = f.Replicas.size();
        f.Empty(2);
        f.ReplicaCookies[2] = cookie;
        f.ExpectPending();
        f.Empty(2);
        f.ExpectReply(NKikimrProto::NODATA);
    }

    Y_UNIT_TEST(InvalidLeaderOrMissingSignatureDoesNotConsumeVote) {
        TLookupFixture f;
        f.KnownLeader(0);
        f.KnownLeader(1);
        f.KnownLeader(2, TActorId(), 101);
        auto reply = MakeHolder<TEvStateStorage::TEvReplicaInfo>(
            f.TabletId, f.Leader, TActorId(), 100, 0, false, 0, 0, 0);
        reply->Record.SetCookie(f.ReplicaCookies[2]);
        f.Runtime.SendAsync(new IEventHandle(f.Requests[2], f.Replicas[2], reply.Release()));
        f.ExpectPending();
        f.KnownLeader(2);
        f.ExpectReply(NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(f.Signatures.GetReplicaSignature(f.Replicas[2]), 3);
    }

    Y_UNIT_TEST(WrongServiceCookieBeforeValidRepliesDoesNotConsumeEitherSlot) {
        TLookupFixture f(TLookupFixture::TOptions::SigAsync, 1, {}, false, 0, 0,
            TLookupFixture::ERequest::Lookup, true);
        auto wrongCookie = [&](ui32 from, ui32 other) {
            const auto cookie = f.ReplicaCookies[from];
            f.ReplicaCookies[from] = f.ReplicaCookies[other];
            f.KnownLeader(from);
            f.ReplicaCookies[from] = cookie;
        };
        wrongCookie(0, 1);
        f.KnownLeader(0);
        f.KnownLeader(1);
        f.ExpectPending();
        f.KnownLeader(2);
        f.ExpectReply(NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(f.Signatures.Size(), 3);
        wrongCookie(3, 4);
        f.KnownLeader(3);
        f.KnownLeader(4);
        f.Elapse();
        UNIT_ASSERT_VALUES_EQUAL(f.SignatureUpdateCount, 1);
        UNIT_ASSERT_VALUES_EQUAL(f.Signatures.Size(), 5);
    }

    Y_UNIT_TEST(ReservedSignatureDoesNotConsumeInitialOrLateReply) {
        TLookupFixture f(TEvStateStorage::TProxyOptions::SigAsync);
        auto invalid = [&](ui32 index) {
            auto reply = MakeHolder<TEvStateStorage::TEvReplicaInfo>(f.TabletId, NKikimrProto::ERROR, 0, 0);
            reply->Record.SetCookie(f.ReplicaCookies[index]);
            reply->Record.SetSignature(Max<ui64>());
            f.Runtime.SendAsync(new IEventHandle(f.Requests[index], f.Replicas[index], reply.Release()));
        };
        f.Empty(0);
        f.Empty(1);
        invalid(2);
        f.ExpectPending();
        f.Empty(2);
        f.ExpectReply(NKikimrProto::NODATA);
        invalid(3);
        f.Empty(3);
        f.Empty(4);
        f.Elapse();
        UNIT_ASSERT_VALUES_EQUAL(f.SignatureUpdateCount, 1);
        UNIT_ASSERT_VALUES_EQUAL(f.Signatures.Size(), 5);
        for (ui32 i = 0; i < 5; ++i) {
            UNIT_ASSERT_VALUES_EQUAL(f.Signatures.GetReplicaSignature(f.Replicas[i]), i + 1);
        }
    }

    Y_UNIT_TEST(ReplicaCannotVoteUnderAnotherCookie) {
        for (bool useServiceIds : {false, true}) {
            TLookupFixture f(TLookupFixture::TOptions::SigNone, 1, {}, false, 0, 0,
                TLookupFixture::ERequest::Lookup, useServiceIds);
            auto vote = [&](ui32 index, const TActorId& tablet) {
                f.Reply(index, MakeHolder<TEvStateStorage::TEvReplicaInfo>(
                    f.TabletId, f.Leader, tablet, 100, 0, false, 0, 0, 0));
            };
            vote(0, f.Edge);
            vote(1, f.OtherLeader);
            vote(2, f.Edge);
            f.ReplicaCookies[2] = f.ReplicaCookies[3];
            vote(2, f.Edge);
            f.ExpectPending();
            vote(3, f.OtherLeader);
            vote(4, f.OtherLeader);
            f.ExpectReply(NKikimrProto::OK);
            UNIT_ASSERT_VALUES_EQUAL(f.ReplyLeaderTablet, f.OtherLeader);
        }
    }

    Y_UNIT_TEST(LateConfigMismatchDoesNotSendAnotherLookupResult) {
        TLookupFixture f(TEvStateStorage::TProxyOptions::SigAsync);
        for (ui32 i = 0; i < 4; ++i) {
            f.Reply(i, MakeHolder<TEvStateStorage::TEvReplicaInfo>(
                f.TabletId, f.Leader, i == 1 ? f.OtherLeader : f.Edge, 100, 0, false, 0, 0, 0));
        }
        f.ExpectReply(NKikimrProto::OK);
        f.Reply(4, MakeHolder<TEvStateStorage::TEvReplicaInfo>(f.TabletId, NKikimrProto::ERROR, 1, 0));
        f.ExpectReply(NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(f.SignatureUpdateCount, 0);
    }

    Y_UNIT_TEST(InvalidLateRepliesDoNotSupplySignatures) {
        TLookupFixture f(TEvStateStorage::TProxyOptions::SigAsync);
        f.Empty(0);
        f.Empty(1);
        f.Empty(2);
        f.ExpectReply(NKikimrProto::NODATA);
        f.Empty(3);
        const auto cookie = f.ReplicaCookies[4];
        f.ReplicaCookies[4] = Max<ui64>();
        f.Empty(4);
        f.ReplicaCookies[4] = cookie;
        f.Empty(4, NKikimrProto::TIMEOUT);
        auto unsignedReply = MakeHolder<TEvStateStorage::TEvReplicaInfo>(f.TabletId, NKikimrProto::ERROR, 0, 0);
        unsignedReply->Record.SetCookie(cookie);
        f.Runtime.SendAsync(new IEventHandle(f.Requests[4], f.Replicas[4], unsignedReply.Release()));
        f.ReplicaCookies[3] = cookie;
        f.Empty(3);
        f.Elapse();
        UNIT_ASSERT_VALUES_EQUAL(f.SignatureUpdateCount, 0);
        f.Empty(4);
        f.Elapse();
        UNIT_ASSERT_VALUES_EQUAL(f.SignatureUpdateCount, 1);
        UNIT_ASSERT_VALUES_EQUAL(f.Signatures.GetReplicaSignature(f.Replicas[4]), 5);
    }

    Y_UNIT_TEST(LeaderTabletMajoritySurvivesConflictingReplies) {
        auto check = [](ui32 generation, ui32 step) {
            TLookupFixture f;
            auto reply = [&](ui32 index, const TActorId& tablet, ui32 gen, ui32 currentStep) {
                f.Reply(index, MakeHolder<TEvStateStorage::TEvReplicaInfo>(
                    f.TabletId, f.Leader, tablet, gen, currentStep, false, 0, 0, 0));
            };
            reply(0, f.Edge, 100, 0);
            reply(1, f.Edge, 100, 0);
            reply(2, f.OtherLeader, generation, step);
            reply(3, f.OtherLeader, generation, step);
            f.ExpectPending();
            reply(4, f.OtherLeader, generation, step);
            f.ExpectReply(NKikimrProto::OK);
            UNIT_ASSERT_VALUES_EQUAL(f.ReplyLeaderTablet, f.OtherLeader);
        };
        check(100, 0);
        check(100, 1);
        check(101, 0);
    }

    Y_UNIT_TEST(SigSyncRetainsLeaderTabletMajorityAfterLateConflict) {
        TLookupFixture f(TEvStateStorage::TProxyOptions::SigSync);
        for (ui32 i = 0; i < 5; ++i) {
            f.Reply(i, MakeHolder<TEvStateStorage::TEvReplicaInfo>(
                f.TabletId, f.Leader, i < 3 ? f.Edge : f.OtherLeader, 100, 0, false, 0, 0, 0));
        }
        f.ExpectReply(NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(f.ReplyLeaderTablet, f.Edge);
        UNIT_ASSERT_VALUES_EQUAL(f.Signatures.Size(), 5);
    }

    Y_UNIT_TEST(ConflictingLeaderTabletsNeedDistinctVotes) {
        TLookupFixture f;
        auto reply = [&](ui32 index, const TActorId& tablet) {
            f.Reply(index, MakeHolder<TEvStateStorage::TEvReplicaInfo>(
                f.TabletId, f.Leader, tablet, 100, 0, false, 0, 0, 0));
        };
        reply(0, f.Edge);
        reply(1, f.OtherLeader);
        reply(2, f.Edge);
        reply(2, f.Edge);
        reply(3, f.OtherLeader);
        f.ExpectPending();
        f.KnownLeader(4);
        f.ExpectReply(NKikimrProto::RACE);
    }

    Y_UNIT_TEST(DuplicateEmptyReplyDoesNotCountTwice) {
        TLookupFixture f;
        f.Empty(0);
        f.Empty(0);
        f.Empty(1);
        f.ExpectPending();
        f.Empty(2);
        f.ExpectReply(NKikimrProto::NODATA);
    }

    Y_UNIT_TEST(PositiveQuorumStillReturnsLeader) {
        TLookupFixture f;
        f.KnownLeader(0);
        f.KnownLeader(1);
        f.ExpectPending();
        f.KnownLeader(2);
        f.ExpectReply(NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(f.ReplyLeader, f.Leader);
    }

    Y_UNIT_TEST(NewLeaderStillCausesRace) {
        TLookupFixture f;
        f.Empty(0);
        f.Empty(1);
        f.KnownLeader(2);
        f.ExpectPending();
        f.Empty(3);
        f.ExpectReply(NKikimrProto::RACE);
        UNIT_ASSERT_VALUES_EQUAL(f.ReplyLeader, f.Leader);
    }

    Y_UNIT_TEST(ShutdownKeepsKnownStateWhenAnotherRingGroupReplyIsLost) {
        for (bool safetyTimeout : {false, true}) {
            TLookupFixture f(TEvStateStorage::TProxyOptions::SigSync, 3);
            f.DropChildPassAway = safetyTimeout;
            f.DropChildRepliesFrom.insert(f.Requests[10]);
            for (ui32 i = 0; i < 5; ++i) {
                f.KnownLeader(i);
                f.Fail(i + 5);
            }
            f.ExpectPending();
            for (ui32 i = 10; i < 15; ++i) {
                f.Fail(i);
            }
            if (safetyTimeout) {
                f.ExpectPending();
                f.Elapse(TDuration::Seconds(60));
            }
            f.ExpectReply(NKikimrProto::OK);
            UNIT_ASSERT_VALUES_EQUAL(f.DroppedChildReplyCount, 1);
            UNIT_ASSERT_VALUES_EQUAL(f.ReplyLeader, f.Leader);
        }
    }

    Y_UNIT_TEST(LateReplyAfterUndeliveredSigNone) {
        CheckLateReply(TEvStateStorage::TProxyOptions::SigNone);
    }

    Y_UNIT_TEST(LateReplyAfterUndeliveredSigAsync) {
        CheckLateReply(TEvStateStorage::TProxyOptions::SigAsync);
    }

    Y_UNIT_TEST(LateReplyAfterUndeliveredSigSync) {
        CheckLateReply(TEvStateStorage::TProxyOptions::SigSync);
    }

    Y_UNIT_TEST(AsyncLateReplyReplacesFailureBeforeInitialReply) {
        TLookupFixture f(TEvStateStorage::TProxyOptions::SigAsync);
        f.Fail(0);
        f.KnownLeader(1);
        f.KnownLeader(2);
        f.KnownLeader(3);
        f.ExpectReply(NKikimrProto::OK);
        f.KnownLeader(0);
        f.Elapse();
        UNIT_ASSERT_VALUES_EQUAL(f.SignatureUpdateCount, 0);
        f.KnownLeader(4);
        f.Elapse();
        UNIT_ASSERT_VALUES_EQUAL(f.SignatureUpdateCount, 1);
        UNIT_ASSERT_VALUES_EQUAL(f.Signatures.Size(), 5);
    }

    Y_UNIT_TEST(AsyncDuplicateFailureAndLateReplyCountOnce) {
        TLookupFixture f(TEvStateStorage::TProxyOptions::SigAsync);
        f.KnownLeader(0);
        f.KnownLeader(1);
        f.KnownLeader(2);
        f.ExpectReply(NKikimrProto::OK);
        f.Fail(3);
        f.Fail(3);
        f.Elapse();
        UNIT_ASSERT_VALUES_EQUAL(f.SignatureUpdateCount, 0);
        f.KnownLeader(3);
        f.Elapse();
        UNIT_ASSERT_VALUES_EQUAL(f.SignatureUpdateCount, 0);
        f.KnownLeader(4);
        f.Elapse();
        UNIT_ASSERT_VALUES_EQUAL(f.SignatureUpdateCount, 1);
        UNIT_ASSERT_VALUES_EQUAL(f.Signatures.Size(), 5);
    }

    Y_UNIT_TEST(AsyncTimeoutIncludesSignatureReplacingEarlierFailure) {
        TLookupFixture f(TEvStateStorage::TProxyOptions::SigAsync);
        f.Fail(0);
        f.KnownLeader(1);
        f.KnownLeader(2);
        f.KnownLeader(3);
        f.ExpectReply(NKikimrProto::OK);
        f.KnownLeader(0);
        f.Elapse();
        UNIT_ASSERT_VALUES_EQUAL(f.SignatureUpdateCount, 0);
        f.Elapse(TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL(f.SignatureUpdateCount, 1);
        UNIT_ASSERT_VALUES_EQUAL(f.Signatures.Size(), 4);
        UNIT_ASSERT_VALUES_EQUAL(f.Signatures.GetReplicaSignature(f.Replicas[0]), 1);
    }

    Y_UNIT_TEST(AsyncTimeoutAfterDeliveryFailureStillSendsUpdate) {
        TLookupFixture f(TEvStateStorage::TProxyOptions::SigAsync);
        f.KnownLeader(0);
        f.KnownLeader(1);
        f.KnownLeader(2);
        f.ExpectReply(NKikimrProto::OK);
        f.Fail(3);
        // The last replica stays pending; only a delivery failure was added.
        f.Elapse(TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL(f.SignatureUpdateCount, 1);
        UNIT_ASSERT_VALUES_EQUAL(f.Signatures.Size(), 3);
    }

    Y_UNIT_TEST(AsyncTimeoutWithoutFurtherEventsDoesNotSendUpdate) {
        TLookupFixture f(TEvStateStorage::TProxyOptions::SigAsync);
        f.KnownLeader(0);
        f.KnownLeader(1);
        f.KnownLeader(2);
        f.ExpectReply(NKikimrProto::OK);
        f.Elapse(TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL(f.SignatureUpdateCount, 0);
    }

    Y_UNIT_TEST(LockAndUpdateSigSyncCountLateReplyOnce) {
        for (auto kind : {TLookupFixture::ERequest::Lock, TLookupFixture::ERequest::Update}) {
            TLookupFixture f(TEvStateStorage::TProxyOptions::SigSync, 1, {}, false, 0, 0, kind);
            f.Fail(0);
            f.KnownLeader(1);
            f.KnownLeader(2);
            f.KnownLeader(3);
            f.ExpectPending();
            f.KnownLeader(0);
            f.ExpectPending();
            f.KnownLeader(4);
            f.ExpectReply(NKikimrProto::OK);
            UNIT_ASSERT_VALUES_EQUAL(f.Signatures.Size(), 5);
        }
    }
}

Y_UNIT_TEST_SUITE(TStateStorageRingGroupProxyMutation) {
    Y_UNIT_TEST(SigNoneWaitsForEveryRingGroupAfterSuccessfulQuorum) {
        CheckSuccessfulLockWaits(TEvStateStorage::TProxyOptions::SigNone);
    }

    Y_UNIT_TEST(SigAsyncWaitsForEveryRingGroupAfterSuccessfulQuorum) {
        CheckSuccessfulLockWaits(TEvStateStorage::TProxyOptions::SigAsync);
    }

    Y_UNIT_TEST(WaitsForEveryRingGroupAndKeepsRace) {
        TLockFixture f;
        f.Reply(3, f.OtherLeader, TLockFixture::Generation + 1);
        f.Reply(4, f.OtherLeader, TLockFixture::Generation + 1);
        f.Elapse();
        UNIT_ASSERT_VALUES_EQUAL(f.ReplyCount, 0);

        f.Reply(0, f.Leader, TLockFixture::Generation);
        f.Reply(1, f.Leader, TLockFixture::Generation);
        f.Elapse();
        UNIT_ASSERT_VALUES_EQUAL(f.ReplyCount, 1);
        UNIT_ASSERT_VALUES_EQUAL(f.Status, NKikimrProto::RACE);
    }

    Y_UNIT_TEST(SafetyTimeoutWithoutChildRepliesReturnsTimeout) {
        CheckIncompleteLockShutdown(true, false);
    }

    Y_UNIT_TEST(SafetyTimeoutAfterPartialSuccessReturnsTimeout) {
        CheckIncompleteLockShutdown(true, true);
    }

    Y_UNIT_TEST(AllChildrenExitWithoutRepliesReturnsTimeout) {
        CheckIncompleteLockShutdown(false, false);
    }

    Y_UNIT_TEST(AllChildrenExitAfterPartialSuccessReturnsTimeout) {
        CheckIncompleteLockShutdown(false, true);
    }

    Y_UNIT_TEST(ShutdownKeepsRaceWhenAnotherRingGroupReplyIsLost) {
        for (bool safetyTimeout : {false, true}) {
            CheckIncompleteLockShutdown(safetyTimeout, true, true);
        }
    }

    Y_UNIT_TEST(ShutdownDoesNotReplyAgainAfterSuccess) {
        for (bool safetyTimeout : {false, true}) {
            TLockFixture f(TEvStateStorage::TProxyOptions::SigAsync);
            f.DropChildPassAway = safetyTimeout;
            for (ui32 i : {0u, 1u, 3u, 4u}) {
                f.Reply(i, f.Leader, TLockFixture::Generation);
            }
            f.Elapse();
            UNIT_ASSERT_VALUES_EQUAL(f.ReplyCount, 1);
            UNIT_ASSERT_VALUES_EQUAL(f.Status, NKikimrProto::OK);

            f.Elapse(TDuration::Seconds(60));
            f.Elapse();
            UNIT_ASSERT_VALUES_EQUAL(f.ReplyCount, 1);
            UNIT_ASSERT_VALUES_EQUAL(f.Status, NKikimrProto::OK);
        }
    }
}

namespace {

class TDeleteFixture {
    static constexpr ui64 TabletId = 72075186224037888ull;

    TTestActorRuntimeBase Runtime;
    NKikimrConfig::TStateStorageConfig Config;

    void RegisterReplicas(const TIntrusivePtr<TStateStorageInfo>& info, const THashSet<TActorId>& unavailable = {}) {
        ui32 replicaIndex = 0;
        for (const auto& replica : info->SelectAllReplicas()) {
            if (!unavailable.contains(replica)) {
                const ui32 nodeIndex = replica.NodeId() - Runtime.GetNodeId();
                const TActorId actor = Runtime.Register(CreateStateStorageReplica(info, replicaIndex), nodeIndex);
                Runtime.RegisterService(replica, actor, nodeIndex);
            }
            ++replicaIndex;
        }
    }

    void Delete(const TActorId& proxy, const TActorId& edge, NKikimrProto::EReplyStatus expectedStatus) {
        Runtime.SendAsync(IEventHandle::Create(proxy, edge, NActors::NewEvent<TEvStateStorage::TEvDelete>(TabletId)));
        auto result = Runtime.GrabEdgeEvent<TEvStateStorage::TEvDeleteResult>(edge, TDuration::Seconds(5));
        UNIT_ASSERT(result);
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->TabletID, TabletId);
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->Status, expectedStatus);
    }

    auto RequestInfo(const TActorId& proxy, const TActorId& edge, IEventBase* request,
            NKikimrProto::EReplyStatus expectedStatus) {
        Runtime.SendAsync(new IEventHandle(proxy, edge, request));
        auto result = Runtime.GrabEdgeEvent<TEvStateStorage::TEvInfo>(edge, TDuration::Seconds(5));
        UNIT_ASSERT(result);
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->Status, expectedStatus);
        return result;
    }

    void SeedTablet(const TActorId& proxy, const TActorId& edge) {
        const auto mode = TEvStateStorage::TProxyOptions::SigSync;
        auto missing = RequestInfo(proxy, edge, NActors::NewEvent<TEvStateStorage::TEvLookup>(TabletId, 0, mode), NKikimrProto::NODATA);
        RequestInfo(proxy, edge, NActors::NewEvent<TEvStateStorage::TEvUpdate>(TabletId, 0, edge, edge, 1, 0,
            missing->Get()->Signature, mode), NKikimrProto::OK);
    }

    void ApplyConfig(const TActorId& proxy) {
        Config.SetClusterStateGeneration(Config.GetClusterStateGeneration() + 1);
        auto updated = BuildStateStorageInfo(Config);
        for (const auto& replica : updated->SelectAllReplicas()) {
            const ui32 nodeIndex = replica.NodeId() - Runtime.GetNodeId();
            Runtime.SendAsync(IEventHandle::Create(replica, {},
                NActors::NewEvent<TEvStateStorage::TEvUpdateGroupConfig>(updated, nullptr, nullptr)), nodeIndex);
        }
        Runtime.SendAsync(IEventHandle::Create(proxy, {},
            NActors::NewEvent<TEvStateStorage::TEvUpdateGroupConfig>(updated, nullptr, nullptr)));
    }

public:
    explicit TDeleteFixture(ui32 nodeCount)
        : Runtime(nodeCount)
    {
        // The mock Interconnect queries the local nameservice before forwarding to a peer.
        auto names = MakeIntrusive<TTableNameserverSetup>();
        for (ui32 nodeIndex = 0; nodeIndex < nodeCount; ++nodeIndex) {
            const ui16 port = 12001 + nodeIndex;
            names->StaticNodeTable[Runtime.GetNodeId(nodeIndex)] = TTableNameserverSetup::TNodeInfo("::1", "::1", port);
        }
        for (ui32 nodeIndex = 0; nodeIndex < nodeCount; ++nodeIndex) {
            Runtime.AddLocalService(GetNameserviceActorId(),
                TActorSetupCmd(CreateNameserverTable(names), TMailboxType::Simple, 0), nodeIndex);
        }
        InitializeStateStorageRuntime(Runtime);
    }

    NKikimrConfig::TStateStorageConfig::TRing& AddGroup(ui32 firstNodeIndex, ui32 ringCount, ui32 nToSelect,
            ui32 ringSize = 1) {
        auto* group = Config.AddRingGroups();
        group->SetNToSelect(nToSelect);
        group->SetRingGroupActorIdOffset((Config.RingGroupsSize() - 1) * 100);
        for (ui32 ringIndex = 0; ringIndex < ringCount; ++ringIndex) {
            auto* ring = group->AddRing();
            for (ui32 nodeIndex = 0; nodeIndex < ringSize; ++nodeIndex) {
                ring->AddNode(Runtime.GetNodeId(firstNodeIndex++));
            }
        }
        return *group;
    }

    void CheckDelete(NKikimrProto::EReplyStatus expectedStatus, ui32 expectedReplies,
            ui32 unavailableGroup = 0, ui32 unavailableSelectedCount = 0) {
        auto info = BuildStateStorageInfo(Config);
        TStateStorageInfo::TSelection selection;
        info->SelectReplicas(TabletId, &selection, unavailableGroup);
        UNIT_ASSERT(unavailableSelectedCount <= selection.Sz);
        THashSet<TActorId> unavailable;
        for (ui32 index = 0; index < unavailableSelectedCount; ++index) {
            unavailable.insert(selection.SelectedReplicas[index]);
        }

        THashSet<TActorId> selected;
        for (ui32 groupIndex = 0; groupIndex < info->RingGroups.size(); ++groupIndex) {
            info->SelectReplicas(TabletId, &selection, groupIndex);
            selected.insert(selection.begin(), selection.end());
        }
        RegisterReplicas(info, unavailable);
        THashSet<TActorId> recipients;
        auto requests = Runtime.AddObserver<TEvStateStorage::TEvReplicaDelete>([&](auto& ev) {
            UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Record.GetTabletID(), TabletId);
            UNIT_ASSERT_C(selected.contains(ev->Recipient), ev->Recipient);
            recipients.insert(ev->Recipient);
        });
        THashSet<TActorId> replies;
        auto responses = Runtime.AddObserver<TEvStateStorage::TEvReplicaInfo>([&](auto& ev) {
            UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Record.GetTabletID(), TabletId);
            UNIT_ASSERT_C(replies.insert(ev->Sender).second, ev->Sender);
        });
        const TActorId proxy = Runtime.Register(CreateStateStorageProxy(info, nullptr, nullptr));
        Delete(proxy, Runtime.AllocateEdgeActor(), expectedStatus);
        UNIT_ASSERT_VALUES_EQUAL(replies.size(), expectedReplies);
        for (const auto& replica : selected) {
            if (!unavailable.contains(replica)) {
                UNIT_ASSERT_C(recipients.contains(replica), replica);
            }
        }
    }

    auto ObserveCookieLessReplies() {
        return Runtime.AddObserver<TEvStateStorage::TEvReplicaInfo>([](auto& ev) {
            UNIT_ASSERT_VALUES_EQUAL(ev->Cookie, 0);
            UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Record.GetCookie(), 0);
            UNIT_ASSERT(!ev->Sender.IsService());
        });
    }

    void CheckDeleteBeforeRejoin() {
        using TConfig = NKikimrConfig::TStateStorageConfig;
        AddGroup(0, 1, 1);
        AddGroup(1, 1, 1).SetPileState(TConfig::SYNCHRONIZED);
        auto info = BuildStateStorageInfo(Config);
        RegisterReplicas(info);
        const TActorId proxy = Runtime.Register(CreateStateStorageProxy(info, nullptr, nullptr));
        const TActorId edge = Runtime.AllocateEdgeActor();
        SeedTablet(proxy, edge);

        // Bridge HOT_STANDBY maps to DISCONNECTED in StateStorage while the replicas stay reachable.
        Config.MutableRingGroups(1)->SetPileState(TConfig::DISCONNECTED);
        ApplyConfig(proxy);
        Delete(proxy, edge, NKikimrProto::OK);

        Config.MutableRingGroups(1)->SetPileState(TConfig::NOT_SYNCHRONIZED);
        ApplyConfig(proxy);
        Config.MutableRingGroups(1)->SetPileState(TConfig::SYNCHRONIZED);
        ApplyConfig(proxy);
        RequestInfo(proxy, edge, NActors::NewEvent<TEvStateStorage::TEvLookup>(TabletId, 0, TEvStateStorage::TProxyOptions::SigSync),
            NKikimrProto::NODATA);
    }

    void CheckDeleteDuringGroupReplacement() {
        AddGroup(0, 3, 3);
        AddGroup(0, 3, 1);
        auto info = BuildStateStorageInfo(Config);
        RegisterReplicas(info);
        const TActorId proxy = Runtime.Register(CreateStateStorageProxy(info, nullptr, nullptr));
        const TActorId edge = Runtime.AllocateEdgeActor();
        SeedTablet(proxy, edge);

        auto checkCopies = [&](bool present) {
            for (ui32 group = 0; group < info->RingGroups.size(); ++group) {
                TStateStorageInfo::TSelection selection;
                info->SelectReplicas(TabletId, &selection, group);
                for (const auto& replica : selection) {
                    Runtime.SendAsync(new IEventHandle(replica, edge, new TEvStateStorage::TEvReplicaDumpRequest()));
                    auto dump = Runtime.GrabEdgeEvent<TEvStateStorage::TEvReplicaDump>(edge, TDuration::Seconds(5));
                    UNIT_ASSERT_C(dump, replica);
                    const auto& record = dump->Get()->Record;
                    UNIT_ASSERT_VALUES_EQUAL_C(record.InfoSize(), present ? 1 : 0, replica);
                    if (present) {
                        UNIT_ASSERT_VALUES_EQUAL(record.GetInfo(0).GetTabletID(), TabletId);
                    }
                }
            }
        };

        Config.MutableRingGroups(0)->SetWriteOnly(true);
        Config.MutableRingGroups()->SwapElements(0, 1);
        ApplyConfig(proxy);
        checkCopies(true);
        Delete(proxy, edge, NKikimrProto::OK);
        checkCopies(false);
    }
};

void CheckDeleteConfigMismatch(bool newerGeneration) {
    constexpr ui64 tabletId = 100;
    constexpr ui64 generation = 7;
    constexpr ui64 guid = 42;
    TTestActorRuntimeBase runtime{1};
    InitializeStateStorageRuntime(runtime);
    const TActorId edge = runtime.AllocateEdgeActor();

    auto info = MakeIntrusive<TStateStorageInfo>();
    info->ClusterStateGeneration = generation;
    info->ClusterStateGuid = guid;
    info->RingGroups.resize(1);
    auto& group = info->RingGroups.front();
    group.State = ERingGroupState::PRIMARY;
    group.NToSelect = 3;
    group.Rings.resize(3);
    for (auto& ring : group.Rings) {
        ring.Replicas.push_back(runtime.AllocateEdgeActor());
    }

    const TActorId proxy = runtime.Register(CreateStateStorageProxy(info, nullptr, nullptr));
    runtime.SendAsync(IEventHandle::Create(proxy, edge, NActors::NewEvent<TEvStateStorage::TEvDelete>(tabletId)));
    auto reply = [&](ui32 index, ui64 replyGeneration, ui64 replyGuid) {
        const TActorId replica = group.Rings[index].Replicas.front();
        auto request = runtime.GrabEdgeEvent<TEvStateStorage::TEvReplicaDelete>(replica);
        UNIT_ASSERT(request);
        runtime.SendAsync(new IEventHandle(request->Sender, replica,
            new TEvStateStorage::TEvReplicaInfo(tabletId, NKikimrProto::OK, replyGeneration, replyGuid),
            0, request->Cookie));
    };

    reply(0, generation, guid);
    if (newerGeneration) {
        reply(1, generation + 1, guid);
    } else {
        reply(1, generation, guid);
        // The two matching replies already form a quorum when the mismatching reply arrives.
        reply(2, generation, guid + 1);
    }
    auto result = runtime.GrabEdgeEvent<TEvStateStorage::TEvDeleteResult>(edge, TDuration::Seconds(1));
    UNIT_ASSERT(result);
    UNIT_ASSERT_VALUES_EQUAL(result->Get()->TabletID, tabletId);
    UNIT_ASSERT_VALUES_EQUAL(result->Get()->Status, NKikimrProto::ERROR);
}

} // namespace

Y_UNIT_TEST_SUITE(TStateStorageProxyDelete) {
    Y_UNIT_TEST(DeleteNeedsMajorityOfEachRingGroup) {
        TDeleteFixture f(6);
        f.AddGroup(0, 3, 3);
        f.AddGroup(3, 3, 3).SetPileState(NKikimrConfig::TStateStorageConfig::SYNCHRONIZED);
        // Four replicas answer, including only one from the second group.
        f.CheckDelete(NKikimrProto::ERROR, 4, 1, 2);
    }

    Y_UNIT_TEST(DeleteSucceedsWithoutMajorityInNotSynchronizedGroup) {
        TDeleteFixture f(6);
        f.AddGroup(0, 3, 3);
        f.AddGroup(3, 3, 3).SetPileState(NKikimrConfig::TStateStorageConfig::NOT_SYNCHRONIZED);
        f.CheckDelete(NKikimrProto::OK, 4, 1, 2);
    }

    Y_UNIT_TEST(DeleteAcceptsCookieLessRepliesFromCoLocatedReplicas) {
        TDeleteFixture f(3);
        f.AddGroup(0, 3, 3);
        f.AddGroup(0, 3, 3);
        auto responses = f.ObserveCookieLessReplies();
        f.CheckDelete(NKikimrProto::OK, 6);
    }

    Y_UNIT_TEST(DeleteSucceedsWithPartialQuorum) {
        TDeleteFixture f(6);
        f.AddGroup(0, 3, 3);
        f.AddGroup(3, 3, 3);
        f.CheckDelete(NKikimrProto::OK, 5, 1, 1);
    }

    Y_UNIT_TEST(DeleteRequiresBothQuorumsOnSharedNodes) {
        TDeleteFixture f(3);
        f.AddGroup(0, 3, 3);
        f.AddGroup(0, 3, 3);
        f.CheckDelete(NKikimrProto::ERROR, 4, 1, 2);
    }

    Y_UNIT_TEST(DeleteQuorumCountsSelectedReplicasOnly) {
        TDeleteFixture f(8);
        f.AddGroup(0, 4, 3, 2);
        // Two selected replicas are unavailable; the five unselected replicas cannot help.
        f.CheckDelete(NKikimrProto::ERROR, 1, 0, 2);
    }

    Y_UNIT_TEST(DeleteTargetsOnlySelectedReplicas) {
        TDeleteFixture f(8);
        f.AddGroup(0, 4, 3, 2);
        f.CheckDelete(NKikimrProto::OK, 3);
    }

    Y_UNIT_TEST(DeleteTargetsSelectedReplicasInWriteOnlyGroup) {
        TDeleteFixture f(16);
        f.AddGroup(0, 4, 3, 2);
        f.AddGroup(8, 4, 3, 2).SetWriteOnly(true);
        f.CheckDelete(NKikimrProto::OK, 6);
    }

    Y_UNIT_TEST(WriteOnlyRepliesDoNotReplacePrimaryQuorum) {
        TDeleteFixture f(16);
        f.AddGroup(0, 4, 3, 2);
        f.AddGroup(8, 4, 3, 2).SetWriteOnly(true);
        f.CheckDelete(NKikimrProto::ERROR, 4, 0, 2);
    }

    Y_UNIT_TEST(DeleteSucceedsWithoutRepliesFromDisconnectedGroup) {
        TDeleteFixture f(2);
        f.AddGroup(0, 1, 1);
        f.AddGroup(1, 1, 1).SetPileState(NKikimrConfig::TStateStorageConfig::DISCONNECTED);
        f.CheckDelete(NKikimrProto::OK, 1, 1, 1);
    }

    Y_UNIT_TEST(DeleteClearsReachableReplicaBeforeRejoin) {
        TDeleteFixture f(2);
        f.CheckDeleteBeforeRejoin();
    }

    Y_UNIT_TEST(DeleteClearsSelectedReplicasDuringGroupReplacement) {
        TDeleteFixture f(3);
        f.CheckDeleteDuringGroupReplacement();
    }

    Y_UNIT_TEST(DeleteFailsOnNewerGeneration) {
        CheckDeleteConfigMismatch(true);
    }

    Y_UNIT_TEST(DeleteFailsOnDifferentGuidAfterQuorum) {
        CheckDeleteConfigMismatch(false);
    }
}

Y_UNIT_TEST_SUITE(TStateStorageMonitoring) {
    Y_UNIT_TEST(InvalidCookiesLeaveReplicaPending) {
        constexpr ui64 TabletId = 100;
        for (bool sendValidReply : {false, true}) {
            TTestActorRuntimeBase runtime{1};
            InitializeStateStorageRuntime(runtime);
            runtime.SetScheduledEventFilter([](TTestActorRuntimeBase&, TAutoPtr<IEventHandle>&,
                                               TDuration, TInstant&) { return false; });
            const auto client = runtime.AllocateEdgeActor();
            const auto replica = runtime.AllocateEdgeActor();
            auto info = MakeIntrusive<TStateStorageInfo>();
            auto& group = info->RingGroups.emplace_back();
            group.State = ERingGroupState::PRIMARY;
            group.NToSelect = 1;
            group.Rings.resize(1);
            group.Rings[0].Replicas.push_back(replica);
            const auto proxy = runtime.Register(CreateStateStorageProxy(info, nullptr, nullptr));
            runtime.RegisterService(MakeStateStorageProxyID(), proxy);
            runtime.Register(CreateStateStorageMonitoringActor(TabletId, client, {}));

            auto lookup = runtime.GrabEdgeEvent<TEvStateStorage::TEvReplicaLookup>(replica);
            UNIT_ASSERT(lookup);
            UNIT_ASSERT_VALUES_EQUAL(lookup->Get()->Record.GetCookie(), 0);
            auto reply = [&](TMaybe<ui64> cookie) {
                auto msg = MakeHolder<TEvStateStorage::TEvReplicaInfo>(TabletId, NKikimrProto::OK, 0, 0);
                if (cookie.Defined()) {
                    msg->Record.SetCookie(*cookie);
                }
                runtime.Send(new IEventHandle(lookup->Sender, replica, msg.Release()));
            };
            reply(ui64{1});
            reply(Max<ui64>());
            reply(Nothing());
            if (sendValidReply) {
                reply(lookup->Get()->Record.GetCookie());
            }

            auto response = runtime.GrabEdgeEvent<NActors::NMon::IEvHttpInfoRes>(client, TDuration::Seconds(11));
            UNIT_ASSERT(response);
            TStringStream html;
            response->Get()->Output(html);
            UNIT_ASSERT_STRING_CONTAINS(html.Str(), sendValidReply ? "Response: complete" : "Response: timeout");
        }
    }
}

// a tablet running when the pile is out has its leader in the ring groups of the other piles only; once the ring group
// of the pile is back in the configuration, the guardian of the tablet, subscribed to the proxy, writes the leader there
// too, so the tablet is found through that ring group after a failover to the pile
Y_UNIT_TEST_SUITE(TStateStorageGuardianRingGroups) {
    Y_UNIT_TEST(LeaderWrittenToRingGroupComingBack) {
        static constexpr ui64 TabletId = 100;
        static constexpr ui32 Generation = 2;

        TTestActorRuntimeBase runtime{1};
        InitializeStateStorageRuntime(runtime);
        const TActorId leader = runtime.AllocateEdgeActor();
        const TActorId tabletLeader = runtime.AllocateEdgeActor();

        // ring group 0 is the one of the primary pile, ring group 1 is the one of the pile being out
        TVector<TActorId> replicas;
        auto makeInfo = [&](ERingGroupState secondState) {
            auto info = MakeIntrusive<TStateStorageInfo>();
            info->RingGroups.resize(2);
            for (ui32 index = 0; index < 2; ++index) {
                auto& group = info->RingGroups[index];
                group.State = index ? secondState : ERingGroupState::PRIMARY;
                group.NToSelect = 1;
                group.Rings.resize(1);
                group.Rings[0].Replicas.push_back(replicas[index]);
            }
            return info;
        };
        for (ui32 index = 0; index < 2; ++index) {
            replicas.push_back(runtime.AllocateEdgeActor());
        }
        const TActorId proxy = runtime.Register(CreateStateStorageProxy(makeInfo(ERingGroupState::DISCONNECTED), nullptr,
            nullptr));
        runtime.RegisterService(MakeStateStorageProxyID(), proxy);

        // the guardian of the running tablet finds its leader in the replica of ring group 0
        runtime.Register(CreateStateStorageTabletGuardian(TabletId, leader, tabletLeader, Generation));
        auto lookup = runtime.GrabEdgeEvent<TEvStateStorage::TEvReplicaLookup>(replicas[0]);
        UNIT_ASSERT(lookup);
        auto reply = MakeHolder<TEvStateStorage::TEvReplicaInfo>(TabletId, leader, tabletLeader, Generation, 0, false, 0,
            0, 0);
        reply->Record.SetCookie(lookup->Get()->Record.GetCookie());
        runtime.Send(new IEventHandle(lookup->Sender, replicas[0], reply.Release()));

        // the pile comes back, and its ring group is part of the configuration again
        runtime.Send(IEventHandle::Create(proxy, TActorId(), NActors::NewEvent<TEvStateStorage::TEvUpdateGroupConfig>(
            makeInfo(ERingGroupState::NOT_SYNCHRONIZED), nullptr, nullptr)));
        lookup = runtime.GrabEdgeEvent<TEvStateStorage::TEvReplicaLookup>(replicas[1]);
        UNIT_ASSERT_C(lookup, "the guardian doesn't watch the replica of the ring group coming back");
        UNIT_ASSERT_VALUES_EQUAL(lookup->Get()->Record.GetTabletID(), TabletId);

        // the replica knows nothing of the tablet, so the guardian writes the leader there
        reply = MakeHolder<TEvStateStorage::TEvReplicaInfo>(TabletId, NKikimrProto::ERROR, 0, 0);
        reply->Record.SetCookie(lookup->Get()->Record.GetCookie());
        runtime.Send(new IEventHandle(lookup->Sender, replicas[1], reply.Release()));
        auto update = runtime.GrabEdgeEvent<TEvStateStorage::TEvReplicaUpdate>(replicas[1]);
        UNIT_ASSERT(update);
        const auto& record = update->Get()->Record;
        UNIT_ASSERT_VALUES_EQUAL(record.GetTabletID(), TabletId);
        UNIT_ASSERT_VALUES_EQUAL(record.GetProposedGeneration(), Generation);
        UNIT_ASSERT_VALUES_EQUAL(ActorIdFromProto(record.GetProposedLeader()), leader);
        UNIT_ASSERT_VALUES_EQUAL(ActorIdFromProto(record.GetProposedLeaderTablet()), tabletLeader);
    }
}

Y_UNIT_TEST_SUITE(TStateStorageFollowerGuardian) {
    Y_UNIT_TEST(RegistrationAcknowledgesUpdatesAndDuplicates) {
        TTestActorRuntimeBase runtime{1};
        InitializeStateStorageRuntime(runtime);

        constexpr ui64 tabletId = 72075186224037888ull;
        const TActorId guardian = runtime.AllocateEdgeActor();
        const TActorId follower = runtime.AllocateEdgeActor();
        const TActorId followerTablet = runtime.AllocateEdgeActor();
        auto info = MakeIntrusive<TStateStorageInfo>();
        const TActorId replica = runtime.Register(CreateStateStorageReplica(info, 0));

        // New registration, duplicate, state update, duplicate of the update.
        for (bool candidate : {true, true, false, false}) {
            runtime.SendAsync(new IEventHandle(replica, guardian,
                new TEvStateStorage::TEvReplicaRegFollower(
                    tabletId, 1, follower, followerTablet, candidate, 0, 0)));
            auto ping = runtime.GrabEdgeEvent<TEvTablet::TEvPing>(guardian);
            UNIT_ASSERT_VALUES_EQUAL(ping->Sender, replica);
            UNIT_ASSERT_VALUES_EQUAL(ping->Get()->Record.GetTabletID(), tabletId);
        }
    }

    Y_UNIT_TEST(FollowerRecoveryClearsMissingReplica) {
        TTestActorRuntimeBase runtime{1};
        InitializeStateStorageRuntime(runtime);
        runtime.SetScheduledEventFilter([](TTestActorRuntimeBase&, TAutoPtr<IEventHandle>&,
                                           TDuration, TInstant&) { return false; });

        constexpr ui64 tabletId = 72075186224037888ull;
        const TActorId follower = runtime.AllocateEdgeActor();
        const TActorId followerTablet = runtime.AllocateEdgeActor();

        auto info = MakeIntrusive<TStateStorageInfo>();
        info->RingGroups.resize(1);
        auto& group = info->RingGroups.front();
        group.State = ERingGroupState::PRIMARY;
        group.NToSelect = 3;
        group.Rings.resize(3);
        TVector<TActorId> replicas;
        for (ui32 index = 0; index < 3; ++index) {
            replicas.push_back(runtime.Register(CreateStateStorageReplica(info, index)));
            group.Rings[index].Replicas.push_back(replicas.back());
        }
        const TActorId proxy = runtime.Register(CreateStateStorageProxy(info, nullptr, nullptr));
        runtime.RegisterService(MakeStateStorageProxyID(), proxy);

        THashSet<TActorId> unavailable{replicas[0]};
        THashMap<TActorId, TActorId> guardians;
        THashMap<TActorId, ui32> attempts;
        THashSet<TActorId> pingedGuardians;
        TActorId tabletGuardian;
        bool demoted = false;

        auto registrations = runtime.AddObserver<TEvStateStorage::TEvReplicaRegFollower>([&](auto& ev) {
            if (ev->Get()->Record.GetTabletID() != tabletId) {
                return;
            }
            guardians[ev->Recipient] = ev->Sender;
            ++attempts[ev->Recipient];
            if (unavailable.contains(ev->Recipient)) {
                runtime.EnableScheduleForActor(ev->Sender);
                runtime.Send(new IEventHandle(ev->Sender, ev->Recipient,
                    new TEvents::TEvUndelivered(TEvStateStorage::TEvReplicaRegFollower::EventType,
                        TEvents::TEvUndelivered::Disconnected), 0, ev->Cookie));
                ev.Reset();
            }
        });
        auto pings = runtime.AddObserver<TEvTablet::TEvPing>([&](auto& ev) {
            if (ev->Get()->Record.GetTabletID() == tabletId) {
                pingedGuardians.insert(ev->Recipient);
            }
        });
        auto demotions = runtime.AddObserver<TEvTablet::TEvDemoted>([&](auto& ev) {
            if (ev->Recipient == follower) {
                UNIT_ASSERT_VALUES_EQUAL(ev->Sender, tabletGuardian);
                UNIT_ASSERT(ev->Get()->ByIsolation);
                demoted = true;
            }
        });

        tabletGuardian = runtime.Register(CreateStateStorageFollowerGuardian(tabletId, 1, follower));
        runtime.WaitFor("registration attempts at all three replicas and two acknowledgements", [&] {
            return guardians.size() == 3 && pingedGuardians.size() == 2;
        }, TDuration::Seconds(10));

        // Keep A unavailable long enough to pass the missing-notification grace
        // period, but recover before its guardian's 15-second downtime limit.
        runtime.SimulateSleep(TDuration::Seconds(4));
        UNIT_ASSERT(attempts[replicas[0]] > 1);
        UNIT_ASSERT(!demoted);
        unavailable.erase(replicas[0]);
        runtime.WaitFor("the recovered replica acknowledged follower registration", [&] {
            return pingedGuardians.contains(guardians.at(replicas[0]));
        }, TDuration::Seconds(1));
        runtime.SimulateSleep(TDuration::MilliSeconds(1));

        // A and C are now available. A failed registration on B must not make
        // the parent count only C and terminate the follower's guardians.
        unavailable.insert(replicas[1]);
        runtime.Send(IEventHandle::Create(tabletGuardian, follower,
            NActors::NewEvent<TEvTablet::TEvFollowerUpdateState>(false, follower, followerTablet)));
        runtime.SimulateSleep(TDuration::Seconds(4));
        UNIT_ASSERT(attempts[replicas[1]] > 1);
        UNIT_ASSERT_C(!demoted, "recovered replica A is still counted as missing");

        // Losing C as well really leaves only A available and must still
        // trigger isolation; recovery must not disable failure detection.
        unavailable.insert(replicas[2]);
        runtime.Send(IEventHandle::Create(tabletGuardian, follower,
            NActors::NewEvent<TEvTablet::TEvFollowerUpdateState>(true, follower, followerTablet)));
        runtime.WaitFor("isolation after losing two replicas", [&] {
            return demoted;
        }, TDuration::Seconds(4));
    }
}



} // namespace NKikimr
