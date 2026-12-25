#include "statestorage_impl.h"
#include "tablet.h"

#include <ydb/core/testlib/basics/appdata.h>
#include <ydb/core/testlib/basics/helpers.h>
#include <ydb/core/testlib/basics/runtime.h>
#include <ydb/library/actors/core/interconnect.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/algorithm.h>
#include <util/string/join.h>

#include <optional>

namespace NKikimr {
namespace {

enum class ERegistrationFailure {
    None,
    Undelivered,
    StaleStep,
    StaleSignature,
    NoData,
    UnexpectedStatus,
};

void CheckGuardianRegistration(ERegistrationFailure failure) {
    TTestBasicRuntime runtime;
    SetupStateStorage(runtime, 0);
    runtime.Initialize(TAppPrepare().Unwrap());

    constexpr ui64 tabletId = 72075186224037888ull;
    constexpr ui32 generation = 3;
    constexpr ui32 step = 5;
    const TActorId edge = runtime.AllocateEdgeActor();
    const TActorId leader = runtime.AllocateEdgeActor();
    const TActorId tabletLeader = runtime.AllocateEdgeActor();
    const TActorId oldGuardian = runtime.AllocateEdgeActor();
    const TActorId followerGuardian = runtime.AllocateEdgeActor();
    const TActorId follower = runtime.AllocateEdgeActor();
    const TActorId followerTablet = runtime.AllocateEdgeActor();

    runtime.Send(IEventHandle::Create(MakeStateStorageProxyID(), edge, NActors::NewEvent<TEvStateStorage::TEvResolveReplicas>(tabletId)));
    auto resolved = runtime.GrabEdgeEvent<TEvStateStorage::TEvResolveReplicasList>(edge);
    const auto replicas = resolved->Get()->GetPlainReplicas();
    UNIT_ASSERT(!replicas.empty());

    THashMap<TActorId, TActorId> replicaServices;
    // Keep both the leader record and the address of the previous guardian.
    for (const TActorId& replica : replicas) {
        runtime.Send(new IEventHandle(replica, edge, new TEvStateStorage::TEvReplicaLookup(tabletId, 1, 0, 0)));
        auto info = runtime.GrabEdgeEvent<TEvStateStorage::TEvReplicaInfo>(edge);
        replicaServices[info->Sender] = replica;
        auto update = MakeHolder<TEvStateStorage::TEvReplicaUpdate>();
        update->Record.SetTabletID(tabletId);
        update->Record.SetCookie(2);
        ActorIdToProto(leader, update->Record.MutableProposedLeader());
        ActorIdToProto(tabletLeader, update->Record.MutableProposedLeaderTablet());
        update->Record.SetProposedGeneration(generation);
        update->Record.SetProposedStep(step);
        update->Record.SetSignature(info->Get()->Record.GetSignature());
        update->Record.SetIsGuardian(true);
        runtime.Send(new IEventHandle(replica, oldGuardian, update.Release()));
        auto updated = runtime.GrabEdgeEvent<TEvStateStorage::TEvReplicaInfo>(oldGuardian);
        UNIT_ASSERT_VALUES_EQUAL(updated->Get()->Record.GetCurrentStep(), step);
    }

    THashMap<TActorId, TActorId> guardians;
    THashMap<TActorId, ui32> attempts;
    THashSet<TActorId> snapshots;
    THashSet<TActorId> notified;
    TActorId tabletGuardian;
    bool injected = false;
    bool followerListRefreshed = false;

    auto lookups = runtime.AddObserver<TEvStateStorage::TEvReplicaLookup>([&](auto& ev) {
        if (ev->Get()->Record.GetTabletID() == tabletId) {
            guardians[ev->Recipient] = ev->Sender;
        }
    });
    auto infos = runtime.AddObserver<TEvStateStorage::TEvReplicaInfo>([&](auto& ev) {
        auto& record = ev->Get()->Record;
        if (record.GetTabletID() != tabletId) {
            return;
        }
        const auto service = replicaServices.find(ev->Sender);
        const auto it = service == replicaServices.end() ? guardians.end() : guardians.find(service->second);
        if (it != guardians.end() && ev->Recipient == it->second) {
            // Return an old lookup snapshot while the real replica already has
            // a newer step or signature. Its registration check stays unchanged.
            if (!injected && service->second == replicas.front() && record.GetCookie() == 1) {
                if (failure == ERegistrationFailure::NoData) {
                    record.SetStatus(NKikimrProto::NODATA);
                    injected = true;
                } else if (failure == ERegistrationFailure::StaleStep) {
                    record.SetCurrentStep(step - 1);
                    injected = true;
                } else if (failure == ERegistrationFailure::StaleSignature) {
                    record.SetSignature(record.GetSignature() ^ 1);
                    injected = true;
                }
            }
            if (failure == ERegistrationFailure::UnexpectedStatus && !injected
                    && service->second == replicas.front() && record.GetCookie() == 2) {
                // The registration reached the replica, but its reply cannot confirm it.
                record.SetStatus(NKikimrProto::RACE);
                runtime.EnableScheduleForActor(ev->Recipient);
                injected = true;
            }
            if (record.FollowerInfoSize()) {
                UNIT_ASSERT_VALUES_EQUAL(ActorIdFromProto(record.GetFollowerInfo(0).GetFollower()), follower);
                notified.insert(service->second);
            }
        }
        if (ev->Recipient == tabletGuardian) {
            snapshots.insert(ev->Sender);
        }
    });
    auto updates = runtime.AddObserver<TEvStateStorage::TEvReplicaUpdate>([&](auto& ev) {
        const auto& record = ev->Get()->Record;
        if (!record.GetIsGuardian() || record.GetTabletID() != tabletId) {
            return;
        }
        const ui32 attempt = ++attempts[ev->Recipient];
        ui32 expectedStep = step;
        if (ev->Recipient == replicas.front() && attempt == 1) {
            if (failure == ERegistrationFailure::StaleStep) {
                expectedStep = step - 1;
            } else if (failure == ERegistrationFailure::NoData) {
                expectedStep = 0;
            }
        }
        UNIT_ASSERT_VALUES_EQUAL(record.GetProposedStep(), expectedStep);
        if (failure == ERegistrationFailure::Undelivered && !injected && ev->Recipient == replicas.front()) {
            injected = true;
            runtime.EnableScheduleForActor(ev->Sender);
            runtime.SendAsync(IEventHandle::ForwardOnNondelivery(TAutoPtr<IEventHandle>(ev.Release()),
                TEvents::TEvUndelivered::Disconnected));
        }
    });
    auto refreshes = runtime.AddObserver<TEvTablet::TEvFollowerListRefresh>([&](auto& ev) {
        if (ev->Recipient == leader && Find(ev->Get()->FollowerList, follower) != ev->Get()->FollowerList.end()) {
            followerListRefreshed = true;
        }
    });

    tabletGuardian = runtime.Register(CreateStateStorageTabletGuardian(tabletId, leader, tabletLeader, generation));
    runtime.WaitFor("the guardian received the replica snapshots", [&] {
        return snapshots.size() == replicas.size();
    }, TDuration::Seconds(10));
    if (failure != ERegistrationFailure::None) {
        UNIT_ASSERT(injected);
        UNIT_ASSERT_C(attempts[replicas.front()] >= 2, "the failed registration was not retried");
    }

    for (const TActorId& replica : replicas) {
        runtime.Send(new IEventHandle(replica, followerGuardian,
            new TEvStateStorage::TEvReplicaRegFollower(tabletId, 1, follower, followerTablet, false, 0, 0)));
    }
    runtime.WaitFor("every replica notified the new guardian and the leader learned about the follower", [&] {
        return notified.size() == replicas.size() && followerListRefreshed;
    }, TDuration::Seconds(10));
}

enum class EGracePeriodScenario {
    ContinuousFailure,
    Recovery,
    DisconnectDuringRetry,
    DisconnectFromFirstAttempt,
    ReplaceMissingChild,
};

void CheckGuardianGracePeriod(EGracePeriodScenario scenario) {
    TTestBasicRuntime runtime;
    SetupStateStorage(runtime, 0);
    runtime.Initialize(TAppPrepare().Unwrap());

    constexpr ui64 tabletId = 72075186224037888ull;
    const TActorId edge = runtime.AllocateEdgeActor();
    const TActorId follower = runtime.AllocateEdgeActor();
    const TActorId followerTablet = runtime.AllocateEdgeActor();
    runtime.Send(IEventHandle::Create(MakeStateStorageProxyID(), edge, NActors::NewEvent<TEvStateStorage::TEvResolveReplicas>(tabletId)));
    auto resolved = runtime.GrabEdgeEvent<TEvStateStorage::TEvResolveReplicasList>(edge);
    const auto replicas = resolved->Get()->GetPlainReplicas();
    UNIT_ASSERT_VALUES_EQUAL(replicas.size(), 3);
    TVector<TActorId> unavailableReplicas{replicas[0]};
    if (scenario == EGracePeriodScenario::ReplaceMissingChild) {
        runtime.EnableScheduleForActor(MakeStateStorageProxyID());
    } else {
        unavailableReplicas.push_back(replicas[1]);
    }

    THashMap<TActorId, TActorId> children;
    THashMap<TActorId, ui32> failures;
    THashSet<TActorId> pingedChildren;
    TActorId guardian;
    bool unavailable = true;
    std::optional<TMonotonic> demotedAt;
    auto registrations = runtime.AddObserver<TEvStateStorage::TEvReplicaRegFollower>([&](auto& ev) {
        if (ev->Get()->Record.GetTabletID() != tabletId) {
            return;
        }
        children[ev->Recipient] = ev->Sender;
        if (unavailable && Find(unavailableReplicas, ev->Recipient) != unavailableReplicas.end()) {
            const ui32 attempt = ++failures[ev->Recipient];
            // The child's 250 ms retry wakeup is dropped unless scheduling is enabled.
            runtime.EnableScheduleForActor(ev->Sender);
            const bool disconnected = scenario == EGracePeriodScenario::DisconnectFromFirstAttempt
                || scenario == EGracePeriodScenario::ReplaceMissingChild
                || (scenario == EGracePeriodScenario::DisconnectDuringRetry
                    && ev->Recipient == unavailableReplicas.back() && attempt > 1);
            if (disconnected) {
                // Interconnect reports the disconnect before the undelivered request.
                const ui32 nodeId = ev->Recipient.NodeId();
                runtime.SendAsync(IEventHandle::Create(ev->Sender, TActorId(),
                    NActors::NewEvent<TEvInterconnect::TEvNodeDisconnected>(nodeId), 0, ev->Cookie));
            }
            runtime.SendAsync(IEventHandle::ForwardOnNondelivery(TAutoPtr<IEventHandle>(ev.Release()),
                disconnected ? TEvents::TEvUndelivered::Disconnected : TEvents::TEvUndelivered::ReasonActorUnknown));
        }
    });
    auto pings = runtime.AddObserver<TEvTablet::TEvPing>([&](auto& ev) {
        if (ev->Get()->Record.GetTabletID() == tabletId) {
            pingedChildren.insert(ev->Recipient);
        }
    });
    auto demotions = runtime.AddObserver<TEvTablet::TEvDemoted>([&](auto& ev) {
        if (ev->Recipient == follower && !demotedAt) {
            UNIT_ASSERT_VALUES_EQUAL(ev->Sender, guardian);
            UNIT_ASSERT(ev->Get()->ByIsolation);
            demotedAt = runtime.GetCurrentMonotonicTime();
        }
    });

    TMonotonic outageFrom = runtime.GetCurrentMonotonicTime();
    guardian = runtime.Register(CreateStateStorageFollowerGuardian(tabletId, 1, follower));
    runtime.WaitFor("the guardian attempted registration at every replica", [&] {
        return children.size() == replicas.size();
    }, TDuration::Seconds(1));

    auto checkRetries = [&] {
        for (const TActorId& replica : unavailableReplicas) {
            UNIT_ASSERT_GT_C(failures[replica], 1u, "Missing retries for replica " << replica);
        }
    };
    if (scenario == EGracePeriodScenario::ReplaceMissingChild) {
        for (ui32 replacement = 0; replacement < 2; ++replacement) {
            const TActorId retired = children.at(replicas[0]);
            runtime.WaitFor("a replacement child for the disconnected replica", [&] {
                return children.at(replicas[0]) != retired;
            }, TDuration::Seconds(17));
            UNIT_ASSERT_C(!demotedAt, "one disconnected replica caused isolation");
        }
        checkRetries();

        // The replacement can register without clearing a missing report from its predecessor.
        unavailableReplicas.front() = replicas[1];
        runtime.Send(IEventHandle::Create(guardian, follower,
            NActors::NewEvent<TEvTablet::TEvFollowerUpdateState>(false, follower, followerTablet)));
        runtime.WaitFor("the replacement child to register", [&] {
            return pingedChildren.contains(children.at(replicas[0]));
        }, TDuration::Seconds(1));
        runtime.SimulateSleep(TDuration::Seconds(4));
        checkRetries();
        UNIT_ASSERT_C(!demotedAt, "the replaced child left its replica marked missing");
        return;
    }

    if (scenario == EGracePeriodScenario::Recovery) {
        runtime.SimulateSleep(TDuration::Seconds(1));
        UNIT_ASSERT_C(!demotedAt, "the first transient outage caused isolation");
        checkRetries();
        unavailable = false;
        runtime.WaitFor("both recovered replicas acknowledged registration", [&] {
            return AllOf(unavailableReplicas, [&](const TActorId& replica) {
                return pingedChildren.contains(children.at(replica));
            });
        }, TDuration::Seconds(1));

        // Age the first outage's timestamp before failing the same replicas again.
        runtime.SimulateSleep(TDuration::Seconds(10));
        unavailable = true;
        failures.clear();
        outageFrom = runtime.GetCurrentMonotonicTime();
        // Changing the initial candidate state makes every child register again.
        runtime.Send(IEventHandle::Create(guardian, follower,
            NActors::NewEvent<TEvTablet::TEvFollowerUpdateState>(false, follower, followerTablet)));
    }

    // Losing two of the three replicas causes observable isolation only after grace.
    runtime.SimulateSleep(TDuration::Seconds(2));
    UNIT_ASSERT_C(!demotedAt, "replica failures caused isolation before the grace period ended");
    checkRetries();
    runtime.WaitFor("isolation after continuous replica failures", [&] {
        return demotedAt.has_value();
    }, TDuration::Seconds(2));
    const auto isolationDelay = *demotedAt - outageFrom;
    UNIT_ASSERT_GE_C(isolationDelay, TDuration::Seconds(3), "isolated after " << isolationDelay);
}

} // anonymous namespace

Y_UNIT_TEST_SUITE(TStateStorageGuardian) {
    Y_UNIT_TEST(GuardianRegistersOverMatchingRecord) {
        CheckGuardianRegistration(ERegistrationFailure::None);
    }

    Y_UNIT_TEST(GuardianRetriesUndeliveredRegistration) {
        CheckGuardianRegistration(ERegistrationFailure::Undelivered);
    }

    Y_UNIT_TEST(GuardianRegistersAfterNoDataLookup) {
        CheckGuardianRegistration(ERegistrationFailure::NoData);
    }

    Y_UNIT_TEST(GuardianRetriesRegistrationAfterUnexpectedStatus) {
        CheckGuardianRegistration(ERegistrationFailure::UnexpectedStatus);
    }

    Y_UNIT_TEST(GuardianRetriesRegistrationWithStaleStep) {
        CheckGuardianRegistration(ERegistrationFailure::StaleStep);
    }

    Y_UNIT_TEST(GuardianRetriesRegistrationWithStaleSignature) {
        CheckGuardianRegistration(ERegistrationFailure::StaleSignature);
    }

    // The guardian has registered at the replicas. A follower registers at the first replica, the guardian resolves
    // the same replicas again and keeps its children, then another follower registers at the second replica. The
    // follower list for the leader must keep the first follower.
    Y_UNIT_TEST(ResolveKeepsFollowersOfKeptChildren) {
        TTestBasicRuntime runtime;
        SetupStateStorage(runtime, 0);
        runtime.Initialize(TAppPrepare().Unwrap());

        constexpr ui64 tabletId = 72075186224037888ull;
        const TActorId edge = runtime.AllocateEdgeActor();
        const TActorId leader = runtime.AllocateEdgeActor();
        const TActorId tabletLeader = runtime.AllocateEdgeActor();

        runtime.Send(IEventHandle::Create(MakeStateStorageProxyID(), edge, NActors::NewEvent<TEvStateStorage::TEvResolveReplicas>(tabletId)));
        auto resolved = runtime.GrabEdgeEvent<TEvStateStorage::TEvResolveReplicasList>(edge);
        const auto replicas = resolved->Get()->GetPlainReplicas();
        UNIT_ASSERT_GE(replicas.size(), 2u);

        THashSet<TActorId> registeredAt;
        auto updates = runtime.AddObserver<TEvStateStorage::TEvReplicaUpdate>([&](auto& ev) {
            if (ev->Get()->Record.GetIsGuardian() && ev->Get()->Record.GetTabletID() == tabletId) {
                registeredAt.insert(ev->Recipient);
            }
        });
        TVector<TActorId> followerList; // the latest list the leader got
        auto refreshes = runtime.AddObserver<TEvTablet::TEvFollowerListRefresh>([&](auto& ev) {
            if (ev->Recipient == leader) {
                followerList = ev->Get()->FollowerList;
            }
        });
        const TActorId guardian = runtime.Register(CreateStateStorageTabletGuardian(tabletId, leader, tabletLeader, 1));
        runtime.WaitFor("the guardian registered at every replica", [&] {
            return registeredAt.size() == replicas.size();
        }, TDuration::Seconds(10));
        runtime.SimulateSleep(TDuration::MilliSeconds(100));

        auto registerFollower = [&](const TActorId& replica) {
            const TActorId follower = runtime.AllocateEdgeActor();
            runtime.Send(new IEventHandle(replica, runtime.AllocateEdgeActor(), new TEvStateStorage::TEvReplicaRegFollower(
                tabletId, 1, follower, runtime.AllocateEdgeActor(), false, 0, 0)));
            runtime.SimulateSleep(TDuration::MilliSeconds(100));
            return follower;
        };
        const TActorId x = registerFollower(replicas[0]);
        UNIT_ASSERT_C(Find(followerList, x) != followerList.end(), JoinSeq(", ", followerList));

        // the same replicas, so the guardian keeps its children
        runtime.Send(new IEventHandle(guardian, MakeStateStorageProxyID(), resolved->Release().Release()), 0, true);
        runtime.SimulateSleep(TDuration::MilliSeconds(10));

        const TActorId y = registerFollower(replicas[1]);
        UNIT_ASSERT_C(Find(followerList, y) != followerList.end(), JoinSeq(", ", followerList));
        UNIT_ASSERT_C(Find(followerList, x) != followerList.end(),
            "the follower of the kept child is lost: " << JoinSeq(", ", followerList));
    }

    // The guardian has registered at the replicas, and a follower registers at the first replica only. The guardian
    // resolves the replicas again without the first one, so the child that reported the follower goes away. The
    // leader must get the list without that follower at once.
    Y_UNIT_TEST(ResolveDropsFollowersOfRemovedChildren) {
        TTestBasicRuntime runtime;
        SetupStateStorage(runtime, 0);
        runtime.Initialize(TAppPrepare().Unwrap());

        constexpr ui64 tabletId = 72075186224037888ull;
        const TActorId edge = runtime.AllocateEdgeActor();
        const TActorId leader = runtime.AllocateEdgeActor();
        const TActorId tabletLeader = runtime.AllocateEdgeActor();

        runtime.Send(IEventHandle::Create(MakeStateStorageProxyID(), edge, NActors::NewEvent<TEvStateStorage::TEvResolveReplicas>(tabletId)));
        auto resolved = runtime.GrabEdgeEvent<TEvStateStorage::TEvResolveReplicasList>(edge);
        const auto replicas = resolved->Get()->GetPlainReplicas();
        UNIT_ASSERT_GE(replicas.size(), 2u);
        UNIT_ASSERT_VALUES_EQUAL(resolved->Get()->ReplicaGroups.size(), 1);

        THashSet<TActorId> registeredAt;
        auto updates = runtime.AddObserver<TEvStateStorage::TEvReplicaUpdate>([&](auto& ev) {
            if (ev->Get()->Record.GetIsGuardian() && ev->Get()->Record.GetTabletID() == tabletId) {
                registeredAt.insert(ev->Recipient);
            }
        });
        TVector<TActorId> followerList; // the latest list the leader got
        ui32 refreshes = 0;
        auto refreshObserver = runtime.AddObserver<TEvTablet::TEvFollowerListRefresh>([&](auto& ev) {
            if (ev->Recipient == leader) {
                followerList = ev->Get()->FollowerList;
                ++refreshes;
            }
        });
        const TActorId guardian = runtime.Register(CreateStateStorageTabletGuardian(tabletId, leader, tabletLeader, 1));
        runtime.WaitFor("the guardian registered at every replica", [&] {
            return registeredAt.size() == replicas.size();
        }, TDuration::Seconds(10));
        runtime.SimulateSleep(TDuration::MilliSeconds(100));

        const TActorId follower = runtime.AllocateEdgeActor();
        runtime.Send(new IEventHandle(replicas[0], runtime.AllocateEdgeActor(), new TEvStateStorage::TEvReplicaRegFollower(
            tabletId, 1, follower, runtime.AllocateEdgeActor(), false, 0, 0)));
        runtime.SimulateSleep(TDuration::MilliSeconds(100));
        UNIT_ASSERT_C(Find(followerList, follower) != followerList.end(), JoinSeq(", ", followerList));

        // the same replicas but the first one, so its child goes away along with the follower it reported
        auto withoutFirst = resolved->Release();
        auto& groupReplicas = withoutFirst->ReplicaGroups[0].Replicas;
        groupReplicas.erase(groupReplicas.begin());
        const ui32 refreshesBefore = refreshes;
        runtime.Send(new IEventHandle(guardian, MakeStateStorageProxyID(), withoutFirst.Release()), 0, true);
        runtime.WaitFor("the leader gets the list again", [&] { return refreshes > refreshesBefore; },
            TDuration::Seconds(1));

        UNIT_ASSERT_C(refreshes > refreshesBefore, "the leader didn't get the list again");
        UNIT_ASSERT_C(followerList.empty(), "the follower of the removed child is kept: " << JoinSeq(", ", followerList));
    }

    Y_UNIT_TEST(MissingReplicaReportedAfterGracePeriod) {
        CheckGuardianGracePeriod(EGracePeriodScenario::ContinuousFailure);
    }

    Y_UNIT_TEST(GracePeriodStartsAgainAfterRecovery) {
        CheckGuardianGracePeriod(EGracePeriodScenario::Recovery);
    }

    Y_UNIT_TEST(DisconnectDuringRetryKeepsMissingReplicaGracePeriod) {
        CheckGuardianGracePeriod(EGracePeriodScenario::DisconnectDuringRetry);
    }

    Y_UNIT_TEST(DisconnectOnFirstAttemptStartsMissingReplicaGracePeriod) {
        CheckGuardianGracePeriod(EGracePeriodScenario::DisconnectFromFirstAttempt);
    }

    Y_UNIT_TEST(LongDisconnectReplacesChildWithoutLeavingReplicaMissing) {
        CheckGuardianGracePeriod(EGracePeriodScenario::ReplaceMissingChild);
    }
}

} // NKikimr
