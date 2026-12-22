#include <ydb/core/persqueue/public/write_sessions_quoter/quoter.h>

#include <ydb/core/base/appdata.h>
#include <ydb/core/persqueue/events/internal.h>
#include <ydb/core/testlib/actors/test_runtime.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr::NPQ {
namespace {

using namespace NActors;
using TEvQuoter = TEvWriteSessionsQuoter;

struct TBucketKey {
    TString Topic = "/Root/topic";
    ui32 Partition = 0;
    ui32 Generation = 1;
    TString Database = "/Root";
};

class TWriteSessionsQuoterTest : public NUnitTest::TBaseFixture {
public:
    void SetUp(NUnitTest::TTestContext&) override;

protected:
    void Notify(const TBucketKey& key = {});
    void Remove(const TBucketKey& key = {});
    TActorId Acquire(const TBucketKey& key = {});
    void AcquireFrom(const TActorId& actor, const TBucketKey& key = {});
    void Cancel(const TActorId& actor);
    void ExpectReplies(const TActorId& actor, size_t count, ui32 eventType = TEvQuoter::TEvQuotaAcquired::EventType);
    void ExpectDeclined(const TActorId& actor);
    void AdvanceTime(TDuration duration = TDuration::Seconds(1));
    size_t CountWakeups(TDuration duration = TDuration::Seconds(1));
    void CheckIndependentBucket(const TBucketKey& other);
    void CheckDisablingQuoting(ui64 rps);

    TTestActorRuntime Runtime;
    TActorId Quoter;
};

void TWriteSessionsQuoterTest::SetUp(NUnitTest::TTestContext&) {
    TTestActorRuntime::TEgg egg;
    egg.App0 = new TAppData(0, 0, 0, 0, {}, nullptr, nullptr, nullptr, nullptr);
    egg.App0->FeatureFlags.SetEnableTopicWriteSessionsInitQuoting(true);
    egg.App0->PQConfig.SetWriteSessionsInitRps(1);
    Runtime.Initialize(std::move(egg));
    Quoter = Runtime.Register(CreateWriteSessionsQuoter());
    Runtime.EnableScheduleForActor(Quoter);
    Runtime.RegisterService(MakeWriteSessionsQuoterId(), Quoter);
    TDispatchOptions options;
    options.FinalEvents.emplace_back([this](IEventHandle& event) {
        return event.GetRecipientRewrite() == Quoter && event.GetTypeRewrite() == TEvents::TSystem::Bootstrap;
    });
    UNIT_ASSERT(Runtime.DispatchEvents(options, TDuration::Seconds(1)));
}

void TWriteSessionsQuoterTest::Notify(const TBucketKey& key) {
    const auto edge = Runtime.AllocateEdgeActor();
    Runtime.Send(IEventHandle::Create(MakeWriteSessionsQuoterId(), edge,
        NActors::NewEvent<TEvQuoter::TEvNotify>(key.Database, key.Topic, key.Partition, key.Generation)));
    TDispatchOptions options;
    options.FinalEvents.emplace_back([edge](IEventHandle& event) {
        return event.Sender == edge && event.GetTypeRewrite() == TEvQuoter::TEvNotify::EventType;
    });
    UNIT_ASSERT(Runtime.DispatchEvents(options, TDuration::Seconds(1)));
    ExpectReplies(edge, 0);
}

void TWriteSessionsQuoterTest::Remove(const TBucketKey& key) {
    Runtime.Send(IEventHandle::Create(Quoter, Runtime.AllocateEdgeActor(),
        NActors::NewEvent<TEvQuoter::TEvRemove>(key.Database, key.Topic, key.Partition, key.Generation)));
}

TActorId TWriteSessionsQuoterTest::Acquire(const TBucketKey& key) {
    const auto edge = Runtime.AllocateEdgeActor();
    AcquireFrom(edge, key);
    return edge;
}

void TWriteSessionsQuoterTest::AcquireFrom(const TActorId& actor, const TBucketKey& key) {
    // Deliver synchronously so negative assertions do not advance virtual time.
    Runtime.Send(IEventHandle::Create(Quoter, actor,
        NActors::NewEvent<TEvQuoter::TEvAcquireQuota>(key.Database, key.Topic, key.Partition, key.Generation)));
}

void TWriteSessionsQuoterTest::Cancel(const TActorId& actor) {
    Runtime.Send(IEventHandle::Create(Quoter, actor, NActors::NewEvent<TEvQuoter::TEvCancel>()));
}

void TWriteSessionsQuoterTest::ExpectReplies(const TActorId& actor, size_t count, ui32 eventType) {
    auto events = Runtime.CaptureMailboxEvents(actor.Hint(), actor.NodeId());
    UNIT_ASSERT_VALUES_EQUAL(events.size(), count);
    for (const auto& event : events) {
        UNIT_ASSERT_VALUES_EQUAL(event->GetTypeRewrite(), eventType);
        UNIT_ASSERT_VALUES_EQUAL(event->Sender, Quoter);
        UNIT_ASSERT_VALUES_EQUAL(event->Recipient, actor);
    }
}

void TWriteSessionsQuoterTest::ExpectDeclined(const TActorId& actor) {
    ExpectReplies(actor, 1, TEvQuoter::TEvQuotaDeclined::EventType);
}

void TWriteSessionsQuoterTest::AdvanceTime(TDuration duration) {
    Runtime.SimulateSleep(duration);
}

size_t TWriteSessionsQuoterTest::CountWakeups(TDuration duration) {
    size_t count = 0;
    auto observer = Runtime.AddObserver<TEvents::TEvWakeup>([&](TEvents::TEvWakeup::TPtr& ev) {
        if (ev->GetRecipientRewrite() == Quoter) {
            ++count;
        }
    });
    AdvanceTime(duration);
    return count;
}

void TWriteSessionsQuoterTest::CheckIndependentBucket(const TBucketKey& other) {
    Notify();
    ExpectReplies(Acquire(), 1);
    const auto pending = Acquire();
    ExpectReplies(pending, 0);

    Notify(other);
    ExpectReplies(Acquire(other), 1);
    ExpectReplies(Acquire(other), 0);
    ExpectReplies(pending, 0);
}

void TWriteSessionsQuoterTest::CheckDisablingQuoting(ui64 rps) {
    Runtime.GetAppData().PQConfig.SetWriteSessionsInitRps(rps);
    const TBucketKey other{"/Root/other", 0, 1};
    Notify();
    Notify(other);
    for (ui64 i = 0; i < rps; ++i) {
        ExpectReplies(Acquire(), 1);
        ExpectReplies(Acquire(other), 1);
    }
    const auto first = Acquire();
    const auto second = Acquire();
    const auto otherPending = Acquire(other);
    ExpectReplies(first, 0);
    ExpectReplies(second, 0);
    ExpectReplies(otherPending, 0);

    Runtime.GetAppData().FeatureFlags.SetEnableTopicWriteSessionsInitQuoting(false);
    UNIT_ASSERT_VALUES_EQUAL(CountWakeups(TDuration::MilliSeconds(100)), 1);
    auto replies = Runtime.CaptureMailboxEvents(first.Hint(), first.NodeId());
    UNIT_ASSERT_VALUES_EQUAL(replies.size(), 1);
    UNIT_ASSERT_VALUES_EQUAL(replies.front()->GetTypeRewrite(), TEvQuoter::TEvQuotaAcquired::EventType);
    UNIT_ASSERT_VALUES_EQUAL(replies.front()->Get<TEvQuoter::TEvQuotaAcquired>()->QuotaWaitTime,
        TDuration::MilliSeconds(100));
    ExpectReplies(second, 1);
    ExpectReplies(otherPending, 1);
    UNIT_ASSERT_VALUES_EQUAL(CountWakeups(), 0);

    // Late cancellation and bucket removal must not reply to released waiters again.
    Cancel(first);
    Remove();
    Remove(other);
    ExpectReplies(first, 0);
    ExpectReplies(second, 0);
    ExpectReplies(otherPending, 0);
}

Y_UNIT_TEST_SUITE(TWriteSessionsQuoterTests) {

Y_UNIT_TEST_F(DisablingQuotingReleasesWaitersWithZeroQuota, TWriteSessionsQuoterTest) {
    CheckDisablingQuoting(0);
}

Y_UNIT_TEST_F(DisablingQuotingReleasesWaitersWithExhaustedQuota, TWriteSessionsQuoterTest) {
    CheckDisablingQuoting(1);
}

Y_UNIT_TEST_F(ReenablingQuotingLimitsRequestsAndAllowsReusingReleasedWaiter, TWriteSessionsQuoterTest) {
    Runtime.GetAppData().PQConfig.SetWriteSessionsInitRps(0);
    Notify();
    const auto waiter = Runtime.AllocateEdgeActor();
    for (size_t i = 0; i < 2; ++i) {
        Runtime.GetAppData().FeatureFlags.SetEnableTopicWriteSessionsInitQuoting(true);
        AcquireFrom(waiter);
        AdvanceTime();
        ExpectReplies(waiter, 0);
        Runtime.GetAppData().FeatureFlags.SetEnableTopicWriteSessionsInitQuoting(false);
        AdvanceTime(TDuration::MilliSeconds(100));
        ExpectReplies(waiter, 1);
        UNIT_ASSERT_VALUES_EQUAL(CountWakeups(), 0);
    }
}

Y_UNIT_TEST_F(RegistersBucketViaLocalServiceWithoutReply, TWriteSessionsQuoterTest) {
    Notify();
    ExpectReplies(Acquire(), 1);
}

Y_UNIT_TEST_F(IdleBucketsDoNotWakeUpWithQuotingEnabledOrDisabled, TWriteSessionsQuoterTest) {
    UNIT_ASSERT_VALUES_EQUAL(CountWakeups(), 0);
    for (bool enabled : {false, true}) {
        Runtime.GetAppData().FeatureFlags.SetEnableTopicWriteSessionsInitQuoting(enabled);
        for (ui32 partition = 0; partition < 10; ++partition) {
            Notify({.Partition = partition});
        }
        UNIT_ASSERT_VALUES_EQUAL(CountWakeups(), 0);
    }
}

Y_UNIT_TEST_F(AcquireRefillsQuotaAfterIdleWithoutWakeups, TWriteSessionsQuoterTest) {
    Runtime.GetAppData().PQConfig.SetWriteSessionsInitRps(2);
    Notify();
    ExpectReplies(Acquire(), 1);
    ExpectReplies(Acquire(), 1);
    UNIT_ASSERT_VALUES_EQUAL(CountWakeups(TDuration::MilliSeconds(500)), 0);
    ExpectReplies(Acquire(), 1);
    UNIT_ASSERT_VALUES_EQUAL(CountWakeups(TDuration::Seconds(10)), 0);
    ExpectReplies(Acquire(), 1);
    ExpectReplies(Acquire(), 1);
    ExpectReplies(Acquire(), 0);
}

Y_UNIT_TEST_F(WakeupsStopAfterDrainingAndRestartForNewWaiters, TWriteSessionsQuoterTest) {
    Notify();
    ExpectReplies(Acquire(), 1);
    const auto first = Acquire();
    UNIT_ASSERT(CountWakeups() > 0);
    ExpectReplies(first, 1);
    UNIT_ASSERT_VALUES_EQUAL(CountWakeups(), 0);

    ExpectReplies(Acquire(), 1);
    const auto second = Acquire();
    UNIT_ASSERT(CountWakeups() > 0);
    ExpectReplies(second, 1);
    UNIT_ASSERT_VALUES_EQUAL(CountWakeups(), 0);
}

Y_UNIT_TEST_F(WakeupsStopAfterCancelOrRemove, TWriteSessionsQuoterTest) {
    for (bool remove : {false, true}) {
        Notify();
        ExpectReplies(Acquire(), 1);
        const auto pending = Acquire();
        if (remove) {
            Remove();
            ExpectDeclined(pending);
        } else {
            Cancel(pending);
        }
        // The outstanding wakeup may fire once, but must not schedule another.
        UNIT_ASSERT_VALUES_EQUAL(CountWakeups(), 1);
        UNIT_ASSERT_VALUES_EQUAL(CountWakeups(), 0);
        ExpectReplies(pending, 0);
    }
}

Y_UNIT_TEST_F(RequeueBeforeOutstandingWakeupDoesNotDuplicateTimer, TWriteSessionsQuoterTest) {
    Notify();
    ExpectReplies(Acquire(), 1);
    const auto cancelled = Acquire();
    Cancel(cancelled);
    const auto pending = Acquire();
    UNIT_ASSERT_VALUES_EQUAL(CountWakeups(TDuration::MilliSeconds(100)), 1);
    ExpectReplies(pending, 0);
    AdvanceTime();
    ExpectReplies(pending, 1);
    ExpectReplies(cancelled, 0);
    UNIT_ASSERT_VALUES_EQUAL(CountWakeups(), 0);
}

Y_UNIT_TEST_F(AcquireRefillsPendingBeforeServingNewRequest, TWriteSessionsQuoterTest) {
    Runtime.GetAppData().PQConfig.SetWriteSessionsInitRps(20);
    Notify();
    for (size_t i = 0; i < 20; ++i) {
        ExpectReplies(Acquire(), 1);
    }
    const auto pending = Acquire();
    Runtime.AdvanceCurrentTime(TDuration::MilliSeconds(50));
    const auto next = Acquire();
    ExpectReplies(pending, 1);
    ExpectReplies(next, 0);
    AdvanceTime();
    ExpectReplies(next, 1);
}

Y_UNIT_TEST_F(LimitsInitialBurst, TWriteSessionsQuoterTest) {
    Runtime.GetAppData().PQConfig.SetWriteSessionsInitRps(2);
    Notify();
    ExpectReplies(Acquire(), 1);
    ExpectReplies(Acquire(), 1);
    ExpectReplies(Acquire(), 0);
}

Y_UNIT_TEST_F(TopicsHaveIndependentQuota, TWriteSessionsQuoterTest) {
    CheckIndependentBucket({"/Root/other", 0, 1});
}

Y_UNIT_TEST_F(DatabasesHaveIndependentQuota, TWriteSessionsQuoterTest) {
    CheckIndependentBucket({.Database = "/Other"});
}

Y_UNIT_TEST_F(RemovingDatabasePreservesOtherDatabaseBucketAndWaiters, TWriteSessionsQuoterTest) {
    const TBucketKey other{.Database = "/Other"};
    Notify();
    ExpectDeclined(Acquire(other));
    Notify(other);
    ExpectReplies(Acquire(), 1);
    ExpectReplies(Acquire(other), 1);
    const auto firstWaiter = Acquire();
    const auto otherWaiter = Acquire(other);

    Remove();
    ExpectDeclined(firstWaiter);
    ExpectDeclined(Acquire());
    ExpectReplies(otherWaiter, 0);
    const auto nextWaiter = Acquire(other);
    ExpectReplies(nextWaiter, 0);

    AdvanceTime();
    ExpectReplies(otherWaiter, 1);
    ExpectReplies(nextWaiter, 0);
    AdvanceTime();
    ExpectReplies(nextWaiter, 1);
}

Y_UNIT_TEST_F(PartitionsHaveIndependentQuota, TWriteSessionsQuoterTest) {
    CheckIndependentBucket({"/Root/topic", 1, 1});
}

Y_UNIT_TEST_F(GenerationsHaveIndependentQuota, TWriteSessionsQuoterTest) {
    CheckIndependentBucket({"/Root/topic", 0, 2});
}

Y_UNIT_TEST_F(RepeatedNotifyDoesNotResetQuota, TWriteSessionsQuoterTest) {
    Notify();
    ExpectReplies(Acquire(), 1);
    const auto pending = Acquire();
    Notify();
    ExpectReplies(Acquire(), 0);
    ExpectReplies(pending, 0);
}

Y_UNIT_TEST_F(WakeupsDrainQueueInFifoOrder, TWriteSessionsQuoterTest) {
    Notify();
    ExpectReplies(Acquire(), 1);
    const auto first = Acquire();
    const auto second = Acquire();
    const auto third = Acquire();
    AdvanceTime();
    ExpectReplies(first, 1);
    ExpectReplies(second, 0);
    ExpectReplies(third, 0);
    AdvanceTime();
    ExpectReplies(second, 1);
    ExpectReplies(third, 0);
    AdvanceTime();
    ExpectReplies(third, 1);
}

Y_UNIT_TEST_F(QuotaIsRefilledOnScheduledWakeup, TWriteSessionsQuoterTest) {
    Notify();
    ExpectReplies(Acquire(), 1);
    const auto pending = Acquire();
    AdvanceTime(TDuration::MilliSeconds(500));
    ExpectReplies(pending, 0);
    AdvanceTime(TDuration::MilliSeconds(500));
    ExpectReplies(pending, 1);
    ExpectReplies(Acquire(), 0);
}

Y_UNIT_TEST_F(WakeupRefillsConfiguredQuota, TWriteSessionsQuoterTest) {
    Runtime.GetAppData().PQConfig.SetWriteSessionsInitRps(2);
    Notify();
    ExpectReplies(Acquire(), 1);
    ExpectReplies(Acquire(), 1);
    const auto first = Acquire();
    const auto second = Acquire();
    const auto third = Acquire();
    AdvanceTime();
    ExpectReplies(first, 1);
    ExpectReplies(second, 1);
    ExpectReplies(third, 0);
    AdvanceTime();
    ExpectReplies(third, 1);
}

Y_UNIT_TEST_F(RemoveAllowsFreshRegistration, TWriteSessionsQuoterTest) {
    Notify();
    ExpectReplies(Acquire(), 1);
    Remove();
    Notify();
    ExpectReplies(Acquire(), 1);
    ExpectReplies(Acquire(), 0);
}

Y_UNIT_TEST_F(RemoveIsIdempotentAndAcceptsUnknownKeys, TWriteSessionsQuoterTest) {
    Remove();
    Notify();
    ExpectReplies(Acquire(), 1);
    Remove();
    Remove();
    Notify();
    ExpectReplies(Acquire(), 1);
}

Y_UNIT_TEST_F(RemoveOldGenerationPreservesNewGenerationQuota, TWriteSessionsQuoterTest) {
    const TBucketKey nextGeneration{"/Root/topic", 0, 2};
    Notify();
    Notify(nextGeneration);
    ExpectReplies(Acquire(), 1);
    ExpectReplies(Acquire(nextGeneration), 1);

    Remove();
    Notify(nextGeneration);
    ExpectReplies(Acquire(nextGeneration), 0);
    Notify();
    ExpectReplies(Acquire(), 1);
}

Y_UNIT_TEST_F(RemoveDoesNotAffectOtherTopicsOrPartitions, TWriteSessionsQuoterTest) {
    const TBucketKey otherTopic{"/Root/other", 0, 1};
    const TBucketKey otherPartition{"/Root/topic", 1, 1};
    Notify();
    Notify(otherTopic);
    Notify(otherPartition);
    ExpectReplies(Acquire(otherTopic), 1);
    ExpectReplies(Acquire(otherPartition), 1);

    Remove();
    Notify(otherTopic);
    Notify(otherPartition);
    ExpectReplies(Acquire(otherTopic), 0);
    ExpectReplies(Acquire(otherPartition), 0);
}

Y_UNIT_TEST_F(UnknownKeyIsDeclinedWithoutCreatingBucket, TWriteSessionsQuoterTest) {
    ExpectDeclined(Acquire());
    ExpectDeclined(Acquire());
    Notify();
    ExpectReplies(Acquire(), 1);
}

Y_UNIT_TEST_F(RemoveDeclinesPendingAndSubsequentRequests, TWriteSessionsQuoterTest) {
    Notify();
    const auto granted = Acquire();
    ExpectReplies(granted, 1);
    const auto first = Acquire();
    const auto second = Acquire();
    Remove();
    ExpectDeclined(first);
    ExpectDeclined(second);
    ExpectReplies(granted, 0);
    ExpectDeclined(Acquire());

    Remove();
    ExpectReplies(first, 0);
    ExpectReplies(second, 0);
    ExpectDeclined(Acquire());

    Notify();
    ExpectReplies(first, 0);
    ExpectReplies(second, 0);
    ExpectReplies(Acquire(), 1);
}

Y_UNIT_TEST_F(RemovingOldGenerationDoesNotDeclineNewGenerationWaiters, TWriteSessionsQuoterTest) {
    const TBucketKey newer{"/Root/topic", 0, 2};
    Notify();
    Notify(newer);
    ExpectReplies(Acquire(), 1);
    ExpectReplies(Acquire(newer), 1);
    const auto oldWaiter = Acquire();
    const auto newWaiter = Acquire(newer);
    Remove();
    ExpectDeclined(oldWaiter);
    ExpectReplies(newWaiter, 0);
    AdvanceTime();
    ExpectReplies(oldWaiter, 0);
    ExpectReplies(newWaiter, 1);
}

Y_UNIT_TEST_F(ShutdownDeclinesAllPendingRequests, TWriteSessionsQuoterTest) {
    const TBucketKey other{"/Root/topic", 1, 1};
    Notify();
    Notify(other);
    const auto granted = Acquire();
    ExpectReplies(granted, 1);
    ExpectReplies(Acquire(other), 1);
    const auto first = Acquire();
    const auto second = Acquire();
    const auto third = Acquire(other);

    Runtime.Send(IEventHandle::Create(Quoter, Runtime.AllocateEdgeActor(), new TEvents::TEvPoison()));
    ExpectDeclined(first);
    ExpectDeclined(second);
    ExpectDeclined(third);
    ExpectReplies(granted, 0);
}

Y_UNIT_TEST_F(WakeupDrainsIndependentQueues, TWriteSessionsQuoterTest) {
    const TBucketKey other{"/Root/topic", 1, 1};
    Notify();
    Notify(other);
    ExpectReplies(Acquire(), 1);
    ExpectReplies(Acquire(other), 1);
    const auto first = Acquire();
    const auto second = Acquire();
    const auto otherFirst = Acquire(other);
    AdvanceTime();
    ExpectReplies(first, 1);
    ExpectReplies(second, 0);
    ExpectReplies(otherFirst, 1);
}

Y_UNIT_TEST_F(NewRequestDoesNotOvertakePendingRequest, TWriteSessionsQuoterTest) {
    Notify();
    ExpectReplies(Acquire(), 1);
    const auto first = Acquire();
    const auto second = Acquire();
    ExpectReplies(first, 0);
    ExpectReplies(second, 0);
    AdvanceTime();
    ExpectReplies(first, 1);
    ExpectReplies(second, 0);
    AdvanceTime();
    ExpectReplies(second, 1);
}

Y_UNIT_TEST_F(QueueCanBeRecreatedAfterDraining, TWriteSessionsQuoterTest) {
    Notify();
    ExpectReplies(Acquire(), 1);
    const auto first = Acquire();
    AdvanceTime();
    ExpectReplies(first, 1);
    const auto second = Acquire();
    ExpectReplies(second, 0);
    AdvanceTime();
    ExpectReplies(second, 1);
}

Y_UNIT_TEST_F(QueueLimitRejectsOverflowAndReusesFreedCapacity, TWriteSessionsQuoterTest) {
    constexpr size_t queueLimit = 1'000'000;
    Notify();
    ExpectReplies(Acquire(), 1);

    // Use distinct senders without allocating a million actors. They remain queued.
    for (size_t i = 0; i < queueLimit - 1; ++i) {
        AcquireFrom(TActorId(Quoter.NodeId(), 0, Max<ui64>() - i, 0));
    }
    const auto lastSlot = Acquire();
    ExpectReplies(lastSlot, 0);
    ExpectDeclined(Acquire());

    const TBucketKey other{"/Root/topic", 1, 1};
    Notify(other);
    ExpectReplies(Acquire(other), 1);

    AdvanceTime();
    const auto replacement = Acquire();
    ExpectReplies(replacement, 0);
    ExpectDeclined(Acquire());
}

Y_UNIT_TEST_F(DuplicateAcquireDoesNotDuplicateWaiter, TWriteSessionsQuoterTest) {
    Notify();
    ExpectReplies(Acquire(), 1);
    const auto waiter = Acquire();
    AcquireFrom(waiter);
    const auto next = Acquire();
    AdvanceTime();
    ExpectReplies(waiter, 1);
    ExpectReplies(next, 0);
    AdvanceTime();
    ExpectReplies(waiter, 0);
    ExpectReplies(next, 1);
}

Y_UNIT_TEST_F(CancelRemovesWaitersWithoutConsumingQuota, TWriteSessionsQuoterTest) {
    Notify();
    ExpectReplies(Acquire(), 1);
    const auto cancelledFirst = Acquire();
    const auto first = Acquire();
    const auto cancelledMiddle = Acquire();
    const auto second = Acquire();
    Cancel(cancelledFirst);
    Cancel(cancelledMiddle);

    AdvanceTime();
    ExpectReplies(first, 1);
    ExpectReplies(second, 0);
    AdvanceTime();
    ExpectReplies(second, 1);
    ExpectReplies(cancelledFirst, 0);
    ExpectReplies(cancelledMiddle, 0);
}

Y_UNIT_TEST_F(CancelLastWaiterAllowsReacquiringAndPreservesOtherBuckets, TWriteSessionsQuoterTest) {
    Notify();
    ExpectReplies(Acquire(), 1);
    const auto pending = Acquire();
    const TBucketKey other{"/Root/other", 0, 1};
    Notify(other);
    ExpectReplies(Acquire(other), 1);
    const auto otherPending = Acquire(other);

    Cancel(pending);
    AcquireFrom(pending);
    ExpectReplies(pending, 0);
    AdvanceTime();
    ExpectReplies(pending, 1);
    ExpectReplies(otherPending, 1);
}

Y_UNIT_TEST_F(CancelIsIdempotentAndDoesNotRefundGrantedQuota, TWriteSessionsQuoterTest) {
    Cancel(Runtime.AllocateEdgeActor());
    Notify();
    const auto granted = Acquire();
    ExpectReplies(granted, 1);
    Cancel(granted);
    const auto cancelled = Acquire();
    ExpectReplies(cancelled, 0);
    Cancel(cancelled);
    Cancel(cancelled);

    const auto pending = Acquire();
    ExpectReplies(pending, 0);
    AdvanceTime();
    ExpectReplies(pending, 1);
    ExpectReplies(cancelled, 0);

    const auto removed = Acquire();
    Remove();
    ExpectDeclined(removed);
    Cancel(removed);
    ExpectReplies(removed, 0);
}

Y_UNIT_TEST_F(CancelFreesQueueCapacityWithoutQuotaRefill, TWriteSessionsQuoterTest) {
    Runtime.GetAppData().PQConfig.SetWriteSessionsInitRps(0);
    Notify();
    constexpr size_t queueLimit = 1'000'000;
    for (size_t i = 0; i < queueLimit - 1; ++i) {
        AcquireFrom(TActorId(Quoter.NodeId(), 0, Max<ui64>() - i, 0));
    }
    const auto lastSlot = Acquire();
    ExpectReplies(lastSlot, 0);
    ExpectDeclined(Acquire());

    Cancel(lastSlot);
    const auto replacement = Acquire();
    ExpectReplies(replacement, 0);
    ExpectDeclined(Acquire());
    ExpectReplies(lastSlot, 0);
}

Y_UNIT_TEST_F(RemoveClearsPendingIndex, TWriteSessionsQuoterTest) {
    Notify();
    ExpectReplies(Acquire(), 1);
    const auto pending = Acquire();
    Remove();
    ExpectDeclined(pending);
    Notify();
    ExpectReplies(Acquire(), 1);
    AcquireFrom(pending);
    ExpectReplies(pending, 0);
    AdvanceTime();
    ExpectReplies(pending, 1);
}

Y_UNIT_TEST_F(ZeroLimitDoesNotGrantQuotaOnWakeup, TWriteSessionsQuoterTest) {
    Runtime.GetAppData().PQConfig.SetWriteSessionsInitRps(0);
    Notify();
    const auto first = Acquire();
    const auto second = Acquire();
    AdvanceTime();
    AdvanceTime();
    ExpectReplies(first, 0);
    ExpectReplies(second, 0);
}

} // Y_UNIT_TEST_SUITE

} // namespace
} // namespace NKikimr::NPQ
