#include "mlp.h"
#include "mlp_storage.h"

#include <ydb/core/base/appdata.h>
#include <ydb/core/base/tablet_pipecache.h>
#include <ydb/core/keyvalue/keyvalue_events.h>
#include <ydb/core/persqueue/events/global.h>
#include <ydb/core/persqueue/events/internal.h>
#include <ydb/core/persqueue/public/constants.h>
#include <ydb/core/protos/grpc_pq_old.pb.h>
#include <ydb/core/protos/msgbus.pb.h>
#include <ydb/core/testlib/basics/appdata.h>
#include <ydb/core/testlib/basics/runtime.h>
#include <ydb/library/actors/core/actor.h>
#include <ydb/library/actors/core/events.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr::NPQ::NMLP {

namespace {

constexpr ui64 kTabletId = 100;
constexpr const char* kConsumer = "mlp-consumer";
constexpr const char* kTopic = "topic";

// Must match EWakeUpTag in mlp_consumer.cpp.
constexpr ui64 kWakeupRegular = 1;
constexpr ui64 kWakeupProcessing = 2;

NKikimrPQ::TPQTabletConfig MakeTopicConfig(bool keepMessageOrder) {
    NKikimrPQ::TPQTabletConfig config;
    config.SetTopicName(kTopic);
    config.SetTopicPath("/Root/topic");

    auto* partition = config.AddAllPartitions();
    partition->SetPartitionId(0);
    partition->SetTabletId(kTabletId);
    partition->SetStatus(NKikimrPQ::ETopicPartitionStatus::Active);

    auto* consumer = config.AddConsumers();
    consumer->SetName(kConsumer);
    consumer->SetType(NKikimrPQ::TPQTabletConfig::CONSUMER_TYPE_MLP);
    consumer->SetKeepMessageOrder(keepMessageOrder);
    consumer->SetGeneration(1);
    return config;
}

NKikimrPQ::TPQTabletConfig::TConsumer MakeConsumerConfig(bool keepMessageOrder) {
    NKikimrPQ::TPQTabletConfig::TConsumer consumer;
    consumer.SetName(kConsumer);
    consumer.SetType(NKikimrPQ::TPQTabletConfig::CONSUMER_TYPE_MLP);
    consumer.SetKeepMessageOrder(keepMessageOrder);
    consumer.SetGeneration(1);
    return consumer;
}

THolder<TEvKeyValue::TEvResponse> MakeEmptySnapshotResponse(ui64 cookie) {
    auto response = MakeHolder<TEvKeyValue::TEvResponse>();
    response->Record.SetStatus(NMsgBusProxy::MSTATUS_OK);
    response->Record.SetCookie(cookie);
    response->Record.AddReadResult()->SetStatus(NKikimrProto::NODATA);
    response->Record.AddReadRangeResult()->SetStatus(NKikimrProto::NODATA);
    return response;
}

THolder<TEvKeyValue::TEvResponse> MakeKvWriteOk(ui64 cookie) {
    auto response = MakeHolder<TEvKeyValue::TEvResponse>();
    response->Record.SetStatus(NMsgBusProxy::MSTATUS_OK);
    response->Record.SetCookie(cookie);
    response->Record.AddWriteResult()->SetStatus(NKikimrProto::OK);
    return response;
}

THolder<TEvPersQueue::TEvResponse> MakeFetchResponse(ui64 firstOffset, ui64 count, TInstant writeTimestamp) {
    auto response = MakeHolder<TEvPersQueue::TEvResponse>();
    response->Record.SetStatus(NMsgBusProxy::MSTATUS_OK);
    response->Record.SetErrorCode(NPersQueue::NErrorCode::OK);

    NKikimrPQClient::TDataChunk chunk;
    chunk.SetChunkType(NKikimrPQClient::TDataChunk::REGULAR);
    const auto data = chunk.SerializeAsString();

    for (ui64 i = 0; i < count; ++i) {
        auto* result = response->Record.MutablePartitionResponse()->MutableCmdReadResult()->AddResult();
        result->SetOffset(firstOffset + i);
        result->SetLogicalMessageCount(1);
        result->SetWriteTimestampMS(writeTimestamp.MilliSeconds());
        result->SetData(data);
    }
    return response;
}

struct TFetchedMessage {
    ui64 Offset = 0;
    TInstant WriteTimestamp;
    TString MessageGroupId;
    ui32 DelaySeconds = 0;
};

THolder<TEvPersQueue::TEvResponse> MakeFetchResponse(const std::vector<TFetchedMessage>& messages) {
    auto response = MakeHolder<TEvPersQueue::TEvResponse>();
    response->Record.SetStatus(NMsgBusProxy::MSTATUS_OK);
    response->Record.SetErrorCode(NPersQueue::NErrorCode::OK);

    for (const auto& message : messages) {
        NKikimrPQClient::TDataChunk chunk;
        chunk.SetChunkType(NKikimrPQClient::TDataChunk::REGULAR);
        if (message.MessageGroupId) {
            auto* meta = chunk.AddMessageMeta();
            meta->set_key(TString{MESSAGE_ATTRIBUTE_KEY});
            meta->set_value(message.MessageGroupId);
        }
        if (message.DelaySeconds) {
            auto* meta = chunk.AddMessageMeta();
            meta->set_key(TString{MESSAGE_ATTRIBUTE_DELAY_SECONDS});
            meta->set_value(ToString(message.DelaySeconds));
        }

        auto* result = response->Record.MutablePartitionResponse()->MutableCmdReadResult()->AddResult();
        result->SetOffset(message.Offset);
        result->SetLogicalMessageCount(1);
        result->SetWriteTimestampMS(message.WriteTimestamp.MilliSeconds());
        result->SetData(chunk.SerializeAsString());
    }
    return response;
}

class TIgnorePipeCacheActor : public TActorBootstrapped<TIgnorePipeCacheActor> {
public:
    void Bootstrap() {
        Become(&TThis::StateWork);
    }

    STRICT_STFUNC(StateWork,
        IgnoreFunc(TEvPipeCache::TEvForward);
        IgnoreFunc(TEvPipeCache::TEvUnlink);
    )
};

struct TConsumerEnv {
    TTestBasicRuntime Runtime;
    TActorId Tablet;
    TActorId Partition;
    TActorId Reader;
    TActorId Consumer;
    NMonitoring::TDynamicCounterPtr Counters;
    ui32 RegularWakeupsAllowed = 0;
    bool DropProcessingWakeups = false;

    explicit TConsumerEnv(bool keepMessageOrder = false, std::optional<TDuration> retentionPeriod = std::nullopt)
        : Runtime(1, false)
        , Counters(new NMonitoring::TDynamicCounters())
    {
        Runtime.Initialize(TAppPrepare().Unwrap());
        if (retentionPeriod) {
            // The simulated clock starts near the epoch, where the retention deadline underflows.
            Runtime.UpdateCurrentTime(TInstant::Seconds(1761034384));
        }
        Runtime.SetScheduledLimit(10000);
        Runtime.SetLogPriority(NKikimrServices::PQ_MLP_CONSUMER, NLog::PRI_DEBUG);

        auto pipeCache = Runtime.Register(new TIgnorePipeCacheActor());
        Runtime.EnableScheduleForActor(pipeCache);
        Runtime.RegisterService(MakePipePerNodeCacheID(false), pipeCache);

        Tablet = Runtime.AllocateEdgeActor();
        Partition = Runtime.AllocateEdgeActor();
        Reader = Runtime.AllocateEdgeActor();

        Runtime.SetObserverFunc([this](TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvents::TEvWakeup::EventType) {
                const auto* wakeup = ev->Get<TEvents::TEvWakeup>();
                if (!wakeup) {
                    return TTestActorRuntime::EEventAction::PROCESS;
                }
                if (wakeup->Tag == kWakeupRegular) {
                    if (RegularWakeupsAllowed == 0) {
                        return TTestActorRuntime::EEventAction::DROP;
                    }
                    --RegularWakeupsAllowed;
                } else if (wakeup->Tag == kWakeupProcessing && DropProcessingWakeups) {
                    return TTestActorRuntime::EEventAction::DROP;
                }
            }
            return TTestActorRuntime::EEventAction::PROCESS;
        });

        Consumer = Runtime.Register(CreateConsumerActor(
            "/Root",
            kTabletId,
            Tablet,
            0,
            Partition,
            1,
            MakeTopicConfig(keepMessageOrder),
            MakeConsumerConfig(keepMessageOrder),
            retentionPeriod,
            0,
            Counters
        ));
        Runtime.EnableScheduleForActor(Consumer);

        auto kvReq = Runtime.GrabEdgeEvent<TEvKeyValue::TEvRequest>(TDuration::Seconds(5));
        UNIT_ASSERT(kvReq);
        Runtime.Send(new IEventHandle(Consumer, Tablet, MakeEmptySnapshotResponse(kvReq->Record.GetCookie()).Release()));
    }

    TInstant Now() {
        return Runtime.GetTimeProvider()->Now();
    }

    void Pump() {
        ui32 cycles = 0;
        TDispatchOptions options;
        options.CustomFinalCondition = [&cycles] { return ++cycles >= 20; };
        Runtime.DispatchEvents(options);
    }

    THolder<TEvKeyValue::TEvRequest> GrabKvRequest(TDuration timeout = TDuration::Seconds(5)) {
        auto kvReq = Runtime.GrabEdgeEvent<TEvKeyValue::TEvRequest>(timeout);
        UNIT_ASSERT(kvReq);
        return kvReq;
    }

    void ReplyKv(const TEvKeyValue::TEvRequest& kvReq, bool pump = true) {
        Runtime.Send(new IEventHandle(Consumer, Tablet, MakeKvWriteOk(kvReq.Record.GetCookie()).Release()));
        if (pump) {
            Pump();
        }
    }

    void ReplyKvWrite() {
        ReplyKv(*GrabKvRequest());
    }

    void FetchMessages(ui64 count, ui64 firstOffset = 0) {
        Runtime.Send(new IEventHandle(Consumer, Tablet, new TEvPQ::TEvEndOffsetChanged(firstOffset + count)));
        auto fetch = Runtime.GrabEdgeEvent<TEvPersQueue::TEvRequest>(TDuration::Seconds(5));
        UNIT_ASSERT(fetch);
        Runtime.Send(new IEventHandle(Consumer, Tablet, MakeFetchResponse(firstOffset, count, Now()).Release()));
        ReplyKvWrite();
    }

    void FetchOneMessage() {
        FetchMessages(1);
    }

    void SendRead(TDuration wait, TDuration processingTimeout) {
        Runtime.Send(new IEventHandle(
            Consumer,
            Reader,
            new TEvPQ::TEvMLPReadRequest(
                kTopic,
                kConsumer,
                0,
                Now() + wait,
                processingTimeout,
                1,
                {})));
    }

    void SendCommit(ui64 offset) {
        Runtime.Send(new IEventHandle(
            Consumer,
            Reader,
            new TEvPQ::TEvMLPCommitRequest(kTopic, kConsumer, 0, {offset})));
    }

    void SendUnlock(ui64 offset) {
        Runtime.Send(new IEventHandle(
            Consumer,
            Reader,
            new TEvPQ::TEvMLPUnlockRequest(kTopic, kConsumer, 0, {offset})));
    }

    void SendWakeup(ui64 tag) {
        Runtime.Send(new IEventHandle(Consumer, Consumer, new TEvents::TEvWakeup(tag)), 0, true);
    }

    void DeliverProcessing() {
        SendWakeup(kWakeupProcessing);
        Pump();
    }

    THolder<TEvPQ::TEvGetMLPConsumerStateResponse> GetState() {
        Runtime.Send(new IEventHandle(Consumer, Reader, new TEvPQ::TEvGetMLPConsumerStateRequest(kTopic, kConsumer, 0)));
        auto state = Runtime.GrabEdgeEvent<TEvPQ::TEvGetMLPConsumerStateResponse>(TDuration::Seconds(5));
        UNIT_ASSERT(state);
        return state;
    }

    void AssertStatus(ui64 offset, TStorage::EMessageStatus status) {
        auto state = GetState();
        for (const auto& message : state->Messages) {
            if (message.Offset == offset) {
                UNIT_ASSERT_VALUES_EQUAL(message.Status, static_cast<ui32>(status));
                return;
            }
        }
        // Persist() compact drops a committed prefix, so a successful commit may
        // disappear from the in-memory iterator.
        if (status == TStorage::EMessageStatus::Committed) {
            return;
        }
        UNIT_FAIL("offset not found in consumer state");
    }

    THolder<TEvKeyValue::TEvRequest> ExpectPersist(const char* message) {
        Runtime.SetDispatchTimeout(TDuration::Seconds(3));
        auto kv = Runtime.GrabEdgeEvent<TEvKeyValue::TEvRequest>(TDuration::Seconds(2));
        UNIT_ASSERT_C(kv, message);
        return kv;
    }

    void AssertPersisted(ui64 offset, TStorage::EMessageStatus status, const char* message) {
        auto kv = ExpectPersist(message);
        AssertStatus(offset, status);
        ReplyKv(*kv);
    }

    void AssertQueueStillProcessesAfterCommit(ui64 committedOffset, ui64 nextOffset) {
        AssertPersisted(committedOffset, TStorage::EMessageStatus::Committed,
            "queued commit must be applied");
        DropProcessingWakeups = false;
        SendRead(TDuration::Seconds(60), TDuration::Seconds(30));
        AssertPersisted(nextOffset, TStorage::EMessageStatus::Locked,
            "queue must still serve a later read");
    }

    void AssertQueueStillProcessesAfterUnlock(ui64 offset) {
        AssertPersisted(offset, TStorage::EMessageStatus::Unprocessed,
            "queued unlock must be applied");
        DropProcessingWakeups = false;
        SendRead(TDuration::Seconds(60), TDuration::Seconds(30));
        AssertPersisted(offset, TStorage::EMessageStatus::Locked,
            "queue must still lock the message after unlock");
    }
};

} // namespace

Y_UNIT_TEST_SUITE(TMLPConsumerWakeupTests) {

Y_UNIT_TEST(ReplicatedPurgePreservesStateForStaleAndRepeatedOffsets) {
    TConsumerEnv env;
    env.FetchMessages(3);

    env.SendRead(TDuration::Seconds(60), TDuration::Minutes(5));
    env.ReplyKvWrite();
    env.SendCommit(0);
    env.ReplyKvWrite();

    // Keep offset 1 locked and acknowledge offset 2 beyond the committed prefix.
    for (ui64 offset : {1, 2}) {
        env.SendRead(TDuration::Seconds(60), TDuration::Minutes(5));
        env.ReplyKvWrite();
        env.AssertStatus(offset, TStorage::EMessageStatus::Locked);
    }
    env.SendCommit(2);
    env.ReplyKvWrite();
    const auto before = env.GetState();

    auto sendPurge = [&](ui64 offset) {
        auto request = MakeHolder<TEvPQ::TEvMLPPurgeRequest>(kTopic, kConsumer, 0);
        request->Record.SetToOffset(offset);
        env.Runtime.Send(new IEventHandle(env.Consumer, env.Reader, request.Release()));
    };
    for (ui64 offset : {0, 1, 0, 1}) {
        sendPurge(offset);
        auto response = env.Runtime.GrabEdgeEvent<TEvPQ::TEvMLPPurgeResponse>(TDuration::Seconds(5));
        UNIT_ASSERT_C(response, "Stale replication must complete without a new KV write");

        const auto after = env.GetState();
        UNIT_ASSERT_VALUES_EQUAL(after->Messages.size(), before->Messages.size());
        for (size_t i = 0; i < before->Messages.size(); ++i) {
            UNIT_ASSERT_VALUES_EQUAL(after->Messages[i].Offset, before->Messages[i].Offset);
            UNIT_ASSERT_VALUES_EQUAL(after->Messages[i].Status, before->Messages[i].Status);
            UNIT_ASSERT_VALUES_EQUAL(after->Messages[i].ProcessingCount, before->Messages[i].ProcessingCount);
            UNIT_ASSERT_VALUES_EQUAL(after->Messages[i].ProcessingDeadline, before->Messages[i].ProcessingDeadline);
        }
    }

    // A strictly greater offset still advances the consumer.
    sendPurge(3);
    env.ReplyKvWrite();
    auto response = env.Runtime.GrabEdgeEvent<TEvPQ::TEvMLPPurgeResponse>(TDuration::Seconds(5));
    UNIT_ASSERT(response);
    UNIT_ASSERT(env.GetState()->Messages.empty());
}

Y_UNIT_TEST(RegularPersistDoesNotStickProcessingScheduled) {
    TConsumerEnv env;
    env.FetchOneMessage();

    env.SendRead(TDuration::Seconds(60), TDuration::Seconds(1));
    env.ReplyKvWrite();

    // Leave a long-poll in ReadRequestsQueue so ScheduleProcessing() after Persist()
    // does not early-return: one waiter takes the unlocked message, the other stays queued.
    env.SendRead(TDuration::Seconds(60), TDuration::Seconds(30));
    env.SendRead(TDuration::Seconds(60), TDuration::Seconds(30));
    env.Pump();

    // Wait for the visibility timeout of the locked message and for the storage vacuum
    // interval. Storage takes time from AppData, so simulated time is enough.
    env.Runtime.SimulateSleep(TDuration::Seconds(3));

    env.RegularWakeupsAllowed = 1;
    env.DropProcessingWakeups = true;
    env.SendWakeup(kWakeupRegular);

    auto unlockKv = env.Runtime.GrabEdgeEvent<TEvKeyValue::TEvRequest>(TDuration::Seconds(5));
    UNIT_ASSERT_C(unlockKv, "Regular wakeup must persist expired visibility locks");

    env.DropProcessingWakeups = false;
    env.DeliverProcessing();

    env.ReplyKv(*unlockKv, false);

    env.SendCommit(0);
    env.AssertPersisted(0, TStorage::EMessageStatus::Committed,
        "ProcessingScheduled stayed true after Processing wakeup in StateWrite; later requests never persist");

    // Fetch does not persist by itself; the next Processing wakeup writes the new
    // message together with the lock. Do not consume that KV before the assert.
    env.SendRead(TDuration::Seconds(60), TDuration::Seconds(30));
    env.Runtime.Send(new IEventHandle(env.Consumer, env.Tablet, new TEvPQ::TEvEndOffsetChanged(2)));
    auto fetch = env.Runtime.GrabEdgeEvent<TEvPersQueue::TEvRequest>(TDuration::Seconds(5));
    UNIT_ASSERT(fetch);
    env.Runtime.Send(new IEventHandle(
        env.Consumer,
        env.Tablet,
        MakeFetchResponse(1, 1, env.Now()).Release()));
    env.AssertPersisted(1, TStorage::EMessageStatus::Locked,
        "queue must still lock a later message after the stuck ProcessingScheduled race");
}

Y_UNIT_TEST(RegularServesQueuedReadAfterVisibilityTimeout) {
    TConsumerEnv env;
    env.FetchOneMessage();

    env.SendRead(TDuration::Seconds(60), TDuration::Seconds(1));
    env.ReplyKvWrite();

    // The message is locked, so the second read stays in ReadRequestsQueue. Nothing
    // schedules a wakeup for the visibility timeout, so the Regular tick is the only
    // event that unlocks the message and serves the waiting read.
    env.SendRead(TDuration::Seconds(60), TDuration::Seconds(30));
    env.Pump();

    env.Runtime.SimulateSleep(TDuration::Seconds(3));

    env.RegularWakeupsAllowed = 1;
    env.SendWakeup(kWakeupRegular);

    env.AssertPersisted(0, TStorage::EMessageStatus::Locked,
        "Regular wakeup must unlock the expired message and serve the queued read");

    env.SendUnlock(0);
    env.AssertQueueStillProcessesAfterUnlock(0);
}

Y_UNIT_TEST(DelayedProcessingAfterKvReplyPersistsQueuedCommit) {
    TConsumerEnv env;
    env.FetchMessages(2);

    env.SendRead(TDuration::Seconds(60), TDuration::Seconds(30));
    env.ReplyKvWrite();

    env.DropProcessingWakeups = true;
    env.SendCommit(0);
    env.Pump();

    env.DropProcessingWakeups = false;
    env.SendWakeup(kWakeupProcessing);

    env.AssertQueueStillProcessesAfterCommit(0, 1);
}

Y_UNIT_TEST(CommitQueuedDuringWriteIsPersistedAfterKv) {
    TConsumerEnv env;
    env.FetchMessages(2);

    env.SendRead(TDuration::Seconds(60), TDuration::Seconds(30));
    auto lockKv = env.GrabKvRequest();
    env.SendCommit(0);
    env.ReplyKv(*lockKv);

    env.AssertQueueStillProcessesAfterCommit(0, 1);
}

Y_UNIT_TEST(UnlockQueuedDuringWriteIsPersistedAfterKv) {
    TConsumerEnv env;
    env.FetchOneMessage();

    env.SendRead(TDuration::Seconds(60), TDuration::Seconds(30));
    auto lockKv = env.GrabKvRequest();
    env.SendUnlock(0);
    env.ReplyKv(*lockKv);

    env.AssertQueueStillProcessesAfterUnlock(0);
}

Y_UNIT_TEST(ReadQueuedDuringWriteLocksNextMessageAfterKv) {
    TConsumerEnv env;
    env.FetchMessages(3);

    env.SendRead(TDuration::Seconds(60), TDuration::Seconds(30));
    auto firstLockKv = env.GrabKvRequest();
    env.SendRead(TDuration::Seconds(60), TDuration::Seconds(30));
    env.ReplyKv(*firstLockKv);

    env.AssertPersisted(1, TStorage::EMessageStatus::Locked,
        "A read queued in StateWrite must lock the next message after KV completes");
    env.AssertStatus(0, TStorage::EMessageStatus::Locked);

    env.SendCommit(0);
    env.AssertQueueStillProcessesAfterCommit(0, 1);
}

Y_UNIT_TEST(DelayedFetchServesAlreadyQueuedRead) {
    TConsumerEnv env;
    env.SendRead(TDuration::Seconds(60), TDuration::Seconds(30));
    env.Pump();

    env.FetchMessages(2);
    env.AssertStatus(0, TStorage::EMessageStatus::Locked);

    env.SendCommit(0);
    env.AssertQueueStillProcessesAfterCommit(0, 1);
}

Y_UNIT_TEST(RegularDuringWriteDoesNotDropQueuedCommit) {
    TConsumerEnv env;
    env.FetchMessages(2);

    env.SendRead(TDuration::Seconds(60), TDuration::Seconds(30));
    auto lockKv = env.GrabKvRequest();
    env.SendCommit(0);

    env.RegularWakeupsAllowed = 1;
    env.SendWakeup(kWakeupRegular);
    env.Pump();

    env.ReplyKv(*lockKv);

    env.AssertQueueStillProcessesAfterCommit(0, 1);
}

Y_UNIT_TEST(StaleProcessingInWriteThenKvPersistsCommit) {
    TConsumerEnv env;
    env.FetchMessages(2);

    env.SendRead(TDuration::Seconds(60), TDuration::Seconds(30));
    auto lockKv = env.GrabKvRequest();
    env.DeliverProcessing();
    env.DeliverProcessing();
    env.ReplyKv(*lockKv);

    env.SendCommit(0);
    env.AssertQueueStillProcessesAfterCommit(0, 1);
}

} // Y_UNIT_TEST_SUITE(TMLPConsumerWakeupTests)

namespace {

struct TFifoDelayTime : public ITimeProvider {
    TInstant Value = TInstant::Seconds(1761034384);

    TInstant Now() override {
        return Value;
    }

    void Tick(TDuration duration) {
        Value += duration;
    }
};

struct TFifoDelayEnv {
    TIntrusivePtr<TFifoDelayTime> Time = new TFifoDelayTime();
    TStorage Storage;

    TFifoDelayEnv()
        : Storage(Time, TStorage::TStorageSettings{.MinMessages = 1, .MaxMessages = 8, .KeepMessageOrder = true})
    {
        Storage.SetRetentionPeriod(TDuration::Seconds(10));
    }

    std::deque<TReadMessage> Read(size_t maxCount) {
        TStorage::TPosition position;
        absl::flat_hash_set<ui32> skipMessageGroups;
        return Storage.Read(Time->Now(), Time->Now() + TDuration::Seconds(8), position, skipMessageGroups, maxCount, {});
    }
};

}

Y_UNIT_TEST_SUITE(TMLPFifoDelayedReadTests) {

Y_UNIT_TEST(FifoReadDelayedMessage) {
    TFifoDelayEnv env;

    env.Storage.AddMessage(0, true, 7, env.Time->Now(), TDuration::Seconds(5));

    UNIT_ASSERT(env.Read(10).empty());

    env.Time->Tick(TDuration::Seconds(6));
    env.Storage.ProccessDeadlines();

    auto messages = env.Read(10);
    UNIT_ASSERT_VALUES_EQUAL(messages.size(), 1);
    UNIT_ASSERT_VALUES_EQUAL(messages.front().Offset, 0);
}

Y_UNIT_TEST(FifoReadDelayedHeadWhenTailUndelayedFirst) {
    TFifoDelayEnv env;

    env.Storage.AddMessage(0, true, 7, env.Time->Now(), TDuration::Seconds(8));
    env.Storage.AddMessage(1, true, 7, env.Time->Now(), TDuration::Seconds(1));

    env.Time->Tick(TDuration::Seconds(2));
    env.Storage.ProccessDeadlines();

    UNIT_ASSERT(env.Read(10).empty());

    env.Time->Tick(TDuration::Seconds(7));
    env.Storage.ProccessDeadlines();

    auto messages = env.Read(10);
    UNIT_ASSERT_VALUES_EQUAL(messages.size(), 1);
    UNIT_ASSERT_VALUES_EQUAL(messages.front().Offset, 0);
}

Y_UNIT_TEST(FifoReadLockedHeadWhenTailUndelayed) {
    TFifoDelayEnv env;

    env.Storage.AddMessage(0, true, 7, env.Time->Now());
    env.Storage.AddMessage(1, true, 7, env.Time->Now(), TDuration::Seconds(1));

    auto messages = env.Read(10);
    UNIT_ASSERT_VALUES_EQUAL(messages.size(), 1);
    UNIT_ASSERT_VALUES_EQUAL(messages.front().Offset, 0);

    env.Time->Tick(TDuration::Seconds(2));
    env.Storage.ProccessDeadlines();

    UNIT_ASSERT(env.Read(10).empty());

    UNIT_ASSERT(env.Storage.Commit(0) == EOperationResult::Success);

    messages = env.Read(10);
    UNIT_ASSERT_VALUES_EQUAL(messages.size(), 1);
    UNIT_ASSERT_VALUES_EQUAL(messages.front().Offset, 1);
}

// The retention deadline moves to the next second between Compact() and Read(),
// so the read sees the expired head while its delayed successor is still in the group.
Y_UNIT_TEST(FifoReadDelayedMessageWhenHeadExpiresAfterCompact) {
    TFifoDelayEnv env;

    env.Storage.AddMessage(0, true, 7, env.Time->Now() - TDuration::Seconds(9));
    env.Storage.AddMessage(1, true, 7, env.Time->Now(), TDuration::Seconds(60));

    env.Storage.ProccessDeadlines();
    UNIT_ASSERT_VALUES_EQUAL(env.Storage.Compact(), 0);

    env.Time->Tick(TDuration::Seconds(1));

    UNIT_ASSERT(env.Read(10).empty());
}

// The consumer actor must not deliver or crash on a FIFO group whose head expired
// by retention while the next message of the group is still delayed.
Y_UNIT_TEST(FifoReadDelayedMessageAfterRetentionExpiredHead) {
    TConsumerEnv env(true, TDuration::Seconds(10));
    const auto writeTimestamp = env.Now();

    env.Runtime.Send(new IEventHandle(env.Consumer, env.Tablet, new TEvPQ::TEvEndOffsetChanged(2)));
    auto fetch = env.Runtime.GrabEdgeEvent<TEvPersQueue::TEvRequest>(TDuration::Seconds(5));
    UNIT_ASSERT(fetch);
    env.Runtime.Send(new IEventHandle(env.Consumer, env.Tablet, MakeFetchResponse({
        {.Offset = 0, .WriteTimestamp = writeTimestamp - TDuration::Seconds(5), .MessageGroupId = "group"},
        {.Offset = 1, .WriteTimestamp = writeTimestamp, .MessageGroupId = "group", .DelaySeconds = 60},
    }).Release()));
    env.ReplyKvWrite();
    env.AssertStatus(0, TStorage::EMessageStatus::Unprocessed);
    env.AssertStatus(1, TStorage::EMessageStatus::Delayed);

    env.Runtime.SimulateSleep(TDuration::Seconds(6));

    env.SendRead(TDuration::Zero(), TDuration::Seconds(30));
    auto response = env.Runtime.GrabEdgeEvent<TEvPQ::TEvMLPReadResponse>(TDuration::Seconds(5));
    UNIT_ASSERT(response);
    UNIT_ASSERT_VALUES_EQUAL(response->Record.MessageSize(), 0);
    env.AssertStatus(1, TStorage::EMessageStatus::Delayed);
}

} // Y_UNIT_TEST_SUITE(TMLPFifoDelayedReadTests)

} // namespace NKikimr::NPQ::NMLP
