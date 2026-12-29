#include <ydb/library/actors/testlib/test_runtime.h>
#include <ydb/library/services/services.pb.h>
#include <ydb/library/yql/dq/actors/common/retry_queue.h>
#include <ydb/library/yql/providers/common/http_gateway/mock/yql_http_mock_gateway.h>
#include <ydb/library/yql/providers/s3/actors/yql_s3_source_queue.h>
#include <ydb/library/yql/providers/s3/events/events.h>

#include <library/cpp/testing/unittest/registar.h>

#include <future>

using namespace NActors;
using namespace NYql;
using namespace NYql::NDq;

namespace {

using TRequest = TEvS3Provider::TEvGetNextBatch;
using TBatch = TEvS3Provider::TEvObjectPathBatch;
using TAck = TEvS3Provider::TEvAck;
using TUpdate = TEvS3Provider::TEvUpdateConsumersCount;

size_t Count(const TBatch& batch) {
    return batch.Record.ObjectPathsSize();
}

bool Finished(const TBatch& batch) {
    return batch.Record.GetNoMoreFiles();
}

TString Item(const TBatch& batch) {
    return batch.Record.GetObjectPaths(0).GetPath();
}

struct TFixture: public NUnitTest::TBaseFixture {
    TTestActorRuntimeBase Runtime{ 2 };
    TActorId QueueId;
    TActorId Consumer;
    std::deque<THolder<IEventHandle>> Responses;
    ui32 Unsubscribes = 0;
    std::deque<THolder<IEventHandle>> DisconnectDeadlines;

    TFixture() {
        Runtime.Initialize();
        Runtime.GetLogSettings(0)->Append(
            NKikimrServices::EServiceKikimr_MIN, NKikimrServices::EServiceKikimr_MAX, NKikimrServices::EServiceKikimr_Name);
        Consumer = Runtime.AllocateEdgeActor(1);
        // Keep transport deterministic: capture remote output and drive connection
        // notifications explicitly, without a live interconnect or wall-clock timers.
        Runtime.SetEventFilter([&](TTestActorRuntimeBase&, TAutoPtr<IEventHandle>& ev) {
            if (ev->Sender == QueueId) {
                if (ev->Type == TEvents::TEvUnsubscribe::EventType) {
                    ++Unsubscribes;
                    return true;
                }
                if (ev->Type >= TEvS3Provider::EvBegin && ev->Type < TEvS3Provider::EvEnd) {
                    Responses.emplace_back(ev.Release());
                    return true;
                }
            }
            return false;
        });
        Runtime.SetScheduledEventFilter([&](TTestActorRuntimeBase&, TAutoPtr<IEventHandle>& ev, TDuration delay, TInstant&) {
            if (ev->Recipient == QueueId && ev->GetTypeRewrite() == TEvents::TEvWakeup::EventType) {
                UNIT_ASSERT_VALUES_EQUAL(delay, TDuration::Minutes(2));
                DisconnectDeadlines.emplace_back(ev.Release());
                return true;
            }
            return ev->Sender == QueueId;
        });
    }

    void Pump() {
        Runtime.SimulateSleep(TDuration::MilliSeconds(1));
    }

    void Start(ui32 items, ui64 consumers = 1, bool useRuntimeListing = true, bool deferredListing = false) {
        NS3Details::TPathList paths;
        for (ui32 i = 0; i < items; ++i) {
            paths.emplace_back(TStringBuilder() << "object-" << i, 100, false, i);
        }
        QueueId = Runtime.Register(CreateS3FileQueueActor("test", std::move(paths), 1000, 1000, 1000, useRuntimeListing, consumers, 1000, 1,
            nullptr, nullptr, "", TS3Credentials{}, "*", NS3Lister::ES3PatternVariant::FilePattern, NS3Lister::ES3PatternType::Wildcard, false,
            nullptr, deferredListing));
        Pump();
    }

    template <class T>
    void Send(T* event, ui64 seqNo, ui64 confirmed = 0, TActorId consumer = {}) {
        event->Record.MutableTransportMeta()->SetSeqNo(seqNo);
        event->Record.MutableTransportMeta()->SetConfirmedSeqNo(confirmed);
        Runtime.Send(new IEventHandle(QueueId, consumer ? consumer : Consumer, event));
        Pump();
    }

    void Connect() {
        Runtime.Send(IEventHandle::Create(QueueId, Consumer, NActors::NewEvent<TEvInterconnect::TEvNodeConnected>(Consumer.NodeId())));
        Pump();
    }

    void Disconnect() {
        Runtime.Send(IEventHandle::Create(QueueId, Consumer, NActors::NewEvent<TEvInterconnect::TEvNodeDisconnected>(Consumer.NodeId())));
        Pump();
    }

    void ExpireDeadline() {
        UNIT_ASSERT(!DisconnectDeadlines.empty());
        Runtime.Send(DisconnectDeadlines.front().Release());
        DisconnectDeadlines.pop_front();
        Pump();
    }

    void Reconnect() {
        Runtime.Send(IEventHandle::Create(QueueId, Consumer, NActors::NewEvent<TEvInterconnect::TEvNodeDisconnected>(Consumer.NodeId())));
        Pump();
        Connect();
    }

    template <class T = TBatch>
    THolder<T> Pop(ui64 seqNo, ui64 confirmed, TActorId consumer = {}) {
        UNIT_ASSERT_C(!Responses.empty(), "Expected queue response");
        auto event = std::move(Responses.front());
        Responses.pop_front();
        UNIT_ASSERT_VALUES_EQUAL(event->Type, T::EventType);
        UNIT_ASSERT_VALUES_EQUAL(event->Recipient, consumer ? consumer : Consumer);
        auto response = event->Release<T>();
        UNIT_ASSERT_VALUES_EQUAL(response->Record.GetTransportMeta().GetSeqNo(), seqNo);
        UNIT_ASSERT_VALUES_EQUAL(response->Record.GetTransportMeta().GetConfirmedSeqNo(), confirmed);
        return THolder<T>(response.Release());
    }

    void AssertStopped() {
        auto edge = Runtime.AllocateEdgeActor();
        Runtime.Send(IEventHandle::Create(QueueId, edge, NActors::NewEvent<TEvents::TEvWakeup>(), IEventHandle::FlagTrackDelivery));
        auto event = Runtime.GrabEdgeEvent<TEvents::TEvUndelivered>(edge, TDuration::Seconds(1));
        UNIT_ASSERT(event);
        UNIT_ASSERT_VALUES_EQUAL(event->Get()->Reason, TEvents::TEvUndelivered::ReasonActorUnknown);
    }
};

}   // namespace

Y_UNIT_TEST_SUITE(TS3SourceQueueRetry) {
    Y_UNIT_TEST_F(DisconnectedConsumerFailsWholeQueue, TFixture) {
        Start(4, 2);
        Send(new TRequest(), 1);
        Connect();
        Pop(1, 1);
        // A surviving consumer must receive an error, not the lost consumer's
        // batch or successful end of input.
        const auto survivor = Runtime.AllocateEdgeActor();
        Send(new TUpdate(0), 1, 0, survivor);
        Responses.clear();
        Disconnect();
        Disconnect();
        UNIT_ASSERT_VALUES_EQUAL(DisconnectDeadlines.size(), 1);
        ExpireDeadline();
        UNIT_ASSERT_VALUES_EQUAL(Responses.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(Responses.front()->Type, TEvS3Provider::TEvObjectPathReadError::EventType);
        UNIT_ASSERT_VALUES_EQUAL(Responses.front()->Recipient, survivor);
        AssertStopped();
        // Returning consumers cannot obtain successful completion from a new
        // session after their unacknowledged data was discarded.
        // Use the local consumer to observe ActorUnknown without live interconnect.
        Runtime.Send(new IEventHandle(QueueId, survivor, new TRequest(), IEventHandle::FlagTrackDelivery));
        auto undelivered = Runtime.GrabEdgeEvent<TEvents::TEvUndelivered>(survivor, TDuration::Seconds(1));
        UNIT_ASSERT(undelivered);
        UNIT_ASSERT_VALUES_EQUAL(undelivered->Get()->Reason, TEvents::TEvUndelivered::ReasonActorUnknown);
    }

    Y_UNIT_TEST_F(ReconnectInvalidatesOldDisconnectDeadline, TFixture) {
        Start(3);
        Send(new TRequest(), 1);
        Connect();
        const auto original = Pop(1, 1)->Record.SerializeAsString();
        Disconnect();
        Connect();
        UNIT_ASSERT_VALUES_EQUAL(Pop(1, 1)->Record.SerializeAsString(), original);
        Disconnect();
        UNIT_ASSERT_VALUES_EQUAL(DisconnectDeadlines.size(), 2);
        ExpireDeadline();   // First outage's timer must not expire the second outage.
        Connect();
        UNIT_ASSERT_VALUES_EQUAL(Pop(1, 1)->Record.SerializeAsString(), original);
        ExpireDeadline();   // Second outage has also recovered.
        Send(new TRequest(), 2, 1);
        UNIT_ASSERT_VALUES_EQUAL(Item(*Pop(2, 2)), "object-1");
    }

    Y_UNIT_TEST_F(UndeliveredDisconnectStartsDeadline, TFixture) {
        Start(2);
        Send(new TRequest(), 1);
        Connect();
        Pop(1, 1);
        for (unsigned i = 0; i != 2; ++i) {
            Runtime.Send(
                new IEventHandle(QueueId, Consumer, new TEvents::TEvUndelivered(TBatch::EventType, TEvents::TEvUndelivered::Disconnected)));
            Pump();
        }
        UNIT_ASSERT_VALUES_EQUAL(DisconnectDeadlines.size(), 1);
        ExpireDeadline();
        AssertStopped();
    }

    Y_UNIT_TEST_F(LostResponseReplaysOriginalItems, TFixture) {
        Start(2);
        Send(new TRequest(), 1);
        Connect();
        auto first = Pop(1, 1);
        UNIT_ASSERT_VALUES_EQUAL(Count(*first), 1);
        UNIT_ASSERT(!Finished(*first));
        const auto original = first->Record.SerializeAsString();

        // The request was delivered, but its response was lost. Replaying the
        // request must not consume a different item or enqueue another response.
        Send(new TRequest(), 1);
        UNIT_ASSERT(Responses.empty());
        Reconnect();
        UNIT_ASSERT_VALUES_EQUAL(Pop(1, 1)->Record.SerializeAsString(), original);
        UNIT_ASSERT(Responses.empty());

        Send(new TRequest(), 2, 1);
        auto second = Pop(2, 2);
        UNIT_ASSERT_VALUES_EQUAL(Count(*second), 1);
        UNIT_ASSERT(Finished(*second));
        UNIT_ASSERT_VALUES_UNEQUAL(Item(*first), Item(*second));
    }

    Y_UNIT_TEST_F(RequestDoesNotWaitForEarlierControlEvent, TFixture) {
        Start(2);
        // One batch request is in flight, but it overtakes a control ACK.
        Send(new TRequest(), 2);
        Connect();
        auto first = Pop(1, 0);
        UNIT_ASSERT_VALUES_EQUAL(Count(*first), 1);
        Send(new TRequest(), 2);
        UNIT_ASSERT(Responses.empty());

        // Filling the gap confirms both events without processing the request twice.
        Send(new TAck(), 1, 1);
        Send(new TRequest(), 3, 1);
        auto second = Pop(2, 3);
        UNIT_ASSERT_VALUES_UNEQUAL(Item(*first), Item(*second));
        Send(new TRequest(), 3, 2);
        Reconnect();
        UNIT_ASSERT(Responses.empty());
    }

    Y_UNIT_TEST_F(FinalResponseWaitsForPeerAcknowledgment, TFixture) {
        Start(1);
        Send(new TRequest(), 1);
        Connect();
        UNIT_ASSERT(Finished(*Pop(1, 1)));
        // The second request confirms exhaustion, but its empty response still
        // has to survive reconnect until the reader acknowledges receiving it.
        Send(new TRequest(), 2, 1);
        auto final = Pop(2, 2);
        UNIT_ASSERT_VALUES_EQUAL(Count(*final), 0);
        UNIT_ASSERT(Finished(*final));
        Reconnect();
        UNIT_ASSERT_VALUES_EQUAL(Pop(2, 2)->Record.SerializeAsString(), final->Record.SerializeAsString());
        Send(new TAck(), 3, 2);
        AssertStopped();
    }

    Y_UNIT_TEST_F(DuplicateRequestCanAcknowledgeFinalResponse, TFixture) {
        Start(0);
        Send(new TRequest(), 1);
        Connect();
        Pop(1, 1);
        Send(new TRequest(), 2, 1);
        Pop(2, 2);
        Send(new TRequest(), 2, 2);
        UNIT_ASSERT(Responses.empty());
        AssertStopped();
    }

    Y_UNIT_TEST_F(ConsumersHaveIndependentSequences, TFixture) {
        Start(2, 2);
        auto other = Runtime.AllocateEdgeActor(1);
        Send(new TRequest(), 1);
        Send(new TRequest(), 1, 0, other);
        Connect();
        // Hash-map iteration can replay either consumer first.
        UNIT_ASSERT_VALUES_EQUAL(Responses.size(), 2);
        THashSet<TString> items;
        while (!Responses.empty()) {
            auto recipient = Responses.front()->Recipient;
            items.insert(Item(*Pop(1, 1, recipient)));
        }
        UNIT_ASSERT_VALUES_EQUAL(items.size(), 2);
        Send(new TAck(), 2, 1);
        Reconnect();
        UNIT_ASSERT_VALUES_EQUAL(Responses.size(), 1);
        Pop(1, 1, other);
    }

    Y_UNIT_TEST_F(DeadConsumerKeepsOtherConsumersSubscription, TFixture) {
        Start(2, 2);
        auto other = Runtime.AllocateEdgeActor(1);
        Send(new TRequest(), 1);
        Send(new TRequest(), 1, 0, other);
        Connect();
        Responses.clear();
        Runtime.Send(
            new IEventHandle(QueueId, Consumer, new TEvents::TEvUndelivered(TBatch::EventType, TEvents::TEvUndelivered::ReasonActorUnknown)));
        Pump();
        UNIT_ASSERT_VALUES_EQUAL(Unsubscribes, 0);
        Reconnect();
        UNIT_ASSERT_VALUES_EQUAL(Responses.size(), 1);
        Pop(1, 1, other);
    }

    Y_UNIT_TEST_F(UnorderedReaderHandlesAckBeforeDataWithoutLosingData, TFixture) {
        Start(1);
        Send(new TRequest(), 1);
        Connect();
        auto data = Pop(1, 1);
        Send(new TUpdate(0), 2);
        auto ack = Pop<TAck>(2, 2);

        TRetryEventsQueue reader;
        reader.Init("test", Consumer, Consumer, /* eventQueueId */ 0, /* keepAlive */ false, /* useConnect */ false, /* ordered */ false);
        reader.OnNewRecipientId(QueueId, /* unsubscribe */ false);
        UNIT_ASSERT(reader.OnEventReceived(ack.Get()));
        UNIT_ASSERT(reader.OnEventReceived(data.Get()));
        UNIT_ASSERT_VALUES_EQUAL(Count(*data), 1);
        UNIT_ASSERT(!reader.OnEventReceived(ack.Get()));
        UNIT_ASSERT(!reader.OnEventReceived(data.Get()));

        // Acknowledging requests is independent of retaining their data replies.
        Reconnect();
        UNIT_ASSERT_VALUES_EQUAL(Pop(1, 2)->Record.GetTransportMeta().GetSeqNo(), 1);
        Pop<TAck>(2, 2);
        UNIT_ASSERT(Responses.empty());
    }

    Y_UNIT_TEST_F(LocalConsumerCompletesWithoutTransportSequence, TFixture) {
        Consumer = Runtime.AllocateEdgeActor(0);
        Start(1);
        Send(new TRequest(), 0);
        UNIT_ASSERT_VALUES_EQUAL(Count(*Pop(0, 0)), 1);
        Send(new TRequest(), 0);
        UNIT_ASSERT_VALUES_EQUAL(Count(*Pop(0, 0)), 0);
        AssertStopped();
    }

    Y_UNIT_TEST_F(FirstBatchDoesNotWaitForOtherPrefixes, TFixture) {
        Consumer = Runtime.AllocateEdgeActor(0);
        ui32 requests = 0;
        auto gateway = IHTTPMockGateway::Make();
        gateway->AddDefaultResponse([&requests](TString, IHTTPGateway::THeaders, TString) {
            if (++requests > 1) {
                return IHTTPGateway::TResult(IHTTPGateway::TContent(
                    "<ListBucketResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">"
                    "<IsTruncated>false</IsTruncated><MaxKeys>1000</MaxKeys><KeyCount>0</KeyCount></ListBucketResult>", 200));
            }
            return IHTTPGateway::TResult(
                IHTTPGateway::TContent("<ListBucketResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">"
                                       "<IsTruncated>false</IsTruncated><MaxKeys>1000</MaxKeys><KeyCount>1</KeyCount><Contents>"
                                       "<Key>prefix/object</Key><Size>100</Size></Contents></ListBucketResult>", 200));
        });
        NS3Details::TPathList prefixes{ { "empty/", 0, true, 0 }, { "prefix/", 0, true, 1 } };
        QueueId = Runtime.Register(CreateS3FileQueueActor("test", std::move(prefixes), 0, 1000, 1000, true, 1, 1000, 2, gateway,
            IHTTPGateway::TRetryPolicy::GetNoRetryPolicy(), "http://bucket/", TS3Credentials{}, "*", NS3Lister::ES3PatternVariant::FilePattern,
            NS3Lister::ES3PatternType::Wildcard, false, nullptr, /* deferredListing */ true));
        Pump();
        UNIT_ASSERT_VALUES_EQUAL(requests, 0);

        Send(new TRequest(), 0);
        UNIT_ASSERT_VALUES_EQUAL(requests, 1);
        const auto data = Pop(0, 0);
        UNIT_ASSERT_VALUES_EQUAL(Count(*data), 1);
        UNIT_ASSERT_VALUES_EQUAL(Item(*data), "prefix/object");
        UNIT_ASSERT(!Finished(*data));

        Send(new TUpdate(0, /* finished */ true), 0);
        AssertStopped();
    }

    Y_UNIT_TEST_F(BufferedBatchDoesNotWaitForOutstandingListing, TFixture) {
        Consumer = Runtime.AllocateEdgeActor(0);
        auto gateway = IHTTPMockGateway::Make();
        std::deque<IHTTPGateway::TOnResult> listRequests;
        gateway->SetDefaultDownloadHandler([&listRequests](TString, IHTTPGateway::THeaders, TString, IHTTPGateway::TOnResult callback) {
            listRequests.push_back(std::move(callback));
        });
        NS3Details::TPathList prefixes{ { "last/", 0, true, 0 }, { "first/", 0, true, 1 } };
        QueueId = Runtime.Register(CreateS3FileQueueActor("test", std::move(prefixes), 3, 1000, 1000, true, 1, 1000, 1, gateway,
            IHTTPGateway::TRetryPolicy::GetNoRetryPolicy(), "http://bucket/", TS3Credentials{}, "*", NS3Lister::ES3PatternVariant::FilePattern,
            NS3Lister::ES3PatternType::Wildcard, false, nullptr, /* deferredListing */ true));

        Send(new TRequest(), 0);
        UNIT_ASSERT_VALUES_EQUAL(listRequests.size(), 1);
        auto first = std::move(listRequests.front());
        listRequests.pop_front();
        first(
            IHTTPGateway::TResult(IHTTPGateway::TContent("<ListBucketResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">"
                                                         "<IsTruncated>false</IsTruncated><MaxKeys>1000</MaxKeys><KeyCount>2</KeyCount>"
                                                         "<Contents><Key>first/a</Key><Size>100</Size></Contents>"
                                                         "<Contents><Key>first/b</Key><Size>100</Size></Contents></ListBucketResult>", 200)));
        Pump();
        UNIT_ASSERT_VALUES_EQUAL(Item(*Pop(0, 0)), "first/b");
        UNIT_ASSERT_VALUES_EQUAL(listRequests.size(), 1);

        // Release the S3 response after the second batch. The timeout prevents a regression from hanging the test.
        auto release = NThreading::NewPromise();
        auto response = std::async(std::launch::async, [ready = release.GetFuture(), last = std::move(listRequests.front())] {
            const bool released = ready.Wait(TDuration::Seconds(5));
            last(
                IHTTPGateway::TResult(IHTTPGateway::TContent("<ListBucketResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">"
                                                             "<IsTruncated>false</IsTruncated><MaxKeys>1000</MaxKeys><KeyCount>1</KeyCount>"
                                                             "<Contents><Key>last/c</Key><Size>100</Size></Contents></ListBucketResult>", 200)));
            return released;
        });
        listRequests.pop_front();
        Send(new TRequest(), 0);
        const auto second = Pop(0, 0);
        UNIT_ASSERT_VALUES_EQUAL(Item(*second), "first/a");
        UNIT_ASSERT(!Finished(*second));

        release.SetValue();
        UNIT_ASSERT_C(response.get(), "The second batch waited for the outstanding LIST");
        Pump();
        Send(new TRequest(), 0);
        const auto last = Pop(0, 0);
        UNIT_ASSERT_VALUES_EQUAL(Item(*last), "last/c");
        UNIT_ASSERT(Finished(*last));
        Send(new TRequest(), 0);
        Pop(0, 0);
        AssertStopped();
    }

    Y_UNIT_TEST_F(QueueStopsWhenAllReadersLeaveBeforeEof, TFixture) {
        Consumer = Runtime.AllocateEdgeActor(0);
        const auto second = Runtime.AllocateEdgeActor(0);
        Start(4, 3, /* useRuntimeListing */ true, /* deferredListing */ true);
        Send(new TRequest(), 0);
        UNIT_ASSERT(!Finished(*Pop(0, 0)));
        Send(new TRequest(), 0, 0, second);
        UNIT_ASSERT(!Finished(*Pop(0, 0, second)));

        Send(new TUpdate(1, /* finished */ true), 0);
        // The departed reader owned two ranges. Its delayed initial update must not charge the same range twice.
        Send(new TUpdate(1), 0);
        UNIT_ASSERT(Responses.empty());
        UNIT_ASSERT(Runtime.FindActor(QueueId));
        Send(new TUpdate(0, /* finished */ true), 0, 0, second);
        AssertStopped();
    }

    Y_UNIT_TEST_F(ListingErrorSurvivesReconnect, TFixture) {
        auto gateway = IHTTPMockGateway::Make();
        gateway->AddDefaultResponse([](TString, IHTTPGateway::THeaders, TString) {
            return IHTTPGateway::TResult(
                IHTTPGateway::TContent("<ListBucketResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">"
                                       "<IsTruncated>false</IsTruncated><MaxKeys>1000</MaxKeys><KeyCount>1</KeyCount><Contents>"
                                       "<Key>object</Key><Size>2000</Size></Contents></ListBucketResult>", 200));
        });
        QueueId = Runtime.Register(CreateS3FileQueueActor("test", NS3Details::TPathList{ { "", 0, true, 0 } }, 1000, 1000, 2000, true, 1, 1000,
            1, gateway, IHTTPGateway::TRetryPolicy::GetNoRetryPolicy(), "http://bucket/", TS3Credentials{}, "*",
            NS3Lister::ES3PatternVariant::FilePattern, NS3Lister::ES3PatternType::Wildcard, false));
        Pump();
        Send(new TRequest(), 1);
        Connect();
        auto error = Pop<TEvS3Provider::TEvObjectPathReadError>(1, 1);
        UNIT_ASSERT_C(error->Record.GetFatalCode() == NDqProto::StatusIds::PRECONDITION_FAILED, error->Record.DebugString());
        UNIT_ASSERT(error->Record.IssuesSize());
        Send(new TRequest(), 1);
        Reconnect();
        UNIT_ASSERT_VALUES_EQUAL(
            Pop<TEvS3Provider::TEvObjectPathReadError>(1, 1)->Record.SerializeAsString(), error->Record.SerializeAsString());
        UNIT_ASSERT(Responses.empty());
    }
}

Y_UNIT_TEST_SUITE(TS3FileQueue) {
    // The owning read actor stops its local queue with TEvPoison
    // even after it has connected (the runtime-listing PoisonTimeout rule does not apply).
    Y_UNIT_TEST_F(LocalQueueStopsOnOwnerPoison, TFixture) {
        Consumer = Runtime.AllocateEdgeActor(0);
        Start(3, 1, /* useRuntimeListing */ false);
        Send(new TRequest(), 0);
        UNIT_ASSERT(!Finished(*Pop(0, 0)));
        Runtime.Send(new IEventHandle(QueueId, Consumer, new TEvents::TEvPoison()));
        Pump();
        AssertStopped();
    }

    // Runtime listing: the PoisonTimeout safety net is ignored while all consumers are connected.
    Y_UNIT_TEST_F(SharedQueueIgnoresPoisonTimeoutWithConnectedConsumers, TFixture) {
        Start(3);
        Send(new TRequest(), 1);
        Connect();
        Pop(1, 1);
        Runtime.Send(new IEventHandle(QueueId, TActorId(), new TEvents::TEvPoison()));
        Pump();
        Send(new TRequest(), 2, 1);
        UNIT_ASSERT_VALUES_EQUAL(Count(*Pop(2, 2)), 1);
    }
}
