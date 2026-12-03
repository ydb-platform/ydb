#include "ut_utils/topic_sdk_test_setup.h"

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/topic/executor.h>
#include <ydb/public/sdk/cpp/src/client/topic/impl/reader_metrics.h>

#include <ydb/public/sdk/cpp/tests/common/fake_metric_registry.h>

#include <library/cpp/testing/unittest/registar.h>

#include <map>
#include <mutex>
#include <optional>
#include <stdexcept>

namespace NYdb::inline Dev::NTopic::NTests {

namespace {

using NYdb::NTests::TFakeMetricRegistry;

constexpr std::string_view ReaderName = "test-reader";

constexpr auto PartitionSessionCountName = "ydb.topic.reader.partition_session.count";
constexpr auto CommitOffsetLagMaxName = "ydb.topic.reader.commit_offset.lag.max";

class TRecordingMetricRegistry : public TFakeMetricRegistry, public NMetrics::IObservableGaugeRegistry {
    using TKey = std::pair<std::string, NMetrics::TLabels>;
    using TGauges = std::multimap<TKey, TObservableGaugeCallback>;

    struct TState {
        std::mutex Lock;
        TGauges Gauges;
    };

    struct TRegistration : NMetrics::IObservableGauge {
        explicit TRegistration(std::shared_ptr<TState> state)
            : State(std::move(state))
        {}

        ~TRegistration() override {
            if (Entry) {
                std::lock_guard guard(State->Lock);
                State->Gauges.erase(*Entry);
            }
        }

        std::shared_ptr<TState> State;
        std::optional<TGauges::iterator> Entry;
    };

public:
    std::shared_ptr<NMetrics::ICounter> Counter(const std::string& name, const NMetrics::TLabels& labels,
        const std::string& description, const std::string& unit) override
    {
        auto counter = TFakeMetricRegistry::Counter(name, labels, description, unit);
        if (name.starts_with("ydb.topic.reader.") && OnCounter) {
            return OnCounter(name, counter);
        }
        return counter;
    }

    std::shared_ptr<NMetrics::IObservableGauge> ObservableGauge(
        const std::string& name, TObservableGaugeCallback callback, const NMetrics::TLabels& labels,
        const std::string&, const std::string&) override
    {
        auto registration = std::make_shared<TRegistration>(State);
        {
            std::lock_guard guard(State->Lock);
            registration->Entry = State->Gauges.emplace(TKey{name, labels}, std::move(callback));
        }
        if (OnGauge) {
            OnGauge(name);
        }
        return registration;
    }

    bool HasGauge(const std::string& name, const NMetrics::TLabels& labels) {
        std::lock_guard guard(State->Lock);
        return State->Gauges.contains(TKey{name, labels});
    }

    std::optional<double> Observe(const std::string& name, const NMetrics::TLabels& labels) {
        std::lock_guard guard(State->Lock);
        auto [begin, end] = State->Gauges.equal_range(TKey{name, labels});
        for (; begin != end; ++begin) {
            if (auto value = begin->second()) {
                return value;
            }
        }
        return std::nullopt;
    }

    std::function<std::shared_ptr<NMetrics::ICounter>(const std::string&, std::shared_ptr<NMetrics::ICounter>)> OnCounter;
    std::function<void(const std::string&)> OnGauge;

private:
    const std::shared_ptr<TState> State = std::make_shared<TState>();
};

class TCallbackCounter : public NMetrics::ICounter {
public:
    explicit TCallbackCounter(std::function<void()> onAdd)
        : OnAdd(std::move(onAdd))
    {}

    void Inc() override {
        Add(1);
    }

    void Add(std::uint64_t) override {
        OnAdd();
    }

private:
    std::function<void()> OnAdd;
};

TReadSessionSettings MakeReadSettings(TTopicSdkTestSetup& setup, const std::string& readerName,
                                      std::optional<ui64> partitionId = std::nullopt) {
    TTopicReadSettings topic(setup.GetTopicPath());
    if (partitionId) {
        topic.AppendPartitionIds(*partitionId);
    }
    return TReadSessionSettings()
        .ConsumerName(setup.GetConsumerName())
        .AppendTopics(std::move(topic))
        .ReaderName(readerName);
}

TReadSessionEvent::TEvent GetNextEvent(IReadSession& reader) {
    UNIT_ASSERT_C(reader.WaitEvent().Wait(TDuration::Seconds(10)), "Timed out waiting for a read session event");
    auto event = reader.GetEvent(false);
    UNIT_ASSERT(event);
    return std::move(*event);
}

void ExpectPartitionStart(IReadSession& reader) {
    const auto event = GetNextEvent(reader);
    UNIT_ASSERT_C(std::holds_alternative<TReadSessionEvent::TStartPartitionSessionEvent>(event), DebugString(event));
}

void ExpectDuplicateName(IReadSession& reader) {
    const auto event = GetNextEvent(reader);
    const auto* closed = std::get_if<TSessionClosedEvent>(&event);
    UNIT_ASSERT_C(closed, DebugString(event));
    const auto issues = closed->GetIssues().ToString();
    UNIT_ASSERT_EQUAL_C(closed->GetStatus(), EStatus::BAD_REQUEST, issues);
    const std::string readerName(ReaderName);
    UNIT_ASSERT_STRING_CONTAINS(issues, readerName);
}

std::string ReadAndCommit(IReadSession& reader, std::uint64_t messageCount) {
    std::string topicPath;
    for (;;) {
        reader.WaitEvent().Wait();
        auto event = reader.GetEvent(false);
        if (!event) {
            continue;
        }
        if (auto* start = std::get_if<TReadSessionEvent::TStartPartitionSessionEvent>(&*event)) {
            topicPath = start->GetPartitionSession()->GetTopicPath();
            start->Confirm();
        } else if (auto* data = std::get_if<TReadSessionEvent::TDataReceivedEvent>(&*event)) {
            data->Commit();
        } else if (auto* ack = std::get_if<TReadSessionEvent::TCommitOffsetAcknowledgementEvent>(&*event)) {
            if (ack->GetCommittedOffset() == messageCount) {
                return topicPath;
            }
        } else {
            UNIT_FAIL("Unexpected event: " << DebugString(*event));
        }
    }
}

} // namespace

Y_UNIT_TEST_SUITE(ReaderMetrics) {
    Y_UNIT_TEST(RegistrationCanReenterWithoutLosingPendingMessages) {
        auto registry = std::make_shared<TRecordingMetricRegistry>();
        TReaderMetrics metrics(registry, {});
        auto topic = metrics.GetTopic("/Root/topic");
        registry->OnCounter = [&](const std::string& name, std::shared_ptr<NMetrics::ICounter> counter) {
            if (name == "ydb.topic.reader.received.messages") {
                topic->ReceivedMessages.Add(2);
                metrics.Flush();
            }
            return counter;
        };

        topic->ReceivedMessages.Add(1);
        metrics.Flush();
        auto counter = registry->GetCounter("ydb.topic.reader.received.messages", {{"topic", "/Root/topic"}});
        UNIT_ASSERT(counter);
        UNIT_ASSERT_VALUES_EQUAL(counter->Get(), 3);
        UNIT_ASSERT_VALUES_EQUAL(counter->AddCalls(), 1);
    }

    Y_UNIT_TEST(BackendFailureLeavesOtherCountersUsable) {
        auto registry = std::make_shared<TRecordingMetricRegistry>();
        registry->OnCounter = [](const std::string& name, std::shared_ptr<NMetrics::ICounter> counter)
            -> std::shared_ptr<NMetrics::ICounter> {
            if (name == "ydb.topic.reader.received.messages") {
                throw std::runtime_error("registration failed");
            }
            if (name == "ydb.topic.reader.delivered.messages") {
                return {};
            }
            if (name == "ydb.topic.reader.commit.queued") {
                return std::make_shared<TCallbackCounter>([] { throw std::runtime_error("update failed"); });
            }
            return counter;
        };
        TReaderMetrics metrics(registry, {});
        auto topic = metrics.GetTopic("/Root/topic");
        topic->ReceivedMessages.Add(5);
        topic->DeliveredMessages.Add(5);
        topic->CommitQueued.Add(5);
        topic->CommitAcknowledged.Add(5);
        metrics.Flush();
        auto ack = registry->GetCounter("ydb.topic.reader.commit.acknowledged", {{"topic", "/Root/topic"}});
        UNIT_ASSERT(ack);
        UNIT_ASSERT_VALUES_EQUAL(ack->Get(), 5);
    }

    Y_UNIT_TEST(CountsReadAndCommittedMessages) {
        TTopicSdkTestSetup setup(TEST_CASE_NAME);
        for (int i = 0; i < 3; ++i) {
            setup.Write("message");
        }

        auto registry = std::make_shared<TFakeMetricRegistry>();
        TDriver driver(setup.MakeDriverConfig().SetMetricRegistry(registry));
        auto reader = TTopicClient(driver).CreateReadSession(MakeReadSettings(setup, std::string(ReaderName)));
        const auto topicPath = ReadAndCommit(*reader, 3);

        const NMetrics::TLabels labels{
            {"endpoint", setup.GetEndpoint()},
            {"database", setup.GetDatabase()},
            {"consumer", setup.GetConsumerName()},
            {"reader.name", std::string(ReaderName)},
            {"topic", topicPath},
        };
        for (const auto* name : {
            "ydb.topic.reader.received.messages",
            "ydb.topic.reader.delivered.messages",
            "ydb.topic.reader.commit.queued",
            "ydb.topic.reader.commit.acknowledged",
        }) {
            auto counter = registry->GetCounter(name, labels);
            UNIT_ASSERT_C(counter, name);
            UNIT_ASSERT_VALUES_EQUAL_C(counter->Get(), 3, name);
        }
        reader->Close(TDuration::Zero());
    }

    Y_UNIT_TEST(InlineGetEventDefersGaugeRegistrationAndCloseOmitsPoints) {
        TTopicSdkTestSetup setup(TEST_CASE_NAME);
        setup.Write("message");

        auto readerReady = NThreading::NewPromise<IReadSession*>();
        auto handled = NThreading::NewPromise<std::string>();
        auto registered = NThreading::NewPromise<bool>();
        auto handlerReturned = std::make_shared<std::atomic<bool>>(false);
        auto registry = std::make_shared<TRecordingMetricRegistry>();
        auto lagRegistered = NThreading::NewPromise();
        registry->OnGauge = [registered, lagRegistered, handlerReturned](const std::string& name) mutable {
            if (name == PartitionSessionCountName) {
                registered.TrySetValue(handlerReturned->load());
            } else if (name == CommitOffsetLagMaxName) {
                lagRegistered.TrySetValue();
            }
        };
        TReadSessionSettings::TEventHandlers handlers;
        handlers.HandlersExecutor(CreateSyncExecutor()).StartPartitionSessionHandler(
            [ready = readerReady.GetFuture(), handled, handlerReturned](auto& start) mutable {
                if (ready.Wait(TDuration::Seconds(10))) {
                    ready.GetValue()->GetEvent(false);
                    handlerReturned->store(true);
                    handled.TrySetValue(start.GetPartitionSession()->GetTopicPath());
                }
            });
        auto settings = MakeReadSettings(setup, std::string(ReaderName));
        settings.EventHandlers(std::move(handlers));
        TDriver driver(setup.MakeDriverConfig().SetMetricRegistry(registry));
        auto reader = TTopicClient(driver).CreateReadSession(settings);
        readerReady.SetValue(reader.get());
        const auto topicPath = handled.GetFuture();
        UNIT_ASSERT(topicPath.Wait(TDuration::Seconds(10)));
        const NMetrics::TLabels labels{
            {"endpoint", setup.GetEndpoint()},
            {"database", setup.GetDatabase()},
            {"consumer", setup.GetConsumerName()},
            {"reader.name", std::string(ReaderName)},
            {"topic", topicPath.GetValue()},
        };
        const auto countReady = registered.GetFuture();
        UNIT_ASSERT(countReady.Wait(TDuration::Seconds(10)));
        UNIT_ASSERT(countReady.GetValue());
        UNIT_ASSERT(lagRegistered.GetFuture().Wait(TDuration::Seconds(10)));
        UNIT_ASSERT(registry->Observe(PartitionSessionCountName, labels) == 1.0);
        UNIT_ASSERT(registry->Observe(CommitOffsetLagMaxName, labels) == 0.0);

        reader->Close(TDuration::Seconds(1));
        UNIT_ASSERT(!registry->Observe(PartitionSessionCountName, labels));
        UNIT_ASSERT(!registry->Observe(CommitOffsetLagMaxName, labels));
    }

    Y_UNIT_TEST(PartitionGaugesRetireAndReappearWithoutConsumer) {
        auto registry = std::make_shared<TRecordingMetricRegistry>();
        const auto settings = TReadSessionSettings().ReaderName("reader").WithoutConsumer();
        auto reader = TReaderMetrics::Create(registry, "endpoint", "/Root", settings);
        UNIT_ASSERT(reader);
        auto topic = reader->GetTopic("orders");
        const NMetrics::TLabels labels{
            {"endpoint", "endpoint"}, {"database", "/Root"}, {"reader.name", "reader"}, {"topic", "orders"},
        };
        const auto expectAbsent = [&] {
            UNIT_ASSERT(!registry->Observe(PartitionSessionCountName, labels));
            UNIT_ASSERT(!registry->Observe(CommitOffsetLagMaxName, labels));
        };

        topic->StartPartitionAssignment(1, 0);
        topic->RemovePartitionAssignment(1);
        reader->Flush(true);
        expectAbsent();
        UNIT_ASSERT(!registry->HasGauge(PartitionSessionCountName, labels));
        UNIT_ASSERT(!registry->HasGauge(CommitOffsetLagMaxName, labels));

        topic->StartPartitionAssignment(2, 10);
        topic->UpdateCommitOffsetLagMaxRequestedEnd(2, 17);
        topic->StartPartitionAssignment(3, -1);
        topic->UpdateCommitOffsetLagMaxRequestedEnd(3, 100);
        reader->Flush();
        expectAbsent();
        reader->Flush(true);
        UNIT_ASSERT(registry->Observe(PartitionSessionCountName, labels) == 2.0);
        UNIT_ASSERT(registry->Observe(CommitOffsetLagMaxName, labels) == 7.0);
        topic->UpdateCommitOffsetLagMaxAcknowledged(3, 90);
        UNIT_ASSERT(registry->Observe(CommitOffsetLagMaxName, labels) == 7.0);
        reader->Flush();
        UNIT_ASSERT(registry->Observe(CommitOffsetLagMaxName, labels) == 10.0);

        topic->RemovePartitionAssignment(2);
        topic->RemovePartitionAssignment(3);
        expectAbsent();
        reader->Flush(true);
        UNIT_ASSERT(!registry->HasGauge(PartitionSessionCountName, labels));
        UNIT_ASSERT(!registry->HasGauge(CommitOffsetLagMaxName, labels));
        topic->StartPartitionAssignment(4, 20);
        reader->Flush(true);
        UNIT_ASSERT(registry->Observe(PartitionSessionCountName, labels) == 1.0);
        UNIT_ASSERT(registry->Observe(CommitOffsetLagMaxName, labels) == 0.0);

        reader->ResetPartitionAssignments();
        expectAbsent();
        topic->StartPartitionAssignment(5, 25);
        topic->UpdateCommitOffsetLagMaxRequestedEnd(4, 999);
        reader->Flush(true);
        UNIT_ASSERT(registry->Observe(PartitionSessionCountName, labels) == 1.0);
        UNIT_ASSERT(registry->Observe(CommitOffsetLagMaxName, labels) == 0.0);
    }

    Y_UNIT_TEST(TerminalFlushDuringGaugeRegistrationRetiresBothHandles) {
        auto registry = std::make_shared<TRecordingMetricRegistry>();
        const auto settings = TReadSessionSettings().ReaderName("reader").WithoutConsumer();
        auto reader = TReaderMetrics::Create(registry, "endpoint", "/Root", settings);
        UNIT_ASSERT(reader);
        const NMetrics::TLabels labels{
            {"endpoint", "endpoint"}, {"database", "/Root"}, {"reader.name", "reader"}, {"topic", "orders"},
        };
        bool closedDuringRegistration = false;
        registry->OnGauge = [&](const std::string& name) {
            if (name == PartitionSessionCountName) {
                closedDuringRegistration = true;
                reader->MarkPartitionAssignmentsTerminal();
                reader->Flush(true);
            }
        };

        reader->GetTopic("orders")->StartPartitionAssignment(1, 0);
        reader->Flush(true);
        UNIT_ASSERT(closedDuringRegistration);
        UNIT_ASSERT(!registry->HasGauge(PartitionSessionCountName, labels));
        UNIT_ASSERT(!registry->HasGauge(CommitOffsetLagMaxName, labels));
    }

    Y_UNIT_TEST(NoPartitionGaugesWithoutRegistryOrReaderName) {
        auto registry = std::make_shared<TRecordingMetricRegistry>();
        UNIT_ASSERT(!TReaderMetrics::Create({}, "endpoint", "/Root", TReadSessionSettings().ReaderName("reader")));
        UNIT_ASSERT(!TReaderMetrics::Create(registry, "endpoint", "/Root", TReadSessionSettings()));
    }

    Y_UNIT_TEST(NoMetricsWithoutReaderName) {
        TTopicSdkTestSetup setup(TEST_CASE_NAME);
        setup.Write("message");

        auto registry = std::make_shared<TRecordingMetricRegistry>();
        std::atomic<bool> registered = false;
        registry->OnCounter = [&](const std::string&, std::shared_ptr<NMetrics::ICounter> counter) {
            registered = true;
            return counter;
        };
        TDriver driver(setup.MakeDriverConfig().SetMetricRegistry(registry));
        auto reader = TTopicClient(driver).CreateReadSession(MakeReadSettings(setup, ""));
        ReadAndCommit(*reader, 1);

        UNIT_ASSERT(!registered);
        reader->Close(TDuration::Zero());
    }

    Y_UNIT_TEST(DuplicateNameOnSharedRegistryIsRejectedAcrossDrivers) {
        TTopicSdkTestSetup setup(TEST_CASE_NAME, TTopicSdkTestSetup::MakeServerSettings(), false);
        setup.CreateTopic(TEST_TOPIC, TEST_CONSUMER, 2);

        auto registry = std::make_shared<TFakeMetricRegistry>();
        TDriver firstDriver(setup.MakeDriverConfig().SetMetricRegistry(registry));
        TDriver secondDriver(setup.MakeDriverConfig().SetMetricRegistry(registry));
        auto first = TTopicClient(firstDriver).CreateReadSession(MakeReadSettings(setup, std::string(ReaderName), 0));
        ExpectPartitionStart(*first);

        auto second = TTopicClient(secondDriver).CreateReadSession(MakeReadSettings(setup, std::string(ReaderName), 1));
        ExpectDuplicateName(*second);
    }

    Y_UNIT_TEST(NameIsReusableOnlyAfterOwningSessionIsDestroyed) {
        TTopicSdkTestSetup setup(TEST_CASE_NAME);
        auto registry = std::make_shared<TFakeMetricRegistry>();
        TDriver driver(setup.MakeDriverConfig().SetMetricRegistry(registry));
        TTopicClient client(driver);
        const auto settings = MakeReadSettings(setup, std::string(ReaderName));
        auto first = client.CreateReadSession(settings);
        ExpectPartitionStart(*first);
        first->Close(TDuration::Zero());

        auto duplicate = client.CreateReadSession(settings);
        ExpectDuplicateName(*duplicate);
        first.reset();

        auto replacement = client.CreateReadSession(settings);
        ExpectPartitionStart(*replacement);
    }

    Y_UNIT_TEST(SameNameOnDifferentRegistriesIsAllowed) {
        TTopicSdkTestSetup setup(TEST_CASE_NAME, TTopicSdkTestSetup::MakeServerSettings(), false);
        setup.CreateTopic(TEST_TOPIC, TEST_CONSUMER, 2);

        TDriver firstDriver(setup.MakeDriverConfig().SetMetricRegistry(std::make_shared<TFakeMetricRegistry>()));
        TDriver secondDriver(setup.MakeDriverConfig().SetMetricRegistry(std::make_shared<TFakeMetricRegistry>()));
        auto first = TTopicClient(firstDriver).CreateReadSession(MakeReadSettings(setup, std::string(ReaderName), 0));
        auto second = TTopicClient(secondDriver).CreateReadSession(MakeReadSettings(setup, std::string(ReaderName), 1));
        ExpectPartitionStart(*first);
        ExpectPartitionStart(*second);
    }

    Y_UNIT_TEST(EmptyNamesOnTheSameRegistryAreAllowed) {
        TTopicSdkTestSetup setup(TEST_CASE_NAME, TTopicSdkTestSetup::MakeServerSettings(), false);
        setup.CreateTopic(TEST_TOPIC, TEST_CONSUMER, 2);

        TDriver driver(setup.MakeDriverConfig().SetMetricRegistry(std::make_shared<TFakeMetricRegistry>()));
        TTopicClient client(driver);
        auto first = client.CreateReadSession(MakeReadSettings(setup, "", 0));
        auto second = client.CreateReadSession(MakeReadSettings(setup, "", 1));
        ExpectPartitionStart(*first);
        ExpectPartitionStart(*second);
    }

    Y_UNIT_TEST(DeliveredCounterCanRequestCloseFromAnInlineHandler) {
        TTopicSdkTestSetup setup(TEST_CASE_NAME);
        setup.Write("message");

        auto requestClose = NThreading::NewPromise();
        auto handled = NThreading::NewPromise<ui64>();
        auto registry = std::make_shared<TRecordingMetricRegistry>();
        registry->OnCounter = [&](const std::string& name, std::shared_ptr<NMetrics::ICounter> counter)
            -> std::shared_ptr<NMetrics::ICounter> {
            if (name == "ydb.topic.reader.delivered.messages") {
                return std::make_shared<TCallbackCounter>([requestClose]() mutable { requestClose.TrySetValue(); });
            }
            return counter;
        };

        TReadSessionSettings::TEventHandlers handlers;
        handlers.HandlersExecutor(CreateSyncExecutor()).DataReceivedHandler(
            [handled](TReadSessionEvent::TDataReceivedEvent& data) mutable {
                handled.TrySetValue(data.GetMessages().size());
            });
        auto settings = MakeReadSettings(setup, std::string(ReaderName));
        settings.DecompressionExecutor(CreateSyncExecutor()).EventHandlers(std::move(handlers));
        TDriver driver(setup.MakeDriverConfig().SetMetricRegistry(registry));
        auto reader = TTopicClient(driver).CreateReadSession(settings);
        auto event = reader->GetEvent(true);
        UNIT_ASSERT(event);
        auto* start = std::get_if<TReadSessionEvent::TStartPartitionSessionEvent>(&*event);
        UNIT_ASSERT(start);
        start->Confirm();

        // The backend requests shutdown on the SDK thread. The application performs the blocking close.
        UNIT_ASSERT(requestClose.GetFuture().Wait(TDuration::Seconds(10)));
        UNIT_ASSERT(reader->Close(TDuration::Seconds(10)));
        UNIT_ASSERT(handled.GetFuture().Wait(TDuration::Seconds(10)));
        UNIT_ASSERT_VALUES_EQUAL(handled.GetFuture().GetValueSync(), 1);
    }

    Y_UNIT_TEST(CounterCanCloseReaderFromReadCallback) {
        TTopicSdkTestSetup setup(TEST_CASE_NAME);
        setup.Write("message");

        std::shared_ptr<IReadSession> reader;
        auto closed = NThreading::NewPromise();
        auto registry = std::make_shared<TRecordingMetricRegistry>();
        registry->OnCounter = [&](const std::string& name, std::shared_ptr<NMetrics::ICounter> counter)
            -> std::shared_ptr<NMetrics::ICounter>
        {
            if (name != "ydb.topic.reader.received.messages") {
                return counter;
            }
            return std::make_shared<TCallbackCounter>([&] {
                reader->Close(TDuration::Zero());
                closed.TrySetValue();
            });
        };

        TDriver driver(setup.MakeDriverConfig().SetMetricRegistry(registry));
        reader = TTopicClient(driver).CreateReadSession(MakeReadSettings(setup, std::string(ReaderName)));
        auto event = reader->GetEvent(true);
        UNIT_ASSERT(event);
        auto* start = std::get_if<TReadSessionEvent::TStartPartitionSessionEvent>(&*event);
        UNIT_ASSERT_C(start, DebugString(*event));
        start->Confirm();

        UNIT_ASSERT(closed.GetFuture().Wait(TDuration::Seconds(60)));
        reader.reset();
    }
}

} // namespace NYdb::NTopic::NTests
