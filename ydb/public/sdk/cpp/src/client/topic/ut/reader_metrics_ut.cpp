#include "ut_utils/topic_sdk_test_setup.h"

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/topic/executor.h>
#include <ydb/public/sdk/cpp/src/client/topic/impl/reader_metrics.h>

#include <ydb/public/sdk/cpp/tests/common/fake_metric_registry.h>

#include <library/cpp/testing/unittest/registar.h>

#include <stdexcept>

namespace NYdb::inline Dev::NTopic::NTests {

namespace {

using NYdb::NTests::TFakeMetricRegistry;

constexpr std::string_view ReaderName = "test-reader";

class TRecordingMetricRegistry : public TFakeMetricRegistry {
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

    std::function<std::shared_ptr<NMetrics::ICounter>(const std::string&, std::shared_ptr<NMetrics::ICounter>)> OnCounter;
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
    Y_UNIT_TEST(ReceivedBytesUsesReaderLabelsAndIgnoresNonpositiveSizes) {
        auto registry = std::make_shared<TFakeMetricRegistry>();
        auto settings = TReadSessionSettings().ReaderName("reader").WithoutConsumer();
        auto metrics = TReaderMetrics::Create(registry, "endpoint", "/Root", settings);

        metrics->AddReceivedBytes(123);
        metrics->AddReceivedBytes(77);
        metrics->AddReceivedBytes(-1);
        metrics->AddReceivedBytes(0);
        const NMetrics::TLabels labels{
            {"endpoint", "endpoint"}, {"database", "/Root"}, {"reader.name", "reader"}};
        UNIT_ASSERT(!registry->GetCounter("ydb.topic.reader.received.bytes", labels));
        metrics->Flush();
        metrics->Flush();

        auto counter = registry->GetCounter("ydb.topic.reader.received.bytes", labels);
        UNIT_ASSERT(counter);
        UNIT_ASSERT_VALUES_EQUAL(counter->Get(), 200);
        UNIT_ASSERT_VALUES_EQUAL(counter->AddCalls(), 1);
    }

    Y_UNIT_TEST(SessionErrorsAreCanonicalAndReentrantRegistrationKeepsBothRecords) {
        using EDecision = ESessionErrorRetryDecision;
        const std::string name = "ydb.topic.reader.session.errors";
        auto registry = std::make_shared<TRecordingMetricRegistry>();
        TReaderMetrics metrics(registry, {{"reader.name", "reader"}, {"consumer", "consumer"}});
        registry->OnCounter = [&](const std::string& metric, std::shared_ptr<NMetrics::ICounter> counter) {
            if (metric == name) {
                metrics.RecordSessionError(EDecision::Retry, EStatus::TRANSPORT_UNAVAILABLE);
                metrics.Flush();
            }
            return counter;
        };

        metrics.RecordSessionError(EDecision::Retry, EStatus::TRANSPORT_UNAVAILABLE);
        const NMetrics::TLabels retryLabels{{"reader.name", "reader"}, {"consumer", "consumer"},
            {"retry_decision", "retry"}, {"status_code", "TRANSPORT_UNAVAILABLE"}, {"error.type", "transport_error"}};
        UNIT_ASSERT(!registry->GetCounter(name, retryLabels));
        metrics.Flush();
        registry->OnCounter = {};
        metrics.RecordSessionError(EDecision::Stop, EStatus::SUCCESS);
        metrics.RecordSessionError(EDecision::Stop, EStatus::BAD_REQUEST);
        metrics.RecordSessionError(EDecision::Stop, EStatus::BAD_REQUEST);
        metrics.RecordSessionError(EDecision::Retry, EStatus::TRANSPORT_UNAVAILABLE);
        metrics.Flush();

        const NMetrics::TLabels stopLabels{{"reader.name", "reader"}, {"consumer", "consumer"},
            {"retry_decision", "stop"}, {"status_code", "BAD_REQUEST"}, {"error.type", "ydb_error"}};
        auto retry = registry->GetCounter(name, retryLabels);
        auto stop = registry->GetCounter(name, stopLabels);
        UNIT_ASSERT(retry);
        UNIT_ASSERT(stop);
        UNIT_ASSERT_VALUES_EQUAL(retry->Get(), 2);
        UNIT_ASSERT_VALUES_EQUAL(stop->Get(), 1);
    }

    Y_UNIT_TEST(UndefinedAndUnrecognizedStatusesShareTheUnknownSeries) {
        auto registry = std::make_shared<TFakeMetricRegistry>();
        TReaderMetrics metrics(registry, {{"reader.name", "reader"}});
        metrics.RecordSessionError(ESessionErrorRetryDecision::Retry, EStatus::STATUS_UNDEFINED);
        metrics.RecordSessionError(ESessionErrorRetryDecision::Retry, static_cast<EStatus>(400001));
        metrics.Flush();

        auto counter = registry->GetCounter("ydb.topic.reader.session.errors", {
            {"reader.name", "reader"}, {"retry_decision", "retry"},
            {"status_code", "unknown"}, {"error.type", "ydb_error"}});
        UNIT_ASSERT(counter);
        UNIT_ASSERT_VALUES_EQUAL(counter->Get(), 2);
    }

    Y_UNIT_TEST(NormalCloseDoesNotCountAsSessionError) {
        TTopicSdkTestSetup setup(TEST_CASE_NAME);
        auto registry = std::make_shared<TRecordingMetricRegistry>();
        std::atomic<bool> observedError = false;
        registry->OnCounter = [&](const std::string& name, std::shared_ptr<NMetrics::ICounter> counter) {
            if (name == "ydb.topic.reader.session.errors") {
                observedError = true;
            }
            return counter;
        };
        TDriver driver(setup.MakeDriverConfig().SetMetricRegistry(registry));
        auto started = NThreading::NewPromise();
        TReadSessionSettings::TEventHandlers handlers;
        handlers.StartPartitionSessionHandler([started](TReadSessionEvent::TStartPartitionSessionEvent& event) mutable {
            event.Confirm();
            started.TrySetValue();
        });
        auto reader = TTopicClient(driver).CreateReadSession(
            MakeReadSettings(setup, std::string(ReaderName)).EventHandlers(std::move(handlers)));
        UNIT_ASSERT(started.GetFuture().Wait(TDuration::Seconds(10)));
        UNIT_ASSERT(reader->Close(TDuration::Seconds(10)));
        reader->GetEvent(false);
        driver.Stop(true);
        UNIT_ASSERT(!observedError);
    }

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

        NMetrics::TLabels labels{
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
        driver.Stop(true);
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
