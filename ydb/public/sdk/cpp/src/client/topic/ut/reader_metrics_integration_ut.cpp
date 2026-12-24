#include "ut_utils/reader_metrics_fixtures.h"
#include "ut_utils/reader_metrics_registry.h"
#include "ut_utils/topic_sdk_test_setup.h"

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/table/table.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/topic/executor.h>
#include <ydb/public/sdk/cpp/src/client/topic/impl/read_session_impl.ipp>

#include <ydb/public/sdk/cpp/tests/common/otel_metric_reader.h>

#include <library/cpp/testing/unittest/registar.h>
#include <library/cpp/threading/future/future.h>

#include <atomic>
#include <cstdint>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <utility>
#include <variant>
#include <vector>

namespace NYdb::inline Dev::NTopic::NTests {

namespace {

using NYdb::NTests::CommitOffsetLagMaxName;
using NYdb::NTests::PartitionSessionCountName;

// Gives registry callbacks running on SDK threads the reader that the test thread creates.
class TReaderSlot {
public:
    void Set(const std::shared_ptr<IReadSession>& reader) {
        std::lock_guard guard(Lock);
        Reader = reader;
    }

    std::shared_ptr<IReadSession> Get() {
        std::lock_guard guard(Lock);
        return Reader.lock();
    }

private:
    std::mutex Lock;
    std::weak_ptr<IReadSession> Reader;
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

NMetrics::TLabels MakeTopicLabels(TTopicSdkTestSetup& setup, const std::string& topicPath) {
    return {
        {"endpoint", setup.GetEndpoint()},
        {"database", setup.GetDatabase()},
        {"consumer", setup.GetConsumerName()},
        {"reader.name", std::string(ReaderName)},
        {"topic", topicPath},
    };
}

NMetrics::TLabels GzipLabels(TTopicSdkTestSetup& setup, const std::string& topicPath) {
    auto labels = MakeTopicLabels(setup, topicPath);
    labels.emplace("codec", "gzip");
    labels.emplace("outcome", "ok");
    return labels;
}

void WaitCounters(const TFakeMetricRegistry& registry, const NMetrics::TLabels& labels, std::int64_t value) {
    for (const auto& name : TopicCounterMetrics) {
        UNIT_ASSERT_C(registry.WaitCounter(name, labels, value), name);
    }
}

void AssertCounters(const TFakeMetricRegistry& registry, const NMetrics::TLabels& labels, std::int64_t value) {
    for (const auto& name : TopicCounterMetrics) {
        const auto counter = registry.GetCounter(name, labels);
        UNIT_ASSERT_C(counter, name);
        UNIT_ASSERT_VALUES_EQUAL_C(counter->Get(), value, name);
    }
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

std::string ConfirmPartitionStart(IReadSession& reader) {
    auto event = GetNextEvent(reader);
    auto* start = std::get_if<TReadSessionEvent::TStartPartitionSessionEvent>(&event);
    UNIT_ASSERT_C(start, DebugString(event));
    start->Confirm();
    return start->GetPartitionSession()->GetTopicPath();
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

template <class TOnMessage>
void ReadMessages(IReadSession& reader, size_t count, TOnMessage onMessage) {
    size_t read = 0;
    while (read < count) {
        auto event = GetNextEvent(reader);
        auto* data = std::get_if<TReadSessionEvent::TDataReceivedEvent>(&event);
        UNIT_ASSERT_C(data, DebugString(event));
        for (const auto& message : data->GetMessages()) {
            onMessage(message);
            ++read;
        }
    }
    UNIT_ASSERT_VALUES_EQUAL(read, count);
}

// Polls with GetEvents, so the tests that use it check the delivery counted there.
std::string ReadAndCommit(IReadSession& reader, std::uint64_t messageCount) {
    const TInstant deadline = TDuration::Seconds(60).ToDeadLine();
    std::string topicPath;
    for (;;) {
        UNIT_ASSERT_C(reader.WaitEvent().Wait(deadline), "Timed out reading and committing messages");
        for (auto& event : reader.GetEvents(false)) {
            if (auto* start = std::get_if<TReadSessionEvent::TStartPartitionSessionEvent>(&event)) {
                topicPath = start->GetPartitionSession()->GetTopicPath();
                start->Confirm();
            } else if (auto* data = std::get_if<TReadSessionEvent::TDataReceivedEvent>(&event)) {
                data->Commit();
            } else if (auto* ack = std::get_if<TReadSessionEvent::TCommitOffsetAcknowledgementEvent>(&event)) {
                if (ack->GetCommittedOffset() == messageCount) {
                    return topicPath;
                }
            } else {
                UNIT_FAIL("Unexpected event: " << DebugString(event));
            }
        }
    }
}

void CheckRegistryThreads(const std::string& testCaseName, bool inlineExecutor) {
    TTopicSdkTestSetup setup(testCaseName);
    setup.Write("message", 0, std::nullopt, std::nullopt, ECodec::GZIP);

    TThreadLog log;
    auto registry = std::make_shared<TRecordingMetricRegistry>();
    registry->OnCounter = [&log](const std::string&, std::shared_ptr<NMetrics::ICounter> counter)
        -> std::shared_ptr<NMetrics::ICounter>
    {
        log.Record();
        return std::make_shared<TCallbackCounter>(std::move(counter), [&log] { log.Record(); });
    };
    registry->BeforeHistogram = [&log] { log.Record(); };
    registry->OnHistogram = [&log](const std::string&, const NMetrics::TLabels&, std::shared_ptr<NMetrics::IHistogram> histogram)
        -> std::shared_ptr<NMetrics::IHistogram>
    {
        return std::make_shared<TCallbackHistogram>(std::move(histogram), [&log](size_t) { log.Record(); });
    };

    auto config = setup.MakeDriverConfig();
    config.SetMetricRegistry(registry);
    if (inlineExecutor) {
        config.SetExecutor(CreateSyncExecutor());
    }
    TDriver driver(config);
    auto settings = MakeReadSettings(setup, std::string(ReaderName));
    settings.DecompressionExecutor(CreateSyncExecutor());
    auto reader = TTopicClient(driver).CreateReadSession(settings);
    const auto topicPath = ReadAndCommit(*reader, 1);
    reader->Close(TDuration::Seconds(10));

    WaitCounters(*registry, MakeTopicLabels(setup, topicPath), 1);
    UNIT_ASSERT(registry->WaitUntil([&] {
        return HistogramCount(*registry, ProcessingDurationMetric, GzipLabels(setup, topicPath)) >= 1;
    }));
    reader.reset();
    driver.Stop(true);

    const auto threads = log.GetThreads();
    UNIT_ASSERT(!threads.empty());
    UNIT_ASSERT(!threads.contains(std::this_thread::get_id()));
    UNIT_ASSERT_VALUES_EQUAL(log.GetCompletionThreadCalls(), 0u);
}

} // namespace

Y_UNIT_TEST_SUITE(ReaderMetricsIntegration) {
    Y_UNIT_TEST(NormalCloseDoesNotCountAsSessionError) {
        TTopicSdkTestSetup setup(TEST_CASE_NAME);
        auto registry = std::make_shared<TRecordingMetricRegistry>();
        std::atomic<bool> observedError = false;
        registry->OnCounter = [&](const std::string& name, std::shared_ptr<NMetrics::ICounter> counter) {
            if (name == SessionErrorsMetric) {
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
        reader.reset();
        driver.Stop(true);
        UNIT_ASSERT(!observedError);
    }

    Y_UNIT_TEST(CountsReadAndCommittedMessages) {
        TTopicSdkTestSetup setup(TEST_CASE_NAME);
        for (int i = 0; i < 3; ++i) {
            setup.Write("message");
        }

        auto registry = std::make_shared<TFakeMetricRegistry>();
        TDriver driver(setup.MakeDriverConfig().SetMetricRegistry(registry));
        auto reader = TTopicClient(driver).CreateReadSession(MakeReadSettings(setup, std::string(ReaderName)));
        const auto labels = MakeTopicLabels(setup, ReadAndCommit(*reader, 3));

        WaitCounters(*registry, labels, 3);
        reader.reset();
        driver.Stop(true);
        AssertCounters(*registry, labels, 3);
        auto readerLabels = labels;
        readerLabels.erase("topic");
        UNIT_ASSERT_GT(ExportedValue(*registry, ReceivedBytesMetric, readerLabels), 0);
    }

    Y_UNIT_TEST(ExportsWithoutPollingEvents) {
        TTopicSdkTestSetup setup(TEST_CASE_NAME);
        for (int i = 0; i < 3; ++i) {
            setup.Write("message");
        }

        auto topicPath = NThreading::NewPromise<std::string>();
        TReadSessionSettings::TEventHandlers handlers;
        handlers.SimpleDataHandlers([topicPath](TReadSessionEvent::TDataReceivedEvent& data) mutable {
            topicPath.TrySetValue(data.GetPartitionSession()->GetTopicPath());
        });
        auto settings = MakeReadSettings(setup, std::string(ReaderName));
        settings.EventHandlers(handlers);

        auto registry = std::make_shared<TFakeMetricRegistry>();
        TDriver driver(setup.MakeDriverConfig().SetMetricRegistry(registry));
        auto reader = TTopicClient(driver).CreateReadSession(settings);

        UNIT_ASSERT(topicPath.GetFuture().Wait(TDuration::Seconds(60)));
        const auto labels = MakeTopicLabels(setup, topicPath.GetFuture().GetValue());
        UNIT_ASSERT(registry->WaitCounter(ReceivedMessagesMetric, labels, 3));
        UNIT_ASSERT_VALUES_EQUAL(registry->GetCounter(ReceivedMessagesMetric, labels)->Get(), 3);
    }

    // Reads three messages with GetEvent and keeps the data events, destroys the reader and stops the
    // driver. The registry does not keep its instruments; the delivered.messages one reports its
    // destruction. The kept events are then counted as a late handler would count them, after the
    // driver object is gone.
    Y_UNIT_TEST(DriverStopPublishesAndDetachesALiveStateAndIgnoresLaterHooks) {
        TTopicSdkTestSetup setup(TEST_CASE_NAME);
        for (int i = 0; i < 3; ++i) {
            setup.Write("message");
        }

        std::atomic<int> calls = 0;
        auto destroyed = NThreading::NewPromise<std::thread::id>();
        auto registry = std::make_shared<TRecordingMetricRegistry>();
        registry->OnCounter = [&calls, destroyed](const std::string& name, std::shared_ptr<NMetrics::ICounter> counter)
            -> std::shared_ptr<NMetrics::ICounter>
        {
            ++calls;
            return std::make_shared<TCallbackCounter>(std::move(counter), [&calls] { ++calls; },
                [destroyed, delivered = name == DeliveredMessagesMetric]() mutable {
                    if (delivered) {
                        destroyed.TrySetValue(std::this_thread::get_id());
                    }
                });
        };

        std::vector<TReadSessionEvent::TDataReceivedEvent> events;
        NMetrics::TLabels labels;
        int callsAtStop = 0;
        {
            TDriver driver(setup.MakeDriverConfig().SetMetricRegistry(registry));
            auto reader = TTopicClient(driver).CreateReadSession(MakeReadSettings(setup, std::string(ReaderName)));
            labels = MakeTopicLabels(setup, ConfirmPartitionStart(*reader));
            for (size_t messages = 0; messages < 3;) {
                auto event = GetNextEvent(*reader);
                auto* data = std::get_if<TReadSessionEvent::TDataReceivedEvent>(&event);
                UNIT_ASSERT_C(data, DebugString(event));
                messages += data->GetMessagesCount();
                events.push_back(std::move(*data));
            }
            reader.reset();
            driver.Stop(true);

            UNIT_ASSERT_VALUES_EQUAL(ExportedValue(*registry, ReceivedMessagesMetric, labels), 3);
            UNIT_ASSERT_VALUES_EQUAL(ExportedValue(*registry, DeliveredMessagesMetric, labels), 3);
            UNIT_ASSERT(destroyed.HasValue());
            UNIT_ASSERT(destroyed.GetFuture().GetValue() != std::this_thread::get_id());
            callsAtStop = calls.load();
        }
        for (const auto& event : events) {
            CountDeliveredMessages(event);
        }
        events.clear();
        UNIT_ASSERT_VALUES_EQUAL(calls.load(), callsAtStop);
        UNIT_ASSERT_VALUES_EQUAL(ExportedValue(*registry, DeliveredMessagesMetric, labels), 3);
    }

    Y_UNIT_TEST(ClosedSessionDoesNotBlockDriverStop) {
        TTopicSdkTestSetup setup(TEST_CASE_NAME);
        for (int i = 0; i < 3; ++i) {
            setup.Write("message");
        }

        auto registry = std::make_shared<TFakeMetricRegistry>();
        TDriver driver(setup.MakeDriverConfig().SetMetricRegistry(registry));
        auto reader = TTopicClient(driver).CreateReadSession(MakeReadSettings(setup, std::string(ReaderName)));
        const auto labels = MakeTopicLabels(setup, ReadAndCommit(*reader, 3));

        reader->Close(TDuration::Zero());
        driver.Stop(true);
        AssertCounters(*registry, labels, 3);
        reader.reset();
    }

    Y_UNIT_TEST(AssignmentGaugesAreRegisteredAndRemovedOffCallerAndGrpcThreads) {
        TTopicSdkTestSetup setup(TEST_CASE_NAME);
        setup.Write("message");

        TThreadLog log;
        auto registry = std::make_shared<TRecordingMetricRegistry>();
        registry->OnGauge = [&log](const std::string&) { log.Record(); };
        registry->OnGaugeRemoved([&log] { log.Record(); });

        TDriver driver(setup.MakeDriverConfig().SetMetricRegistry(registry));
        auto reader = TTopicClient(driver).CreateReadSession(MakeReadSettings(setup, std::string(ReaderName)));
        auto event = GetNextEvent(*reader);
        auto* start = std::get_if<TReadSessionEvent::TStartPartitionSessionEvent>(&event);
        UNIT_ASSERT_C(start, DebugString(event));
        const auto labels = MakeTopicLabels(setup, start->GetPartitionSession()->GetTopicPath());
        start->Confirm();

        UNIT_ASSERT(registry->WaitUntil([&] { return registry->HasGauge(PartitionSessionCountName, labels); }));
        UNIT_ASSERT(registry->Observe(PartitionSessionCountName, labels) == 1.0);

        reader->Close(TDuration::Seconds(10));
        reader.reset();
        driver.Stop(true);

        UNIT_ASSERT(!registry->HasGauge(PartitionSessionCountName, labels));
        UNIT_ASSERT(!registry->HasGauge(CommitOffsetLagMaxName, labels));
        const auto threads = log.GetThreads();
        UNIT_ASSERT(!threads.empty());
        UNIT_ASSERT(!threads.contains(std::this_thread::get_id()));
        UNIT_ASSERT_VALUES_EQUAL(log.GetCompletionThreadCalls(), 0u);
    }

    Y_UNIT_TEST(NoMetricsWithoutReaderName) {
        TTopicSdkTestSetup setup(TEST_CASE_NAME);
        setup.Write("message", 0, std::nullopt, std::nullopt, ECodec::GZIP);

        auto registry = std::make_shared<TRecordingMetricRegistry>();
        std::atomic<bool> registered = false;
        registry->OnCounter = [&](const std::string&, std::shared_ptr<NMetrics::ICounter> counter) {
            registered = true;
            return counter;
        };
        TDriver driver(setup.MakeDriverConfig().SetMetricRegistry(registry));
        auto settings = MakeReadSettings(setup, "");
        settings.DirectRead(true).DecompressionExecutor(CreateSyncExecutor());
        auto reader = TTopicClient(driver).CreateReadSession(settings);
        ReadAndCommit(*reader, 1);
        reader->Close(TDuration::Zero());
        driver.Stop(true); // the last pass: any state of this reader has been exported by now

        UNIT_ASSERT(!registered);
        UNIT_ASSERT_VALUES_EQUAL(registry->HistogramRegistrations.load(), 0u);
    }

    Y_UNIT_TEST(RecordsOnlyMessagesThatUseADecompressor) {
        TTopicSdkTestSetup setup(TEST_CASE_NAME);
        setup.Write("raw message");
        setup.Write("compressed message", 0, std::nullopt, std::nullopt, ECodec::GZIP);
        auto registry = std::make_shared<TRecordingMetricRegistry>();
        TDriver driver(setup.MakeDriverConfig().SetMetricRegistry(registry));
        auto settings = MakeReadSettings(setup, std::string(ReaderName));
        settings.DirectRead(true).DecompressionExecutor(CreateSyncExecutor());
        auto reader = TTopicClient(driver).CreateReadSession(settings);
        const auto labels = GzipLabels(setup, ConfirmPartitionStart(*reader));
        std::vector<std::string> messages;
        ReadMessages(*reader, 2, [&](const auto& message) { messages.push_back(message.GetData()); });
        UNIT_ASSERT_VALUES_EQUAL(messages[0], "raw message");
        UNIT_ASSERT_VALUES_EQUAL(messages[1], "compressed message");

        UNIT_ASSERT(registry->WaitUntil([&] { return HistogramCount(*registry, ProcessingDurationMetric, labels) >= 1; }));
        reader.reset();
        driver.Stop(true);
        const auto compression = registry->GetHistogram(CompressionDurationMetric, labels);
        const auto processing = registry->GetHistogram(ProcessingDurationMetric, labels);
        UNIT_ASSERT(compression && processing);
        const auto compressionSamples = compression->GetValues();
        const auto processingSamples = processing->GetValues();
        UNIT_ASSERT_VALUES_EQUAL(compressionSamples.size(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(processingSamples.size(), 1u);
        UNIT_ASSERT(compressionSamples.front() >= 0);
        UNIT_ASSERT(processingSamples.front() >= compressionSamples.front());
        UNIT_ASSERT_VALUES_EQUAL(registry->HistogramRegistrations.load(), 2u);
    }

    Y_UNIT_TEST(RecordsDecompressionErrorsFromTheReader) {
        TTopicSdkTestSetup setup(TEST_CASE_NAME);
        auto registry = std::make_shared<TRecordingMetricRegistry>();
        TDriver driver(setup.MakeDriverConfig().SetMetricRegistry(registry));
        TTopicClient client(driver);
        const std::string broken = "not a gzip stream";
        auto writer = client.CreateSimpleBlockingWriteSession(TWriteSessionSettings()
            .Path(setup.GetTopicPath()).PartitionId(0).DeduplicationEnabled(false));
        UNIT_ASSERT(writer->Write(TWriteMessage::CompressedMessage(broken, ECodec::GZIP, 100), nullptr, TDuration::Seconds(10)));
        UNIT_ASSERT(writer->Close(TDuration::Seconds(10)));

        auto settings = MakeReadSettings(setup, std::string(ReaderName));
        settings.DirectRead(true).DecompressionExecutor(CreateSyncExecutor());
        auto reader = client.CreateReadSession(settings);
        auto labels = GzipLabels(setup, ConfirmPartitionStart(*reader));
        ReadMessages(*reader, 1, [&](const auto& message) {
            UNIT_ASSERT_VALUES_EQUAL(message.GetBrokenData(), broken);
        });
        labels["outcome"] = "error";
        labels["error.type"] = "decompression_error";

        UNIT_ASSERT(registry->WaitUntil([&] { return HistogramCount(*registry, ProcessingDurationMetric, labels) >= 1; }));
        reader.reset();
        driver.Stop(true);
        const auto compressionFailure = registry->GetHistogram(CompressionDurationMetric, labels);
        const auto processingFailure = registry->GetHistogram(ProcessingDurationMetric, labels);
        UNIT_ASSERT(compressionFailure && processingFailure);
        UNIT_ASSERT_VALUES_EQUAL(compressionFailure->Count(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(processingFailure->Count(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(registry->HistogramRegistrations.load(), 2u);
    }

    Y_UNIT_TEST(ProcessingIsCompleteWhileTheInlineHandlerIsBlocked) {
        TTopicSdkTestSetup setup(TEST_CASE_NAME);
        setup.Write("compressed", 0, std::nullopt, std::nullopt, ECodec::GZIP);
        auto registry = std::make_shared<TFakeMetricRegistry>();
        auto entered = NThreading::NewPromise();
        auto release = NThreading::NewPromise();
        auto handled = NThreading::NewPromise<bool>();
        TReadSessionSettings::TEventHandlers handlers;
        handlers.HandlersExecutor(CreateSyncExecutor()).DataReceivedHandler(
            [entered, release, handled](TReadSessionEvent::TDataReceivedEvent&) mutable {
                entered.TrySetValue();
                handled.TrySetValue(release.GetFuture().Wait(TDuration::Seconds(60)));
            });
        auto settings = MakeReadSettings(setup, std::string(ReaderName));
        settings.DirectRead(true).DecompressionExecutor(CreateSyncExecutor()).EventHandlers(std::move(handlers));
        TDriver driver(setup.MakeDriverConfig().SetMetricRegistry(registry));
        auto reader = TTopicClient(driver).CreateReadSession(settings);
        const auto labels = GzipLabels(setup, ConfirmPartitionStart(*reader));

        UNIT_ASSERT(entered.GetFuture().Wait(TDuration::Seconds(60)));
        // The export pass needs neither the user's call path nor a free borrow.
        const bool exportedWhileBlocked = registry->WaitUntil([&] {
            return HistogramCount(*registry, ProcessingDurationMetric, labels) >= 1;
        });
        release.SetValue();

        UNIT_ASSERT(handled.GetFuture().Wait(TDuration::Seconds(60)));
        UNIT_ASSERT(handled.GetFuture().GetValueSync());
        UNIT_ASSERT(exportedWhileBlocked);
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

    Y_UNIT_TEST(RecreatedReaderSharesTheSeriesWithAPendingHandlerOfTheOldOne) {
        TTopicSdkTestSetup setup(TEST_CASE_NAME);
        setup.Write("message");

        auto registry = std::make_shared<TFakeMetricRegistry>();
        TDriver driver(setup.MakeDriverConfig().SetMetricRegistry(registry));
        TTopicClient client(driver);
        auto executor = std::make_shared<TStoringExecutor>();
        auto settings = MakeReadSettings(setup, std::string(ReaderName));
        settings.EventHandlers_.HandlersExecutor(executor).DataReceivedHandler([](TReadSessionEvent::TDataReceivedEvent&) {});
        auto oldReader = client.CreateReadSession(settings);
        const auto labels = MakeTopicLabels(setup, ConfirmPartitionStart(*oldReader));
        UNIT_ASSERT(executor->Posted.GetFuture().Wait(TDuration::Seconds(60)));
        oldReader.reset();

        auto newReader = client.CreateReadSession(MakeReadSettings(setup, std::string(ReaderName)));
        ConfirmPartitionStart(*newReader);
        {
            const auto data = GetNextEvent(*newReader);
            UNIT_ASSERT_C(std::holds_alternative<TReadSessionEvent::TDataReceivedEvent>(data), DebugString(data));
            UNIT_ASSERT(registry->WaitCounter(DeliveredMessagesMetric, labels, 1));
            executor->RunAllTasks();
            UNIT_ASSERT(registry->WaitCounter(DeliveredMessagesMetric, labels, 2));
        }
        newReader.reset();
        driver.Stop(true);

        UNIT_ASSERT_VALUES_EQUAL(ExportedValue(*registry, ReceivedMessagesMetric, labels), 2);
        UNIT_ASSERT_VALUES_EQUAL(ExportedValue(*registry, DeliveredMessagesMetric, labels), 2);
    }

    Y_UNIT_TEST(RegistryAddCanCloseReader) {
        TTopicSdkTestSetup setup(TEST_CASE_NAME);
        setup.Write("message");

        TReaderSlot slot;
        auto closed = NThreading::NewPromise();
        auto registry = std::make_shared<TRecordingMetricRegistry>();
        registry->OnCounter = [&slot, closed](const std::string& name, std::shared_ptr<NMetrics::ICounter> counter)
            -> std::shared_ptr<NMetrics::ICounter>
        {
            if (name != ReceivedMessagesMetric) {
                return counter;
            }
            return std::make_shared<TCallbackCounter>(std::move(counter), [&slot, closed]() mutable {
                if (auto reader = slot.Get()) {
                    reader->Close(TDuration::Seconds(10));
                }
                closed.TrySetValue();
            });
        };

        TDriver driver(setup.MakeDriverConfig().SetMetricRegistry(registry));
        auto reader = TTopicClient(driver).CreateReadSession(MakeReadSettings(setup, std::string(ReaderName)));
        slot.Set(reader);
        ConfirmPartitionStart(*reader);

        UNIT_ASSERT(closed.GetFuture().Wait(TDuration::Seconds(60)));
        reader.reset();
    }

    Y_UNIT_TEST(RegistryAddCanCloseReaderWithInlineHandlers) {
        TTopicSdkTestSetup setup(TEST_CASE_NAME);
        setup.Write("message");

        TReaderSlot slot;
        auto closed = NThreading::NewPromise();
        auto registry = std::make_shared<TRecordingMetricRegistry>();
        registry->OnCounter = [&slot, closed](const std::string& name, std::shared_ptr<NMetrics::ICounter> counter)
            -> std::shared_ptr<NMetrics::ICounter>
        {
            if (name != DeliveredMessagesMetric) {
                return counter;
            }
            return std::make_shared<TCallbackCounter>(std::move(counter), [&slot, closed]() mutable {
                if (auto reader = slot.Get()) {
                    reader->Close(TDuration::Zero());
                }
                closed.TrySetValue();
            });
        };

        auto handled = NThreading::NewPromise<ui64>();
        TReadSessionSettings::TEventHandlers handlers;
        handlers.HandlersExecutor(CreateSyncExecutor()).DataReceivedHandler(
            [handled](TReadSessionEvent::TDataReceivedEvent& data) mutable {
                handled.TrySetValue(data.GetMessages().size());
            });
        auto settings = MakeReadSettings(setup, std::string(ReaderName));
        settings.DecompressionExecutor(CreateSyncExecutor()).EventHandlers(std::move(handlers));
        TDriver driver(setup.MakeDriverConfig().SetMetricRegistry(registry));
        auto reader = TTopicClient(driver).CreateReadSession(settings);
        slot.Set(reader);
        ConfirmPartitionStart(*reader);

        UNIT_ASSERT(handled.GetFuture().Wait(TDuration::Seconds(60)));
        UNIT_ASSERT_VALUES_EQUAL(handled.GetFuture().GetValue(), 1u);
        UNIT_ASSERT(closed.GetFuture().Wait(TDuration::Seconds(60)));
        reader.reset();
    }

    Y_UNIT_TEST(RegistryAddMayWaitForAnSdkResponse) {
        TTopicSdkTestSetup setup(TEST_CASE_NAME);
        setup.Write("message");

        auto described = NThreading::NewPromise<bool>();
        auto registry = std::make_shared<TRecordingMetricRegistry>();
        TDriver driver(setup.MakeDriverConfig().SetMetricRegistry(registry).SetClientThreadsNum(1));
        registry->OnCounter = [&driver, &setup, described](const std::string& name, std::shared_ptr<NMetrics::ICounter> counter)
            -> std::shared_ptr<NMetrics::ICounter>
        {
            if (name != ReceivedMessagesMetric) {
                return counter;
            }
            return std::make_shared<TCallbackCounter>(std::move(counter), [&driver, &setup, described]() mutable {
                if (!described.HasValue()) {
                    described.SetValue(TTopicClient(driver).DescribeTopic(setup.GetTopicPath()).GetValueSync().IsSuccess());
                }
            });
        };
        auto reader = TTopicClient(driver).CreateReadSession(MakeReadSettings(setup, std::string(ReaderName)));
        ConfirmPartitionStart(*reader);

        UNIT_ASSERT(described.GetFuture().Wait(TDuration::Seconds(30)));
        UNIT_ASSERT(described.GetFuture().GetValue());
        reader.reset();
        driver.Stop(true);
    }

    Y_UNIT_TEST(RegistryAddCanStopTheDriver) {
        TTopicSdkTestSetup setup(TEST_CASE_NAME);
        setup.Write("message");

        auto stopped = NThreading::NewPromise();
        auto registry = std::make_shared<TRecordingMetricRegistry>();
        TDriver driver(setup.MakeDriverConfig().SetMetricRegistry(registry));
        registry->OnCounter = [&driver, stopped](const std::string& name, std::shared_ptr<NMetrics::ICounter> counter)
            -> std::shared_ptr<NMetrics::ICounter>
        {
            if (name != ReceivedMessagesMetric) {
                return counter;
            }
            return std::make_shared<TCallbackCounter>(std::move(counter), [&driver, stopped]() mutable {
                if (!stopped.HasValue()) {
                    driver.Stop(true);
                    stopped.SetValue();
                }
            });
        };
        auto reader = TTopicClient(driver).CreateReadSession(MakeReadSettings(setup, std::string(ReaderName)));
        ConfirmPartitionStart(*reader);

        UNIT_ASSERT(stopped.GetFuture().Wait(TDuration::Seconds(30)));
        reader.reset();
    }

    Y_UNIT_TEST(TransactionalGetEventsRunsNoRegistryCode) {
        TTopicSdkTestSetup setup(TEST_CASE_NAME);
        setup.Write("message");

        TThreadLog log;
        TReaderSlot slot;
        std::atomic<bool> gateOpen = false;
        auto closed = NThreading::NewPromise();
        auto registry = std::make_shared<TRecordingMetricRegistry>();
        registry->OnCounter = [&log, &slot, &gateOpen, closed](const std::string&,
            std::shared_ptr<NMetrics::ICounter> counter) -> std::shared_ptr<NMetrics::ICounter>
        {
            log.Record();
            return std::make_shared<TCallbackCounter>(std::move(counter), [&log, &slot, &gateOpen, closed]() mutable {
                log.Record();
                if (!gateOpen) {
                    return;
                }
                if (auto reader = slot.Get()) {
                    reader->Close(TDuration::Zero());
                }
                closed.TrySetValue();
            });
        };

        TDriver driver(setup.MakeDriverConfig().SetMetricRegistry(registry));
        auto reader = TTopicClient(driver).CreateReadSession(MakeReadSettings(setup, std::string(ReaderName)));
        slot.Set(reader);
        ConfirmPartitionStart(*reader);

        NTable::TTableClient tableClient(driver);
        auto sessionResult = tableClient.GetSession().ExtractValueSync();
        UNIT_ASSERT_C(sessionResult.IsSuccess(), sessionResult.GetIssues().ToString());
        auto session = sessionResult.GetSession();
        auto beginResult = session.BeginTransaction().ExtractValueSync();
        UNIT_ASSERT_C(beginResult.IsSuccess(), beginResult.GetIssues().ToString());
        auto transaction = beginResult.GetTransaction();
        TTransactionBase& tx = transaction;

        UNIT_ASSERT_C(reader->WaitEvent().Wait(TDuration::Seconds(60)), "Timed out waiting for data");
        const auto events = reader->GetEvents(TReadSessionGetEventSettings().Block(true).Tx(tx));
        UNIT_ASSERT(!events.empty());
        for (const auto& event : events) {
            UNIT_ASSERT_C(std::holds_alternative<TReadSessionEvent::TDataReceivedEvent>(event), DebugString(event));
        }
        auto commitResult = transaction.Commit().ExtractValueSync();
        UNIT_ASSERT_C(commitResult.IsSuccess(), commitResult.GetIssues().ToString());

        gateOpen = true;
        setup.Write("message");
        UNIT_ASSERT(closed.GetFuture().Wait(TDuration::Seconds(60)));
        reader.reset();

        const auto threads = log.GetThreads();
        UNIT_ASSERT(!threads.empty());
        UNIT_ASSERT(!threads.contains(std::this_thread::get_id()));
    }

    Y_UNIT_TEST(RegistryIsNotCalledOnCallerOrGrpcThreads) {
        CheckRegistryThreads(TEST_CASE_NAME, false);
    }

    Y_UNIT_TEST(RegistryIsNeverCalledOnDriverThreadsWithInlineExecutor) {
        CheckRegistryThreads(TEST_CASE_NAME, true);
    }
}

} // namespace NYdb::NTopic::NTests
