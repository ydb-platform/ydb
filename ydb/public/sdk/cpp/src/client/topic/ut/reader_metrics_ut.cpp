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

TReadSessionSettings MakeReadSettings(TTopicSdkTestSetup& setup, const std::string& readerName) {
    return TReadSessionSettings()
        .ConsumerName(setup.GetConsumerName())
        .AppendTopics(setup.GetTopicPath())
        .ReaderName(readerName);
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

    Y_UNIT_TEST(RecordsOnlyMessagesThatUseADecompressor) {
        TTopicSdkTestSetup setup(TEST_CASE_NAME);
        setup.Write("raw message");
        setup.Write("compressed message", 0, std::nullopt, std::nullopt, ECodec::GZIP);
        auto registry = std::make_shared<TFakeMetricRegistry>();
        TDriver driver(setup.MakeDriverConfig().SetMetricRegistry(registry));
        auto settings = MakeReadSettings(setup, std::string(ReaderName));
        settings.DirectRead(true).DecompressionExecutor(CreateSyncExecutor());
        auto reader = TTopicClient(driver).CreateReadSession(settings);
        const auto topicPath = ReadAndCommit(*reader, 2);

        NMetrics::TLabels labels{
            {"endpoint", setup.GetEndpoint()},
            {"database", setup.GetDatabase()},
            {"consumer", setup.GetConsumerName()},
            {"reader.name", std::string(ReaderName)},
            {"topic", topicPath},
            {"codec", "gzip"},
            {"outcome", "ok"},
        };
        constexpr auto compression = "ydb.topic.reader.compression.duration";
        constexpr auto processing = "ydb.topic.reader.message.processing.duration";
        const auto deadline = TInstant::Now() + TDuration::Seconds(10);
        auto compressionHistogram = registry->GetHistogram(compression, labels);
        auto processingHistogram = registry->GetHistogram(processing, labels);
        while ((!compressionHistogram || !compressionHistogram->Count()
                || !processingHistogram || !processingHistogram->Count())
               && TInstant::Now() < deadline) {
            Sleep(TDuration::MilliSeconds(10));
            compressionHistogram = registry->GetHistogram(compression, labels);
            processingHistogram = registry->GetHistogram(processing, labels);
        }
        UNIT_ASSERT(compressionHistogram && processingHistogram);
        const auto compressionSamples = compressionHistogram->GetValues();
        const auto processingSamples = processingHistogram->GetValues();
        UNIT_ASSERT_VALUES_EQUAL(compressionSamples.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(processingSamples.size(), 1);
        UNIT_ASSERT(compressionSamples.front() >= 0);
        UNIT_ASSERT(processingSamples.front() >= compressionSamples.front());
        for (const auto* codec : {"raw", "unknown"}) {
            labels["codec"] = codec;
            UNIT_ASSERT(!registry->GetHistogram(compression, labels));
            UNIT_ASSERT(!registry->GetHistogram(processing, labels));
        }
        reader->Close(TDuration::Zero());
    }

    Y_UNIT_TEST(SeparatesCodecFailuresFromLookupFailures) {
        auto registry = std::make_shared<TFakeMetricRegistry>();
        TReaderDecompressionMetrics metrics(registry, {{"topic", "/Root/topic"}});
        using ECodecKind = TReaderDecompressionMetrics::ECodecKind;
        using EOutcome = TReaderDecompressionMetrics::EOutcome;
        metrics.QueueCompression(ECodecKind::Gzip, EOutcome::DecompressionError, 0.125);
        metrics.QueueProcessing(ECodecKind::Gzip, EOutcome::DecompressionError, 0.5, 1);
        metrics.QueueProcessing(ECodecKind::Unknown, EOutcome::LookupError, 0.5, 1);
        metrics.Flush();

        constexpr auto compression = "ydb.topic.reader.compression.duration";
        constexpr auto processing = "ydb.topic.reader.message.processing.duration";
        NMetrics::TLabels labels{
            {"topic", "/Root/topic"},
            {"codec", "gzip"},
            {"outcome", "error"},
            {"error.type", "decompression_error"},
        };
        const auto compressionFailure = registry->GetHistogram(compression, labels);
        const auto processingFailure = registry->GetHistogram(processing, labels);
        UNIT_ASSERT(compressionFailure && processingFailure);
        UNIT_ASSERT_VALUES_EQUAL(compressionFailure->GetValues().at(0), 0.125);
        UNIT_ASSERT_VALUES_EQUAL(processingFailure->GetValues().at(0), 0.5);
        labels["codec"] = "unknown";
        labels["error.type"] = "codec_lookup_error";
        UNIT_ASSERT(!registry->GetHistogram(compression, labels));
        const auto lookupFailure = registry->GetHistogram(processing, labels);
        UNIT_ASSERT(lookupFailure);
        UNIT_ASSERT_VALUES_EQUAL(lookupFailure->GetValues().at(0), 0.5);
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
