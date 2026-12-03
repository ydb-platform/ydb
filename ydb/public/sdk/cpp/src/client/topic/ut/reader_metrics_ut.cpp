#include "ut_utils/topic_sdk_test_setup.h"

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/topic/executor.h>
#include <ydb/public/sdk/cpp/src/client/topic/impl/reader_metrics.h>

#include <ydb/public/sdk/cpp/tests/common/fake_metric_registry.h>

#include <library/cpp/testing/unittest/registar.h>

#include <atomic>
#include <functional>
#include <stdexcept>
#include <string_view>
#include <utility>
#include <vector>

namespace NYdb::inline Dev::NTopic::NTests {

namespace {

using NYdb::NTests::TFakeMetricRegistry;

constexpr std::string_view ReaderName = "test-reader";
constexpr auto Compression = "ydb.topic.reader.compression.duration";
constexpr auto Processing = "ydb.topic.reader.message.processing.duration";
const auto Timeout = TDuration::Seconds(10);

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

    std::shared_ptr<NMetrics::IHistogram> Histogram(const std::string& name, const std::vector<double>& buckets,
        const NMetrics::TLabels& labels, const std::string& description, const std::string& unit) override
    {
        ++HistogramRegistrations;
        if (BeforeHistogram) {
            BeforeHistogram();
        }
        auto histogram = TFakeMetricRegistry::Histogram(name, buckets, labels, description, unit);
        if (OnHistogram) {
            return OnHistogram(histogram);
        }
        return histogram;
    }

    std::atomic<size_t> HistogramRegistrations = 0;
    std::function<void()> BeforeHistogram;
    std::function<std::shared_ptr<NMetrics::IHistogram>(std::shared_ptr<NMetrics::IHistogram>)> OnHistogram;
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

class TCallbackHistogram : public NMetrics::IHistogram {
public:
    TCallbackHistogram(std::shared_ptr<NMetrics::IHistogram> histogram, std::function<void()> onRecord)
        : Histogram(std::move(histogram))
        , OnRecord(std::move(onRecord))
    {}

    void Record(double value) override {
        Histogram->Record(value);
        OnRecord();
    }

private:
    std::shared_ptr<NMetrics::IHistogram> Histogram;
    std::function<void()> OnRecord;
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

TReadSessionEvent::TEvent NextEvent(IReadSession& reader, TInstant deadline) {
    UNIT_ASSERT_C(reader.WaitEvent().Wait(deadline), "Timed out waiting for a reader event");
    auto event = reader.GetEvent(false);
    UNIT_ASSERT(event);
    return std::move(*event);
}

void ExpectPartitionStart(IReadSession& reader) {
    const auto event = NextEvent(reader, TInstant::Now() + Timeout);
    UNIT_ASSERT_C(std::holds_alternative<TReadSessionEvent::TStartPartitionSessionEvent>(event), DebugString(event));
}

void ExpectDuplicateName(IReadSession& reader) {
    const auto event = NextEvent(reader, TInstant::Now() + Timeout);
    const auto* closed = std::get_if<TSessionClosedEvent>(&event);
    UNIT_ASSERT_C(closed, DebugString(event));
    const auto issues = closed->GetIssues().ToString();
    UNIT_ASSERT_EQUAL_C(closed->GetStatus(), EStatus::BAD_REQUEST, issues);
    const std::string readerName(ReaderName);
    UNIT_ASSERT_STRING_CONTAINS(issues, readerName);
}

std::string ConfirmStart(IReadSession& reader, TInstant deadline) {
    auto event = NextEvent(reader, deadline);
    auto* start = std::get_if<TReadSessionEvent::TStartPartitionSessionEvent>(&event);
    UNIT_ASSERT_C(start, DebugString(event));
    auto topic = start->GetPartitionSession()->GetTopicPath();
    start->Confirm();
    return topic;
}

NMetrics::TLabels GzipLabels(TTopicSdkTestSetup& setup, const std::string& topic) {
    return {
        {"endpoint", setup.GetEndpoint()},
        {"database", setup.GetDatabase()},
        {"consumer", setup.GetConsumerName()},
        {"reader.name", std::string(ReaderName)},
        {"topic", topic},
        {"codec", "gzip"},
        {"outcome", "ok"},
    };
}

void SignalAfterTwoSamples(TRecordingMetricRegistry& registry, NThreading::TPromise<void> recorded) {
    registry.OnHistogram = [count = std::make_shared<std::atomic<unsigned>>(0), recorded](
        std::shared_ptr<NMetrics::IHistogram> histogram
    ) {
        return std::make_shared<TCallbackHistogram>(std::move(histogram), [count, recorded]() mutable {
            if (++*count == 2) {
                recorded.TrySetValue();
            }
        });
    };
}

template<class TOnMessage>
void ReadMessages(IReadSession& reader, size_t count, TInstant deadline, TOnMessage onMessage) {
    size_t read = 0;
    while (read < count) {
        auto event = NextEvent(reader, deadline);
        auto* data = std::get_if<TReadSessionEvent::TDataReceivedEvent>(&event);
        UNIT_ASSERT_C(data, DebugString(event));
        for (const auto& message : data->GetMessages()) {
            onMessage(message);
            ++read;
        }
    }
    UNIT_ASSERT_VALUES_EQUAL(read, count);
}

std::string ReadAndCommit(IReadSession& reader, std::uint64_t messageCount) {
    const auto deadline = TInstant::Now() + Timeout;
    auto topicPath = ConfirmStart(reader, deadline);
    for (;;) {
        auto event = NextEvent(reader, deadline);
        if (auto* data = std::get_if<TReadSessionEvent::TDataReceivedEvent>(&event)) {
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
        auto registry = std::make_shared<TRecordingMetricRegistry>();
        auto recorded = NThreading::NewPromise();
        SignalAfterTwoSamples(*registry, recorded);
        TDriver driver(setup.MakeDriverConfig().SetMetricRegistry(registry));
        auto settings = MakeReadSettings(setup, std::string(ReaderName));
        settings.DirectRead(true).DecompressionExecutor(CreateSyncExecutor());
        auto reader = TTopicClient(driver).CreateReadSession(settings);
        const auto deadline = TInstant::Now() + Timeout;
        const auto labels = GzipLabels(setup, ConfirmStart(*reader, deadline));
        std::vector<std::string> messages;
        ReadMessages(*reader, 2, deadline, [&](const auto& message) { messages.push_back(message.GetData()); });
        UNIT_ASSERT_VALUES_EQUAL(messages[0], "raw message");
        UNIT_ASSERT_VALUES_EQUAL(messages[1], "compressed message");
        UNIT_ASSERT(recorded.GetFuture().Wait(deadline));
        const auto compressionHistogram = registry->GetHistogram(Compression, labels);
        const auto processingHistogram = registry->GetHistogram(Processing, labels);
        UNIT_ASSERT(compressionHistogram && processingHistogram);
        const auto compressionSamples = compressionHistogram->GetValues();
        const auto processingSamples = processingHistogram->GetValues();
        UNIT_ASSERT_VALUES_EQUAL(compressionSamples.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(processingSamples.size(), 1);
        UNIT_ASSERT(compressionSamples.front() >= 0);
        UNIT_ASSERT(processingSamples.front() >= compressionSamples.front());
        UNIT_ASSERT_VALUES_EQUAL(registry->HistogramRegistrations.load(), 2);
        reader->Close(TDuration::Zero());
    }

    Y_UNIT_TEST(RecordsDecompressionErrorsFromTheReader) {
        TTopicSdkTestSetup setup(TEST_CASE_NAME);
        auto registry = std::make_shared<TRecordingMetricRegistry>();
        auto recorded = NThreading::NewPromise();
        SignalAfterTwoSamples(*registry, recorded);
        TDriver driver(setup.MakeDriverConfig().SetMetricRegistry(registry));
        TTopicClient client(driver);
        const std::string broken = "not a gzip stream";
        auto writer = client.CreateSimpleBlockingWriteSession(TWriteSessionSettings()
            .Path(setup.GetTopicPath()).PartitionId(0).DeduplicationEnabled(false));
        UNIT_ASSERT(writer->Write(TWriteMessage::CompressedMessage(broken, ECodec::GZIP, 100), nullptr, Timeout));
        UNIT_ASSERT(writer->Close(Timeout));

        auto settings = MakeReadSettings(setup, std::string(ReaderName));
        settings.DirectRead(true).DecompressionExecutor(CreateSyncExecutor());
        auto reader = client.CreateReadSession(settings);
        const auto deadline = TInstant::Now() + Timeout;
        auto labels = GzipLabels(setup, ConfirmStart(*reader, deadline));
        ReadMessages(*reader, 1, deadline, [&](const auto& message) {
            UNIT_ASSERT_VALUES_EQUAL(message.GetBrokenData(), broken);
        });
        UNIT_ASSERT(recorded.GetFuture().Wait(deadline));
        labels["outcome"] = "error";
        labels["error.type"] = "decompression_error";
        const auto compressionFailure = registry->GetHistogram(Compression, labels);
        const auto processingFailure = registry->GetHistogram(Processing, labels);
        UNIT_ASSERT(compressionFailure && processingFailure);
        UNIT_ASSERT_VALUES_EQUAL(compressionFailure->Count(), 1);
        UNIT_ASSERT_VALUES_EQUAL(processingFailure->Count(), 1);
        UNIT_ASSERT_VALUES_EQUAL(registry->HistogramRegistrations.load(), 2);
        reader->Close(TDuration::Zero());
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
        const auto deadline = TInstant::Now() + Timeout;
        ConfirmStart(*reader, deadline);
        ReadMessages(*reader, 1, deadline, [](const auto& message) {
            UNIT_ASSERT_VALUES_EQUAL(message.GetData(), "message");
        });

        UNIT_ASSERT(!registered);
        UNIT_ASSERT_VALUES_EQUAL(registry->HistogramRegistrations.load(), 0);
        reader->Close(TDuration::Zero());
    }

    Y_UNIT_TEST(ReadsCompressedMessagesWithANameButWithoutRegistry) {
        TTopicSdkTestSetup setup(TEST_CASE_NAME);
        setup.Write("message", 0, std::nullopt, std::nullopt, ECodec::GZIP);
        TDriver driver(setup.MakeDriverConfig());
        auto settings = MakeReadSettings(setup, std::string(ReaderName));
        settings.DirectRead(true).DecompressionExecutor(CreateSyncExecutor());
        auto reader = TTopicClient(driver).CreateReadSession(settings);
        const auto deadline = TInstant::Now() + Timeout;
        ConfirmStart(*reader, deadline);
        ReadMessages(*reader, 1, deadline, [](const auto& message) {
            UNIT_ASSERT_VALUES_EQUAL(message.GetData(), "message");
        });
        reader->Close(TDuration::Zero());
    }

    Y_UNIT_TEST(ProcessingIsCompleteWhileTheInlineHandlerIsBlocked) {
        TTopicSdkTestSetup setup(TEST_CASE_NAME);
        setup.Write("compressed", 0, std::nullopt, std::nullopt, ECodec::GZIP);
        auto registry = std::make_shared<TRecordingMetricRegistry>();
        auto entered = NThreading::NewPromise();
        auto release = NThreading::NewPromise();
        auto handled = NThreading::NewPromise<bool>();
        const auto deadline = TInstant::Now() + Timeout;
        TReadSessionSettings::TEventHandlers handlers;
        handlers.HandlersExecutor(CreateSyncExecutor()).DataReceivedHandler(
            [entered, release, handled, deadline](TReadSessionEvent::TDataReceivedEvent&) mutable {
                entered.TrySetValue();
                handled.TrySetValue(release.GetFuture().Wait(deadline));
            });
        auto settings = MakeReadSettings(setup, std::string(ReaderName));
        settings.DirectRead(true).DecompressionExecutor(CreateSyncExecutor()).EventHandlers(std::move(handlers));
        TDriver driver(setup.MakeDriverConfig().SetMetricRegistry(registry));
        auto reader = TTopicClient(driver).CreateReadSession(settings);
        const auto labels = GzipLabels(setup, ConfirmStart(*reader, deadline));

        UNIT_ASSERT(entered.GetFuture().Wait(deadline));
        const auto registrationsOnWorker = registry->HistogramRegistrations.load();
        reader->GetEvent(false);
        const auto histogram = registry->GetHistogram(Processing, labels);
        const auto samplesBeforeRelease = histogram ? histogram->Count() : 0;
        release.SetValue();

        UNIT_ASSERT(handled.GetFuture().Wait(deadline));
        UNIT_ASSERT(handled.GetFuture().GetValueSync());
        UNIT_ASSERT_VALUES_EQUAL(registrationsOnWorker, 0);
        UNIT_ASSERT_VALUES_EQUAL(samplesBeforeRelease, 1);
        reader->Close(TDuration::Zero());
    }

    Y_UNIT_TEST(ExpandedMessagesHaveOneCodecSampleAndOneProcessingSamplePerRecord) {
        auto registry = std::make_shared<TFakeMetricRegistry>();
        TReaderMetrics metrics(registry, {});
        auto topic = metrics.GetTopic("/Root/topic");
        using TTimings = TReaderDecompressionMetrics;
        constexpr int codec = static_cast<int>(ECodec::KAFKA_BATCH);
        std::optional<TTimings::TTask> task(std::in_place, topic->Durations, TTimings::TClock::now());
        {
            auto timer = TTimings::TTask::TimeCodec(task, codec);
        }
        task->Prepared(codec, 3);
        task->Ready();
        metrics.Flush();

        const NMetrics::TLabels labels{{"topic", "/Root/topic"}, {"codec", "kafka_batch"}, {"outcome", "ok"}};
        const auto compression = registry->GetHistogram(Compression, labels);
        const auto processing = registry->GetHistogram(Processing, labels);
        UNIT_ASSERT(compression && processing);
        UNIT_ASSERT_VALUES_EQUAL(compression->Count(), 1);
        UNIT_ASSERT_VALUES_EQUAL(processing->Count(), 3);
    }

    Y_UNIT_TEST(HistogramRegistrationRetriesAndCanReenterFlush) {
        auto registry = std::make_shared<TRecordingMetricRegistry>();
        TReaderMetrics metrics(registry, {});
        auto topic = metrics.GetTopic("/Root/topic");
        using ECodec = TReaderDecompressionMetrics::ECodecKind;
        using EOutcome = TReaderDecompressionMetrics::EOutcome;
        registry->BeforeHistogram = [&] {
            if (registry->HistogramRegistrations.load() == 1) {
                throw std::runtime_error("registration failed");
            }
            topic->Durations.QueueCompression(ECodec::Gzip, EOutcome::Ok, 0.5);
            metrics.Flush();
        };
        topic->Durations.QueueCompression(ECodec::Gzip, EOutcome::Ok, 0.25);
        UNIT_ASSERT_VALUES_EQUAL(registry->HistogramRegistrations.load(), 0);
        metrics.Flush();
        topic->Durations.QueueCompression(ECodec::Gzip, EOutcome::Ok, 0.125);
        metrics.Flush();
        const auto histogram = registry->GetHistogram(Compression,
            {{"topic", "/Root/topic"}, {"codec", "gzip"}, {"outcome", "ok"}});
        UNIT_ASSERT(histogram);
        UNIT_ASSERT_VALUES_EQUAL(registry->HistogramRegistrations.load(), 2);
        const auto samples = histogram->GetValues();
        UNIT_ASSERT_VALUES_EQUAL(samples.size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(samples[0], 0.125);
        UNIT_ASSERT_VALUES_EQUAL(samples[1], 0.5);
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
        ConfirmStart(*reader, TInstant::Now() + Timeout);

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
        ConfirmStart(*reader, TInstant::Now() + Timeout);

        UNIT_ASSERT(closed.GetFuture().Wait(TDuration::Seconds(60)));
        reader.reset();
    }
}

} // namespace NYdb::NTopic::NTests
