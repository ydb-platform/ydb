#include "ut_utils/topic_sdk_test_setup.h"

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/table/table.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/topic/executor.h>
#include <ydb/public/sdk/cpp/src/client/topic/common/executor_impl.h>
#include <ydb/public/sdk/cpp/src/client/topic/impl/read_session_impl.ipp>
#include <ydb/public/sdk/cpp/src/client/topic/impl/reader_metrics.h>
#include <ydb/public/sdk/cpp/src/library/grpc/client/grpc_client_low.h>

#include <ydb/public/sdk/cpp/tests/common/fake_metric_registry.h>

#include <library/cpp/testing/unittest/registar.h>

#include <atomic>
#include <functional>
#include <map>
#include <mutex>
#include <set>
#include <stdexcept>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

namespace NYdb::inline Dev::NTopic::NTests {

namespace {

using NYdb::NTests::TFakeMetricRegistry;

constexpr std::string_view ReaderName = "test-reader";

const std::string ReceivedMessagesMetric = "ydb.topic.reader.received.messages";
const std::string DeliveredMessagesMetric = "ydb.topic.reader.delivered.messages";
const std::string CommitQueuedMetric = "ydb.topic.reader.commit.queued";
const std::string CommitAcknowledgedMetric = "ydb.topic.reader.commit.acknowledged";
const std::string CompressionDurationMetric = "ydb.topic.reader.compression.duration";
const std::string ProcessingDurationMetric = "ydb.topic.reader.message.processing.duration";
const std::string TopicCounterMetrics[] = {
    ReceivedMessagesMetric,
    DeliveredMessagesMetric,
    CommitQueuedMetric,
    CommitAcknowledgedMetric,
};

const std::string UnitTopic = "/Root/topic";
const NMetrics::TLabels UnitTopicLabels{{"topic", UnitTopic}};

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

// Runs a test action on every Add, then forwards the delta to the registry's counter.
class TCallbackCounter : public NMetrics::ICounter {
public:
    TCallbackCounter(std::shared_ptr<NMetrics::ICounter> counter, std::function<void()> onAdd)
        : Counter(std::move(counter))
        , OnAdd(std::move(onAdd))
    {}

    void Inc() override {
        Add(1);
    }

    void Add(std::uint64_t delta) override {
        OnAdd();
        Counter->Add(delta);
    }

private:
    std::shared_ptr<NMetrics::ICounter> Counter;
    std::function<void()> OnAdd;
};

// Runs a test action on every record, then forwards the values to the registry's histogram.
class TCallbackHistogram : public NMetrics::IHistogram {
public:
    TCallbackHistogram(std::shared_ptr<NMetrics::IHistogram> histogram, std::function<void()> onRecord)
        : Histogram(std::move(histogram))
        , OnRecord(std::move(onRecord))
    {}

    void Record(double value) override {
        OnRecord();
        Histogram->Record(value);
    }

    void RecordMany(const std::vector<double>& values) override {
        OnRecord();
        Histogram->RecordMany(values);
    }

private:
    std::shared_ptr<NMetrics::IHistogram> Histogram;
    std::function<void()> OnRecord;
};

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

class TThreadLog {
public:
    void Record() {
        std::lock_guard guard(Lock);
        Threads.insert(std::this_thread::get_id());
        if (NYdbGrpc::IsGRpcCompletionThread()) {
            ++CompletionThreadCalls;
        }
    }

    std::set<std::thread::id> GetThreads() {
        std::lock_guard guard(Lock);
        return Threads;
    }

    std::size_t GetCompletionThreadCalls() {
        std::lock_guard guard(Lock);
        return CompletionThreadCalls;
    }

private:
    std::mutex Lock;
    std::set<std::thread::id> Threads;
    std::size_t CompletionThreadCalls = 0;
};

std::int64_t ExportedValue(const TFakeMetricRegistry& registry, const std::string& name) {
    const auto counter = registry.GetCounter(name, UnitTopicLabels);
    return counter ? counter->Get() : 0;
}

NMetrics::TLabels UnitHistogramLabels(const std::string& codec) {
    return {{"topic", UnitTopic}, {"codec", codec}, {"outcome", "ok"}};
}

// One decompression task frame: a successful codec call that prepares `messages` records.
void RunTask(TReaderMetrics::TTopic& topic, ECodec codec, size_t messages) {
    using TTimings = TReaderDecompressionMetrics;
    std::optional<TTimings::TTask> task(std::in_place, topic.Durations, TTimings::TClock::now());
    {
        auto timer = TTimings::TTask::TimeCodec(task, static_cast<int>(codec));
    }
    task->Prepared(static_cast<int>(codec), messages);
    task->Ready();
}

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
    auto topicPath = start->GetPartitionSession()->GetTopicPath();
    start->Confirm();
    return topicPath;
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

std::string ReadAndCommit(IReadSession& reader, std::uint64_t messageCount) {
    const TInstant deadline = TDuration::Seconds(60).ToDeadLine();
    std::string topicPath;
    for (;;) {
        UNIT_ASSERT_C(reader.WaitEvent().Wait(deadline), "Timed out reading and committing messages");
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

// Every histogram throws on its first record before recording anything.
void FailFirstRecord(TRecordingMetricRegistry& registry) {
    registry.OnHistogram = [](std::shared_ptr<NMetrics::IHistogram> histogram) -> std::shared_ptr<NMetrics::IHistogram> {
        return std::make_shared<TCallbackHistogram>(std::move(histogram), [failed = false]() mutable {
            if (!std::exchange(failed, true)) {
                throw std::runtime_error("update failed");
            }
        });
    };
}

} // namespace

Y_UNIT_TEST_SUITE(ReaderMetrics) {
    Y_UNIT_TEST(ExportDrainsAccumulatedDeltasInOneAdd) {
        auto registry = std::make_shared<TFakeMetricRegistry>();
        TReaderMetrics metrics(registry, {});
        auto topic = metrics.GetTopic(UnitTopic);
        metrics.GetTopic("/Root/idle");
        topic->ReceivedMessages.Add(1);
        topic->ReceivedMessages.Add(2);
        topic->DeliveredMessages.Add(3);
        topic->DeliveredMessages.Add(4);
        topic->CommitQueued.Add(5);
        topic->CommitQueued.Add(6);
        topic->CommitAcknowledged.Add(7);
        topic->CommitAcknowledged.Add(8);

        metrics.Export();
        metrics.Export();

        const std::map<std::string, std::int64_t> expected{
            {ReceivedMessagesMetric, 3},
            {DeliveredMessagesMetric, 7},
            {CommitQueuedMetric, 11},
            {CommitAcknowledgedMetric, 15},
        };
        for (const auto& [name, value] : expected) {
            const auto counter = registry->GetCounter(name, UnitTopicLabels);
            UNIT_ASSERT_C(counter, name);
            UNIT_ASSERT_VALUES_EQUAL_C(counter->Get(), value, name);
            UNIT_ASSERT_VALUES_EQUAL_C(counter->AddCalls(), 1u, name);
            UNIT_ASSERT_C(!registry->GetCounter(name, {{"topic", "/Root/idle"}}), name);
        }
    }

    Y_UNIT_TEST(ValuesRecordedDuringExportReachNextPass) {
        auto registry = std::make_shared<TRecordingMetricRegistry>();
        TReaderMetrics metrics(registry, {});
        auto topic = metrics.GetTopic(UnitTopic);
        registry->OnCounter = [&topic](const std::string& name, std::shared_ptr<NMetrics::ICounter> counter)
            -> std::shared_ptr<NMetrics::ICounter>
        {
            if (name != ReceivedMessagesMetric) {
                return counter;
            }
            return std::make_shared<TCallbackCounter>(std::move(counter), [&topic, recorded = false]() mutable {
                if (!std::exchange(recorded, true)) {
                    topic->ReceivedMessages.Add(2);
                }
            });
        };

        topic->ReceivedMessages.Add(1);
        metrics.Export();
        UNIT_ASSERT_VALUES_EQUAL(ExportedValue(*registry, ReceivedMessagesMetric), 1);
        metrics.Export();
        UNIT_ASSERT_VALUES_EQUAL(ExportedValue(*registry, ReceivedMessagesMetric), 3);
    }

    Y_UNIT_TEST(RegistrationFailureKeepsDeltaUntilRegistered) {
        auto registry = std::make_shared<TRecordingMetricRegistry>();
        std::map<std::string, int> registrations;
        registry->OnCounter = [&registrations](const std::string& name, std::shared_ptr<NMetrics::ICounter> counter)
            -> std::shared_ptr<NMetrics::ICounter>
        {
            const bool first = ++registrations[name] == 1;
            if (first && name == ReceivedMessagesMetric) {
                throw std::runtime_error("registration failed");
            }
            if (first && name == DeliveredMessagesMetric) {
                return {};
            }
            return counter;
        };
        TReaderMetrics metrics(registry, {});
        auto topic = metrics.GetTopic(UnitTopic);
        topic->ReceivedMessages.Add(5);
        topic->DeliveredMessages.Add(5);
        topic->CommitQueued.Add(5);
        topic->CommitAcknowledged.Add(5);

        metrics.Export();
        UNIT_ASSERT_VALUES_EQUAL(ExportedValue(*registry, ReceivedMessagesMetric), 0);
        UNIT_ASSERT_VALUES_EQUAL(ExportedValue(*registry, DeliveredMessagesMetric), 0);
        UNIT_ASSERT_VALUES_EQUAL(ExportedValue(*registry, CommitQueuedMetric), 5);
        UNIT_ASSERT_VALUES_EQUAL(ExportedValue(*registry, CommitAcknowledgedMetric), 5);

        metrics.Export();
        for (const auto& name : TopicCounterMetrics) {
            UNIT_ASSERT_VALUES_EQUAL_C(ExportedValue(*registry, name), 5, name);
        }
        UNIT_ASSERT_VALUES_EQUAL(registrations.at(ReceivedMessagesMetric), 2);
        UNIT_ASSERT_VALUES_EQUAL(registrations.at(DeliveredMessagesMetric), 2);
        UNIT_ASSERT_VALUES_EQUAL(registrations.at(CommitQueuedMetric), 1);
        UNIT_ASSERT_VALUES_EQUAL(registrations.at(CommitAcknowledgedMetric), 1);
    }

    Y_UNIT_TEST(FailedAddKeepsDelta) {
        auto registry = std::make_shared<TRecordingMetricRegistry>();
        registry->OnCounter = [](const std::string& name, std::shared_ptr<NMetrics::ICounter> counter)
            -> std::shared_ptr<NMetrics::ICounter>
        {
            if (name != ReceivedMessagesMetric) {
                return counter;
            }
            return std::make_shared<TCallbackCounter>(std::move(counter), [failed = false]() mutable {
                if (!std::exchange(failed, true)) {
                    throw std::runtime_error("update failed");
                }
            });
        };
        TReaderMetrics metrics(registry, {});
        auto topic = metrics.GetTopic(UnitTopic);
        topic->ReceivedMessages.Add(5);

        metrics.Export();
        UNIT_ASSERT_VALUES_EQUAL(ExportedValue(*registry, ReceivedMessagesMetric), 0);
        metrics.Export();
        const auto counter = registry->GetCounter(ReceivedMessagesMetric, UnitTopicLabels);
        UNIT_ASSERT(counter);
        UNIT_ASSERT_VALUES_EQUAL(counter->Get(), 5);
        UNIT_ASSERT_VALUES_EQUAL(counter->AddCalls(), 1u);
    }

    Y_UNIT_TEST(CountDeliveredMessagesSkipsEmptyEvent) {
        TReadSessionSettings settings;
        auto events = std::make_shared<TReadSessionEventsQueue<false>>(settings);
        auto context = MakeWithCallbackContext<TSingleClusterReadSessionImpl<false>>(
            settings, "", "read-session", "", TLog{}, nullptr, events, nullptr, 1, 1);
        auto partition = MakeIntrusive<TPartitionStreamImpl<false>>(
            ui64{1}, UnitTopic, "read-session", 0, 1, 0, std::nullopt, context);

        auto registry = std::make_shared<TFakeMetricRegistry>();
        TReaderMetrics metrics(registry, {});
        partition->SetMetricsTopic(metrics.GetTopic(UnitTopic));

        // Empty messages and compressed-messages vectors: the data decompressed to nothing.
        TReadSessionEvent::TDataReceivedEvent event({}, {}, partition);
        CountDeliveredMessages(event);
        metrics.Export();

        UNIT_ASSERT(!registry->GetCounter(DeliveredMessagesMetric, UnitTopicLabels));
    }

    Y_UNIT_TEST(CodecLookupErrorIsCountedWithLazyTaskState) {
        TReadSessionSettings settings;
        auto counters = MakeIntrusive<TReaderCounters>();
        MakeCountersNotNull(*counters);
        settings.MaxMemoryUsageBytes(1_MB).Counters(counters);
        auto events = std::make_shared<TReadSessionEventsQueue<false>>(settings);
        auto context = MakeWithCallbackContext<TSingleClusterReadSessionImpl<false>>(
            settings, "", "read-session", "", TLog{}, nullptr, events, nullptr, 1, 1);
        auto session = context->TryGet();
        auto partition = MakeIntrusive<TPartitionStreamImpl<false>>(
            ui64{1}, UnitTopic, "read-session", 0, 1, 0, std::nullopt, context);

        auto registry = std::make_shared<TFakeMetricRegistry>();
        TReaderMetrics metrics(registry, {});
        partition->SetMetricsTopic(metrics.GetTopic(UnitTopic));

        TPartitionData<false> data;
        auto* raw = data.add_batches();
        raw->set_codec(Ydb::Topic::CODEC_RAW);
        raw->add_message_data()->set_data("raw");
        // No codec is registered for CODEC_CUSTOM, so its lookup fails before any codec call.
        auto* custom = data.add_batches();
        custom->set_codec(Ydb::Topic::CODEC_CUSTOM);
        custom->add_message_data()->set_data("custom");
        auto info = std::make_shared<TDataDecompressionInfo<false>>(std::move(data), context, true);
        info->ReceivedAt = TReaderDecompressionMetrics::TClock::now();
        {
            TDeferredActions<false> actions;
            UNIT_ASSERT(info->PlanDecompressionTasks(1.0, partition, actions));
        }
        {
            TDeferredActions<false> actions;
            const auto estimatedSize = info->StartDecompressionTasks(std::make_shared<TSyncExecutor>(), 1_MB, actions);
            // StartDecompressionTasksImpl normally reserves this estimated size.
            session->OnDataDecompressed(0, 0, estimatedSize, 0);
        } // The sync executor runs the tasks here.
        metrics.Export();

        const NMetrics::TLabels labels{
            {"topic", UnitTopic}, {"codec", "custom"}, {"outcome", "error"}, {"error.type", "codec_lookup_error"}};
        const auto processing = registry->GetHistogram(ProcessingDurationMetric, labels);
        UNIT_ASSERT(processing);
        UNIT_ASSERT_VALUES_EQUAL(processing->Count(), 1u);
        UNIT_ASSERT(!registry->GetHistogram(CompressionDurationMetric, labels));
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

    Y_UNIT_TEST(FinalDeltasAreExportedWhenSessionIsDestroyed) {
        TTopicSdkTestSetup setup(TEST_CASE_NAME);
        for (int i = 0; i < 3; ++i) {
            setup.Write("message");
        }

        auto registry = std::make_shared<TFakeMetricRegistry>();
        TDriver driver(setup.MakeDriverConfig().SetMetricRegistry(registry));
        auto reader = TTopicClient(driver).CreateReadSession(MakeReadSettings(setup, std::string(ReaderName)));
        const auto labels = MakeTopicLabels(setup, ReadAndCommit(*reader, 3));

        reader.reset();
        driver.Stop(true);
        AssertCounters(*registry, labels, 3);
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

        UNIT_ASSERT(!registered);
        UNIT_ASSERT_VALUES_EQUAL(registry->HistogramRegistrations.load(), 0u);
        reader->Close(TDuration::Zero());
    }

    Y_UNIT_TEST(ReadsCompressedMessagesWithANameButWithoutRegistry) {
        TTopicSdkTestSetup setup(TEST_CASE_NAME);
        setup.Write("message", 0, std::nullopt, std::nullopt, ECodec::GZIP);
        TDriver driver(setup.MakeDriverConfig());
        auto settings = MakeReadSettings(setup, std::string(ReaderName));
        settings.DirectRead(true).DecompressionExecutor(CreateSyncExecutor());
        auto reader = TTopicClient(driver).CreateReadSession(settings);
        ConfirmPartitionStart(*reader);
        ReadMessages(*reader, 1, [](const auto& message) {
            UNIT_ASSERT_VALUES_EQUAL(message.GetData(), "message");
        });
        reader->Close(TDuration::Zero());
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

        UNIT_ASSERT(registry->WaitHistogramCount(ProcessingDurationMetric, labels, 1));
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

        UNIT_ASSERT(registry->WaitHistogramCount(ProcessingDurationMetric, labels, 1));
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
        const bool exportedWhileBlocked = registry->WaitHistogramCount(ProcessingDurationMetric, labels, 1);
        release.SetValue();

        UNIT_ASSERT(handled.GetFuture().Wait(TDuration::Seconds(60)));
        UNIT_ASSERT(handled.GetFuture().GetValueSync());
        UNIT_ASSERT(exportedWhileBlocked);
        reader->Close(TDuration::Zero());
    }

    Y_UNIT_TEST(KafkaBatchIsExportedInBoundedRecordManyCalls) {
        auto registry = std::make_shared<TFakeMetricRegistry>();
        TReaderMetrics metrics(registry, {});
        RunTask(*metrics.GetTopic(UnitTopic), ECodec::KAFKA_BATCH, 10'000);
        metrics.Export();

        const auto labels = UnitHistogramLabels("kafka_batch");
        const auto compression = registry->GetHistogram(CompressionDurationMetric, labels);
        const auto processing = registry->GetHistogram(ProcessingDurationMetric, labels);
        UNIT_ASSERT(compression && processing);
        UNIT_ASSERT_VALUES_EQUAL(compression->Count(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(processing->Count(), 10'000u);
        UNIT_ASSERT_VALUES_EQUAL(processing->RecordCalls(), 0u);
        UNIT_ASSERT_VALUES_EQUAL(processing->RecordManyCalls(), 10u);
    }

    Y_UNIT_TEST(PendingSamplesAreCappedPerSeries) {
        auto registry = std::make_shared<TFakeMetricRegistry>();
        TReaderMetrics metrics(registry, {});
        auto topic = metrics.GetTopic(UnitTopic);
        RunTask(*topic, ECodec::KAFKA_BATCH, 10'000);
        RunTask(*topic, ECodec::KAFKA_BATCH, 10'000);
        metrics.Export();

        const auto processing = registry->GetHistogram(ProcessingDurationMetric, UnitHistogramLabels("kafka_batch"));
        UNIT_ASSERT(processing);
        UNIT_ASSERT_VALUES_EQUAL(processing->Count(), 16'384u);
        UNIT_ASSERT_VALUES_EQUAL(processing->RecordManyCalls(), 16u);
    }

    Y_UNIT_TEST(RecordManyFailureKeepsAllSamples) {
        auto registry = std::make_shared<TRecordingMetricRegistry>();
        FailFirstRecord(*registry);
        TReaderMetrics metrics(registry, {});
        RunTask(*metrics.GetTopic(UnitTopic), ECodec::KAFKA_BATCH, 2'048);

        metrics.Export();
        const auto processing = registry->GetHistogram(ProcessingDurationMetric, UnitHistogramLabels("kafka_batch"));
        UNIT_ASSERT(processing);
        UNIT_ASSERT_VALUES_EQUAL(processing->Count(), 0u);
        metrics.Export();
        UNIT_ASSERT_VALUES_EQUAL(processing->Count(), 2'048u);
        UNIT_ASSERT_VALUES_EQUAL(registry->HistogramRegistrations.load(), 2u);
    }

    Y_UNIT_TEST(RecordManyFailureKeepsSingleSample) {
        auto registry = std::make_shared<TRecordingMetricRegistry>();
        FailFirstRecord(*registry);
        TReaderMetrics metrics(registry, {});
        RunTask(*metrics.GetTopic(UnitTopic), ECodec::GZIP, 1);

        metrics.Export();
        const auto labels = UnitHistogramLabels("gzip");
        const auto compression = registry->GetHistogram(CompressionDurationMetric, labels);
        const auto processing = registry->GetHistogram(ProcessingDurationMetric, labels);
        UNIT_ASSERT(compression && processing);
        UNIT_ASSERT_VALUES_EQUAL(compression->Count(), 0u);
        UNIT_ASSERT_VALUES_EQUAL(processing->Count(), 0u);
        metrics.Export();
        UNIT_ASSERT_VALUES_EQUAL(compression->Count(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(processing->Count(), 1u);
    }

    Y_UNIT_TEST(BlockedRegistrationDoesNotGrowPendingSamples) {
        auto registry = std::make_shared<TRecordingMetricRegistry>();
        auto entered = NThreading::NewPromise();
        auto gate = NThreading::NewPromise();
        std::atomic<bool> gateOpened = true;
        registry->BeforeHistogram = [entered, gate, &gateOpened]() mutable {
            entered.TrySetValue();
            if (!gate.GetFuture().Wait(TDuration::Seconds(10))) {
                gateOpened = false;
            }
        };
        TReaderMetrics metrics(registry, {});
        auto topic = metrics.GetTopic(UnitTopic);
        RunTask(*topic, ECodec::GZIP, 1);

        std::thread exporter([&metrics] { metrics.Export(); });
        const bool blocked = entered.GetFuture().Wait(TDuration::Seconds(10));
        for (int i = 0; i < 3; ++i) {
            RunTask(*topic, ECodec::GZIP, 10'000);
        }
        gate.SetValue();
        exporter.join();
        metrics.Export();

        UNIT_ASSERT(blocked);
        UNIT_ASSERT(gateOpened);
        const auto processing = registry->GetHistogram(ProcessingDurationMetric, UnitHistogramLabels("gzip"));
        UNIT_ASSERT(processing);
        UNIT_ASSERT_VALUES_EQUAL(processing->Count(), 16'385u);
    }

    Y_UNIT_TEST(TaskSamplesAreHandedOverWhenTheTaskIsReady) {
        auto registry = std::make_shared<TRecordingMetricRegistry>();
        TReaderMetrics metrics(registry, {});
        auto topic = metrics.GetTopic(UnitTopic);
        using TTimings = TReaderDecompressionMetrics;
        constexpr int codec = static_cast<int>(ECodec::GZIP);
        std::optional<TTimings::TTask> task(std::in_place, topic->Durations, TTimings::TClock::now());
        for (int i = 0; i < 3; ++i) {
            auto timer = TTimings::TTask::TimeCodec(task, codec);
        }
        task->Prepared(codec, 3);
        metrics.Export();
        UNIT_ASSERT_VALUES_EQUAL(registry->HistogramRegistrations.load(), 0u);

        task->Ready();
        metrics.Export();
        task.reset();
        metrics.Export();
        const auto labels = UnitHistogramLabels("gzip");
        const auto compression = registry->GetHistogram(CompressionDurationMetric, labels);
        const auto processing = registry->GetHistogram(ProcessingDurationMetric, labels);
        UNIT_ASSERT(compression && processing);
        UNIT_ASSERT_VALUES_EQUAL(compression->Count(), 3u);
        UNIT_ASSERT_VALUES_EQUAL(processing->Count(), 3u);
    }

    Y_UNIT_TEST(AbandonedTaskHandsOverOnlyCodecSamples) {
        auto registry = std::make_shared<TFakeMetricRegistry>();
        TReaderMetrics metrics(registry, {});
        auto topic = metrics.GetTopic(UnitTopic);
        using TTimings = TReaderDecompressionMetrics;
        constexpr int codec = static_cast<int>(ECodec::GZIP);
        std::optional<TTimings::TTask> task(std::in_place, topic->Durations, TTimings::TClock::now());
        {
            auto timer = TTimings::TTask::TimeCodec(task, codec);
        }
        task->Prepared(codec, 1);
        task.reset();
        metrics.Export();

        const auto labels = UnitHistogramLabels("gzip");
        const auto compression = registry->GetHistogram(CompressionDurationMetric, labels);
        UNIT_ASSERT(compression);
        UNIT_ASSERT_VALUES_EQUAL(compression->Count(), 1u);
        UNIT_ASSERT(!registry->GetHistogram(ProcessingDurationMetric, labels));
    }

    Y_UNIT_TEST(RegistrationFailureKeepsSamples) {
        auto registry = std::make_shared<TRecordingMetricRegistry>();
        registry->BeforeHistogram = [&registry] {
            if (registry->HistogramRegistrations.load() == 1) {
                throw std::runtime_error("registration failed");
            }
        };
        TReaderMetrics metrics(registry, {});
        auto topic = metrics.GetTopic(UnitTopic);
        const auto labels = UnitHistogramLabels("gzip");
        RunTask(*topic, ECodec::GZIP, 1);
        metrics.Export();
        UNIT_ASSERT(!registry->GetHistogram(CompressionDurationMetric, labels));

        RunTask(*topic, ECodec::GZIP, 1);
        metrics.Export();
        const auto compression = registry->GetHistogram(CompressionDurationMetric, labels);
        const auto processing = registry->GetHistogram(ProcessingDurationMetric, labels);
        UNIT_ASSERT(compression && processing);
        UNIT_ASSERT_VALUES_EQUAL(compression->Count(), 2u);
        UNIT_ASSERT_VALUES_EQUAL(processing->Count(), 2u);
        UNIT_ASSERT_VALUES_EQUAL(registry->HistogramRegistrations.load(), 3u);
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
        TTopicSdkTestSetup setup(TEST_CASE_NAME);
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
        registry->OnHistogram = [&log](std::shared_ptr<NMetrics::IHistogram> histogram) -> std::shared_ptr<NMetrics::IHistogram> {
            return std::make_shared<TCallbackHistogram>(std::move(histogram), [&log] { log.Record(); });
        };

        TDriver driver(setup.MakeDriverConfig().SetMetricRegistry(registry));
        auto settings = MakeReadSettings(setup, std::string(ReaderName));
        settings.DecompressionExecutor(CreateSyncExecutor());
        auto reader = TTopicClient(driver).CreateReadSession(settings);
        const auto topicPath = ReadAndCommit(*reader, 1);
        reader->Close(TDuration::Seconds(10));

        WaitCounters(*registry, MakeTopicLabels(setup, topicPath), 1);
        UNIT_ASSERT(registry->WaitHistogramCount(ProcessingDurationMetric, GzipLabels(setup, topicPath), 1));
        reader.reset();
        driver.Stop(true);

        const auto threads = log.GetThreads();
        UNIT_ASSERT(!threads.empty());
        UNIT_ASSERT(!threads.contains(std::this_thread::get_id()));
        UNIT_ASSERT_VALUES_EQUAL(log.GetCompletionThreadCalls(), 0u);
    }
}

} // namespace NYdb::NTopic::NTests