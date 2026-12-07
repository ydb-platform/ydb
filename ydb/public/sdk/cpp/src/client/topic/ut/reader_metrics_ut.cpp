#include "ut_utils/topic_sdk_test_setup.h"

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/table/table.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/topic/executor.h>
#include <ydb/public/sdk/cpp/src/client/impl/observability/error_category/error_category.h>
#include <ydb/public/sdk/cpp/src/client/topic/impl/read_session_impl.ipp>
#include <ydb/public/sdk/cpp/src/client/topic/impl/reader_metrics.h>
#include <ydb/public/sdk/cpp/src/library/grpc/client/grpc_client_low.h>

#include <ydb/public/sdk/cpp/tests/common/fake_metric_registry.h>

#include <library/cpp/testing/common/network.h>
#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/serialized_enum.h>

#include <atomic>
#include <functional>
#include <map>
#include <mutex>
#include <set>
#include <stdexcept>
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
const std::string TopicCounterMetrics[] = {
    ReceivedMessagesMetric,
    DeliveredMessagesMetric,
    CommitQueuedMetric,
    CommitAcknowledgedMetric,
};
const std::string ReceivedBytesMetric = "ydb.topic.reader.received.bytes";
const std::string SessionErrorsMetric = "ydb.topic.reader.session.errors";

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

// Overrides only Add, the primitive counter operation.
class TAddOnlyCounter : public NMetrics::ICounter {
public:
    void Add(std::uint64_t delta) override {
        Deltas.push_back(delta);
    }

    std::vector<std::uint64_t> Deltas;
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

std::int64_t ExportedValue(const TFakeMetricRegistry& registry, const std::string& name,
    const NMetrics::TLabels& labels = UnitTopicLabels)
{
    const auto counter = registry.GetCounter(name, labels);
    return counter ? counter->Get() : 0;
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

void ConfirmPartitionStart(IReadSession& reader) {
    auto event = GetNextEvent(reader);
    auto* start = std::get_if<TReadSessionEvent::TStartPartitionSessionEvent>(&event);
    UNIT_ASSERT_C(start, DebugString(event));
    start->Confirm();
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

} // namespace

Y_UNIT_TEST_SUITE(ReaderMetrics) {
    Y_UNIT_TEST(ReceivedBytesIgnoresNonpositiveSizes) {
        auto registry = std::make_shared<TFakeMetricRegistry>();
        const NMetrics::TLabels labels{{"reader.name", "reader"}};
        TReaderMetrics metrics(registry, labels);

        metrics.AddReceivedBytes(123);
        metrics.AddReceivedBytes(77);
        metrics.AddReceivedBytes(-1);
        metrics.AddReceivedBytes(0);
        UNIT_ASSERT(!registry->GetCounter(ReceivedBytesMetric, labels));
        metrics.Export();
        metrics.Export();

        auto counter = registry->GetCounter(ReceivedBytesMetric, labels);
        UNIT_ASSERT(counter);
        UNIT_ASSERT_VALUES_EQUAL(counter->Get(), 200);
        UNIT_ASSERT_VALUES_EQUAL(counter->AddCalls(), 1u);
    }

    Y_UNIT_TEST(AddOnlyCounterGetsOneAddPerPass) {
        auto registry = std::make_shared<TRecordingMetricRegistry>();
        auto counter = std::make_shared<TAddOnlyCounter>();
        registry->OnCounter = [counter](const std::string&, std::shared_ptr<NMetrics::ICounter>)
            -> std::shared_ptr<NMetrics::ICounter>
        {
            return counter;
        };
        TReaderMetrics metrics(registry, {});

        metrics.AddReceivedBytes(8 << 20);
        metrics.Export();

        UNIT_ASSERT_VALUES_EQUAL(counter->Deltas.size(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(counter->Deltas.front(), 8u << 20);
    }

    Y_UNIT_TEST(SessionErrorsAreCanonicalAndRecordsDuringRegistrationAreKept) {
        using EDecision = ESessionErrorRetryDecision;
        auto registry = std::make_shared<TRecordingMetricRegistry>();
        TReaderMetrics metrics(registry, {{"reader.name", "reader"}, {"consumer", "consumer"}});
        registry->OnCounter = [&](const std::string& metric, std::shared_ptr<NMetrics::ICounter> counter) {
            if (metric == SessionErrorsMetric) {
                metrics.RecordSessionError(EDecision::Retry, EStatus::TRANSPORT_UNAVAILABLE);
            }
            return counter;
        };

        metrics.RecordSessionError(EDecision::Retry, EStatus::TRANSPORT_UNAVAILABLE);
        const NMetrics::TLabels retryLabels{{"reader.name", "reader"}, {"consumer", "consumer"},
            {"retry_decision", "retry"}, {"status_code", "TRANSPORT_UNAVAILABLE"}, {"error.type", "transport_error"}};
        UNIT_ASSERT(!registry->GetCounter(SessionErrorsMetric, retryLabels));
        metrics.Export();
        UNIT_ASSERT_VALUES_EQUAL(ExportedValue(*registry, SessionErrorsMetric, retryLabels), 2);
        registry->OnCounter = {};
        metrics.RecordSessionError(EDecision::Stop, EStatus::SUCCESS);
        metrics.RecordSessionError(EDecision::Stop, EStatus::BAD_REQUEST);
        metrics.RecordSessionError(EDecision::Stop, EStatus::BAD_REQUEST);
        metrics.RecordSessionError(EDecision::Retry, EStatus::TRANSPORT_UNAVAILABLE);
        metrics.Export();

        const NMetrics::TLabels stopLabels{{"reader.name", "reader"}, {"consumer", "consumer"},
            {"retry_decision", "stop"}, {"status_code", "BAD_REQUEST"}, {"error.type", "ydb_error"}};
        auto retry = registry->GetCounter(SessionErrorsMetric, retryLabels);
        auto stop = registry->GetCounter(SessionErrorsMetric, stopLabels);
        UNIT_ASSERT(retry);
        UNIT_ASSERT(stop);
        UNIT_ASSERT_VALUES_EQUAL(retry->Get(), 2);
        UNIT_ASSERT_VALUES_EQUAL(stop->Get(), 1);
    }

    Y_UNIT_TEST(ExportPassVisitsOnlySessionErrorsWithNewValues) {
        auto registry = std::make_shared<TFakeMetricRegistry>();
        const NMetrics::TLabels labels{{"reader.name", "reader"}};
        TReaderMetrics metrics(registry, labels);
        auto transportLabels = labels;
        transportLabels.insert({{"retry_decision", "retry"}, {"status_code", "TRANSPORT_UNAVAILABLE"},
            {"error.type", "transport_error"}});
        auto overloadedLabels = labels;
        overloadedLabels.insert({{"retry_decision", "retry"}, {"status_code", "OVERLOADED"}, {"error.type", "ydb_error"}});

        metrics.RecordSessionError(ESessionErrorRetryDecision::Retry, EStatus::TRANSPORT_UNAVAILABLE);
        metrics.RecordSessionError(ESessionErrorRetryDecision::Retry, EStatus::OVERLOADED);
        metrics.Export();
        metrics.RecordSessionError(ESessionErrorRetryDecision::Retry, EStatus::TRANSPORT_UNAVAILABLE);
        metrics.Export();

        const auto transport = registry->GetCounter(SessionErrorsMetric, transportLabels);
        const auto overloaded = registry->GetCounter(SessionErrorsMetric, overloadedLabels);
        UNIT_ASSERT(transport);
        UNIT_ASSERT(overloaded);
        UNIT_ASSERT_VALUES_EQUAL(transport->Get(), 2);
        UNIT_ASSERT_VALUES_EQUAL(transport->AddCalls(), 2u);
        UNIT_ASSERT_VALUES_EQUAL(overloaded->Get(), 1);
        UNIT_ASSERT_VALUES_EQUAL(overloaded->AddCalls(), 1u);
    }

    Y_UNIT_TEST(UndefinedAndUnrecognizedStatusesShareTheUnknownSeries) {
        auto registry = std::make_shared<TFakeMetricRegistry>();
        TReaderMetrics metrics(registry, {{"reader.name", "reader"}});
        metrics.RecordSessionError(ESessionErrorRetryDecision::Retry, EStatus::STATUS_UNDEFINED);
        metrics.RecordSessionError(ESessionErrorRetryDecision::Retry, static_cast<EStatus>(400001));
        metrics.Export();

        auto counter = registry->GetCounter(SessionErrorsMetric, {
            {"reader.name", "reader"}, {"retry_decision", "retry"},
            {"status_code", "unknown"}, {"error.type", "ydb_error"}});
        UNIT_ASSERT(counter);
        UNIT_ASSERT_VALUES_EQUAL(counter->Get(), 2);
    }

    Y_UNIT_TEST(BytesAndSessionErrorsKeepDeltaUntilRegistered) {
        auto registry = std::make_shared<TRecordingMetricRegistry>();
        std::map<std::string, int> registrations;
        registry->OnCounter = [&registrations](const std::string& name, std::shared_ptr<NMetrics::ICounter> counter)
            -> std::shared_ptr<NMetrics::ICounter>
        {
            const bool first = ++registrations[name] == 1;
            if (first && name == ReceivedBytesMetric) {
                throw std::runtime_error("registration failed");
            }
            if (first && name == SessionErrorsMetric) {
                return {};
            }
            return counter;
        };
        const NMetrics::TLabels labels{{"reader.name", "reader"}};
        TReaderMetrics metrics(registry, labels);
        metrics.AddReceivedBytes(123);
        metrics.AddReceivedBytes(77);
        metrics.RecordSessionError(ESessionErrorRetryDecision::Retry, EStatus::TRANSPORT_UNAVAILABLE);
        auto errorLabels = labels;
        errorLabels.insert({{"retry_decision", "retry"}, {"status_code", "TRANSPORT_UNAVAILABLE"},
            {"error.type", "transport_error"}});

        metrics.Export();
        UNIT_ASSERT_VALUES_EQUAL(ExportedValue(*registry, ReceivedBytesMetric, labels), 0);
        UNIT_ASSERT_VALUES_EQUAL(ExportedValue(*registry, SessionErrorsMetric, errorLabels), 0);

        metrics.Export();
        UNIT_ASSERT_VALUES_EQUAL(ExportedValue(*registry, ReceivedBytesMetric, labels), 200);
        UNIT_ASSERT_VALUES_EQUAL(ExportedValue(*registry, SessionErrorsMetric, errorLabels), 1);
        UNIT_ASSERT_VALUES_EQUAL(registrations.at(ReceivedBytesMetric), 2);
        UNIT_ASSERT_VALUES_EQUAL(registrations.at(SessionErrorsMetric), 2);
    }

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

    Y_UNIT_TEST(SessionErrorIsExportedWithoutPolling) {
        const auto port = NTesting::GetFreePort();
        const std::string endpoint = "localhost:" + std::to_string(static_cast<ui16>(port));
        auto registry = std::make_shared<TFakeMetricRegistry>();
        TDriver driver(TDriverConfig().SetEndpoint(endpoint).SetDatabase("/Root")
            .SetDiscoveryMode(EDiscoveryMode::Off).SetMetricRegistry(registry));

        auto closed = NThreading::NewPromise<EStatus>();
        TReadSessionSettings::TEventHandlers handlers;
        handlers.SessionClosedHandler([closed](const TSessionClosedEvent& event) mutable {
            closed.TrySetValue(event.GetStatus());
        });
        auto settings = TReadSessionSettings()
            .ConsumerName("consumer")
            .AppendTopics(TTopicReadSettings("topic"))
            .ReaderName(std::string(ReaderName))
            .RetryPolicy(IRetryPolicy::GetNoRetryPolicy());
        settings.EventHandlers(handlers);
        auto reader = TTopicClient(driver).CreateReadSession(settings);

        UNIT_ASSERT(closed.GetFuture().Wait(TDuration::Seconds(30)));
        const auto status = closed.GetFuture().GetValue();
        const NMetrics::TLabels labels{
            {"endpoint", endpoint},
            {"database", "/Root"},
            {"consumer", "consumer"},
            {"reader.name", std::string(ReaderName)},
            {"retry_decision", "stop"},
            {"status_code", std::string(GetEnumNames<EStatus>().at(status))},
            {"error.type", std::string(NObservability::CategorizeErrorType(status))},
        };
        UNIT_ASSERT(registry->WaitCounter(SessionErrorsMetric, labels, 1));
        UNIT_ASSERT_VALUES_EQUAL(registry->GetCounter(SessionErrorsMetric, labels)->Get(), 1);
    }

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
        setup.Write("message");

        TThreadLog log;
        auto registry = std::make_shared<TRecordingMetricRegistry>();
        registry->OnCounter = [&log](const std::string&, std::shared_ptr<NMetrics::ICounter> counter)
            -> std::shared_ptr<NMetrics::ICounter>
        {
            log.Record();
            return std::make_shared<TCallbackCounter>(std::move(counter), [&log] { log.Record(); });
        };

        TDriver driver(setup.MakeDriverConfig().SetMetricRegistry(registry));
        auto reader = TTopicClient(driver).CreateReadSession(MakeReadSettings(setup, std::string(ReaderName)));
        const auto labels = MakeTopicLabels(setup, ReadAndCommit(*reader, 1));
        reader->Close(TDuration::Seconds(10));

        WaitCounters(*registry, labels, 1);
        reader.reset();
        driver.Stop(true);

        const auto threads = log.GetThreads();
        UNIT_ASSERT(!threads.empty());
        UNIT_ASSERT(!threads.contains(std::this_thread::get_id()));
        UNIT_ASSERT_VALUES_EQUAL(log.GetCompletionThreadCalls(), 0u);
    }
}

} // namespace NYdb::NTopic::NTests
