#include "ut_utils/topic_sdk_test_setup.h"

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/table/table.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/topic/executor.h>
#include <ydb/public/sdk/cpp/src/client/impl/observability/error_category/error_category.h>
#include <ydb/public/sdk/cpp/src/client/topic/impl/read_session_impl.ipp>
#include <ydb/public/sdk/cpp/src/client/topic/impl/reader_metrics.h>
#include <ydb/public/sdk/cpp/src/library/grpc/client/grpc_client_low.h>

#include <ydb/public/sdk/cpp/tests/common/fake_metric_registry.h>
#include <ydb/public/sdk/cpp/tests/common/otel_metric_reader.h>
#include <ydb/public/sdk/cpp/tests/integration/topic/utils/managed_executor.h>

#include <library/cpp/testing/common/network.h>
#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/scope.h>
#include <util/generic/serialized_enum.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <functional>
#include <limits>
#include <map>
#include <memory>
#include <mutex>
#include <new>
#include <numeric>
#include <optional>
#include <set>
#include <stdexcept>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

namespace NYdb::inline Dev::NTopic::NTests {

namespace {

using NYdb::NObservability::TMetricExporter;
using NYdb::NTests::CommitOffsetLagMaxName;
using NYdb::NTests::PartitionSessionCountName;
using NYdb::NTests::TFakeMetricRegistry;
using NYdb::NTests::TFakeObservableGaugeRegistry;

constexpr std::string_view ReaderName = "test-reader";

const std::string ReceivedMessagesMetric = "ydb.topic.reader.received.messages";
const std::string DeliveredMessagesMetric = "ydb.topic.reader.delivered.messages";
const std::string CommitQueuedMetric = "ydb.topic.reader.commit.queued";
const std::string CommitAcknowledgedMetric = "ydb.topic.reader.commit.acknowledged";
const std::string CompressionDurationMetric = "ydb.topic.reader.compression.duration";
const std::string ProcessingDurationMetric = "ydb.topic.reader.message.processing.duration";
const std::vector<std::string> TopicCounterMetrics{
    ReceivedMessagesMetric,
    DeliveredMessagesMetric,
    CommitQueuedMetric,
    CommitAcknowledgedMetric,
};
const std::string ReceivedBytesMetric = "ydb.topic.reader.received.bytes";
const std::string SessionErrorsMetric = "ydb.topic.reader.session.errors";

const std::string UnitTopic = "/Root/topic";
const NMetrics::TLabels UnitTopicLabels{{"topic", UnitTopic}};

class TRecordingMetricRegistry : public TFakeObservableGaugeRegistry {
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
            return OnHistogram(name, labels, histogram);
        }
        return histogram;
    }

    std::atomic<size_t> HistogramRegistrations = 0;
    std::function<void()> BeforeHistogram;
    std::function<std::shared_ptr<NMetrics::IHistogram>(const std::string&, const NMetrics::TLabels&,
        std::shared_ptr<NMetrics::IHistogram>)> OnHistogram;
};

// Forwards every Add to the registry's counter, then runs a test action. Runs `onDestroy` when the
// holder of the instrument lets it go.
class TCallbackCounter : public NMetrics::ICounter {
public:
    TCallbackCounter(std::shared_ptr<NMetrics::ICounter> counter, std::function<void()> onAdd,
        std::function<void()> onDestroy = [] {})
        : Counter(std::move(counter))
        , OnAdd(std::move(onAdd))
        , OnDestroy(std::move(onDestroy))
    {}

    ~TCallbackCounter() override {
        OnDestroy();
    }

    void Inc() override {
        Add(1);
    }

    void Add(std::uint64_t delta) override {
        Counter->Add(delta);
        OnAdd();
    }

private:
    std::shared_ptr<NMetrics::ICounter> Counter;
    std::function<void()> OnAdd;
    std::function<void()> OnDestroy;
};

// Implements only Inc(), so Add() is the default loop of Inc() calls; the third Inc() throws.
class TIncOnlyCounter final : public NMetrics::ICounter {
public:
    explicit TIncOnlyCounter(std::shared_ptr<NMetrics::ICounter> counter)
        : Counter(std::move(counter))
    {}

    void Inc() override {
        if (++Calls == 3) {
            throw std::runtime_error("increment failed");
        }
        Counter->Inc();
    }

private:
    const std::shared_ptr<NMetrics::ICounter> Counter;
    int Calls = 0;
};

// Runs a test action with the number of values of every record, then forwards them to the registry's histogram.
class TCallbackHistogram : public NMetrics::IHistogram {
public:
    TCallbackHistogram(std::shared_ptr<NMetrics::IHistogram> histogram, std::function<void(size_t)> onRecord)
        : Histogram(std::move(histogram))
        , OnRecord(std::move(onRecord))
    {}

    void Record(double value) override {
        OnRecord(1);
        Histogram->Record(value);
    }

    void RecordMany(const std::vector<double>& values) override {
        OnRecord(values.size());
        Histogram->RecordMany(values);
    }

private:
    std::shared_ptr<NMetrics::IHistogram> Histogram;
    std::function<void(size_t)> OnRecord;
};

// Runs `onRecord` with the series labels and the number of values of every processing histogram record.
void OnProcessingRecord(TRecordingMetricRegistry& registry, std::function<void(const NMetrics::TLabels&, size_t)> onRecord) {
    registry.OnHistogram = [onRecord = std::move(onRecord)](const std::string& name, const NMetrics::TLabels& labels,
        std::shared_ptr<NMetrics::IHistogram> histogram) -> std::shared_ptr<NMetrics::IHistogram>
    {
        if (name != ProcessingDurationMetric) {
            return histogram;
        }
        return std::make_shared<TCallbackHistogram>(std::move(histogram), [onRecord, labels](size_t values) {
            onRecord(labels, values);
        });
    };
}

// Records a chunk with the default RecordMany, a loop of Record(), and logs the chunk's size. The 513th
// Record() throws once, after 512 values of its chunk were recorded, and sets `failed` to that chunk's size.
class TPartlyFailingHistogram final : public NMetrics::IHistogram {
public:
    TPartlyFailingHistogram(std::shared_ptr<NMetrics::IHistogram> histogram, std::vector<size_t>& chunks,
        NThreading::TPromise<size_t> failed)
        : Histogram(std::move(histogram))
        , Chunks(chunks)
        , Failed(std::move(failed))
    {}

    void Record(double value) override {
        if (++Records == 513) {
            Failed.SetValue(Chunks.back());
            throw std::runtime_error("record failed");
        }
        Histogram->Record(value);
    }

    void RecordMany(const std::vector<double>& values) override {
        Chunks.push_back(values.size());
        NMetrics::IHistogram::RecordMany(values);
    }

private:
    const std::shared_ptr<NMetrics::IHistogram> Histogram;
    std::vector<size_t>& Chunks;
    NThreading::TPromise<size_t> Failed;
    size_t Records = 0;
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

// Stores the posted tasks until the test runs them, and signals the first one.
class TStoringExecutor final : public TManagedExecutor {
public:
    TStoringExecutor()
        : TManagedExecutor(CreateSyncExecutor())
    {}

    void Post(TFunction&& f) override {
        TManagedExecutor::Post(std::move(f));
        Posted.TrySetValue();
    }

    NThreading::TPromise<void> Posted = NThreading::NewPromise();
};

enum class EVisit {
    Done,
    Refuse,  // returns false with budget left, as when the registry refused
    Exhaust, // spends the whole budget and returns false
    LeaveOne, // spends all of the budget but one unit and returns true
    Throw, // spends the whole budget and throws
};

// Counts its visits. Visits return the scripted results in order, then Done.
class TCountingNode final : public TReaderMetrics::TNode {
public:
    TCountingNode(TReaderMetrics& owner, std::vector<EVisit> script)
        : TNode(owner)
        , Script(std::move(script))
    {
        Enlist();
    }

    // False when the node has not had `count` regular visits within 30 s.
    bool WaitVisits(size_t count) {
        std::unique_lock lock(Lock);
        return Changed.wait_for(lock, std::chrono::seconds(30), [&] { return Regular >= count; });
    }

    // Written by the export thread under Lock; the test reads them after the exporter stopped.
    size_t Regular = 0;
    size_t Final = 0;
    size_t Released = 0;
    std::thread::id ReleaseThread;

private:
    bool Export(size_t& budget, bool final) override {
        auto visit = EVisit::Done;
        {
            std::lock_guard lock(Lock);
            if (Regular + Final < Script.size()) {
                visit = Script[Regular + Final];
            }
            ++(final ? Final : Regular);
        }
        Changed.notify_all();
        if (visit == EVisit::Throw) {
            budget = 0;
            throw std::bad_alloc();
        }
        if (visit == EVisit::Exhaust) {
            budget = 0;
        } else if (visit == EVisit::LeaveOne) {
            budget = 1;
        }
        return visit == EVisit::Done || visit == EVisit::LeaveOne;
    }

    void Release() noexcept override {
        std::lock_guard lock(Lock);
        ++Released;
        ReleaseThread = std::this_thread::get_id();
    }

    const std::vector<EVisit> Script;
    std::mutex Lock;
    std::condition_variable Changed;
};

// A reader state on an exporter of its own, without a driver. The test starts and stops the exporter.
// The state's reference to the registry reports its release, and the nodes a test adds live as long
// as the fixture, so they outlive the last pass whatever the test does.
class TReaderState {
public:
    explicit TReaderState(std::shared_ptr<TFakeMetricRegistry> registry = std::make_shared<TFakeMetricRegistry>(),
        std::chrono::milliseconds interval = std::chrono::milliseconds(1))
        : Registry(std::move(registry))
        , Exporter(std::make_shared<TMetricExporter>(TMetricExporter::TScope{}, interval))
        , Metrics(TReaderMetrics::Create(Exporter,
            std::shared_ptr<NMetrics::IMetricRegistry>(Registry.get(), [released = RegistryReleased](NMetrics::IMetricRegistry*) mutable {
                released.SetValue(std::this_thread::get_id());
            }),
            {}))
    {}

    ~TReaderState() {
        if (Exporter) {
            Exporter->Stop();
        }
    }

    TCountingNode& AddNode(std::vector<EVisit> script = {}) {
        return *Nodes.emplace_back(std::make_unique<TCountingNode>(*Metrics, std::move(script)));
    }

    // The thread on which the state let go of the registry; fails when that does not happen within 30 s.
    std::thread::id WaitRegistryReleased() const {
        UNIT_ASSERT(RegistryReleased.GetFuture().Wait(TDuration::Seconds(30)));
        return RegistryReleased.GetFuture().GetValue();
    }

    const std::shared_ptr<TFakeMetricRegistry> Registry;
    const NThreading::TPromise<std::thread::id> RegistryReleased = NThreading::NewPromise<std::thread::id>();
    std::shared_ptr<TMetricExporter> Exporter;
    std::vector<std::unique_ptr<TCountingNode>> Nodes;
    std::shared_ptr<TReaderMetrics> Metrics;
};

std::int64_t ExportedValue(const TFakeMetricRegistry& registry, const std::string& name,
    const NMetrics::TLabels& labels = UnitTopicLabels)
{
    const auto counter = registry.GetCounter(name, labels);
    return counter ? counter->Get() : 0;
}

size_t HistogramCount(const TFakeMetricRegistry& registry, const std::string& name, const NMetrics::TLabels& labels) {
    const auto histogram = registry.GetHistogram(name, labels);
    return histogram ? histogram->Count() : 0;
}

NMetrics::TLabels UnitHistogramLabels(const std::string& codec) {
    return {{"topic", UnitTopic}, {"codec", codec}, {"outcome", "ok"}};
}

// One decompression task frame: a successful codec call that prepares `messages` records received at `receivedAt`.
void RunTask(TReaderMetrics::TTopic& topic, ECodec codec, size_t messages,
    std::chrono::steady_clock::time_point receivedAt = std::chrono::steady_clock::now())
{
    using TTimings = TReaderDecompressionMetrics;
    std::optional<TTimings::TTask> task(std::in_place, topic.Durations, receivedAt);
    {
        auto timer = TTimings::TTask::TimeCodec(task, static_cast<int>(codec));
    }
    task->Prepared(static_cast<int>(codec), messages);
    task->Ready();
}

// Waits until each of `names` holds `value` on the unit topic.
bool WaitValues(const TFakeMetricRegistry& registry, const std::vector<std::string>& names, std::int64_t value) {
    return registry.WaitUntil([&] {
        for (const auto& name : names) {
            if (ExportedValue(registry, name) != value) {
                return false;
            }
        }
        return true;
    });
}

// Waits until both partition gauges on `labels` are registered, or both are released when `registered` is false.
bool WaitGauges(TFakeObservableGaugeRegistry& registry, const NMetrics::TLabels& labels, bool registered) {
    return registry.WaitUntil([&] {
        return registry.HasGauge(PartitionSessionCountName, labels) == registered
            && registry.HasGauge(CommitOffsetLagMaxName, labels) == registered;
    });
}

TIntrusivePtr<TPartitionStreamImpl<false>> MakePartitionStream(TReaderMetrics& metrics) {
    TReadSessionSettings settings;
    auto events = std::make_shared<TReadSessionEventsQueue<false>>(settings);
    auto context = MakeWithCallbackContext<TSingleClusterReadSessionImpl<false>>(
        settings, "", "read-session", "", TLog{}, nullptr, events, nullptr, 1, 1);
    auto partition = MakeIntrusive<TPartitionStreamImpl<false>>(
        ui64{1}, UnitTopic, "read-session", 0, 1, 0, std::nullopt, context);
    partition->SetMetricsTopic(metrics.GetTopic(UnitTopic));
    return partition;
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

namespace sdkmetrics = opentelemetry::sdk::metrics;
using NYdb::NTests::AssignmentGaugesAre;
using NYdb::NTests::MakeFixture;
using NYdb::NTests::TPoints;

// Forwards to the OTel registry and counts the observable gauges registered and released through it,
// so that a test can wait for the export thread of a reader.
class TNotifyingGauges final : public NMetrics::IMetricRegistry, public NMetrics::IObservableGaugeRegistry {
    struct TState {
        NYdb::NTests::TFakeMetricUpdates Updates;
        std::atomic<int> Registrations = 0;
        std::atomic<int> Releases = 0;
    };

    struct TCountedGauge final : NMetrics::IObservableGauge {
        TCountedGauge(std::shared_ptr<NMetrics::IObservableGauge> gauge, std::shared_ptr<TState> state)
            : Gauge(std::move(gauge))
            , State(std::move(state))
        {}

        ~TCountedGauge() override {
            Gauge.reset();
            ++State->Releases;
            State->Updates.Notify();
        }

        std::shared_ptr<NMetrics::IObservableGauge> Gauge;
        const std::shared_ptr<TState> State;
    };

public:
    explicit TNotifyingGauges(std::shared_ptr<NMetrics::IMetricRegistry> registry)
        : Registry_(std::move(registry))
    {}

    std::shared_ptr<NMetrics::ICounter> Counter(const std::string& name, const NMetrics::TLabels& labels,
        const std::string& description, const std::string& unit) override
    {
        return Registry_->Counter(name, labels, description, unit);
    }

    std::shared_ptr<NMetrics::IGauge> Gauge(const std::string& name, const NMetrics::TLabels& labels,
        const std::string& description, const std::string& unit) override
    {
        return Registry_->Gauge(name, labels, description, unit);
    }

    std::shared_ptr<NMetrics::IHistogram> Histogram(const std::string& name, const std::vector<double>& buckets,
        const NMetrics::TLabels& labels, const std::string& description, const std::string& unit) override
    {
        return Registry_->Histogram(name, buckets, labels, description, unit);
    }

    std::shared_ptr<NMetrics::IObservableGauge> ObservableGauge(const std::string& name,
        TObservableGaugeCallback callback, const NMetrics::TLabels& labels, const std::string& description,
        const std::string& unit) override
    {
        auto gauge = dynamic_cast<NMetrics::IObservableGaugeRegistry&>(*Registry_).ObservableGauge(
            name, std::move(callback), labels, description, unit);
        if (!gauge) {
            return nullptr;
        }
        ++State_->Registrations;
        State_->Updates.Notify();
        return std::make_shared<TCountedGauge>(std::move(gauge), State_);
    }

    // False when the counts are not reached within 30 s.
    bool Wait(int registrations, int releases) const {
        std::unique_lock lock(State_->Updates.Mutex);
        return State_->Updates.Changed.wait_for(lock, std::chrono::seconds(30), [&] {
            return State_->Registrations == registrations && State_->Releases == releases;
        });
    }

private:
    const std::shared_ptr<NMetrics::IMetricRegistry> Registry_;
    const std::shared_ptr<TState> State_ = std::make_shared<TState>();
};

// The caller stops it before the reader states it exports are dropped for good.
std::shared_ptr<TMetricExporter> StartExporter() {
    auto exporter = std::make_shared<TMetricExporter>(TMetricExporter::TScope{}, std::chrono::milliseconds(1));
    exporter->Start();
    return exporter;
}

std::shared_ptr<TReaderMetrics> MakeReaderMetrics(const std::shared_ptr<TNotifyingGauges>& gauges,
    std::shared_ptr<TMetricExporter> exporter, const std::string& readerName)
{
    return TReaderMetrics::Create(std::move(exporter), gauges, NMetrics::TLabels{
        {"endpoint", "endpoint:2135"}, {"database", "/Root"}, {"consumer", "consumer"}, {"reader.name", readerName}});
}

void RevokedTopicReportsZeroOnce(sdkmetrics::AggregationTemporality temporality) {
    auto f = MakeFixture(temporality);
    const bool cumulative = temporality == sdkmetrics::AggregationTemporality::kCumulative;
    const auto gauges = std::make_shared<TNotifyingGauges>(f.Registry);
    const auto exporter = StartExporter();
    Y_DEFER { exporter->Stop(); };
    auto reader = MakeReaderMetrics(gauges, exporter, "reader");
    auto orders = reader->GetTopic("orders");
    auto returns = reader->GetTopic("returns");
    orders->StartPartitionAssignment(1, 10);
    orders->UpdateCommitOffsetLagMaxRequestedEnd(1, 15);
    returns->StartPartitionAssignment(2, 20);
    returns->UpdateCommitOffsetLagMaxRequestedEnd(2, 22);
    UNIT_ASSERT(gauges->Wait(4, 0));
    UNIT_ASSERT(AssignmentGaugesAre(f, {{"orders", 1}, {"returns", 1}}, {{"orders", 5}, {"returns", 2}}));

    // The reader callback omits the topic once its last partition is gone, or the pass has released it.
    orders->RemovePartitionAssignment(1);
    UNIT_ASSERT(AssignmentGaugesAre(f, {{"orders", 0}, {"returns", 1}}, {{"orders", 0}, {"returns", 2}}));
    UNIT_ASSERT(AssignmentGaugesAre(f,
        cumulative ? TPoints{{"orders", 0}, {"returns", 1}} : TPoints{{"returns", 1}},
        cumulative ? TPoints{{"orders", 0}, {"returns", 2}} : TPoints{{"returns", 2}}));
    UNIT_ASSERT(gauges->Wait(4, 2));

    // The export pass releases the handles before any collection has seen the revocation.
    orders->StartPartitionAssignment(3, 30);
    orders->UpdateCommitOffsetLagMaxRequestedEnd(3, 34);
    UNIT_ASSERT(gauges->Wait(6, 2));
    UNIT_ASSERT(AssignmentGaugesAre(f, {{"orders", 1}, {"returns", 1}}, {{"orders", 4}, {"returns", 2}}));
    orders->RemovePartitionAssignment(3);
    UNIT_ASSERT(gauges->Wait(6, 4));
    UNIT_ASSERT(AssignmentGaugesAre(f, {{"orders", 0}, {"returns", 1}}, {{"orders", 0}, {"returns", 2}}));
    UNIT_ASSERT(AssignmentGaugesAre(f,
        cumulative ? TPoints{{"orders", 0}, {"returns", 1}} : TPoints{{"returns", 1}},
        cumulative ? TPoints{{"orders", 0}, {"returns", 2}} : TPoints{{"returns", 2}}));
}

constexpr std::string_view DurationMetric = "test.duration";
constexpr std::string_view DurationDescription = "Test durations";
// The histogram's own labels, unlike the owner's base labels UnitTopicLabels.
const NMetrics::TLabels DurationLabels{{"topic", UnitTopic}, {"outcome", "ok"}};

// Registers the histograms of the duration tests. The first `Throws` registrations throw; after them, with
// `Refuse`, registration returns null. A returned handle forwards to the fake histogram and reports what it
// recorded, on which thread, and its destruction; its first `RecordManyThrows` calls throw after recording.
// The test sets `Throws`, `Refuse` and `RecordManyThrows` before the exporter starts and reads the rest in
// Wait() or after the exporter stopped.
class TDurationRegistry final : public TFakeMetricRegistry {
public:
    struct TRegistration {
        std::vector<double> Buckets;
        NMetrics::TLabels Labels;
        std::string Description;
        std::string Unit;
        std::thread::id Thread;
    };

    std::shared_ptr<NMetrics::IHistogram> Histogram(const std::string& name, const std::vector<double>& buckets,
        const NMetrics::TLabels& labels, const std::string& description, const std::string& unit) override
    {
        std::lock_guard guard(Lock);
        Registrations.push_back({.Buckets = buckets, .Labels = labels, .Description = description, .Unit = unit,
            .Thread = std::this_thread::get_id()});
        Changed.notify_all();
        if (Registrations.size() <= Throws) {
            throw std::runtime_error("registration failed");
        }
        if (Refuse) {
            return nullptr;
        }
        return std::make_shared<THandle>(TFakeMetricRegistry::Histogram(name, buckets, labels, description, unit), *this);
    }

    // False when `predicate` does not hold within 30 s; it runs under the registry's lock.
    bool Wait(const std::function<bool()>& predicate) {
        std::unique_lock lock(Lock);
        return Changed.wait_for(lock, std::chrono::seconds(30), predicate);
    }

    size_t Throws = 0;
    bool Refuse = false;
    size_t RecordManyThrows = 0;
    std::vector<TRegistration> Registrations;
    size_t Recorded = 0;
    size_t LargestRecord = 0; // the most values one RecordMany() call got
    std::vector<std::thread::id> RecordThreads;
    std::thread::id ReleaseThread;

private:
    class THandle final : public NMetrics::IHistogram {
    public:
        THandle(std::shared_ptr<NMetrics::IHistogram> histogram, TDurationRegistry& registry)
            : Histogram(std::move(histogram))
            , Registry(registry)
        {}

        ~THandle() override {
            std::lock_guard guard(Registry.Lock);
            Registry.ReleaseThread = std::this_thread::get_id();
        }

        void Record(double value) override {
            RecordMany({value});
        }

        void RecordMany(const std::vector<double>& values) override {
            Histogram->RecordMany(values);
            std::lock_guard guard(Registry.Lock);
            Registry.Recorded += values.size();
            Registry.LargestRecord = std::max(Registry.LargestRecord, values.size());
            Registry.RecordThreads.push_back(std::this_thread::get_id());
            Registry.Changed.notify_all();
            if (Registry.RecordThreads.size() <= Registry.RecordManyThrows) {
                throw std::runtime_error("RecordMany failed");
            }
        }

    private:
        const std::shared_ptr<NMetrics::IHistogram> Histogram;
        TDurationRegistry& Registry;
    };

    std::mutex Lock;
    std::condition_variable Changed;
};

// A duration histogram under DurationLabels, on a reader state of its own exporter. The exporter stops
// before the histogram goes away.
struct TDurationState {
    explicit TDurationState(std::shared_ptr<TDurationRegistry> registry)
        : Registry(std::move(registry))
        , State(Registry)
    {}

    ~TDurationState() {
        State.Exporter->Stop();
    }

    std::vector<double> Exported() const {
        const auto histogram = Registry->GetHistogram(std::string(DurationMetric), DurationLabels);
        UNIT_ASSERT(histogram);
        return histogram->GetValues();
    }

    const std::shared_ptr<TDurationRegistry> Registry;
    TReaderState State;
    const std::shared_ptr<TReaderMetrics> Metrics = TReaderMetrics::Create(State.Exporter, State.Registry, UnitTopicLabels);
    TTopicMetricsSource::TDurationHistogram Histogram{*Metrics, DurationLabels, DurationMetric, DurationDescription};
};

} // namespace

Y_UNIT_TEST_SUITE(ReaderMetrics) {
    Y_UNIT_TEST(ReceivedBytesIgnoresNonpositiveSizes) {
        TReaderState state;
        state.Metrics->AddReceivedBytes(123);
        state.Metrics->AddReceivedBytes(77);
        state.Metrics->AddReceivedBytes(-1);
        state.Metrics->AddReceivedBytes(0);
        UNIT_ASSERT(!state.Registry->GetCounter(ReceivedBytesMetric));
        state.Exporter->Start();
        state.Exporter->Stop();

        auto counter = state.Registry->GetCounter(ReceivedBytesMetric);
        UNIT_ASSERT(counter);
        UNIT_ASSERT_VALUES_EQUAL(counter->Get(), 200);
        UNIT_ASSERT_VALUES_EQUAL(counter->AddCalls(), 1u);
    }

    Y_UNIT_TEST(ReceivedBytesNeedDeltaCounter) {
        std::map<std::string, int> requests;
        auto registry = std::make_shared<TRecordingMetricRegistry>();
        registry->OnCounter = [&requests](const std::string& name, std::shared_ptr<NMetrics::ICounter> counter)
            -> std::shared_ptr<NMetrics::ICounter>
        {
            ++requests[name];
            if (name == ReceivedBytesMetric) {
                return std::make_shared<TIncOnlyCounter>(std::move(counter));
            }
            return counter;
        };
        const NMetrics::TLabels errorLabels{
            {"retry_decision", "retry"}, {"status_code", "OVERLOADED"}, {"error.type", "ydb_error"}};
        TReaderState state(registry);
        state.Metrics->AddReceivedBytes(8 << 20);
        state.Metrics->RecordSessionError(ESessionErrorRetryDecision::Retry, EStatus::OVERLOADED);
        state.Exporter->Start();
        UNIT_ASSERT(registry->WaitCounter(SessionErrorsMetric, errorLabels, 1));
        state.Metrics->AddReceivedBytes(8 << 20);
        state.Metrics->RecordSessionError(ESessionErrorRetryDecision::Retry, EStatus::OVERLOADED);
        UNIT_ASSERT(registry->WaitCounter(SessionErrorsMetric, errorLabels, 2));
        state.Exporter->Stop();

        UNIT_ASSERT_VALUES_EQUAL(requests.at(ReceivedBytesMetric), 1);
        const auto refused = registry->GetCounter(ReceivedBytesMetric);
        UNIT_ASSERT_VALUES_EQUAL(refused->Get(), 0);
        UNIT_ASSERT_VALUES_EQUAL(refused->IncCalls(), 0u);
    }

    Y_UNIT_TEST(SessionErrorsAreCanonicalAndRecordsDuringRegistrationAreKept) {
        using EDecision = ESessionErrorRetryDecision;
        auto registry = std::make_shared<TRecordingMetricRegistry>();
        TReaderState state(registry);
        registry->OnCounter = [metrics = state.Metrics.get(), recorded = false](const std::string& metric,
            std::shared_ptr<NMetrics::ICounter> counter) mutable
        {
            if (metric == SessionErrorsMetric && !std::exchange(recorded, true)) {
                metrics->RecordSessionError(EDecision::Retry, EStatus::TRANSPORT_UNAVAILABLE);
            }
            return counter;
        };

        state.Metrics->RecordSessionError(EDecision::Retry, EStatus::TRANSPORT_UNAVAILABLE);
        const NMetrics::TLabels retryLabels{
            {"retry_decision", "retry"}, {"status_code", "TRANSPORT_UNAVAILABLE"}, {"error.type", "transport_error"}};
        UNIT_ASSERT(!registry->GetCounter(SessionErrorsMetric, retryLabels));
        state.Exporter->Start();
        UNIT_ASSERT(registry->WaitCounter(SessionErrorsMetric, retryLabels, 2));
        state.Metrics->RecordSessionError(EDecision::Stop, EStatus::SUCCESS);
        state.Metrics->RecordSessionError(EDecision::Stop, EStatus::BAD_REQUEST);
        state.Metrics->RecordSessionError(EDecision::Stop, EStatus::BAD_REQUEST);
        state.Metrics->RecordSessionError(EDecision::Retry, EStatus::TRANSPORT_UNAVAILABLE);
        state.Exporter->Stop();

        const NMetrics::TLabels stopLabels{
            {"retry_decision", "stop"}, {"status_code", "BAD_REQUEST"}, {"error.type", "ydb_error"}};
        auto retry = registry->GetCounter(SessionErrorsMetric, retryLabels);
        auto stop = registry->GetCounter(SessionErrorsMetric, stopLabels);
        UNIT_ASSERT(retry);
        UNIT_ASSERT(stop);
        UNIT_ASSERT_VALUES_EQUAL(retry->Get(), 2);
        UNIT_ASSERT_VALUES_EQUAL(stop->Get(), 1);
    }

    Y_UNIT_TEST(UndefinedAndUnrecognizedStatusesShareTheUnknownSeries) {
        TReaderState state;
        state.Metrics->RecordSessionError(ESessionErrorRetryDecision::Retry, EStatus::STATUS_UNDEFINED);
        state.Metrics->RecordSessionError(ESessionErrorRetryDecision::Retry, static_cast<EStatus>(400001));
        state.Exporter->Start();
        state.Exporter->Stop();

        auto counter = state.Registry->GetCounter(SessionErrorsMetric, {
            {"retry_decision", "retry"}, {"status_code", "unknown"}, {"error.type", "ydb_error"}});
        UNIT_ASSERT(counter);
        UNIT_ASSERT_VALUES_EQUAL(counter->Get(), 2);
    }

    Y_UNIT_TEST(BytesAndSessionErrorsKeepDeltaUntilRegistered) {
        auto registry = std::make_shared<TRecordingMetricRegistry>();
        std::map<std::string, int> registrations;
        registry->OnCounter = [&registrations](const std::string& name, std::shared_ptr<NMetrics::ICounter> counter)
            -> std::shared_ptr<NMetrics::ICounter>
        {
            if (++registrations[name] == 1 && (name == ReceivedBytesMetric || name == SessionErrorsMetric)) {
                throw std::runtime_error("registration failed");
            }
            return counter;
        };
        TReaderState state(registry);
        state.Metrics->AddReceivedBytes(123);
        state.Metrics->AddReceivedBytes(77);
        state.Metrics->RecordSessionError(ESessionErrorRetryDecision::Retry, EStatus::TRANSPORT_UNAVAILABLE);
        const NMetrics::TLabels errorLabels{
            {"retry_decision", "retry"}, {"status_code", "TRANSPORT_UNAVAILABLE"}, {"error.type", "transport_error"}};
        state.Exporter->Start();

        UNIT_ASSERT(registry->WaitUntil([&] {
            return ExportedValue(*registry, ReceivedBytesMetric, {}) == 200
                && ExportedValue(*registry, SessionErrorsMetric, errorLabels) == 1;
        }));
        state.Exporter->Stop();
        UNIT_ASSERT_VALUES_EQUAL(registrations.at(ReceivedBytesMetric), 2);
        UNIT_ASSERT_VALUES_EQUAL(registrations.at(SessionErrorsMetric), 2);
    }

    Y_UNIT_TEST(SessionCountersOfARetiredStateAreExported) {
        TReaderState state;
        state.Metrics->AddReceivedBytes(5);
        state.Metrics->RecordSessionError(ESessionErrorRetryDecision::Stop, EStatus::UNAVAILABLE);
        state.Metrics.reset();
        state.Exporter->Start();

        UNIT_ASSERT(state.WaitRegistryReleased() != std::this_thread::get_id());
        UNIT_ASSERT_VALUES_EQUAL(ExportedValue(*state.Registry, ReceivedBytesMetric, {}), 5);
        UNIT_ASSERT_VALUES_EQUAL(ExportedValue(*state.Registry, SessionErrorsMetric,
            {{"retry_decision", "stop"}, {"status_code", "UNAVAILABLE"}, {"error.type", "ydb_error"}}), 1);
        state.Exporter->Stop();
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
        TThreadLog log;
        auto registry = std::make_shared<TRecordingMetricRegistry>();
        registry->OnCounter = [&log](const std::string&, std::shared_ptr<NMetrics::ICounter> counter) {
            log.Record();
            return counter;
        };
        TDriver driver(TDriverConfig().SetEndpoint(endpoint).SetDatabase("/Root")
            .SetDiscoveryMode(EDiscoveryMode::Off).SetMetricRegistry(registry).SetExecutor(CreateSyncExecutor()));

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
        reader.reset();
        driver.Stop(true);
        UNIT_ASSERT_VALUES_EQUAL(log.GetCompletionThreadCalls(), 0u);
        UNIT_ASSERT(!log.GetThreads().contains(std::this_thread::get_id()));
    }

    Y_UNIT_TEST(ExportDrainsAccumulatedDeltasInOneAdd) {
        TReaderState state;
        auto topic = state.Metrics->GetTopic(UnitTopic);
        state.Metrics->GetTopic("/Root/idle");
        topic->ReceivedMessages.Add(1);
        topic->ReceivedMessages.Add(2);
        topic->DeliveredMessages.Add(3);
        topic->DeliveredMessages.Add(4);
        topic->CommitQueued.Add(5);
        topic->CommitQueued.Add(6);

        state.Exporter->Start();
        state.Exporter->Stop();

        const std::map<std::string, std::int64_t> expected{
            {ReceivedMessagesMetric, 3},
            {DeliveredMessagesMetric, 7},
            {CommitQueuedMetric, 11},
        };
        for (const auto& [name, value] : expected) {
            const auto counter = state.Registry->GetCounter(name, UnitTopicLabels);
            UNIT_ASSERT_C(counter, name);
            UNIT_ASSERT_VALUES_EQUAL_C(counter->Get(), value, name);
            UNIT_ASSERT_VALUES_EQUAL_C(counter->AddCalls(), 1u, name);
        }
        UNIT_ASSERT(!state.Registry->GetCounter(CommitAcknowledgedMetric, UnitTopicLabels));
        for (const auto& name : TopicCounterMetrics) {
            UNIT_ASSERT_C(!state.Registry->GetCounter(name, {{"topic", "/Root/idle"}}), name);
        }
    }

    Y_UNIT_TEST(ValuesRecordedDuringExportReachNextPass) {
        auto registry = std::make_shared<TRecordingMetricRegistry>();
        TReaderState state(registry);
        auto topic = state.Metrics->GetTopic(UnitTopic);
        registry->OnCounter = [topic](const std::string& name, std::shared_ptr<NMetrics::ICounter> counter)
            -> std::shared_ptr<NMetrics::ICounter>
        {
            if (name != ReceivedMessagesMetric) {
                return counter;
            }
            return std::make_shared<TCallbackCounter>(std::move(counter), [topic, recorded = false]() mutable {
                if (!std::exchange(recorded, true)) {
                    topic->ReceivedMessages.Add(2);
                }
            });
        };
        state.Exporter->Start();

        topic->ReceivedMessages.Add(1);
        UNIT_ASSERT(registry->WaitCounter(ReceivedMessagesMetric, UnitTopicLabels, 3));
        state.Exporter->Stop();

        const auto counter = registry->GetCounter(ReceivedMessagesMetric, UnitTopicLabels);
        UNIT_ASSERT_VALUES_EQUAL(counter->Get(), 3);
        UNIT_ASSERT_VALUES_EQUAL(counter->AddCalls(), 2u);
    }

    Y_UNIT_TEST(RegistrationFailureKeepsDeltaUntilRegistered) {
        std::map<std::string, int> registrations;
        auto registry = std::make_shared<TRecordingMetricRegistry>();
        registry->OnCounter = [&registrations](const std::string& name, std::shared_ptr<NMetrics::ICounter> counter)
            -> std::shared_ptr<NMetrics::ICounter>
        {
            if (++registrations[name] == 1 && name == ReceivedMessagesMetric) {
                throw std::runtime_error("registration failed");
            }
            return counter;
        };
        TReaderState state(registry);
        auto topic = state.Metrics->GetTopic(UnitTopic);
        topic->ReceivedMessages.Add(5);
        topic->DeliveredMessages.Add(5);
        topic->CommitQueued.Add(5);
        topic->CommitAcknowledged.Add(5);
        state.Exporter->Start();

        UNIT_ASSERT(WaitValues(*registry, TopicCounterMetrics, 5));
        state.Exporter->Stop();

        for (const auto& name : TopicCounterMetrics) {
            const auto counter = registry->GetCounter(name, UnitTopicLabels);
            UNIT_ASSERT_VALUES_EQUAL_C(counter->Get(), 5, name);
            UNIT_ASSERT_VALUES_EQUAL_C(counter->AddCalls(), 1u, name);
        }
        UNIT_ASSERT_VALUES_EQUAL(registrations.at(ReceivedMessagesMetric), 2);
        UNIT_ASSERT_VALUES_EQUAL(registrations.at(DeliveredMessagesMetric), 1);
    }

    Y_UNIT_TEST(RefusedCounterIsNotRequestedAgain) {
        std::map<std::string, int> requests;
        auto registry = std::make_shared<TRecordingMetricRegistry>();
        registry->OnCounter = [&requests](const std::string& name, std::shared_ptr<NMetrics::ICounter> counter)
            -> std::shared_ptr<NMetrics::ICounter>
        {
            ++requests[name];
            return name == DeliveredMessagesMetric ? nullptr : counter;
        };
        TReaderState state(registry);
        auto topic = state.Metrics->GetTopic(UnitTopic);
        const auto record = [&topic] {
            topic->ReceivedMessages.Add(5);
            topic->DeliveredMessages.Add(5);
            topic->CommitQueued.Add(5);
            topic->CommitAcknowledged.Add(5);
        };
        const std::vector<std::string> provided{ReceivedMessagesMetric, CommitQueuedMetric, CommitAcknowledgedMetric};
        state.Exporter->Start();

        record();
        UNIT_ASSERT(WaitValues(*registry, provided, 5));
        record();
        UNIT_ASSERT(WaitValues(*registry, provided, 10));
        state.Exporter->Stop();

        UNIT_ASSERT_VALUES_EQUAL(requests.at(DeliveredMessagesMetric), 1);
    }

    Y_UNIT_TEST(ThrownRegistrationIsNotRepeatedInTheSameCycle) {
        auto registry = std::make_shared<TRecordingMetricRegistry>();
        TReaderState state(registry, std::chrono::hours(1));
        auto topic = state.Metrics->GetTopic(UnitTopic);
        auto& node = state.AddNode({EVisit::LeaveOne}); // enlisted after the topic: the last pass visits it first
        auto thrown = NThreading::NewPromise();
        int cycleRequests = 0;
        registry->OnCounter = [&](const std::string&, std::shared_ptr<NMetrics::ICounter> counter)
            -> std::shared_ptr<NMetrics::ICounter>
        {
            if (!node.Final && ++cycleRequests == 1) {
                thrown.SetValue();
                throw std::runtime_error("registration failed");
            }
            return counter;
        };
        topic->ReceivedMessages.Add(1);
        topic->DeliveredMessages.Add(1);
        node.MarkDirty(); // marked last: visited first, it leaves the topic one unit
        state.Exporter->Start();

        UNIT_ASSERT(thrown.GetFuture().Wait(TDuration::Seconds(30)));
        state.Exporter->Stop();

        // The throw spent the only unit: the cycle neither repeats it nor registers DeliveredMessages.
        UNIT_ASSERT_VALUES_EQUAL(cycleRequests, 1);
    }

    Y_UNIT_TEST(ThrownGaugeRegistrationIsNotRepeatedInTheSameCycle) {
        auto registry = std::make_shared<TRecordingMetricRegistry>();
        TReaderState state(registry, std::chrono::hours(1));
        auto topic = state.Metrics->GetTopic(UnitTopic);
        auto& node = state.AddNode({EVisit::LeaveOne});
        auto thrown = NThreading::NewPromise();
        int requests = 0;
        registry->OnGauge = [&](const std::string&) {
            if (++requests == 1) {
                thrown.SetValue();
                throw std::runtime_error("registration failed");
            }
        };
        topic->StartPartitionAssignment(1, 0);
        node.MarkDirty(); // marked last: visited first, it leaves the topic one unit
        state.Exporter->Start();

        UNIT_ASSERT(thrown.GetFuture().Wait(TDuration::Seconds(30)));
        state.Exporter->Stop();

        // The throw spent the only unit: the cycle neither repeats it nor registers the lag gauge.
        UNIT_ASSERT_VALUES_EQUAL(requests, 1);
    }

    Y_UNIT_TEST(FailedAddDropsTheDeltaInFlight) {
        auto registry = std::make_shared<TRecordingMetricRegistry>();
        registry->OnCounter = [](const std::string& name, std::shared_ptr<NMetrics::ICounter> counter)
            -> std::shared_ptr<NMetrics::ICounter>
        {
            if (name != ReceivedMessagesMetric) {
                return counter;
            }
            return std::make_shared<TCallbackCounter>(std::move(counter), [failed = false]() mutable {
                if (!std::exchange(failed, true)) {
                    throw std::runtime_error("update failed after applying the delta");
                }
            });
        };
        TReaderState state(registry);
        auto topic = state.Metrics->GetTopic(UnitTopic);
        state.Exporter->Start();

        topic->ReceivedMessages.Add(5);
        UNIT_ASSERT(registry->WaitCounter(ReceivedMessagesMetric, UnitTopicLabels, 5));
        topic->ReceivedMessages.Add(2);
        UNIT_ASSERT(registry->WaitCounter(ReceivedMessagesMetric, UnitTopicLabels, 7));
        state.Exporter->Stop();

        UNIT_ASSERT_VALUES_EQUAL(ExportedValue(*registry, ReceivedMessagesMetric), 7);
    }

    Y_UNIT_TEST(PartlyAppliedDefaultAddIsNotRepeated) {
        auto registry = std::make_shared<TRecordingMetricRegistry>();
        registry->OnCounter = [](const std::string& name, std::shared_ptr<NMetrics::ICounter> counter)
            -> std::shared_ptr<NMetrics::ICounter>
        {
            if (name != ReceivedMessagesMetric) {
                return counter;
            }
            return std::make_shared<TIncOnlyCounter>(std::move(counter));
        };
        TReaderState state(registry);
        auto topic = state.Metrics->GetTopic(UnitTopic);
        state.Exporter->Start();

        topic->ReceivedMessages.Add(5);
        UNIT_ASSERT(registry->WaitCounter(ReceivedMessagesMetric, UnitTopicLabels, 2));
        state.Exporter->Stop();

        UNIT_ASSERT_VALUES_EQUAL(ExportedValue(*registry, ReceivedMessagesMetric), 2);
    }

    Y_UNIT_TEST(LargeDeltaIsOfferedOneTurnAtATime) {
        constexpr std::int64_t turn = TMetricExporter::WorkPerTurn;
        std::vector<std::int64_t> totals; // the exported value after each Add; read after Stop()
        auto registry = std::make_shared<TRecordingMetricRegistry>();
        registry->OnCounter = [&registry, &totals](const std::string& name, std::shared_ptr<NMetrics::ICounter> counter)
            -> std::shared_ptr<NMetrics::ICounter>
        {
            if (name != ReceivedMessagesMetric) {
                return counter;
            }
            return std::make_shared<TCallbackCounter>(std::move(counter), [&registry, &totals] {
                totals.push_back(ExportedValue(*registry, ReceivedMessagesMetric));
            });
        };
        TReaderState state(registry);
        state.Metrics->GetTopic(UnitTopic)->ReceivedMessages.Add(3 * turn);
        state.Exporter->Start();

        UNIT_ASSERT(registry->WaitCounter(ReceivedMessagesMetric, UnitTopicLabels, 3 * turn));
        state.Exporter->Stop();

        // The registration takes the first unit of the first turn.
        const std::vector<std::int64_t> expected{turn - 1, 2 * turn - 1, 3 * turn - 1, 3 * turn};
        UNIT_ASSERT(totals == expected);
    }

    Y_UNIT_TEST(DeltaCounterTakesALargeDeltaInOneAdd) {
        constexpr std::int64_t bytes = 3 * TMetricExporter::WorkPerTurn;
        TReaderState state;
        state.Metrics->AddReceivedBytes(bytes);
        state.Exporter->Start();

        UNIT_ASSERT(state.Registry->WaitCounter(ReceivedBytesMetric, {}, bytes));
        state.Exporter->Stop();

        UNIT_ASSERT_VALUES_EQUAL(state.Registry->GetCounter(ReceivedBytesMetric)->AddCalls(), 1u);
    }

    Y_UNIT_TEST(FinalPassDropsDeltaOfAnUnregisteredCounter) {
        auto registry = std::make_shared<TRecordingMetricRegistry>();
        registry->OnCounter = [](const std::string&, std::shared_ptr<NMetrics::ICounter>)
            -> std::shared_ptr<NMetrics::ICounter>
        {
            throw std::runtime_error("registration failed");
        };
        TReaderState state(registry);
        state.Metrics->GetTopic(UnitTopic)->ReceivedMessages.Add(3);
        state.Metrics.reset();
        state.Exporter->Start();

        UNIT_ASSERT(state.WaitRegistryReleased() != std::this_thread::get_id());
        state.Exporter->Stop();
    }

    Y_UNIT_TEST(RetiredStateRetriesItsFinalZeroUntilItSucceeds) {
        TReaderState state;
        auto& node = state.AddNode({EVisit::Refuse, EVisit::Refuse});
        node.MarkDirty();
        state.Metrics.reset();
        state.Exporter->Start();

        UNIT_ASSERT(state.WaitRegistryReleased() != std::this_thread::get_id());
        state.Exporter->Stop();

        UNIT_ASSERT_VALUES_EQUAL(node.Final, 3u);
        UNIT_ASSERT_VALUES_EQUAL(node.Regular, 0u);
        UNIT_ASSERT_VALUES_EQUAL(node.Released, 0u);
    }

    Y_UNIT_TEST(PassVisitsOnlyMarkedNodes) {
        TReaderState state;
        auto& a = state.AddNode();
        auto& b = state.AddNode();
        state.Exporter->Start();

        a.MarkDirty();
        UNIT_ASSERT(a.WaitVisits(1));
        b.MarkDirty();
        UNIT_ASSERT(b.WaitVisits(1));
        a.MarkDirty();
        UNIT_ASSERT(a.WaitVisits(2));
        state.Exporter->Stop();

        UNIT_ASSERT_VALUES_EQUAL(a.Regular, 2u);
        UNIT_ASSERT_VALUES_EQUAL(b.Regular, 1u);
    }

    Y_UNIT_TEST(OutOfBudgetNodeContinuesInTheSameCycle) {
        TReaderState state(std::make_shared<TFakeMetricRegistry>(), std::chrono::hours(1));
        auto& node = state.AddNode({EVisit::Exhaust, EVisit::Exhaust});
        state.Exporter->Start();

        node.MarkDirty();
        UNIT_ASSERT(node.WaitVisits(3));
        state.Exporter->Stop();
    }

    Y_UNIT_TEST(ThrowingNodeDoesNotStopOtherNodes) {
        TReaderState state(std::make_shared<TFakeMetricRegistry>(), std::chrono::hours(1));
        auto& a = state.AddNode({EVisit::Throw});
        auto& b = state.AddNode();
        b.MarkDirty();
        a.MarkDirty(); // the stack of marked nodes is visited from the top: A first
        state.Exporter->Start();

        UNIT_ASSERT(b.WaitVisits(1));
        state.Exporter->Stop();

        // A threw after the last unit of the turn: B gets the next turn, A the next cycle, which Stop() cuts.
        UNIT_ASSERT_VALUES_EQUAL(a.Regular, 1u);
        UNIT_ASSERT_VALUES_EQUAL(b.Regular, 1u);
    }

    Y_UNIT_TEST(StateIsDeletedOnTheExportThread) {
        auto destroyed = NThreading::NewPromise<std::thread::id>();
        auto registry = std::make_shared<TRecordingMetricRegistry>();
        registry->OnCounter = [destroyed](const std::string& name, std::shared_ptr<NMetrics::ICounter> counter)
            -> std::shared_ptr<NMetrics::ICounter>
        {
            if (name != ReceivedMessagesMetric) {
                return counter;
            }
            return std::make_shared<TCallbackCounter>(std::move(counter), [] {}, [destroyed]() mutable {
                destroyed.TrySetValue(std::this_thread::get_id());
            });
        };
        TReaderState state(registry);
        state.Exporter->Start();

        state.Metrics->GetTopic(UnitTopic)->ReceivedMessages.Add(1);
        UNIT_ASSERT(registry->WaitCounter(ReceivedMessagesMetric, UnitTopicLabels, 1));
        state.Metrics.reset();
        UNIT_ASSERT(destroyed.GetFuture().Wait(TDuration::Seconds(30)));
        UNIT_ASSERT(destroyed.GetFuture().GetValue() != std::this_thread::get_id());
        state.Exporter->Stop();
    }

    Y_UNIT_TEST(StopPublishesWhatWasRecordedInTheCoolDown) {
        TReaderState state(std::make_shared<TFakeMetricRegistry>(), std::chrono::hours(1));
        auto topic = state.Metrics->GetTopic(UnitTopic);
        state.Exporter->Start();

        topic->ReceivedMessages.Add(1);
        UNIT_ASSERT(state.Registry->WaitCounter(ReceivedMessagesMetric, UnitTopicLabels, 1));
        topic->ReceivedMessages.Add(2);
        state.Exporter->Stop();

        const auto counter = state.Registry->GetCounter(ReceivedMessagesMetric, UnitTopicLabels);
        UNIT_ASSERT_VALUES_EQUAL(counter->Get(), 3);
        UNIT_ASSERT_VALUES_EQUAL(counter->AddCalls(), 2u);
    }

    Y_UNIT_TEST(StopVisitsEveryNodeOnceAndReleasesIt) {
        TReaderState state;
        auto& a = state.AddNode();
        auto& b = state.AddNode();
        state.Exporter->Start();

        a.MarkDirty();
        UNIT_ASSERT(a.WaitVisits(1));
        state.Metrics->GetTopic(UnitTopic)->ReceivedMessages.Add(1);
        UNIT_ASSERT(state.Registry->WaitCounter(ReceivedMessagesMetric, UnitTopicLabels, 1));
        state.Exporter->Stop();

        for (const auto* node : {&a, &b}) {
            UNIT_ASSERT_VALUES_EQUAL(node->Final, 1u);
            UNIT_ASSERT_VALUES_EQUAL(node->Released, 1u);
            UNIT_ASSERT(node->ReleaseThread != std::this_thread::get_id());
        }
        UNIT_ASSERT(state.RegistryReleased.HasValue());
    }

    Y_UNIT_TEST(StateReleasedAfterStopIsPlainMemory) {
        TReaderState state;
        auto topic = state.Metrics->GetTopic(UnitTopic);
        state.Exporter->Start();

        topic->ReceivedMessages.Add(1);
        UNIT_ASSERT(state.Registry->WaitCounter(ReceivedMessagesMetric, UnitTopicLabels, 1));
        state.Exporter->Stop();
        topic->ReceivedMessages.Add(2);

        const std::weak_ptr<TMetricExporter> exporter = std::exchange(state.Exporter, nullptr);
        state.Metrics.reset();
        topic.reset();
        UNIT_ASSERT(exporter.expired());
        const auto counter = state.Registry->GetCounter(ReceivedMessagesMetric, UnitTopicLabels);
        UNIT_ASSERT_VALUES_EQUAL(counter->Get(), 1);
        UNIT_ASSERT_VALUES_EQUAL(counter->AddCalls(), 1u);
    }

    Y_UNIT_TEST(CreateReturnsNullOnAStoppedExporter) {
        TReaderState state;
        state.Exporter->Start();
        state.Exporter->Stop();

        UNIT_ASSERT(!TReaderMetrics::Create(state.Exporter, state.Registry, {}));
    }

    Y_UNIT_TEST(ResponseReceivedAtTakesTheDirectTimeOnce) {
        TReaderState state;
        state.Exporter->Start();
        const auto direct = std::chrono::steady_clock::now() - std::chrono::hours(1);
        state.Metrics->SetDirectReceivedAt(direct);

        UNIT_ASSERT(state.Metrics->ResponseReceivedAt() == direct);
        const auto before = std::chrono::steady_clock::now();
        UNIT_ASSERT(state.Metrics->ResponseReceivedAt() >= before);
    }

    Y_UNIT_TEST(CountDeliveredMessagesAddsLogicalCountOfCompressedEvent) {
        TReaderState state;
        const auto partition = MakePartitionStream(*state.Metrics);
        std::vector<TReadSessionEvent::TDataReceivedEvent::TCompressedMessage> messages;
        const std::pair<ui64, ui64> offsetsAndCounts[] = {{0, 3}, {3, 1}, {10, 5}};
        for (const auto& [offset, count] : offsetsAndCounts) {
            messages.emplace_back(ECodec::GZIP, "", TReadSessionEvent::TDataReceivedEvent::TMessageInformation{
                offset, "", 0, TInstant::Zero(), TInstant::Zero(), nullptr, nullptr, 0, "", count}, nullptr);
        }
        const TReadSessionEvent::TDataReceivedEvent event({}, std::move(messages), partition);

        CountDeliveredMessages(event);
        state.Exporter->Start();
        state.Exporter->Stop();

        UNIT_ASSERT_VALUES_EQUAL(ExportedValue(*state.Registry, DeliveredMessagesMetric), 9);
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

    Y_UNIT_TEST(GaugeRegistrationIsRetriedPerGauge) {
        auto registry = std::make_shared<TRecordingMetricRegistry>();
        std::map<std::string, int> registrations;
        registry->OnGauge = [&registrations](const std::string& name) {
            if (++registrations[name] == 1 && name == CommitOffsetLagMaxName) {
                throw std::runtime_error("registration failed");
            }
        };
        TReaderState state(registry);
        state.Metrics->GetTopic(UnitTopic)->StartPartitionAssignment(1, 10);
        state.Exporter->Start();

        UNIT_ASSERT(WaitGauges(*registry, UnitTopicLabels, true));
        UNIT_ASSERT(registry->Observe(CommitOffsetLagMaxName, UnitTopicLabels) == 0.0);
        state.Exporter->Stop();
        UNIT_ASSERT_VALUES_EQUAL(registrations.at(PartitionSessionCountName), 1);
        UNIT_ASSERT_VALUES_EQUAL(registrations.at(CommitOffsetLagMaxName), 2);
    }

    Y_UNIT_TEST(RefusedObservableGaugeIsNotRequestedAgain) {
        auto registry = std::make_shared<TRecordingMetricRegistry>();
        int requests = 0;
        auto requested = NThreading::NewPromise();
        registry->RefuseGauges = true;
        registry->OnGauge = [&requests, requested](const std::string&) mutable {
            ++requests;
            requested.TrySetValue();
        };
        TReaderState state(registry);
        state.Metrics->GetTopic(UnitTopic)->StartPartitionAssignment(1, 10);
        state.Exporter->Start();

        UNIT_ASSERT(requested.GetFuture().Wait(TDuration::Seconds(30)));
        state.Exporter->Stop();
        UNIT_ASSERT_VALUES_EQUAL(requests, 1);
    }

    Y_UNIT_TEST(AssignmentGaugesFollowHooksWithoutExport) {
        auto registry = std::make_shared<TRecordingMetricRegistry>();
        TReaderState state(registry);
        auto topic = state.Metrics->GetTopic(UnitTopic);
        topic->StartPartitionAssignment(1, 10);
        state.Exporter->Start();
        UNIT_ASSERT(WaitGauges(*registry, UnitTopicLabels, true));

        topic->UpdateCommitOffsetLagMaxRequestedEnd(1, 15);
        UNIT_ASSERT(registry->Observe(CommitOffsetLagMaxName, UnitTopicLabels) == 5.0);
        topic->StartPartitionAssignment(2, 20);
        topic->UpdateCommitOffsetLagMaxRequestedEnd(2, 30);
        UNIT_ASSERT(registry->Observe(PartitionSessionCountName, UnitTopicLabels) == 2.0);
        UNIT_ASSERT(registry->Observe(CommitOffsetLagMaxName, UnitTopicLabels) == 10.0);
        topic->RemovePartitionAssignment(2);
        UNIT_ASSERT(registry->Observe(CommitOffsetLagMaxName, UnitTopicLabels) == 5.0);
        topic->UpdateCommitOffsetLagMaxAcknowledged(1, 15);
        UNIT_ASSERT(registry->Observe(CommitOffsetLagMaxName, UnitTopicLabels) == 0.0);
        state.Metrics->ResetPartitionAssignments();
        UNIT_ASSERT(!registry->Observe(PartitionSessionCountName, UnitTopicLabels));
        UNIT_ASSERT(!registry->Observe(CommitOffsetLagMaxName, UnitTopicLabels));
    }

    Y_UNIT_TEST(PartitionGaugesRetireAndReappear) {
        auto registry = std::make_shared<TRecordingMetricRegistry>();
        TReaderState state(registry);
        auto topic = state.Metrics->GetTopic("orders");
        const NMetrics::TLabels labels{{"topic", "orders"}};
        const auto expectAbsent = [&] {
            UNIT_ASSERT(!registry->Observe(PartitionSessionCountName, labels));
            UNIT_ASSERT(!registry->Observe(CommitOffsetLagMaxName, labels));
        };

        topic->StartPartitionAssignment(2, 10);
        topic->UpdateCommitOffsetLagMaxRequestedEnd(2, 17);
        topic->StartPartitionAssignment(3, -1);
        topic->UpdateCommitOffsetLagMaxRequestedEnd(3, 100);
        state.Exporter->Start();
        UNIT_ASSERT(WaitGauges(*registry, labels, true));
        UNIT_ASSERT(registry->Observe(PartitionSessionCountName, labels) == 2.0);
        UNIT_ASSERT(registry->Observe(CommitOffsetLagMaxName, labels) == 7.0);
        topic->UpdateCommitOffsetLagMaxAcknowledged(3, 90);
        UNIT_ASSERT(registry->Observe(CommitOffsetLagMaxName, labels) == 10.0);

        topic->RemovePartitionAssignment(2);
        topic->RemovePartitionAssignment(3);
        expectAbsent();
        UNIT_ASSERT(WaitGauges(*registry, labels, false));
        topic->StartPartitionAssignment(4, 20);
        UNIT_ASSERT(WaitGauges(*registry, labels, true));
        UNIT_ASSERT(registry->Observe(PartitionSessionCountName, labels) == 1.0);
        UNIT_ASSERT(registry->Observe(CommitOffsetLagMaxName, labels) == 0.0);

        state.Metrics->ResetPartitionAssignments();
        expectAbsent();
        UNIT_ASSERT(WaitGauges(*registry, labels, false));
        topic->StartPartitionAssignment(5, 25);
        topic->UpdateCommitOffsetLagMaxRequestedEnd(4, 999);
        UNIT_ASSERT(WaitGauges(*registry, labels, true));
        UNIT_ASSERT(registry->Observe(PartitionSessionCountName, labels) == 1.0);
        UNIT_ASSERT(registry->Observe(CommitOffsetLagMaxName, labels) == 0.0);
        state.Exporter->Stop();
        UNIT_ASSERT(!registry->HasGauge(PartitionSessionCountName, labels));
        UNIT_ASSERT(!registry->HasGauge(CommitOffsetLagMaxName, labels));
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

    Y_UNIT_TEST(IdleDurationNodeMakesNoRegistryCall) {
        auto registry = std::make_shared<TRecordingMetricRegistry>();
        TReaderState state(registry);
        state.Metrics->GetTopic(UnitTopic)->ReceivedMessages.Add(5);
        state.Exporter->Start();
        state.Exporter->Stop(); // the last pass visits every node, the idle duration node too

        UNIT_ASSERT_VALUES_EQUAL(registry->HistogramRegistrations.load(), 0u);
        UNIT_ASSERT_VALUES_EQUAL(ExportedValue(*registry, ReceivedMessagesMetric), 5);
    }

    Y_UNIT_TEST(KafkaBatchKeepsItsFullWeight) {
        TReaderState state;
        RunTask(*state.Metrics->GetTopic(UnitTopic), ECodec::KAFKA_BATCH, 50'000);
        state.Exporter->Start();
        state.Exporter->Stop();

        const auto labels = UnitHistogramLabels("kafka_batch");
        const auto compression = state.Registry->GetHistogram(CompressionDurationMetric, labels);
        const auto processing = state.Registry->GetHistogram(ProcessingDurationMetric, labels);
        UNIT_ASSERT(compression && processing);
        UNIT_ASSERT_VALUES_EQUAL(compression->Count(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(processing->Count(), 50'000u);
        UNIT_ASSERT_VALUES_EQUAL(processing->RecordCalls(), 0u);
        UNIT_ASSERT(processing->RecordManyCalls() >= 49);
    }

    Y_UNIT_TEST(SinglePairsOfASeriesShareOneRecordMany) {
        TReaderState state;
        auto topic = state.Metrics->GetTopic(UnitTopic);
        const auto now = std::chrono::steady_clock::now();
        for (int hours = 3; hours > 0; --hours) { // each task hands over a processing pair, then a compression pair
            RunTask(*topic, ECodec::GZIP, 1, now - std::chrono::hours(hours));
        }
        state.Exporter->Start();
        state.Exporter->Stop();

        const auto labels = UnitHistogramLabels("gzip");
        const auto compression = state.Registry->GetHistogram(CompressionDurationMetric, labels);
        const auto processing = state.Registry->GetHistogram(ProcessingDurationMetric, labels);
        UNIT_ASSERT(compression && processing);
        UNIT_ASSERT_VALUES_EQUAL(compression->RecordManyCalls(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(compression->Count(), 3u);
        UNIT_ASSERT_VALUES_EQUAL(processing->RecordManyCalls(), 1u);
        const auto values = processing->GetValues(); // three, two, then one hour old: the hand-over order
        UNIT_ASSERT_VALUES_EQUAL(values.size(), 3u);
        UNIT_ASSERT(values[0] >= 3 * 3'600 && values[0] < 4 * 3'600);
        UNIT_ASSERT(values[1] >= 2 * 3'600 && values[1] < 3 * 3'600);
        UNIT_ASSERT(values[2] >= 3'600 && values[2] < 2 * 3'600);
    }

    Y_UNIT_TEST(PendingPairsAreBoundedNotTheirWeight) {
        TReaderState state;
        auto topic = state.Metrics->GetTopic(UnitTopic);
        for (int i = 0; i < 8'193; ++i) { // two pairs per task: the last task's pairs exceed 16,384
            RunTask(*topic, ECodec::KAFKA_BATCH, 3);
        }
        state.Exporter->Start();
        state.Exporter->Stop();

        const auto labels = UnitHistogramLabels("kafka_batch");
        UNIT_ASSERT_VALUES_EQUAL(HistogramCount(*state.Registry, ProcessingDurationMetric, labels), 3u * 8'192);
        UNIT_ASSERT_VALUES_EQUAL(HistogramCount(*state.Registry, CompressionDurationMetric, labels), 8'192u);
    }

    Y_UNIT_TEST(RecordManyChunksStayWithinTheTurnBudget) {
        std::vector<std::pair<std::string, size_t>> chunks; // (reader.name, values) per processing record; export thread
        auto registry = std::make_shared<TRecordingMetricRegistry>();
        OnProcessingRecord(*registry, [&chunks](const NMetrics::TLabels& labels, size_t values) {
            chunks.emplace_back(labels.at("reader.name"), values);
        });
        TReaderState state(registry);
        const auto a = TReaderMetrics::Create(state.Exporter, registry, {{"reader.name", "a"}});
        const auto b = TReaderMetrics::Create(state.Exporter, registry, {{"reader.name", "b"}});
        RunTask(*a->GetTopic(UnitTopic), ECodec::KAFKA_BATCH, 50'000);
        RunTask(*b->GetTopic(UnitTopic), ECodec::GZIP, 1);
        state.Exporter->Start();

        auto labels = UnitHistogramLabels("gzip");
        labels.emplace("reader.name", "b");
        UNIT_ASSERT(registry->WaitUntil([&] { return HistogramCount(*registry, ProcessingDurationMetric, labels) == 1; }));
        state.Exporter->Stop();

        size_t sumA = 0;
        size_t lastA = 0;
        size_t indexB = chunks.size();
        for (size_t i = 0; i < chunks.size(); ++i) {
            UNIT_ASSERT(chunks[i].second <= 1'024);
            if (chunks[i].first == "a") {
                sumA += chunks[i].second;
                lastA = i;
            } else {
                indexB = i;
            }
        }
        UNIT_ASSERT_VALUES_EQUAL(sumA, 50'000u);
        UNIT_ASSERT(indexB < lastA);
    }

    Y_UNIT_TEST(FailedRecordManyIsChargedToTheTurn) {
        std::vector<std::pair<std::string, size_t>> chunks; // (reader.name, values) per processing record; export thread
        auto registry = std::make_shared<TRecordingMetricRegistry>();
        OnProcessingRecord(*registry, [&chunks](const NMetrics::TLabels& labels, size_t values) {
            chunks.emplace_back(labels.at("reader.name"), values);
            if (chunks.back().first == "a") {
                throw std::runtime_error("update failed before recording");
            }
        });
        TReaderState state(registry, std::chrono::hours(1));
        const auto a = TReaderMetrics::Create(state.Exporter, registry, {{"reader.name", "a"}});
        const auto b = TReaderMetrics::Create(state.Exporter, registry, {{"reader.name", "b"}});
        for (const char* path : {"/Root/a", "/Root/b", "/Root/c"}) {
            RunTask(*a->GetTopic(path), ECodec::KAFKA_BATCH, 1'024);
        }
        RunTask(*b->GetTopic(UnitTopic), ECodec::GZIP, 1);
        state.Exporter->Start();

        auto labels = UnitHistogramLabels("gzip");
        labels.emplace("reader.name", "b");
        UNIT_ASSERT(registry->WaitUntil([&] { return HistogramCount(*registry, ProcessingDurationMetric, labels) == 1; }));
        state.Exporter->Stop();

        size_t offeredByA = 0;
        for (const auto& [reader, values] : chunks) {
            if (reader == "b") {
                break;
            }
            offeredByA += values;
        }
        UNIT_ASSERT(offeredByA <= 1'024);
    }

    Y_UNIT_TEST(ThrownHistogramRegistrationIsNotRepeatedInTheSameCycle) {
        auto registry = std::make_shared<TRecordingMetricRegistry>();
        TReaderState state(registry, std::chrono::hours(1));
        auto topic = state.Metrics->GetTopic(UnitTopic);
        auto& node = state.AddNode({EVisit::LeaveOne}); // enlisted after the topic: the last pass visits it first
        auto thrown = NThreading::NewPromise();
        std::map<std::string, int> cycleRequests; // per histogram name
        registry->OnHistogram = [&](const std::string& name, const NMetrics::TLabels&, std::shared_ptr<NMetrics::IHistogram>)
            -> std::shared_ptr<NMetrics::IHistogram>
        {
            if (!node.Final) {
                ++cycleRequests[name];
                thrown.TrySetValue();
            }
            throw std::runtime_error("registration failed");
        };
        RunTask(*topic, ECodec::GZIP, 1);
        RunTask(*topic, ECodec::GZIP, 1); // a second pair of each series
        node.MarkDirty(); // marked last: visited first, it leaves the durations one unit
        state.Exporter->Start();

        UNIT_ASSERT(thrown.GetFuture().Wait(TDuration::Seconds(30)));
        state.Exporter->Stop();

        // The first throw spent the only unit; the next turn asks the other series. No series is asked twice.
        const std::map<std::string, int> expected{{ProcessingDurationMetric, 1}, {CompressionDurationMetric, 1}};
        UNIT_ASSERT(cycleRequests == expected);
    }

    Y_UNIT_TEST(ThrowingSeriesDoesNotHoldBackOtherSeries) {
        auto registry = std::make_shared<TRecordingMetricRegistry>();
        registry->OnHistogram = [](const std::string& name, const NMetrics::TLabels&,
            std::shared_ptr<NMetrics::IHistogram> histogram) -> std::shared_ptr<NMetrics::IHistogram>
        {
            if (name == ProcessingDurationMetric) {
                throw std::runtime_error("registration failed");
            }
            return histogram;
        };
        TReaderState state(registry, std::chrono::hours(1));
        auto topic = state.Metrics->GetTopic(UnitTopic);
        const auto labels = UnitHistogramLabels("gzip");
        for (int i = 0; i < 8'000; ++i) { // each task hands over a processing pair, then a compression pair
            RunTask(*topic, ECodec::GZIP, 1);
        }
        state.Exporter->Start();
        UNIT_ASSERT(registry->WaitUntil([&] { return HistogramCount(*registry, CompressionDurationMetric, labels) == 8'000; }));

        // The next cycle is an hour away, so the last pass takes these 16,000 pairs at once. With the 8,000 deferred
        // processing pairs that is more than the 16,384 pairs the backlog holds.
        for (int i = 0; i < 8'000; ++i) {
            RunTask(*topic, ECodec::GZIP, 1);
        }
        state.Exporter->Stop();

        UNIT_ASSERT_VALUES_EQUAL(HistogramCount(*registry, CompressionDurationMetric, labels), 16'000u);
        UNIT_ASSERT_VALUES_EQUAL(HistogramCount(*registry, ProcessingDurationMetric, labels), 0u);
    }

    Y_UNIT_TEST(RepeatedDeferralDropsTheOldestDeferredPairs) {
        auto registry = std::make_shared<TRecordingMetricRegistry>();
        TReaderState state(registry);
        auto topic = state.Metrics->GetTopic(UnitTopic);
        auto thirdThrow = NThreading::NewPromise();
        int throws = 0; // export thread
        // The processing registration throws in three cycles. During a cycle's pass the tasks handed over
        // join the next cycle, and only the processing pairs are deferred.
        registry->OnHistogram = [&](const std::string& name, const NMetrics::TLabels&,
            std::shared_ptr<NMetrics::IHistogram> histogram) -> std::shared_ptr<NMetrics::IHistogram>
        {
            if (name != ProcessingDurationMetric || throws == 3) {
                return histogram;
            }
            if (++throws == 1) {
                for (int i = 0; i < 100; ++i) {
                    RunTask(*topic, ECodec::GZIP, 3);
                }
            } else if (throws == 2) {
                for (int i = 0; i < 8'142; ++i) { // 16,284 pairs: room for 100 of the 200 deferred ones
                    RunTask(*topic, ECodec::GZIP, 1);
                }
            } else {
                thirdThrow.SetValue();
            }
            throw std::runtime_error("registration failed");
        };
        for (int i = 0; i < 100; ++i) {
            RunTask(*topic, ECodec::GZIP, 1);
        }
        state.Exporter->Start();

        UNIT_ASSERT(thirdThrow.GetFuture().Wait(TDuration::Seconds(30)));
        state.Exporter->Stop();

        const auto labels = UnitHistogramLabels("gzip");
        UNIT_ASSERT_VALUES_EQUAL(HistogramCount(*registry, CompressionDurationMetric, labels), 100u + 100 + 8'142);
        // The newer deferred pairs, of weight 3, survive the third cycle; the oldest, of weight 1, are dropped.
        UNIT_ASSERT_VALUES_EQUAL(HistogramCount(*registry, ProcessingDurationMetric, labels), 3u * 100 + 8'142);
    }

    Y_UNIT_TEST(FailedRecordManyChunkIsNotSentAgain) {
        std::vector<size_t> chunks; // export thread; read after the exporter stopped
        auto failed = NThreading::NewPromise<size_t>();
        auto registry = std::make_shared<TRecordingMetricRegistry>();
        registry->OnHistogram = [&chunks, failed](const std::string& name, const NMetrics::TLabels&,
            std::shared_ptr<NMetrics::IHistogram> histogram) -> std::shared_ptr<NMetrics::IHistogram>
        {
            if (name != ProcessingDurationMetric) {
                return histogram;
            }
            return std::make_shared<TPartlyFailingHistogram>(std::move(histogram), chunks, failed);
        };
        TReaderState state(registry);
        RunTask(*state.Metrics->GetTopic(UnitTopic), ECodec::KAFKA_BATCH, 2'048);
        state.Exporter->Start();

        UNIT_ASSERT(failed.GetFuture().Wait(TDuration::Seconds(30)));
        const size_t recorded = 2'048 - failed.GetFuture().GetValue() + 512;
        const auto labels = UnitHistogramLabels("kafka_batch");
        UNIT_ASSERT(registry->WaitUntil([&] { return HistogramCount(*registry, ProcessingDurationMetric, labels) == recorded; }));
        state.Exporter->Stop();

        UNIT_ASSERT_VALUES_EQUAL(std::accumulate(chunks.begin(), chunks.end(), size_t{0}), 2'048u);
        UNIT_ASSERT_VALUES_EQUAL(HistogramCount(*registry, ProcessingDurationMetric, labels), recorded);
    }

    Y_UNIT_TEST(FailedChunkLeavesLaterChunksPending) {
        std::vector<size_t> chunks; // export thread; read after the exporter stopped
        auto firstChunk = NThreading::NewPromise<size_t>();
        auto registry = std::make_shared<TRecordingMetricRegistry>();
        OnProcessingRecord(*registry, [&chunks, firstChunk](const NMetrics::TLabels&, size_t values) mutable {
            chunks.push_back(values);
            if (!firstChunk.HasValue()) {
                firstChunk.SetValue(values);
                throw std::runtime_error("update failed before recording");
            }
        });
        TReaderState state(registry);
        RunTask(*state.Metrics->GetTopic(UnitTopic), ECodec::KAFKA_BATCH, 4'096);
        state.Exporter->Start();

        UNIT_ASSERT(firstChunk.GetFuture().Wait(TDuration::Seconds(30)));
        const size_t lost = firstChunk.GetFuture().GetValue();
        const auto labels = UnitHistogramLabels("kafka_batch");
        UNIT_ASSERT(registry->WaitUntil([&] { return HistogramCount(*registry, ProcessingDurationMetric, labels) == 4'096 - lost; }));
        state.Exporter->Stop();

        UNIT_ASSERT(lost >= 1 && lost <= 1'024);
        UNIT_ASSERT_VALUES_EQUAL(HistogramCount(*registry, ProcessingDurationMetric, labels), 4'096 - lost);
        UNIT_ASSERT_VALUES_EQUAL(std::accumulate(chunks.begin(), chunks.end(), size_t{0}), 4'096u);
    }

    Y_UNIT_TEST(FailedRecordManyDefersTheBacklogToTheNextCycle) {
        std::vector<size_t> chunks; // export thread; read after the node's visit and after the exporter stopped
        auto registry = std::make_shared<TRecordingMetricRegistry>();
        OnProcessingRecord(*registry, [&chunks](const NMetrics::TLabels&, size_t values) {
            chunks.push_back(values);
            throw std::runtime_error("update failed before recording");
        });
        TReaderState state(registry, std::chrono::hours(1));
        auto& node = state.AddNode();
        node.MarkDirty();
        // A processing pair, then a compression pair; marked after the node, so the first cycle visits them first.
        RunTask(*state.Metrics->GetTopic(UnitTopic), ECodec::KAFKA_BATCH, 4'096);
        state.Exporter->Start();

        UNIT_ASSERT(node.WaitVisits(1)); // the first cycle is past the durations; the next one is an hour away
        const auto labels = UnitHistogramLabels("kafka_batch");
        UNIT_ASSERT_VALUES_EQUAL(chunks.size(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(HistogramCount(*registry, CompressionDurationMetric, labels), 0u);
        state.Exporter->Stop(); // the last pass goes on after each failed chunk

        UNIT_ASSERT_VALUES_EQUAL(std::accumulate(chunks.begin(), chunks.end(), size_t{0}), 4'096u);
        UNIT_ASSERT_VALUES_EQUAL(HistogramCount(*registry, CompressionDurationMetric, labels), 1u);
    }

    Y_UNIT_TEST(RefusedHistogramIsNotRequestedAgain) {
        auto registry = std::make_shared<TRecordingMetricRegistry>();
        registry->OnHistogram = [](const std::string&, const NMetrics::TLabels& labels,
            std::shared_ptr<NMetrics::IHistogram> histogram) -> std::shared_ptr<NMetrics::IHistogram>
        {
            return labels.at("codec") == "zstd" ? nullptr : histogram;
        };
        TReaderState state(registry);
        auto topic = state.Metrics->GetTopic(UnitTopic);
        const auto labels = UnitHistogramLabels("gzip");
        state.Exporter->Start();

        for (size_t round = 1; round <= 2; ++round) {
            RunTask(*topic, ECodec::ZSTD, 1); // handed over first, so its pairs are published before the gzip ones
            RunTask(*topic, ECodec::GZIP, 1);
            UNIT_ASSERT(registry->WaitUntil([&] { return HistogramCount(*registry, ProcessingDurationMetric, labels) == round; }));
        }
        state.Exporter->Stop();

        UNIT_ASSERT_VALUES_EQUAL(HistogramCount(*registry, CompressionDurationMetric, labels), 2u);
        UNIT_ASSERT_VALUES_EQUAL(registry->HistogramRegistrations.load(), 4u); // zstd and gzip, compression and processing
    }

    Y_UNIT_TEST(FinalPassAsksAThrowingRegistryOncePerSeries) {
        auto registry = std::make_shared<TRecordingMetricRegistry>();
        registry->BeforeHistogram = [] {
            throw std::runtime_error("registration failed");
        };
        TReaderState state(registry);
        RunTask(*state.Metrics->GetTopic(UnitTopic), ECodec::GZIP, 1);
        RunTask(*state.Metrics->GetTopic(UnitTopic), ECodec::GZIP, 1);
        state.Metrics.reset(); // retired: every pass is final
        state.Exporter->Start();
        state.Exporter->Stop();

        UNIT_ASSERT_VALUES_EQUAL(registry->HistogramRegistrations.load(), 2u); // compression and processing
    }

    Y_UNIT_TEST(TaskSamplesAreHandedOverWhenTheTaskIsReady) {
        auto registry = std::make_shared<TRecordingMetricRegistry>();
        TReaderState state(registry);
        auto topic = state.Metrics->GetTopic(UnitTopic);
        using TTimings = TReaderDecompressionMetrics;
        constexpr int codec = static_cast<int>(ECodec::GZIP);
        state.Exporter->Start();
        std::optional<TTimings::TTask> task(std::in_place, topic->Durations, TTimings::TClock::now());
        for (int i = 0; i < 3; ++i) {
            auto timer = TTimings::TTask::TimeCodec(task, codec);
        }
        task->Prepared(codec, 3);
        UNIT_ASSERT_VALUES_EQUAL(registry->HistogramRegistrations.load(), 0u);

        task->Ready();
        task.reset();
        state.Exporter->Stop();
        const auto labels = UnitHistogramLabels("gzip");
        const auto compression = registry->GetHistogram(CompressionDurationMetric, labels);
        const auto processing = registry->GetHistogram(ProcessingDurationMetric, labels);
        UNIT_ASSERT(compression && processing);
        UNIT_ASSERT_VALUES_EQUAL(compression->Count(), 3u);
        UNIT_ASSERT_VALUES_EQUAL(processing->Count(), 3u);
    }

    Y_UNIT_TEST(AbandonedTaskHandsOverOnlyCodecSamples) {
        TReaderState state;
        auto topic = state.Metrics->GetTopic(UnitTopic);
        using TTimings = TReaderDecompressionMetrics;
        constexpr int codec = static_cast<int>(ECodec::GZIP);
        std::optional<TTimings::TTask> task(std::in_place, topic->Durations, TTimings::TClock::now());
        {
            auto timer = TTimings::TTask::TimeCodec(task, codec);
        }
        task->Prepared(codec, 1);
        task.reset();
        state.Exporter->Start();
        state.Exporter->Stop();

        const auto labels = UnitHistogramLabels("gzip");
        const auto compression = state.Registry->GetHistogram(CompressionDurationMetric, labels);
        UNIT_ASSERT(compression);
        UNIT_ASSERT_VALUES_EQUAL(compression->Count(), 1u);
        UNIT_ASSERT(!state.Registry->GetHistogram(ProcessingDurationMetric, labels));
    }

    Y_UNIT_TEST(RegistrationFailureKeepsSamples) {
        auto registry = std::make_shared<TRecordingMetricRegistry>();
        registry->BeforeHistogram = [&registry] {
            if (registry->HistogramRegistrations.load() == 1) {
                throw std::runtime_error("registration failed");
            }
        };
        TReaderState state(registry);
        auto topic = state.Metrics->GetTopic(UnitTopic);
        RunTask(*topic, ECodec::GZIP, 1);
        RunTask(*topic, ECodec::GZIP, 1);
        state.Exporter->Start();

        const auto labels = UnitHistogramLabels("gzip");
        UNIT_ASSERT(registry->WaitUntil([&] {
            return HistogramCount(*registry, CompressionDurationMetric, labels) == 2
                && HistogramCount(*registry, ProcessingDurationMetric, labels) == 2;
        }));
        state.Exporter->Stop();

        UNIT_ASSERT_VALUES_EQUAL(HistogramCount(*registry, CompressionDurationMetric, labels), 2u);
        UNIT_ASSERT_VALUES_EQUAL(HistogramCount(*registry, ProcessingDurationMetric, labels), 2u);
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

Y_UNIT_TEST_SUITE(OtelTopicReaderMetricsIntegration) {
    Y_UNIT_TEST(RevokedTopicReportsZeroOnceCumulative) {
        RevokedTopicReportsZeroOnce(sdkmetrics::AggregationTemporality::kCumulative);
    }

    Y_UNIT_TEST(RevokedTopicReportsZeroOnceDelta) {
        RevokedTopicReportsZeroOnce(sdkmetrics::AggregationTemporality::kDelta);
    }

    Y_UNIT_TEST(AssignmentGaugesFollowPartitionSessions) {
        auto f = MakeFixture(sdkmetrics::AggregationTemporality::kDelta);
        const auto gauges = std::make_shared<TNotifyingGauges>(f.Registry);
        const auto exporter = StartExporter();
        Y_DEFER { exporter->Stop(); };

        auto neverAssigned = MakeReaderMetrics(gauges, exporter, "reader");
        neverAssigned->GetTopic("orders");
        UNIT_ASSERT(AssignmentGaugesAre(f, {}, {}));
        neverAssigned.reset();

        auto reader = MakeReaderMetrics(gauges, exporter, "reader");
        auto orders = reader->GetTopic("orders");
        auto returns = reader->GetTopic("returns");

        orders->StartPartitionAssignment(1, 10);
        UNIT_ASSERT(gauges->Wait(2, 0));
        UNIT_ASSERT(AssignmentGaugesAre(f, {{"orders", 1}}, {{"orders", 0}}));
        orders->StartPartitionAssignment(2, 20);
        returns->StartPartitionAssignment(3, 30);
        orders->UpdateCommitOffsetLagMaxRequestedEnd(1, 17);
        orders->UpdateCommitOffsetLagMaxRequestedEnd(2, 24);
        returns->UpdateCommitOffsetLagMaxRequestedEnd(3, 32);
        UNIT_ASSERT(gauges->Wait(4, 0));
        UNIT_ASSERT(AssignmentGaugesAre(f, {{"orders", 2}, {"returns", 1}}, {{"orders", 7}, {"returns", 2}}));

        orders->RemovePartitionAssignment(1);
        UNIT_ASSERT(AssignmentGaugesAre(f, {{"orders", 1}, {"returns", 1}}, {{"orders", 4}, {"returns", 2}}));
        orders->RemovePartitionAssignment(2);
        UNIT_ASSERT(AssignmentGaugesAre(f, {{"orders", 0}, {"returns", 1}}, {{"orders", 0}, {"returns", 2}}));
        UNIT_ASSERT(gauges->Wait(4, 2));
        UNIT_ASSERT(AssignmentGaugesAre(f, {{"returns", 1}}, {{"returns", 2}}));

        orders->StartPartitionAssignment(4, 100);
        UNIT_ASSERT(gauges->Wait(6, 2));
        UNIT_ASSERT(AssignmentGaugesAre(f, {{"orders", 1}, {"returns", 1}}, {{"orders", 0}, {"returns", 2}}));
        orders->UpdateCommitOffsetLagMaxRequestedEnd(4, 106);
        orders->UpdateCommitOffsetLagMaxAcknowledged(4, 103);
        UNIT_ASSERT(AssignmentGaugesAre(f, {{"orders", 1}, {"returns", 1}}, {{"orders", 3}, {"returns", 2}}));

        reader->ResetPartitionAssignments();
        UNIT_ASSERT(AssignmentGaugesAre(f, {{"orders", 0}, {"returns", 0}}, {{"orders", 0}, {"returns", 0}}));
        UNIT_ASSERT(AssignmentGaugesAre(f, {}, {}));
        UNIT_ASSERT(gauges->Wait(6, 6));
        orders->StartPartitionAssignment(5, 103);
        UNIT_ASSERT(gauges->Wait(8, 6));
        orders->UpdateCommitOffsetLagMaxRequestedEnd(4, 999);
        UNIT_ASSERT(AssignmentGaugesAre(f, {{"orders", 1}}, {{"orders", 0}}));

        reader->ResetPartitionAssignments();
        UNIT_ASSERT(AssignmentGaugesAre(f, {{"orders", 0}}, {}));
        orders.reset();
        returns.reset();
        reader.reset();
        UNIT_ASSERT(AssignmentGaugesAre(f, {}, {}));
    }

    Y_UNIT_TEST(AssignmentGaugesForNamedReadersOnTheSameTopicAreIndependent) {
        auto f = MakeFixture(sdkmetrics::AggregationTemporality::kDelta);
        const auto gauges = std::make_shared<TNotifyingGauges>(f.Registry);
        const auto exporter = StartExporter();
        Y_DEFER { exporter->Stop(); };
        auto first = MakeReaderMetrics(gauges, exporter, "first");
        auto second = MakeReaderMetrics(gauges, exporter, "second");
        auto firstTopic = first->GetTopic("orders");
        auto secondTopic = second->GetTopic("orders");
        firstTopic->StartPartitionAssignment(11, 100);
        secondTopic->StartPartitionAssignment(22, 50);
        firstTopic->UpdateCommitOffsetLagMaxRequestedEnd(11, 107);
        secondTopic->UpdateCommitOffsetLagMaxRequestedEnd(22, 53);
        UNIT_ASSERT(gauges->Wait(4, 0));
        UNIT_ASSERT(AssignmentGaugesAre(f, {{"first/orders", 1}, {"second/orders", 1}},
            {{"first/orders", 7}, {"second/orders", 3}}, true, true));

        first->ResetPartitionAssignments();
        UNIT_ASSERT(AssignmentGaugesAre(f, {{"first/orders", 0}, {"second/orders", 1}},
            {{"first/orders", 0}, {"second/orders", 3}}, true, true));
        UNIT_ASSERT(gauges->Wait(4, 2));
        firstTopic.reset();
        first.reset();
        UNIT_ASSERT(AssignmentGaugesAre(f, {{"second/orders", 1}}, {{"second/orders", 3}}, true, true));

        auto replacement = MakeReaderMetrics(gauges, exporter, "first");
        const auto topic = replacement->GetTopic("orders");
        topic->StartPartitionAssignment(23, 50);
        topic->UpdateCommitOffsetLagMaxRequestedEnd(23, 56);
        UNIT_ASSERT(gauges->Wait(6, 2));
        UNIT_ASSERT(AssignmentGaugesAre(f, {{"first/orders", 1}, {"second/orders", 1}},
            {{"first/orders", 6}, {"second/orders", 3}}, true, true));
    }
}

Y_UNIT_TEST_SUITE(TopicDurationHistogram) {
    Y_UNIT_TEST(PublishesSecondsOnTheExportThread) {
        auto registry = std::make_shared<TDurationRegistry>();
        TDurationState state(registry);
        state.State.Exporter->Start();

        state.Histogram.Record(0.25);
        UNIT_ASSERT(registry->Wait([&] { return registry->Recorded == 1; }));
        std::thread recorder([&] { state.Histogram.Record(4.0); });
        const auto recorderThread = recorder.get_id();
        recorder.join();
        UNIT_ASSERT(registry->Wait([&] { return registry->Recorded == 2; }));
        state.State.Exporter->Stop();

        UNIT_ASSERT_VALUES_EQUAL(registry->Registrations.size(), 1u);
        const auto& registration = registry->Registrations.front();
        UNIT_ASSERT(registration.Buckets == (std::vector<double>{0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1, 5, 10}));
        UNIT_ASSERT(registration.Labels == DurationLabels);
        UNIT_ASSERT_VALUES_EQUAL(registration.Description, std::string(DurationDescription));
        UNIT_ASSERT_VALUES_EQUAL(registration.Unit, "s");
        UNIT_ASSERT(state.Exported() == (std::vector<double>{0.25, 4.0}));
        auto threads = registry->RecordThreads;
        threads.push_back(registration.Thread);
        for (const auto thread : threads) {
            UNIT_ASSERT(thread != std::this_thread::get_id());
            UNIT_ASSERT(thread != recorderThread);
        }
    }

    Y_UNIT_TEST(NullRegistrationIsAPermanentRefusal) {
        auto registry = std::make_shared<TDurationRegistry>();
        registry->Refuse = true;
        TDurationState state(registry);
        state.State.Exporter->Start();

        state.Histogram.Record(1.0);
        UNIT_ASSERT(registry->Wait([&] { return registry->Registrations.size() == 1; }));
        state.Histogram.Record(2.0);
        state.State.Exporter->Stop(); // the last pass visits the node again

        UNIT_ASSERT_VALUES_EQUAL(registry->Registrations.size(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(registry->Recorded, 0u);
    }

    Y_UNIT_TEST(ThrownRegistrationIsRetriedNextCycleWithItsSamples) {
        auto registry = std::make_shared<TDurationRegistry>();
        registry->Throws = 1;
        TDurationState state(registry);
        state.State.Exporter->Start();

        state.Histogram.Record(1.5);
        UNIT_ASSERT(registry->Wait([&] { return registry->Recorded == 1; }));
        state.State.Exporter->Stop();

        UNIT_ASSERT_VALUES_EQUAL(registry->Registrations.size(), 2u);
        UNIT_ASSERT(state.Exported() == std::vector<double>{1.5});
    }

    Y_UNIT_TEST(PendingSamplesAreOfferedWithinTheTurnBudget) {
        auto registry = std::make_shared<TDurationRegistry>();
        TDurationState state(registry);
        for (int i = 0; i < 16'385; ++i) {
            state.Histogram.Record(0.5);
        }
        state.State.Exporter->Start();

        UNIT_ASSERT(registry->Wait([&] { return registry->Recorded == 16'384; }));
        state.State.Exporter->Stop();

        UNIT_ASSERT_VALUES_EQUAL(registry->Recorded, 16'384u);
        UNIT_ASSERT_VALUES_EQUAL(registry->LargestRecord, TMetricExporter::WorkPerTurn);
        // The registration takes one unit of the first turn: 1023 values, 15 full turns, and the last one.
        UNIT_ASSERT_VALUES_EQUAL(registry->RecordThreads.size(), 17u);
    }

    Y_UNIT_TEST(BatchIsRecordedUpToTheCap) {
        auto registry = std::make_shared<TDurationRegistry>();
        TDurationState state(registry);
        state.Histogram.Record(std::vector<double>(16'383, 0.5));
        state.Histogram.Record(std::vector<double>{1.0, 2.0});
        state.State.Exporter->Start();

        UNIT_ASSERT(registry->Wait([&] { return registry->Recorded == 16'384; }));
        state.State.Exporter->Stop();

        const auto exported = state.Exported();
        UNIT_ASSERT_VALUES_EQUAL(exported.size(), 16'384u);
        UNIT_ASSERT_VALUES_EQUAL(exported.back(), 1.0);
    }

    Y_UNIT_TEST(FinalPassRegistrationThrowDropsTheBatch) {
        auto registry = std::make_shared<TDurationRegistry>();
        registry->Throws = std::numeric_limits<size_t>::max();
        TDurationState state(registry);
        state.Histogram.Record(1.0);
        state.State.Exporter->Start();
        state.State.Exporter->Stop(); // the last pass registers once more, and that throws too

        UNIT_ASSERT(!registry->Registrations.empty());
        UNIT_ASSERT_VALUES_EQUAL(registry->Recorded, 0u);
    }

    Y_UNIT_TEST(ThrownRecordManyIsNotOfferedAgain) {
        auto registry = std::make_shared<TDurationRegistry>();
        registry->RecordManyThrows = 1;
        TDurationState state(registry);
        state.State.Exporter->Start();

        state.Histogram.Record(1.0);
        UNIT_ASSERT(registry->Wait([&] { return registry->Recorded == 1; }));
        state.Histogram.Record(2.0);
        UNIT_ASSERT(registry->Wait([&] { return registry->Recorded == 2; }));
        state.State.Exporter->Stop();

        UNIT_ASSERT(state.Exported() == (std::vector<double>{1.0, 2.0}));
    }

    Y_UNIT_TEST(FinalPassTakesSamplesRecordedBehindAWaitingBatch) {
        auto registry = std::make_shared<TDurationRegistry>();
        registry->Throws = 1;
        TDurationState state(registry);
        state.Histogram.Record(1.0);
        state.State.Exporter->Start();
        UNIT_ASSERT(registry->Wait([&] { return registry->Registrations.size() == 1; })); // the batch waits for a retry
        state.Histogram.Record(2.0);
        state.State.Exporter->Stop();

        UNIT_ASSERT(state.Exported() == (std::vector<double>{1.0, 2.0}));
    }

    Y_UNIT_TEST(StopReleasesTheHandleOnTheExportThread) {
        auto registry = std::make_shared<TDurationRegistry>();
        TDurationState state(registry);
        state.State.Exporter->Start();

        state.Histogram.Record(1.0);
        UNIT_ASSERT(registry->Wait([&] { return registry->Recorded == 1; }));
        state.State.Exporter->Stop();

        UNIT_ASSERT(registry->ReleaseThread != std::thread::id{});
        UNIT_ASSERT(registry->ReleaseThread != std::this_thread::get_id());
    }
}

} // namespace NYdb::NTopic::NTests
