#include "ut_utils/reader_metrics_fixtures.h"
#include "ut_utils/reader_metrics_registry.h"

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/topic/executor.h>
#include <ydb/public/sdk/cpp/src/client/impl/observability/error_category/error_category.h>
#include <ydb/public/sdk/cpp/src/client/topic/impl/read_session_impl.ipp>
#include <ydb/public/sdk/cpp/src/client/topic/impl/reader_metrics.h>

#include <ydb/public/sdk/cpp/tests/common/otel_metric_reader.h>

#include <library/cpp/testing/common/network.h>
#include <library/cpp/testing/unittest/registar.h>
#include <library/cpp/threading/future/future.h>

#include <util/generic/scope.h>
#include <util/generic/serialized_enum.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <functional>
#include <limits>
#include <map>
#include <memory>
#include <mutex>
#include <new>
#include <numeric>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

namespace NYdb::inline Dev::NTopic::NTests {

namespace {

using NYdb::NObservability::TMetricExporter;
using NYdb::NTests::CommitOffsetLagMaxName;
using NYdb::NTests::PartitionSessionCountName;

const std::string LocalBufferMessageAgeMetric = "ydb.topic.reader.local_buffer.message_age.max";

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

// A counting node enlisted in the state; it lives as long as the fixture.
TCountingNode& AddNode(TReaderState& state, std::vector<EVisit> script = {}) {
    auto node = std::make_unique<TCountingNode>(*state.Metrics, std::move(script));
    auto& result = *node;
    state.Nodes.push_back(std::move(node));
    return result;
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
        // Every reader state also registers its buffer age gauge, which the counts leave out.
        if (!gauge || name == LocalBufferMessageAgeMetric) {
            return gauge;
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
        TReaderState state(registry, {}, std::chrono::hours(1));
        auto topic = state.Metrics->GetTopic(UnitTopic);
        auto& node = AddNode(state, {EVisit::LeaveOne}); // enlisted after the topic: the last pass visits it first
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
        TReaderState state(registry, {}, std::chrono::hours(1));
        auto topic = state.Metrics->GetTopic(UnitTopic);
        auto& node = AddNode(state, {EVisit::LeaveOne});
        auto thrown = NThreading::NewPromise();
        int requests = 0;
        registry->OnGauge = [&](const std::string& name) {
            // The reader's buffer registers its age gauge on its own visit, in the next turn of the cycle.
            if (name != LocalBufferMessageAgeMetric && ++requests == 1) {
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
        auto& node = AddNode(state, {EVisit::Refuse, EVisit::Refuse});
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
        auto& a = AddNode(state);
        auto& b = AddNode(state);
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
        TReaderState state(std::make_shared<TFakeMetricRegistry>(), {}, std::chrono::hours(1));
        auto& node = AddNode(state, {EVisit::Exhaust, EVisit::Exhaust});
        state.Exporter->Start();

        node.MarkDirty();
        UNIT_ASSERT(node.WaitVisits(3));
        state.Exporter->Stop();
    }

    Y_UNIT_TEST(ThrowingNodeDoesNotStopOtherNodes) {
        TReaderState state(std::make_shared<TFakeMetricRegistry>(), {}, std::chrono::hours(1));
        auto& a = AddNode(state, {EVisit::Throw});
        auto& b = AddNode(state);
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
        TReaderState state(std::make_shared<TFakeMetricRegistry>(), {}, std::chrono::hours(1));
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
        auto& a = AddNode(state);
        auto& b = AddNode(state);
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
        TReaderState state(registry, {}, std::chrono::hours(1));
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
        TReaderState state(registry, {}, std::chrono::hours(1));
        auto topic = state.Metrics->GetTopic(UnitTopic);
        auto& node = AddNode(state, {EVisit::LeaveOne}); // enlisted after the topic: the last pass visits it first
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
        TReaderState state(registry, {}, std::chrono::hours(1));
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
        TReaderState state(registry, {}, std::chrono::hours(1));
        auto& node = AddNode(state);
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
