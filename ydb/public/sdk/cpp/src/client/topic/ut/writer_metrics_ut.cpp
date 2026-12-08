#include "ut_utils/topic_sdk_test_setup.h"

#include <ydb/public/api/grpc/ydb_topic_v1.grpc.pb.h>
#include <ydb/public/api/protos/persqueue_error_codes_v1.pb.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/metrics/metric_buffer.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/topic/codecs.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/topic/executor.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/types/credentials/credentials.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/types/exceptions/exceptions.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/types/executor/executor.h>
#include <ydb/public/sdk/cpp/src/client/impl/observability/constants.h>
#include <ydb/public/sdk/cpp/src/client/impl/observability/error_category/error_category.h>
#include <ydb/public/sdk/cpp/src/client/impl/observability/metric_buffer.h>
#include <ydb/public/sdk/cpp/src/client/topic/impl/deferred_publication_ack_tracker.h>
#include <ydb/public/sdk/cpp/src/client/topic/impl/producer.h>
#include <ydb/public/sdk/cpp/src/client/topic/impl/write_session.h>
#include <ydb/public/sdk/cpp/tests/common/fake_metric_registry.h>
#include <ydb/public/sdk/cpp/tests/integration/topic/utils/managed_executor.h>
#include <ydb/public/sdk/cpp/src/library/kafka/kafka_records.h>

#include <grpcpp/server.h>
#include <grpcpp/server_builder.h>

#include <library/cpp/logger/backend.h>
#include <library/cpp/logger/record.h>
#include <library/cpp/testing/unittest/registar.h>

#include <algorithm>
#include <array>
#include <chrono>
#include <condition_variable>
#include <functional>
#include <future>
#include <initializer_list>
#include <stdexcept>
#include <thread>

#include <util/generic/scope.h>

namespace NYdb::inline Dev::NTopic {

struct TProducerMetricsTestHelper {
    static void HandleFailedAncestorBootstrap(IProducer& producer, const TWriteSessionSettings& settings, TDuration timeout) {
        auto& impl = static_cast<TProducer&>(producer);
        auto session = impl.Client->CreateProducerWriteSession(settings, false, impl.WriterMetrics);
        const auto init = session->GetInitSeqNo();
        UNIT_ASSERT(init.Wait(timeout) && init.HasException());

        // Dispatch the actual terminal wire event through the split worker's
        // fallback path without depending on the Failed/DoWork scheduling race.
        auto ancestor = std::make_shared<TProducer::TWriteSessionWrapper>(std::move(session), 0, false);
        const std::lock_guard lock(impl.GlobalLock);
        impl.GetSessionClosedEventAndDie(std::move(ancestor), TSessionClosedEvent(EStatus::INTERNAL_ERROR, {}));
    }
};

struct TWriteSessionMetricsTestHelper {
    static auto SubmitToCancelledTransport(IWriteSession& session) {
        auto impl = static_cast<TWriteSession&>(session).TryGetImpl();
        const std::lock_guard lock(impl->Lock);
        UNIT_ASSERT(impl->SessionEstablished);
        UNIT_ASSERT_VALUES_EQUAL(impl->CurrentBatch.Messages.size(), 1);
        auto metrics = impl->CurrentBatch.Messages.front().Metrics;
        UNIT_ASSERT(metrics);
        impl->Processor->Cancel();
        impl->WriteBatchImpl();
        impl->SendImpl();
        UNIT_ASSERT_VALUES_EQUAL(impl->SentOriginalMessages.size(), 1);
        UNIT_ASSERT(metrics->FirstSentAt.load() == TWriterMetrics::TClock::time_point{});
        return std::pair{std::move(metrics), TWriterMetrics::TClock::now()};
    }

    static void ReportErrorAndReconnectImmediately(IWriteSession& session, const std::function<void()>& beforeConnect) {
        auto impl = static_cast<TWriteSession&>(session).TryGetImpl();
        TWriteSessionImpl::THandleResult retry;
        {
            const std::lock_guard lock(impl->Lock);
            retry = impl->OnErrorImpl({EStatus::TRANSPORT_UNAVAILABLE, "connection failed"});
        }
        UNIT_ASSERT(retry.DoRestart);
        beforeConnect();
        impl->Connect(TDuration::Zero());
    }

    static void CompleteTokenUpdateWithError(IWriteSession& session, std::exception_ptr error) {
        auto impl = static_cast<TWriteSession&>(session).TryGetImpl();
        const std::lock_guard lock(impl->Lock);
        impl->UpdateTokenImpl(NThreading::MakeErrorFuture<std::string>(std::move(error)));
    }

    static void ReportErrorAndCloseBeforeRestart(IWriteSession& session) {
        auto impl = static_cast<TWriteSession&>(session).TryGetImpl();
        TWriteSessionImpl::THandleResult retry;
        {
            const std::lock_guard lock(impl->Lock);
            retry = impl->OnErrorImpl({EStatus::TRANSPORT_UNAVAILABLE, "connection failed"});
        }
        UNIT_ASSERT(retry.DoRestart);
        UNIT_ASSERT(session.Close(TDuration::Zero()));
        impl->ProcessHandleResult(retry);
    }

    static void ReportTwoErrorsBeforeRestart(IWriteSession& session) {
        auto impl = static_cast<TWriteSession&>(session).TryGetImpl();
        TWriteSessionImpl::THandleResult retry;
        TWriteSessionImpl::THandleResult stop;
        {
            const std::lock_guard lock(impl->Lock);
            retry = impl->OnErrorImpl({EStatus::TRANSPORT_UNAVAILABLE, "write callback failed"});
            stop = impl->OnErrorImpl({EStatus::TRANSPORT_UNAVAILABLE, "read callback failed"});
        }
        UNIT_ASSERT(retry.DoRestart);
        UNIT_ASSERT(stop.DoStop);
        impl->ProcessHandleResult(stop);
        impl->ProcessHandleResult(retry);
    }

    static void FinishOldReadAfterWriteReconnect(
        IWriteSession& session, EStatus readStatus = EStatus::TRANSPORT_UNAVAILABLE, bool expectStop = false)
    {
        auto impl = static_cast<TWriteSession&>(session).TryGetImpl();
        size_t readGeneration;
        {
            // The read callback has passed its first generation check.
            const std::lock_guard lock(impl->Lock);
            readGeneration = impl->ConnectionGeneration;
        }
        impl->OnWriteDone({grpc::StatusCode::UNAVAILABLE, "write callback failed"}, readGeneration);
        {
            const std::lock_guard lock(impl->Lock);
            UNIT_ASSERT(impl->ConnectionGeneration > readGeneration);
            UNIT_ASSERT(!impl->PendingRetryError);
        }

        TWriteSessionImpl::TProcessSrvMessageResult result;
        impl->FinishRead(TPlainStatus(readStatus, "read callback failed"), result, readGeneration);
        {
            const std::lock_guard lock(impl->Lock);
            UNIT_ASSERT(!impl->PendingRetryError);
        }
        UNIT_ASSERT_VALUES_EQUAL(result.HandleResult.DoRestart, !expectStop);
        UNIT_ASSERT_VALUES_EQUAL(result.HandleResult.DoStop, expectStop);
        impl->ProcessHandleResult(result.HandleResult);
    }

    static void FinishOldReadWithPendingNewConnectionError(IWriteSession& session) {
        auto impl = static_cast<TWriteSession&>(session).TryGetImpl();
        size_t readGeneration;
        {
            const std::lock_guard lock(impl->Lock);
            readGeneration = impl->ConnectionGeneration;
        }
        impl->OnWriteDone({grpc::StatusCode::UNAVAILABLE, "write callback failed"}, readGeneration);

        TWriteSessionImpl::THandleResult newRetry;
        {
            // The new OnConnect has classified its error, before executing the retry.
            const std::lock_guard lock(impl->Lock);
            UNIT_ASSERT(impl->ConnectionGeneration > readGeneration);
            newRetry = impl->RestartImpl({EStatus::UNAVAILABLE, "new connection failed"});
            UNIT_ASSERT(newRetry.DoRestart);
            UNIT_ASSERT(impl->PendingRetryError);
        }

        TWriteSessionImpl::TProcessSrvMessageResult result;
        impl->FinishRead(TPlainStatus(EStatus::BAD_REQUEST, "old read callback failed"), result, readGeneration);
        UNIT_ASSERT(result.HandleResult.DoStop);
        impl->ProcessHandleResult(result.HandleResult);
        impl->ProcessHandleResult(newRetry);
    }
};

struct TProducerBufferMetricsTestHelper {
    static std::shared_ptr<TWriteSession> GetSubsession(IProducer& writer, std::uint32_t partition) {
        auto& producer = static_cast<TProducer&>(writer);
        const std::lock_guard lock(producer.GlobalLock);
        auto wrapped = producer.SessionsWorker->GetWriteSession(partition);
        UNIT_ASSERT(wrapped);
        return wrapped->Session;
    }

    static std::uint64_t GetFailedReservations(IProducer& writer) {
        auto& metrics = static_cast<TProducer&>(writer).Metrics;
        const std::lock_guard lock(metrics.Lock);
        return metrics.BufferFull.GetSum();
    }

    static bool IsClosing(IProducer& writer) {
        return static_cast<TProducer&>(writer).Closed.load();
    }

    using TWatermarkObservation = TProducer::TWatermarkObservation;

    static TWriterMetrics::TClock::time_point GetFirstSentAt(IProducer& writer) {
        auto& producer = static_cast<TProducer&>(writer);
        const std::lock_guard lock(producer.GlobalLock);
        auto& messages = *producer.MessagesWorker;
        UNIT_ASSERT(messages.HasInFlightMessages());
        const auto& pending = messages.GetFrontInFlightMessage();
        UNIT_ASSERT(pending.WriterMessageMetrics);
        return pending.WriterMessageMetrics->FirstSentAt.load();
    }

    static void RecordAckMarker(IProducer& writer, std::chrono::milliseconds elapsed) {
        auto& producer = static_cast<TProducer&>(writer);
        auto metrics = TWriterMetrics::MakeMessageMetrics();
        UNIT_ASSERT(metrics);
        const auto firstSentAt = TWriterMetrics::TClock::now();
        metrics->FirstSentAt.store(firstSentAt);
        TWriterMetrics::TAckBatch batch;
        producer.WriterMetrics->CollectAcknowledgement(batch, metrics, firstSentAt + elapsed, false);
        producer.WriterMetrics->RecordAckBatch(std::move(batch));
    }

    static std::optional<TWatermarkObservation> GetCachedWatermark(IProducer& writer) {
        auto& producer = static_cast<TProducer&>(writer);
        const std::lock_guard lock(producer.GlobalLock);
        return producer.Partitions.at(0).CachedMaxSeqNo;
    }

    static void RecoverWatermark(IProducer& writer, std::uint64_t seqNo,
                                 const std::vector<TWatermarkObservation>& observations = {}) {
        auto& producer = static_cast<TProducer&>(writer);
        {
            const std::lock_guard lock(producer.GlobalLock);
            producer.MessagesWorker->ScheduleResendMessages(0, seqNo, observations);
        }
        producer.RequestMainWorkerRun(-1);
    }
};

struct TBlockingWriterBufferMetricsTestHelper {
    static TWriteSession& GetWriter(ISimpleBlockingWriteSession& writer) {
        return *static_cast<TSimpleBlockingWriteSession&>(writer).Writer;
    }

    static size_t GetWaiterCount(ISimpleBlockingWriteSession& writer) {
        auto impl = GetWriter(writer).TryGetImpl();
        const std::lock_guard lock(impl->BufferWaitersLock);
        return impl->BufferWaiters.Size();
    }
};

namespace NTests {
namespace {

using namespace NObservability;

constexpr auto Timeout = TDuration::Seconds(15);
constexpr std::string_view Topic = "writer-metrics-topic";
constexpr std::string_view TerminalDescribeTopic = "/Root/describe-terminal";
constexpr std::uint32_t LargeBatchSize = 9000;

NMetrics::TLabels WriterLabels(std::string_view topic, std::string_view writerName) {
    return {{std::string(MetricLabel::kTopic), std::string(topic)},
            {std::string(MetricLabel::kWriterName), std::string(writerName)}};
}

class TWriterMetricRegistry final : public NYdb::NTests::TFakeMetricRegistry {
    using TKey = NYdb::NTests::TMetricKey;

    struct TSeries {
        std::string Unit;
        int Registrations = 0;
        std::optional<std::uint64_t> Value;
    };

    struct TState {
        std::mutex Lock;
        std::condition_variable Changed;
        std::map<TKey, TSeries> Series;
    };

public:
    using TRegistrationHook = std::function<bool(const TKey&)>;

    using TAddHook = std::function<std::optional<std::uint64_t>(const TKey&, std::uint64_t)>;

    enum class EBytesCounter {
        Bulk,
        IncOnly,
        LegacyObservesZero,
    };

private:
    template <class TCounterInterface>
    class TCounter : public TCounterInterface {
    public:
        TCounter(std::shared_ptr<TState> state, TKey key, TAddHook hook)
            : State(std::move(state))
            , Key(std::move(key))
            , Hook(std::move(hook))
        {
        }

        void Inc() override { AddValue(1); }

    protected:
        void AddValue(std::uint64_t delta) {
            const auto partial = Hook ? Hook(Key, delta) : std::nullopt;
            {
                const std::lock_guard lock(State->Lock);
                auto& value = State->Series.at(Key).Value;
                value = value.value_or(0) + partial.value_or(delta);
            }
            State->Changed.notify_all();
            if (partial) {
                throw std::runtime_error("Partial Add");
            }
        }

    private:
        const std::shared_ptr<TState> State;
        const TKey Key;
        const TAddHook Hook;
    };

    using TIncOnlyCounter = TCounter<NMetrics::ICounter>;

    class TLegacyZeroCounter final : public TIncOnlyCounter {
    public:
        using TIncOnlyCounter::TIncOnlyCounter;

        void Add(std::uint64_t delta) override {
            if (delta == 0) {
                AddValue(0);
            } else {
                NMetrics::ICounter::Add(delta);
            }
        }
    };

    class TBulkCounter final : public TCounter<NMetrics::IBulkCounter> {
    public:
        using TCounter<NMetrics::IBulkCounter>::TCounter;

        void Add(std::uint64_t delta) override { AddValue(delta); }
    };

    class TLimitedHistogram final : public NMetrics::IHistogram {
    public:
        TLimitedHistogram(std::shared_ptr<NMetrics::IHistogram> histogram, size_t limit)
            : Histogram(std::move(histogram))
            , Limit(limit)
        {}

        void Record(double value) override {
            Histogram->Record(value);
        }

        void RecordMany(const std::vector<double>& values) override {
            if (values.size() <= Limit) {
                Histogram->RecordMany(values);
            }
        }

    private:
        const std::shared_ptr<NMetrics::IHistogram> Histogram;
        const size_t Limit;
    };

public:
    explicit TWriterMetricRegistry(TRegistrationHook registerHook = {}, TAddHook addHook = {},
        EBytesCounter bytesCounter = EBytesCounter::Bulk, size_t ackUpdateLimit = 0)
        : RegisterHook(std::move(registerHook))
        , AddHook(std::move(addHook))
        , BytesCounter(bytesCounter)
        , AckUpdateLimit(ackUpdateLimit)
    {
    }

    std::shared_ptr<NMetrics::IHistogram> Histogram(const std::string& name, const std::vector<double>& buckets,
        const NMetrics::TLabels& labels, const std::string& description, const std::string& unit) override
    {
        auto histogram = TFakeMetricRegistry::Histogram(name, buckets, labels, description, unit);
        if (AckUpdateLimit && name == MetricName::kTopicWriterMessageAckDuration) {
            return std::make_shared<TLimitedHistogram>(std::move(histogram), AckUpdateLimit);
        }
        return histogram;
    }

    std::shared_ptr<NMetrics::ICounter> Counter(const std::string& name, const NMetrics::TLabels& labels,
        const std::string& description, const std::string& unit) override
    {
        if (!name.starts_with("ydb.topic.writer.")) {
            return TFakeMetricRegistry::Counter(name, labels, description, unit);
        }
        TKey key{name, labels};
        if (RegisterHook && !RegisterHook(key)) {
            return {};
        }
        {
            const std::lock_guard lock(State->Lock);
            auto& series = State->Series[key];
            series.Unit = unit;
            ++series.Registrations;
        }
        State->Changed.notify_all();
        if (name == MetricName::kTopicWriterSendingBytes) {
            switch (BytesCounter) {
                case EBytesCounter::IncOnly:
                    return std::make_shared<TIncOnlyCounter>(State, std::move(key), AddHook);
                case EBytesCounter::LegacyObservesZero:
                    return std::make_shared<TLegacyZeroCounter>(State, std::move(key), AddHook);
                case EBytesCounter::Bulk:
                    break;
            }
        }
        return std::make_shared<TBulkCounter>(State, std::move(key), AddHook);
    }

    void AssertCounter(std::string_view name, const NMetrics::TLabels& labels, std::string_view unit, std::uint64_t value) {
        const TKey key{std::string(name), labels};
        std::unique_lock lock(State->Lock);
        UNIT_ASSERT_C(State->Changed.wait_for(lock, std::chrono::seconds(15), [&] {
            auto it = State->Series.find(key);
            return it != State->Series.end() && it->second.Value && *it->second.Value >= value;
        }), "Missing or incomplete counter " << name);
        const auto& series = State->Series.at(key);
        UNIT_ASSERT_VALUES_EQUAL(*series.Value, value);
        UNIT_ASSERT_VALUES_EQUAL(series.Unit, unit);
        UNIT_ASSERT_VALUES_EQUAL(series.Registrations, 1);
    }

    std::uint64_t GetCounterValue(std::string_view name, const NMetrics::TLabels& labels) const {
        const std::lock_guard lock(State->Lock);
        return State->Series.at(TKey{std::string(name), labels}).Value.value();
    }

    void AssertNoCounter(std::string_view name, const NMetrics::TLabels& labels) const {
        const std::lock_guard lock(State->Lock);
        UNIT_ASSERT(!State->Series.contains(TKey{std::string(name), labels}));
    }

    void AssertSeriesCount(size_t count) const {
        const std::lock_guard lock(State->Lock);
        UNIT_ASSERT_VALUES_EQUAL(State->Series.size(), count);
    }

private:
    const std::shared_ptr<TState> State = std::make_shared<TState>();
    const TRegistrationHook RegisterHook;
    const TAddHook AddHook;
    const EBytesCounter BytesCounter;
    const size_t AckUpdateLimit;
};

template <class TPredicate>
void WaitUntil(TPredicate predicate) {
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(15);
    while (!predicate()) {
        UNIT_ASSERT_C(std::chrono::steady_clock::now() < deadline, "Timed out waiting for Writer test condition");
        Sleep(TDuration::MilliSeconds(1));
    }
}

class TWriterBufferMetricRegistry final
    : public NYdb::NTests::TFakeMetricRegistry
    , public NMetrics::IObservableGaugeRegistry
{
    using TKey = NYdb::NTests::TMetricKey;

    struct TBackendState {
        explicit TBackendState(std::function<void()> onRetire)
            : OnRetire(std::move(onRetire))
        {}

        const std::function<void()> OnRetire;
        std::mutex Mutex;
        size_t Retired = 0;
    };

    struct TRegistration : NMetrics::IObservableGauge {
        TRegistration(std::shared_ptr<TBackendState> backend, TObservableGaugeCallback callback)
            : Backend(std::move(backend))
            , Callback(std::move(callback))
        {}

        ~TRegistration() override {
            if (Backend->OnRetire) {
                Backend->OnRetire();
            }
            const std::lock_guard lock(Backend->Mutex);
            ++Backend->Retired;
        }

        const std::shared_ptr<TBackendState> Backend;
        const TObservableGaugeCallback Callback;
    };

public:
    using TRegistrationHook = std::function<bool(std::string_view, const NMetrics::TLabels&, size_t)>;
    using THistogramWrapper = std::function<std::shared_ptr<NMetrics::IHistogram>(std::shared_ptr<NMetrics::IHistogram>)>;

    explicit TWriterBufferMetricRegistry(std::function<void()> onWritten = {}, TRegistrationHook onRegister = {},
        std::shared_ptr<NMetrics::IHistogram> waitHistogram = {}, THistogramWrapper wrapAckHistogram = {},
        std::function<void()> onRetire = {})
        : OnWritten(std::move(onWritten))
        , OnRegister(std::move(onRegister))
        , WaitHistogram(std::move(waitHistogram))
        , WrapAckHistogram(std::move(wrapAckHistogram))
        , Backend(std::make_shared<TBackendState>(std::move(onRetire)))
    {}

    std::shared_ptr<NMetrics::ICounter> Counter(const std::string& name, const NMetrics::TLabels& labels,
        const std::string& description, const std::string& unit) override
    {
        if (OnWritten && name == MetricName::kTopicWriterWrittenMessages) {
            const std::lock_guard lock(Backend->Mutex);
            OnWritten();
        }
        return TFakeMetricRegistry::Counter(name, labels, description, unit);
    }

    std::shared_ptr<NMetrics::IObservableGauge> ObservableGauge(const std::string& name, TObservableGaugeCallback callback,
        const NMetrics::TLabels& labels, const std::string&, const std::string& unit) override
    {
        UNIT_ASSERT_VALUES_EQUAL(unit, name == MetricName::kTopicWriterSendingOldestAge ? "s" : "By");
        if (!TryRegister(name, labels)) {
            return {};
        }
        auto registration = std::make_shared<TRegistration>(Backend, std::move(callback));
        const std::lock_guard lock(Backend->Mutex);
        Registrations[TKey{name, labels}] = registration;
        return registration;
    }

    TObservableGaugeCallback GetObserver(std::string_view name, const NMetrics::TLabels& labels) {
        std::shared_ptr<TRegistration> registration;
        {
            const std::lock_guard lock(Backend->Mutex);
            if (auto it = Registrations.find(TKey{std::string(name), labels}); it != Registrations.end()) {
                registration = it->second.lock();
            }
        }
        return registration ? registration->Callback : TObservableGaugeCallback{};
    }

    size_t GetRetiredCount() const {
        const std::lock_guard lock(Backend->Mutex);
        return Backend->Retired;
    }

    std::optional<double> Observe(std::string_view name, const NMetrics::TLabels& labels) {
        if (auto callback = GetObserver(name, labels)) {
            return callback();
        }
        return std::nullopt;
    }

    std::shared_ptr<NMetrics::IHistogram> Histogram(const std::string& name, const std::vector<double>& buckets,
        const NMetrics::TLabels& labels, const std::string& description, const std::string& unit) override
    {
        if (name == MetricName::kTopicWriterBufferWaitDuration || name == MetricName::kTopicWriterMessageAckDuration) {
            UNIT_ASSERT_VALUES_EQUAL(unit, "s");
            UNIT_ASSERT_VALUES_EQUAL(buckets, GetTopicWriterDurationBuckets());
            if (!TryRegister(name, labels)) {
                return {};
            }
            if (WaitHistogram && name == MetricName::kTopicWriterBufferWaitDuration) {
                return WaitHistogram;
            }
        }
        auto histogram = TFakeMetricRegistry::Histogram(name, buckets, labels, description, unit);
        if (WrapAckHistogram && name == MetricName::kTopicWriterMessageAckDuration) {
            return WrapAckHistogram(std::move(histogram));
        }
        return histogram;
    }

    std::vector<double> GetWaits(const NMetrics::TLabels& labels) {
        auto histogram = GetHistogram(std::string(MetricName::kTopicWriterBufferWaitDuration), labels);
        return histogram ? histogram->GetValues() : std::vector<double>{};
    }

    std::vector<std::chrono::steady_clock::time_point> GetAttempts(std::string_view name, const NMetrics::TLabels& labels) {
        const std::lock_guard lock(Backend->Mutex);
        return Attempts[TKey{std::string(name), labels}];
    }

private:
    bool TryRegister(std::string_view name, const NMetrics::TLabels& labels) {
        size_t attempt;
        {
            const std::lock_guard lock(Backend->Mutex);
            auto& attempts = Attempts[TKey{std::string(name), labels}];
            attempts.push_back(std::chrono::steady_clock::now());
            attempt = attempts.size();
        }
        return !OnRegister || OnRegister(name, labels, attempt);
    }

    const std::function<void()> OnWritten;
    const TRegistrationHook OnRegister;
    const std::shared_ptr<NMetrics::IHistogram> WaitHistogram;
    const THistogramWrapper WrapAckHistogram;
    const std::shared_ptr<TBackendState> Backend;
    std::map<TKey, std::weak_ptr<TRegistration>> Registrations;
    std::map<TKey, std::vector<std::chrono::steady_clock::time_point>> Attempts;
};

class TGatedWriterCodec final : public ICodec {
public:
    TGatedWriterCodec(NThreading::TPromise<void> entered, NThreading::TFuture<void> release)
        : Entered(std::move(entered))
        , Release(std::move(release))
    {}

    std::string Decompress(const std::string& data) const override {
        return static_cast<const ICodec&>(Gzip).Decompress(data);
    }

    std::unique_ptr<IOutputStream> CreateCoder(TBuffer& data, int quality) const override {
        Entered.TrySetValue();
        Release.Wait(Timeout);
        return static_cast<const ICodec&>(Gzip).CreateCoder(data, quality);
    }

private:
    mutable NThreading::TPromise<void> Entered;
    const NThreading::TFuture<void> Release;
    TGzipCodec Gzip;
};

std::vector<double> GetAckDurations(const NYdb::NTests::TFakeMetricRegistry& registry, const NMetrics::TLabels& labels) {
    auto histogram = registry.GetHistogram(std::string(MetricName::kTopicWriterMessageAckDuration), labels);
    return histogram ? histogram->GetValues() : std::vector<double>{};
}

// Verifies the no-throw bulk path, including a backend that stalls during export.
class TGatedAckHistogram final : public NMetrics::IHistogram, public IWriterHistogram {
public:
    TGatedAckHistogram(std::shared_ptr<NMetrics::IHistogram> histogram,
        NThreading::TPromise<void> entered, NThreading::TFuture<void> resume)
        : Histogram(std::move(histogram))
        , Entered(std::move(entered))
        , Resume(std::move(resume))
    {}

    void RecordBatch(std::span<const double> samples) noexcept override {
        Entered.TrySetValue();
        Resume.Wait(Timeout * 4);
        for (const double sample : samples) {
            Histogram->Record(sample);
        }
    }

    void Record(double) override {
        throw std::runtime_error("Expected the no-throw bulk interface");
    }

    void RecordMany(const std::vector<double>&) override {
        throw std::runtime_error("Expected the no-throw bulk interface");
    }

private:
    const std::shared_ptr<NMetrics::IHistogram> Histogram;
    NThreading::TPromise<void> Entered;
    const NThreading::TFuture<void> Resume;
};

class TPartiallyFailingHistogram final : public NMetrics::IHistogram {
public:
    explicit TPartiallyFailingHistogram(std::shared_ptr<NMetrics::IHistogram> histogram)
        : Histogram(std::move(histogram))
    {}

    void Record(double value) override {
        if (value == 0.002) {
            throw std::runtime_error("Histogram threw before recording");
        }
        Histogram->Record(value);
        if (value > 0.002 && value <= 0.006) {
            throw std::runtime_error("Histogram threw after recording");
        }
    }

    void RecordMany(const std::vector<double>& values) override {
        Histogram->Record(values.front());
        throw std::runtime_error("Partial RecordMany");
    }

private:
    const std::shared_ptr<NMetrics::IHistogram> Histogram;
};

void RecordAckSamples(TWriterMetrics& metrics, size_t count, std::optional<std::chrono::milliseconds> duration = {}) {
    const auto receivedAt = TWriterMetrics::TClock::now();
    TWriterMetrics::TAckBatch batch;
    for (size_t i = 0; i < count; ++i) {
        auto message = TWriterMetrics::MakeMessageMetrics();
        UNIT_ASSERT(message);
        message->FirstSentAt.store(receivedAt - duration.value_or(std::chrono::milliseconds(i + 1)));
        metrics.CollectAcknowledgement(batch, message, receivedAt, true);
    }
    metrics.RecordAckBatch(std::move(batch));
}

void AssertWritten(TWriterMetricRegistry& registry, const NMetrics::TLabels& labels, size_t count, size_t bytes) {
    registry.AssertCounter(MetricName::kTopicWriterSendingMessages, labels, MetricUnit::kMessage, count);
    registry.AssertCounter(MetricName::kTopicWriterSendingBytes, labels, MetricUnit::kBytes, bytes);
    registry.AssertCounter(MetricName::kTopicWriterWrittenMessages, labels, MetricUnit::kMessage, count);
}

TContinuationToken WaitForToken(IWriteSession& session) {
    const auto deadline = TInstant::Now() + Timeout;
    while (session.WaitEvent().Wait(deadline)) {
        while (auto event = session.GetEvent()) {
            if (auto* ready = std::get_if<TWriteSessionEvent::TReadyToAcceptEvent>(&*event)) {
                return std::move(ready->ContinuationToken);
            }
            if (auto* closed = std::get_if<TSessionClosedEvent>(&*event)) {
                UNIT_FAIL("Unexpected session error: " << closed->GetIssues().ToString());
            }
        }
    }
    ythrow yexception() << "Timed out waiting for continuation token";
}

TSessionClosedEvent WaitForClose(IWriteSession& session) {
    const auto deadline = TInstant::Now() + Timeout;
    while (session.WaitEvent().Wait(deadline)) {
        while (auto event = session.GetEvent()) {
            if (auto* closed = std::get_if<TSessionClosedEvent>(&*event)) {
                return std::move(*closed);
            }
        }
    }
    ythrow yexception() << "Timed out waiting for session closure";
}

class TGateSecondAckLog final : public TLogBackend {
public:
    TGateSecondAckLog(NThreading::TPromise<void> entered, NThreading::TFuture<void> resume)
        : Entered(std::move(entered))
        , Resume(std::move(resume))
    {}

    void WriteData(const TLogRecord& record) override {
        const auto text = std::string_view(record.Data, record.Len);
        if (record.Priority == TLOG_DEBUG && text.find("OnAck: seqNo=2") != std::string_view::npos) {
            Entered.TrySetValue();
            Resume.Wait(Timeout * 4);
        }
    }

    ELogPriority FiltrationLevel() const override {
        return TLOG_DEBUG;
    }

    void ReopenLog() override {}

private:
    NThreading::TPromise<void> Entered;
    const NThreading::TFuture<void> Resume;
};

class TWriterMetricService final : public Ydb::Topic::V1::TopicService::Service {
    using TClientMessage = Ydb::Topic::StreamWriteMessage::FromClient;
    using TServerMessage = Ydb::Topic::StreamWriteMessage::FromServer;

public:
    grpc::Status DescribeTopic(grpc::ServerContext*, const Ydb::Topic::DescribeTopicRequest* request,
                               Ydb::Topic::DescribeTopicResponse* response) override {
        auto* operation = response->mutable_operation();
        operation->set_ready(true);
        if (request->path() == "describe-retry" && ++StartupDescribeAttempts == 1) {
            operation->set_status(Ydb::StatusIds::UNAVAILABLE);
            return grpc::Status::OK;
        }
        if (request->path() == "repeated-split") {
            const int activePartition = RepeatedSplitStage.load();
            Ydb::Topic::DescribeTopicResult result;
            for (int id = 0; id <= activePartition; ++id) {
                auto* partition = result.add_partitions();
                partition->set_partition_id(id);
                partition->set_active(id == activePartition);
                if (id > 0) {
                    partition->add_parent_partition_ids(id - 1);
                }
                if (id < activePartition) {
                    partition->add_child_partition_ids(id + 1);
                }
            }
            operation->set_status(Ydb::StatusIds::SUCCESS);
            operation->mutable_result()->PackFrom(result);
            return grpc::Status::OK;
        }
        const bool splitStarted = SplitStarted.load();
        if (splitStarted) {
            const int attempt = ++RecoveryDescribeAttempts;
            if (request->path() == "split-close" || request->path() == "split-close-two") {
                if (static_cast<std::size_t>(attempt) <= RecoveryDescribeGates.size()) {
                    auto& gate = RecoveryDescribeGates[attempt - 1];
                    gate.Entered.SetValue();
                    gate.Release.GetFuture().Wait(Timeout * 4);
                }
                operation->set_status(request->path() == "split-close-two" && attempt == 2
                    ? Ydb::StatusIds::ABORTED : Ydb::StatusIds::UNAVAILABLE);
                return grpc::Status::OK;
            }
            if (request->path() == "split-unavailable" || (request->path() == Topic && attempt <= 2)) {
                operation->set_status(Ydb::StatusIds::UNAVAILABLE);
                return grpc::Status::OK;
            }
        }
        Ydb::Topic::DescribeTopicResult result;
        auto* root = result.add_partitions();
        root->set_partition_id(0);
        root->set_active(!splitStarted);
        if (!splitStarted && request->path() == "split-close-two") {
            auto* second = result.add_partitions();
            second->set_partition_id(1);
            second->set_active(true);
        }
        if (splitStarted) {
            root->add_child_partition_ids(1);
            if (request->path() != "split-missing-child") {
                auto* child = result.add_partitions();
                child->set_partition_id(1);
                child->set_active(true);
                child->add_parent_partition_ids(0);
            }
        } else if (request->path() == "separate-order") {
            auto* next = result.add_partitions();
            next->set_partition_id(1);
            next->set_active(true);
        }
        operation->set_status(Ydb::StatusIds::SUCCESS);
        operation->mutable_result()->PackFrom(result);
        return grpc::Status::OK;
    }

    grpc::Status DescribePartition(grpc::ServerContext* context, const Ydb::Topic::DescribePartitionRequest* request,
                                   Ydb::Topic::DescribePartitionResponse* response) override {
        if (request->path() != TerminalDescribeTopic) {
            return Ydb::Topic::V1::TopicService::Service::DescribePartition(context, request, response);
        }
        TerminalDescribeGate.Entered.TrySetValue();
        if (!TerminalDescribeGate.Release.GetFuture().Wait(Timeout * 4)) {
            return {grpc::StatusCode::DEADLINE_EXCEEDED, "DescribePartition gate timed out"};
        }
        auto* operation = response->mutable_operation();
        operation->set_ready(true);
        operation->set_status(Ydb::StatusIds::BAD_REQUEST);
        return grpc::Status::OK;
    }

    grpc::Status StreamWrite(grpc::ServerContext*, grpc::ServerReaderWriter<TServerMessage, TClientMessage>* stream) override {
        TClientMessage request;
        if (!stream->Read(&request) || !request.has_init_request()) {
            return {grpc::StatusCode::INVALID_ARGUMENT, "Expected InitRequest"};
        }
        const std::string producerId(request.init_request().producer_id());
        if (producerId == "held-buffer-compete") {
            InitHeld.TrySetValue();
            if (!AllowInit.GetFuture().Wait(Timeout)) {
                return {grpc::StatusCode::DEADLINE_EXCEEDED, "Init gate timed out"};
            }
        }
        const bool secondSplit = producerId == "split_1" && request.init_request().path() == "split-close-two";
        if (producerId == "reconnect-budget" && ++RetryBudgetStreams > 1) {
            // Prevent the reconnect from resetting the retry budget until the stale read finishes.
            while (stream->Read(&request)) {
            }
            return grpc::Status::OK;
        }
        TServerMessage response;
        if (producerId == "fails-before-write") {
            if (++FailedInitAttempts == 1) {
                return {grpc::StatusCode::UNAVAILABLE, "Retry the connection"};
            }
            response.set_status(Ydb::StatusIds::BAD_REQUEST);
            stream->Write(response);
            return grpc::Status::OK;
        }
        if (producerId == "unknown-status") {
            response.set_status(static_cast<Ydb::StatusIds::StatusCode>(499999));
            stream->Write(response);
            return grpc::Status::OK;
        }
        if (producerId == "split_0" && request.init_request().path() == "split-bootstrap-overloaded") {
            ++FailedAncestorBootstrapAttempts;
            SetInactivePartitionError(response);
            stream->Write(response);
            return grpc::Status::OK;
        }
        response.set_status(Ydb::StatusIds::SUCCESS);
        auto* init = response.mutable_init_response();
        init->set_session_id("writer-metrics");
        init->set_is_batching_supported(true);
        init->set_partition_id(request.init_request().partition_id());
        const int splitStage = RepeatedSplitStage.load();
        if (producerId == "repeated-split_0" && splitStage >= 1) {
            init->set_last_seq_no(2);
        } else if (producerId == "repeated-split_1" && splitStage == 2) {
            init->set_last_seq_no(1);
        }
        if (producerId == "split_0" && SplitStarted.load()) {
            init->set_last_seq_no(2);
            ++RecoveredStreams;
        }
        if (!stream->Write(response)) {
            return grpc::Status::OK;
        }
        uint64_t maxSeqNo = 0;
        const bool combineAcks = producerId.starts_with("close-ack-race");
        while (stream->Read(&request) && request.has_write_request()) {
            if (producerId.starts_with("repeated-split_")) {
                const int stage = RepeatedSplitStage.load();
                const bool onRoot = producerId == "repeated-split_0" && stage == 0;
                const bool onChild = producerId == "repeated-split_1" && stage == 1;
                if ((!onRoot && !onChild) || request.write_request().messages_size() != 1
                    || request.write_request().messages(0).seq_no() != 2)
                {
                    return {grpc::StatusCode::INVALID_ARGUMENT, "Expected the test sequence on the active partition"};
                }
                if (onChild) {
                    HeldRequest.TrySetValue();
                    if (!AllowAck.GetFuture().Wait(Timeout)) {
                        return {grpc::StatusCode::DEADLINE_EXCEEDED, "Second split gate timed out"};
                    }
                }
                response.Clear();
                response.set_status(Ydb::StatusIds::OVERLOADED);
                response.add_issues()->set_issue_code(Ydb::PersQueue::ErrorCode::WRITE_ERROR_PARTITION_INACTIVE);
                RepeatedSplitStage.store(stage + 1);
                stream->Write(response);
                return grpc::Status::OK;
            }
            if ((producerId.starts_with("held-buffer") || producerId == "separate-order_0") && HeldRequest.TrySetValue()) {
                if (!AllowAck.GetFuture().Wait(Timeout)) {
                    return {grpc::StatusCode::DEADLINE_EXCEEDED, "ACK gate timed out"};
                }
                if (producerId == "held-buffer-terminal") {
                    response.Clear();
                    response.set_status(Ydb::StatusIds::BAD_REQUEST);
                    stream->Write(response);
                    return grpc::Status::OK;
                }
            }
            if (!combineAcks || !response.has_write_response()) {
                response.Clear();
                response.set_status(Ydb::StatusIds::SUCCESS);
            }
            for (const auto& message : request.write_request().messages()) {
                const uint64_t seqNo = message.seq_no();
                if (producerId == "split_0") {
                    if (++SplitWrites > 3) {
                        return {grpc::StatusCode::INVALID_ARGUMENT, "Split ancestor received an unexpected write"};
                    }
                    if (seqNo == 2) {
                        continue; // Persisted, with the ACK recovered from the parent's maxSeqNo.
                    }
                    if (seqNo == 3) {
                        if (response.has_write_response() && !stream->Write(response)) {
                            return grpc::Status::OK;
                        }
                        response.Clear();
                        SetInactivePartitionError(response);
                        SplitStarted.store(true);
                        stream->Write(response);
                        return grpc::Status::OK;
                    }
                } else if (secondSplit) {
                    SetInactivePartitionError(response);
                    stream->Write(response);
                    return grpc::Status::OK;
                } else if (producerId == "split_1") {
                    if (seqNo != 3 || ++ChildWrites != 1) {
                        return {grpc::StatusCode::INVALID_ARGUMENT, "Split child should receive only the unconfirmed suffix"};
                    }
                } else if (producerId == "retry-write" && ++RetryWrites == 1) {
                    return {grpc::StatusCode::UNAVAILABLE, "Disconnect without ACK"};
                } else if (producerId == "withhold-ack") {
                    WithheldWrite.TrySetValue();
                    continue;
                }
                auto* ack = response.mutable_write_response()->add_acks();
                if (producerId == "raw-individual") {
                    const bool first = seqNo == 7 && message.data() == "pack";
                    if (!first && !(seqNo == 11 && message.data() == "me")) {
                        return {grpc::StatusCode::INVALID_ARGUMENT, "Expected individual RAW records"};
                    }
                    ack->set_seq_no(seqNo);
                    ack->mutable_written()->set_offset(first ? 0 : 1);
                } else if (producerId == "kafka-packed") {
                    const auto header = NKafka::ReadKafkaBatchHeader(message.data());
                    if (!header || header->RecordsCount != 2 || header->BaseSequence != 7 || seqNo != 8) {
                        return {grpc::StatusCode::INVALID_ARGUMENT, "Expected a two-record Kafka batch"};
                    }
                    const auto batch = NKafka::ReadKafkaRecordBatch(message.data());
                    const auto hasBody = [](const NKafka::TKafkaBytes& value, std::string_view expected) {
                        return value && std::string_view(value->data(), value->size()) == expected;
                    };
                    if (batch.Records.size() != 2 || !hasBody(batch.Records[0].Value, "pack") || !hasBody(batch.Records[1].Value, "me")) {
                        return {grpc::StatusCode::INVALID_ARGUMENT, "Expected both Kafka record bodies"};
                    }
                    ack->set_seq_no(header->BaseSequence);
                    ack->mutable_written()->set_offset(0);
                } else if (producerId == "large-kafka-packed") {
                    const auto header = NKafka::ReadKafkaBatchHeader(message.data());
                    if (!header || header->RecordsCount != LargeBatchSize || header->BaseSequence != 1 || seqNo != LargeBatchSize) {
                        return {grpc::StatusCode::INVALID_ARGUMENT, "Expected one large Kafka batch"};
                    }
                    ack->set_seq_no(header->BaseSequence);
                    ack->mutable_written()->set_offset(0);
                } else if (request.write_request().has_tx()) {
                    ack->set_seq_no(seqNo);
                    ack->mutable_written_in_tx();
                } else {
                    ack->set_seq_no(seqNo);
                    if (seqNo > maxSeqNo) {
                        ack->mutable_written()->set_offset(seqNo);
                        maxSeqNo = seqNo;
                    } else {
                        ack->mutable_skipped()->set_reason(Ydb::Topic::StreamWriteMessage::WriteResponse::WriteAck::Skipped::REASON_ALREADY_WRITTEN);
                    }
                }
            }
            if (combineAcks) {
                if (response.write_response().acks_size() < 2) {
                    continue;
                }
                HeldRequest.TrySetValue();
                if (!AllowAck.GetFuture().Wait(Timeout * 4)) {
                    return {grpc::StatusCode::DEADLINE_EXCEEDED, "Combined ACK gate timed out"};
                }
            }
            if (response.has_write_response() && !stream->Write(response)) {
                break;
            }
            response.Clear();
        }
        return grpc::Status::OK;
    }

    std::atomic<int> RetryBudgetStreams = 0;
    std::atomic<int> FailedInitAttempts = 0;
    std::atomic<int> StartupDescribeAttempts = 0;
    std::atomic<int> RetryWrites = 0;
    std::atomic<int> SplitWrites = 0;
    std::atomic<int> ChildWrites = 0;
    std::atomic<int> RecoveredStreams = 0;
    std::atomic<int> FailedAncestorBootstrapAttempts = 0;
    std::atomic<int> RecoveryDescribeAttempts = 0;
    struct TDescribeGate {
        NThreading::TPromise<void> Entered = NThreading::NewPromise();
        NThreading::TPromise<void> Release = NThreading::NewPromise();
    };
    std::array<TDescribeGate, 3> RecoveryDescribeGates;
    TDescribeGate TerminalDescribeGate;
    NThreading::TPromise<void> WithheldWrite = NThreading::NewPromise();
    NThreading::TPromise<void> HeldRequest = NThreading::NewPromise();
    NThreading::TPromise<void> AllowAck = NThreading::NewPromise();
    NThreading::TPromise<void> InitHeld = NThreading::NewPromise();
    NThreading::TPromise<void> AllowInit = NThreading::NewPromise();

private:
    static void SetInactivePartitionError(TServerMessage& response) {
        response.set_status(Ydb::StatusIds::OVERLOADED);
        response.add_issues()->set_issue_code(Ydb::PersQueue::ErrorCode::WRITE_ERROR_PARTITION_INACTIVE);
    }

    std::atomic<bool> SplitStarted = false;
    std::atomic<int> RepeatedSplitStage = 0;
};

class TUncommittedWriterTransaction final : public TTransactionBase {
public:
    TUncommittedWriterTransaction() {
        SessionId_ = &SessionId;
        TxId_ = &Id;
    }

    void AddPrecommitCallback(TPrecommitTransactionCallback) override {}
    void AddOnFailureCallback(TOnFailureTransactionCallback) override {}

private:
    const std::string SessionId = "session";
    const std::string Id = "tx";
};

class TGateWriterCredentials final : public ICredentialsProvider {
public:
    std::string GetAuthInfo() const override {
        return "token";
    }

    NThreading::TFuture<std::string> GetAuthInfoAsync() const override {
        if (Armed.exchange(false)) {
            Entered.TrySetValue();
            Release.GetFuture().Wait(Timeout * 4);
        }
        return NThreading::MakeFuture(GetAuthInfo());
    }

    bool IsValid() const override {
        return true;
    }

    mutable std::atomic<bool> Armed = false;
    mutable NThreading::TPromise<void> Entered = NThreading::NewPromise();
    NThreading::TPromise<void> Release = NThreading::NewPromise();
};

class TGateWriterCredentialsFactory final : public ICredentialsProviderFactory {
public:
    TCredentialsProviderPtr CreateProvider() const override {
        return Provider;
    }

    const std::shared_ptr<TGateWriterCredentials> Provider = std::make_shared<TGateWriterCredentials>();
};

class TInterceptPostExecutor final : public IExecutor {
public:
    void Stop() override {}

    void Post(TFunction&& function) override {
        if (std::this_thread::get_id() == TestThread && NextPost) {
            auto intercept = std::exchange(NextPost, {});
            intercept(std::move(function));
        } else {
            function();
        }
    }

    bool IsAsync() const override {
        return false;
    }

    std::function<void(TFunction)> NextPost;

private:
    void DoStart() override {}

    const std::thread::id TestThread = std::this_thread::get_id();
};

class TInterceptChildContext final : public NYdbGrpc::IQueueClientContext {
public:
    TInterceptChildContext(NYdbGrpc::IQueueClientContextPtr context, std::function<void()> onChild)
        : Context(std::move(context))
        , OnChild(std::move(onChild))
    {}

    NYdbGrpc::IQueueClientContextPtr CreateContext() override {
        auto child = Context->CreateContext();
        OnChild();
        return child;
    }

    grpc::CompletionQueue* CompletionQueue() override {
        return Context->CompletionQueue();
    }

    bool IsCancelled() const override {
        return Context->IsCancelled();
    }

    bool Cancel() override {
        return Context->Cancel();
    }

    void SubscribeCancel(std::function<void()> callback) override {
        Context->SubscribeCancel(std::move(callback));
    }

private:
    const NYdbGrpc::IQueueClientContextPtr Context;
    const std::function<void()> OnChild;
};

class TObserveSplitRetryLog final : public TLogBackend {
public:
    explicit TObserveSplitRetryLog(NThreading::TPromise<void> processed)
        : Processed(std::move(processed))
    {}

    void WriteData(const TLogRecord& record) override {
        const std::string_view message(record.Data, record.Len);
        if (message.find("Describe response is incomplete, we need to resend describe request") != std::string_view::npos) {
            Processed.TrySetValue();
        }
    }

    void ReopenLog() override {}
    ELogPriority FiltrationLevel() const override { return TLOG_ERR; }

private:
    NThreading::TPromise<void> Processed;
};

class TGateWriterAbortLog final : public TLogBackend {
public:
    TGateWriterAbortLog(NThreading::TPromise<void> entered, NThreading::TFuture<void> release)
        : Entered(std::move(entered))
        , Release(std::move(release))
    {}

    void WriteData(const TLogRecord& record) override {
        const std::string_view message(record.Data, record.Len);
        if (message.find("Write session: aborting") != std::string_view::npos && Entered.TrySetValue()) {
            Release.Wait(Timeout * 4);
        }
    }

    void ReopenLog() override {}
    ELogPriority FiltrationLevel() const override { return TLOG_DEBUG; }

private:
    NThreading::TPromise<void> Entered;
    const NThreading::TFuture<void> Release;
};

struct TWriterMetricServer {
    TWriterMetricServer() {
        grpc::ServerBuilder builder;
        builder.AddListeningPort("localhost:0", grpc::InsecureServerCredentials(), &Port);
        Server = builder.RegisterService(&Service).BuildAndStart();
        UNIT_ASSERT(Server);
    }

    TDriverConfig MakeConfig() const {
        return TDriverConfig().SetEndpoint("localhost:" + std::to_string(Port)).SetDatabase("/Root").SetDiscoveryMode(EDiscoveryMode::Off);
    }

    TWriterMetricService Service;
    int Port = 0;
    std::unique_ptr<grpc::Server> Server;
};

TWriteSessionSettings WriteSettings(std::string_view producerId, std::string_view name) {
    return TWriteSessionSettings().Path(std::string(Topic)).ProducerId(std::string(producerId)).WriterName(std::string(name))
        .Codec(ECodec::RAW).DirectWriteToPartition(false).BatchFlushInterval(TDuration::Zero());
}

void CheckProducerAckAcrossClose(bool receivedBeforeClose) {
    TWriterMetricServer server;
    const auto labels = WriterLabels(Topic, "close-ack-race");
    auto registry = std::make_shared<TWriterBufferMetricRegistry>();
    auto parsingSecondAck = NThreading::NewPromise();
    auto proceed = NThreading::NewPromise();
    TDriver driver(server.MakeConfig().SetMetricRegistry(registry)
        .SetLog(std::make_unique<TGateSecondAckLog>(parsingSecondAck, proceed.GetFuture())));
    TTopicClient client(driver);

    TProducerSettings settings;
    settings.Path(std::string(Topic)).WriterName("close-ack-race").Codec(ECodec::RAW).DirectWriteToPartition(false)
        .BatchFlushInterval(TDuration::Zero());
    settings.ProducerIdPrefix("close-ack-race").AsyncExecutionMode(true);
    auto writer = client.CreateProducer(settings);
    Y_DEFER {
        server.Service.AllowAck.TrySetValue();
        proceed.TrySetValue();
    };
    TWriteMessage first(0, "first");
    TWriteMessage second(0, "second");
    first.SeqNo(1);
    second.SeqNo(2);
    UNIT_ASSERT(writer->Write(std::move(first)).IsQueued());
    UNIT_ASSERT(writer->Write(std::move(second)).IsQueued());
    UNIT_ASSERT(server.Service.HeldRequest.GetFuture().Wait(Timeout));
    auto subsession = TProducerBufferMetricsTestHelper::GetSubsession(*writer, 0);
    constexpr auto oldest = MetricName::kTopicWriterSendingOldestAge;
    WaitUntil([&] { return registry->Observe(oldest, labels).value_or(0) > 0; });

    if (receivedBeforeClose) {
        server.Service.AllowAck.SetValue();
        // The first acknowledgement of the same response has already been processed.
        UNIT_ASSERT(parsingSecondAck.GetFuture().Wait(Timeout));
    }
    UNIT_ASSERT(writer->Close(TDuration::Zero()).Status == ECloseStatus::Timeout);
    UNIT_ASSERT(!registry->Observe(oldest, labels));
    if (!receivedBeforeClose) {
        server.Service.AllowAck.SetValue();
        UNIT_ASSERT(parsingSecondAck.GetFuture().Wait(Timeout));
    }
    proceed.SetValue();
    // Flush must acquire the subsession lock, held until the whole batch has
    // been collected and submitted. This also orders the negative assertion.
    auto flushed = subsession->Flush();
    UNIT_ASSERT(flushed.Wait(Timeout) && flushed.GetValue());
    UNIT_ASSERT(client.FlushWriterMetrics(Timeout));
    UNIT_ASSERT(!registry->Observe(oldest, labels));

    auto written = registry->GetCounter(std::string(MetricName::kTopicWriterWrittenMessages), labels);
    const auto durations = GetAckDurations(*registry, labels);
    if (receivedBeforeClose) {
        UNIT_ASSERT(written);
        UNIT_ASSERT_VALUES_EQUAL(written->Get(), 2);
        UNIT_ASSERT_VALUES_EQUAL(durations.size(), 2);
    } else {
        UNIT_ASSERT(!written);
        UNIT_ASSERT(durations.empty());
    }
}

struct TProducerSplitCloseTest {
    TProducerSplitCloseTest(std::string topic, bool metricsEnabled)
        : TopicName(std::move(topic))
        , Driver(Server.MakeConfig().SetClientThreadsNum(1).SetMetricRegistry(Registry).SetLog(
            std::make_unique<TObserveSplitRetryLog>(FirstDescribeProcessed)))
        , Client(Driver)
    {
        TProducerSettings settings;
        settings.Path(TopicName).WriterName(metricsEnabled ? "split" : "").Codec(ECodec::RAW).DirectWriteToPartition(false)
            .BatchFlushInterval(TDuration::Zero()).RetryPolicy(IRetryPolicy::GetFixedIntervalPolicy(TDuration::MilliSeconds(1)));
        settings.ProducerIdPrefix("split").PartitionChooserStrategy(TProducerSettings::EPartitionChooserStrategy::KafkaHash);
        Writer = Client.CreateProducer(settings);
    }

    ~TProducerSplitCloseTest() {
        for (auto& gate : Server.Service.RecoveryDescribeGates) {
            gate.Release.TrySetValue();
        }
    }

    void Write(std::uint32_t partition, std::initializer_list<std::uint64_t> seqNos) {
        for (const auto seqNo : seqNos) {
            auto message = TWriteMessage(partition, "data").SeqNo(seqNo);
            UNIT_ASSERT(Writer->Write(std::move(message)).IsQueued());
        }
    }

    void WaitForResponseCallbacks() {
        auto done = NThreading::NewPromise();
        // The sole response worker must return from its current RPC callback
        // before it can run this barrier.
        CreateInternalInterface(Driver)->PostToResponseQueue([done]() mutable { done.SetValue(); });
        UNIT_ASSERT(done.GetFuture().Wait(Timeout));
    }

    NMetrics::TLabels ErrorLabels(std::string_view status, std::string_view decision) const {
        auto labels = WriterLabels(TopicName, "split");
        labels.emplace(MetricLabel::kStatusCode, status);
        labels.emplace(MetricLabel::kRetryDecision, decision);
        labels.emplace(MetricLabel::kErrorType, kErrorTypeYdb);
        return labels;
    }

    const std::string TopicName;
    TWriterMetricServer Server;
    const std::shared_ptr<TWriterMetricRegistry> Registry = std::make_shared<TWriterMetricRegistry>();
    NThreading::TPromise<void> FirstDescribeProcessed = NThreading::NewPromise();
    TDriver Driver;
    TTopicClient Client;
    std::shared_ptr<IProducer> Writer;
};

} // namespace

Y_UNIT_TEST_SUITE(WriterMetrics) {
    Y_UNIT_TEST(OldestAgeStartsAtAdmissionAndAckDurationAtTransport) {
        TWriterMetricServer server;
        auto registry = std::make_shared<TWriterBufferMetricRegistry>();
        TDriver driver(server.MakeConfig().SetMetricRegistry(registry));
        TTopicClient client(driver);
        auto executor = CreateThreadPoolManagedExecutor(1);
        const auto labels = WriterLabels(Topic, "timed-writer");
        auto writer = client.CreateWriteSession(WriteSettings("held-buffer-delivery", "timed-writer").Codec(ECodec::GZIP).CompressionExecutor(executor));
        Y_DEFER { server.Service.AllowAck.TrySetValue(); };
        auto readAge = [&] { return registry->Observe(MetricName::kTopicWriterSendingOldestAge, labels).value(); };
        WaitUntil([&] { return registry->Observe(MetricName::kTopicWriterSendingOldestAge, labels) == 0.0; });
        auto previous = registry->GetObserver(MetricName::kTopicWriterSendingOldestAge, labels);
        UNIT_ASSERT(previous && previous() == 0.0);
        auto token = WaitForToken(*writer);
        const auto beforeWrite = TWriterMetrics::TClock::now();
        writer->Write(std::move(token), "timed", {}, TInstant::Seconds(10));
        const auto firstAge = readAge();
        WaitUntil([&] { return readAge() > firstAge + 0.2; });
        UNIT_ASSERT(!server.Service.HeldRequest.GetFuture().IsReady());

        WaitUntil([&] {
            executor->RunAllTasks();
            return server.Service.HeldRequest.GetFuture().IsReady();
        });
        const auto ageAtFirstSend = readAge();
        WaitUntil([&] { return readAge() > ageAtFirstSend + 0.025; });
        UNIT_ASSERT(GetAckDurations(*registry, labels).empty());
        server.Service.AllowAck.TrySetValue();
        WaitUntil([&] { return readAge() == 0.0; });
        WaitUntil([&] { return GetAckDurations(*registry, labels).size() == 1; });
        auto elapsed = std::chrono::duration<double>(TWriterMetrics::TClock::now() - beforeWrite).count();
        const auto ackDuration = GetAckDurations(*registry, labels).front();
        UNIT_ASSERT_C(ackDuration >= 0.02 && ackDuration < elapsed - 0.15,
            "ACK duration " << ackDuration << " included pre-send time, total " << elapsed);
        UNIT_ASSERT(writer->Close(Timeout));
        UNIT_ASSERT(!previous());
        UNIT_ASSERT(!registry->Observe(MetricName::kTopicWriterSendingOldestAge, labels));
        UNIT_ASSERT_VALUES_EQUAL(GetAckDurations(*registry, labels).size(), 1);
    }

    Y_UNIT_TEST(AckDurationStartsAtAcceptedRetryAfterInlineTransportRejection) {
        TWriterMetricServer server;
        auto registry = std::make_shared<TWriterBufferMetricRegistry>();
        TDriver driver(server.MakeConfig().SetMetricRegistry(registry));
        auto writer = TTopicClient(driver).CreateWriteSession(WriteSettings("held-buffer-rejected-first", "rejected-first")
            .BatchFlushInterval(TDuration::Hours(1)).BatchFlushMessageCount(2));
        Y_DEFER { server.Service.AllowAck.TrySetValue(); };
        writer->Write(WaitForToken(*writer), "retried body");

        const auto [messageMetrics, rejectedAt] = TWriteSessionMetricsTestHelper::SubmitToCancelledTransport(*writer);
        UNIT_ASSERT(server.Service.HeldRequest.GetFuture().Wait(Timeout));
        WaitUntil([&] { return messageMetrics->FirstSentAt.load() != TWriterMetrics::TClock::time_point{}; });
        UNIT_ASSERT(messageMetrics->FirstSentAt.load() >= rejectedAt);

        server.Service.AllowAck.TrySetValue();
        UNIT_ASSERT(writer->Close(Timeout));
        const auto labels = WriterLabels(Topic, "rejected-first");
        WaitUntil([&] { return GetAckDurations(*registry, labels).size() == 1; });
    }

    Y_UNIT_TEST(ProducerPublishesEntireAckResponseReceivedBeforeClose) {
        CheckProducerAckAcrossClose(true);
    }

    Y_UNIT_TEST(ProducerIgnoresAckResponseReceivedAfterClose) {
        CheckProducerAckAcrossClose(false);
    }

    Y_UNIT_TEST(ProducerObservesAnAckBeforeOrderedDelivery) {
        constexpr std::string_view path = "separate-order";
        TWriterMetricServer server;
        auto registry = std::make_shared<TWriterBufferMetricRegistry>();
        TDriver driver(server.MakeConfig().SetMetricRegistry(registry));
        TTopicClient client(driver);
        TProducerSettings settings;
        settings.Path(std::string(path)).WriterName("ordered-producer").Codec(ECodec::RAW).DirectWriteToPartition(false)
            .BatchFlushInterval(TDuration::Zero());
        settings.ProducerIdPrefix(std::string(path)).AsyncExecutionMode(true)
            .PartitionChooserStrategy(TProducerSettings::EPartitionChooserStrategy::KafkaHash);
        auto writer = client.CreateProducer(settings);
        Y_DEFER { server.Service.AllowAck.TrySetValue(); };
        const auto labels = WriterLabels(path, "ordered-producer");
        auto readAge = [&] { return registry->Observe(MetricName::kTopicWriterSendingOldestAge, labels).value(); };
        WaitUntil([&] { return registry->Observe(MetricName::kTopicWriterSendingOldestAge, labels) == 0.0; });
        UNIT_ASSERT(writer->Write(TWriteMessage(0, "first")).IsQueued());
        UNIT_ASSERT(server.Service.HeldRequest.GetFuture().Wait(Timeout));
        UNIT_ASSERT(writer->Write(TWriteMessage(1, "second")).IsQueued());
        WaitUntil([&] { return GetAckDurations(*registry, labels).size() == 1; });
        UNIT_ASSERT(readAge() > 0);

        server.Service.AllowAck.TrySetValue();
        auto flushed = writer->Flush();
        UNIT_ASSERT(flushed.Wait(Timeout) && flushed.GetValue().IsSuccess());
        WaitUntil([&] { return GetAckDurations(*registry, labels).size() == 2; });
        UNIT_ASSERT_VALUES_EQUAL(readAge(), 0);
        UNIT_ASSERT(writer->Close(Timeout).IsSuccess());
        UNIT_ASSERT(!registry->Observe(MetricName::kTopicWriterSendingOldestAge, labels));
    }

    Y_UNIT_TEST(ProducerWatermarkEndsAnUnsentWriteWithoutAnAckSample) {
        TWriterMetricServer server;
        auto registry = std::make_shared<TWriterBufferMetricRegistry>();
        TDriver driver(server.MakeConfig().SetMetricRegistry(registry));
        auto executor = CreateThreadPoolManagedExecutor(1);
        const auto labels = WriterLabels(Topic, "watermark-producer");
        TProducerSettings settings;
        settings.Path(std::string(Topic)).WriterName("watermark-producer").Codec(ECodec::GZIP)
            .DirectWriteToPartition(false).BatchFlushInterval(TDuration::Zero()).CompressionExecutor(executor);
        settings.ProducerIdPrefix("watermark-producer").AsyncExecutionMode(true);
        auto writer = TTopicClient(driver).CreateProducer(settings);
        auto message = TWriteMessage(0, "unsent").SeqNo(1);
        UNIT_ASSERT(writer->Write(std::move(message)).IsQueued());
        WaitUntil([&] { return executor->GetPlannedCount() > 0; });
        WaitUntil([&] { return registry->Observe(MetricName::kTopicWriterSendingOldestAge, labels).value_or(0) > 0; });
        UNIT_ASSERT(TProducerBufferMetricsTestHelper::GetFirstSentAt(*writer) == TWriterMetrics::TClock::time_point{});
        TProducerBufferMetricsTestHelper::RecoverWatermark(*writer, 1);
        UNIT_ASSERT_VALUES_EQUAL(registry->Observe(MetricName::kTopicWriterSendingOldestAge, labels).value(), 0);
        auto flushed = writer->Flush();
        UNIT_ASSERT(flushed.Wait(Timeout) && flushed.GetValue().IsSuccess());
        UNIT_ASSERT(writer->Close(Timeout).IsSuccess());
        UNIT_ASSERT(GetAckDurations(*registry, labels).empty());
        UNIT_ASSERT(!registry->GetCounter(std::string(MetricName::kTopicWriterWrittenMessages), labels));
    }

    Y_UNIT_TEST(WatermarkAckUsesTheEarliestQualifyingReceiptTime) {
        TWriterMetricServer server;
        auto registry = std::make_shared<TWriterBufferMetricRegistry>();
        TDriver driver(server.MakeConfig().SetMetricRegistry(registry));
        const auto labels = WriterLabels(Topic, "timed-watermark");
        TProducerSettings settings;
        settings.Path(std::string(Topic)).WriterName("timed-watermark").Codec(ECodec::RAW).DirectWriteToPartition(false)
            .BatchFlushInterval(TDuration::Zero());
        settings.ProducerIdPrefix("held-buffer-timed-watermark").AsyncExecutionMode(true);
        auto writer = TTopicClient(driver).CreateProducer(settings);
        Y_DEFER { server.Service.AllowAck.TrySetValue(); };
        auto message = TWriteMessage(0, "first").SeqNo(1);
        UNIT_ASSERT(writer->Write(std::move(message)).IsQueued());
        UNIT_ASSERT(server.Service.HeldRequest.GetFuture().Wait(Timeout));
        WaitUntil([&] {
            return TProducerBufferMetricsTestHelper::GetFirstSentAt(*writer) != TWriterMetrics::TClock::time_point{};
        });
        const auto firstSend = TProducerBufferMetricsTestHelper::GetFirstSentAt(*writer);
        UNIT_ASSERT(firstSend != TWriterMetrics::TClock::time_point{});
        const auto firstReceipt = firstSend + std::chrono::milliseconds(25);
        const auto laterReceipt = firstReceipt + std::chrono::milliseconds(25);
        WaitUntil([&] { return TWriterMetrics::TClock::now() >= laterReceipt; });
        TProducerBufferMetricsTestHelper::RecoverWatermark(*writer, 1, {
            {1, laterReceipt},
            {0, firstSend + std::chrono::milliseconds(5)},
            {1, firstSend - std::chrono::milliseconds(5)},
            {1, firstReceipt},
        });
        WaitUntil([&] { return GetAckDurations(*registry, labels).size() == 1; });
        UNIT_ASSERT_DOUBLES_EQUAL(GetAckDurations(*registry, labels).front(), 0.025, 1e-9);
        UNIT_ASSERT_VALUES_EQUAL(registry->Observe(MetricName::kTopicWriterSendingOldestAge, labels).value(), 0);
        auto flushed = writer->Flush();
        UNIT_ASSERT(flushed.Wait(Timeout) && flushed.GetValue().IsSuccess());
        server.Service.AllowAck.TrySetValue();
        UNIT_ASSERT(writer->Close(Timeout).IsSuccess());
    }

    Y_UNIT_TEST(CachedWatermarkDoesNotInventAnAckTimeForALaterSend) {
        TWriterMetricServer server;
        auto registry = std::make_shared<TWriterBufferMetricRegistry>();
        TDriver driver(server.MakeConfig().SetMetricRegistry(registry));
        const auto labels = WriterLabels("repeated-split", "cached-watermark");
        TProducerSettings settings;
        settings.Path("repeated-split").WriterName("cached-watermark").Codec(ECodec::RAW).DirectWriteToPartition(false)
            .BatchFlushInterval(TDuration::Zero()).RetryPolicy(IRetryPolicy::GetFixedIntervalPolicy(TDuration::MilliSeconds(1)));
        settings.ProducerIdPrefix("repeated-split").AsyncExecutionMode(true);
        auto writer = TTopicClient(driver).CreateProducer(settings);
        Y_DEFER { server.Service.AllowAck.TrySetValue(); };

        auto root = TWriteMessage("key", "root").SeqNo(2);
        UNIT_ASSERT(writer->Write(std::move(root)).IsQueued());
        auto rootFlushed = writer->Flush();
        UNIT_ASSERT(rootFlushed.Wait(Timeout) && rootFlushed.GetValue().IsSuccess());
        WaitUntil([&] { return GetAckDurations(*registry, labels).size() == 1; });
        const auto cached = TProducerBufferMetricsTestHelper::GetCachedWatermark(*writer);
        UNIT_ASSERT(cached);
        UNIT_ASSERT_VALUES_EQUAL(cached->SeqNo, 2);

        auto child = TWriteMessage("key", "child").SeqNo(2);
        UNIT_ASSERT(writer->Write(std::move(child)).IsQueued());
        UNIT_ASSERT(server.Service.HeldRequest.GetFuture().Wait(Timeout));
        WaitUntil([&] {
            return TProducerBufferMetricsTestHelper::GetFirstSentAt(*writer) != TWriterMetrics::TClock::time_point{};
        });
        const auto firstSend = TProducerBufferMetricsTestHelper::GetFirstSentAt(*writer);
        UNIT_ASSERT(cached->ReceivedAt != TWriterMetrics::TClock::time_point{} && cached->ReceivedAt < firstSend);
        server.Service.AllowAck.TrySetValue();
        auto childFlushed = writer->Flush();
        UNIT_ASSERT(childFlushed.Wait(Timeout) && childFlushed.GetValue().IsSuccess());
        const auto reused = TProducerBufferMetricsTestHelper::GetCachedWatermark(*writer);
        UNIT_ASSERT(reused);
        UNIT_ASSERT(reused->ReceivedAt == cached->ReceivedAt);
        UNIT_ASSERT_VALUES_EQUAL(registry->Observe(MetricName::kTopicWriterSendingOldestAge, labels).value(), 0);
        // An identifiable sample subsequently queued on the same publisher
        // supplies a barrier independent of counter publication order.
        TProducerBufferMetricsTestHelper::RecordAckMarker(*writer, std::chrono::milliseconds(42));
        WaitUntil([&] {
            const auto samples = GetAckDurations(*registry, labels);
            return samples.size() >= 2 && samples.back() == 0.042;
        });
        UNIT_ASSERT_VALUES_EQUAL(GetAckDurations(*registry, labels).size(), 2);
        UNIT_ASSERT(writer->Close(Timeout).IsSuccess());
        WaitUntil([&] {
            auto written = registry->GetCounter(std::string(MetricName::kTopicWriterWrittenMessages), labels);
            return written && written->Get() == 2;
        });
    }

    Y_UNIT_TEST(RecordsAllAckSamplesFromConsecutiveLargeBatchesWhilePublisherIsStalled) {
        using TMetrics = TWriterMetrics;
        auto publishing = NThreading::NewPromise();
        auto resume = NThreading::NewPromise();
        auto registry = std::make_shared<TWriterBufferMetricRegistry>(nullptr,
            [publishing, resume](std::string_view name, const NMetrics::TLabels&, size_t attempt) mutable {
                if (name == MetricName::kTopicWriterMessageAckDuration && attempt == 1) {
                    publishing.TrySetValue();
                    UNIT_ASSERT(resume.GetFuture().Wait(Timeout));
                }
                return true;
            });
        Y_DEFER { resume.TrySetValue(); };
        const auto labels = WriterLabels(Topic, "ack-batch-burst");
        auto metrics = TMetrics::Create(WriteSettings("ack-batch-burst", "ack-batch-burst"), registry, TMetrics::CreateExecutor());
        UNIT_ASSERT(metrics);
        const auto seedTime = TMetrics::TClock::now();
        auto seed = TMetrics::MakeMessageMetrics();
        UNIT_ASSERT(seed);
        seed->FirstSentAt.store(seedTime);
        TMetrics::TAckBatch seedBatch;
        metrics->CollectAcknowledgement(seedBatch, seed, seedTime, true);
        metrics->RecordAckBatch(std::move(seedBatch));
        UNIT_ASSERT(publishing.GetFuture().Wait(Timeout));

        constexpr size_t BatchCount = 4;
        const auto firstSend = TMetrics::TClock::now();
        metrics->RecordAccepted(1, firstSend, firstSend);
        for (size_t batchIndex = 0; batchIndex < BatchCount; ++batchIndex) {
            TMetrics::TAckBatch batch;
            const auto confirmedAt = firstSend + std::chrono::milliseconds(25 + batchIndex);
            for (size_t i = 0; i < LargeBatchSize; ++i) {
                auto message = TMetrics::MakeMessageMetrics();
                UNIT_ASSERT(message);
                message->FirstSentAt.store(firstSend);
                metrics->CollectAcknowledgement(batch, message, confirmedAt, true);
            }
            metrics->RecordAckBatch(std::move(batch));
        }
        resume.TrySetValue();

        WaitUntil([&] { return GetAckDurations(*registry, labels).size() == 1 + BatchCount * LargeBatchSize; });
        const auto samples = GetAckDurations(*registry, labels);
        for (size_t batchIndex = 0; batchIndex < BatchCount; ++batchIndex) {
            double elapsed = std::chrono::duration<double>(std::chrono::milliseconds(25 + batchIndex)).count();
            for (size_t i = 0; i < LargeBatchSize; ++i) {
                UNIT_ASSERT_VALUES_EQUAL(samples[1 + batchIndex * LargeBatchSize + i], elapsed);
            }
        }
        UNIT_ASSERT_VALUES_EQUAL(registry->GetWaits(labels).size(), 1);
        const auto written = registry->GetCounter(std::string(MetricName::kTopicWriterWrittenMessages), labels);
        UNIT_ASSERT(written);
        UNIT_ASSERT_VALUES_EQUAL(written->Get(), 1 + BatchCount * LargeBatchSize);
    }

    Y_UNIT_TEST(AcknowledgesEverySampleInLargeIdenticalDurationRuns) {
        constexpr size_t FirstRun = 65537;
        constexpr size_t SecondRun = 11;
        constexpr auto age = MetricName::kTopicWriterSendingOldestAge;
        auto registry = std::make_shared<TWriterBufferMetricRegistry>();
        const auto labels = WriterLabels(Topic, "huge-ack");
        auto metrics = TWriterMetrics::Create(WriteSettings("huge-ack", "huge-ack"), registry,
            TWriterMetrics::CreateExecutor());
        UNIT_ASSERT(metrics);
        metrics->StartOldestAgeGauge();
        WaitUntil([&] { return registry->Observe(age, labels) == 0.0; });

        const auto receivedAt = TWriterMetrics::TClock::now() + std::chrono::seconds(1);
        TWriterMetrics::TAckBatch batch;
        for (size_t i = 0; i < FirstRun + SecondRun; ++i) {
            auto message = TWriterMetrics::MakeMessageMetrics();
            UNIT_ASSERT(message);
            TWriterMetrics::TAdmission admission(metrics.get(), message);
            admission.Commit();
            const auto duration = i < FirstRun ? std::chrono::milliseconds(25) : std::chrono::milliseconds(35);
            message->FirstSentAt.store(receivedAt - duration);
            metrics->CollectAcknowledgement(batch, message, receivedAt, true);
        }
        UNIT_ASSERT(registry->Observe(age, labels).value() > 0);
        metrics->RecordAckBatch(std::move(batch));
        UNIT_ASSERT(registry->Observe(age, labels) == 0.0);
        WaitUntil([&] { return GetAckDurations(*registry, labels).size() == FirstRun + SecondRun; });
        const auto samples = GetAckDurations(*registry, labels);
        UNIT_ASSERT_VALUES_EQUAL(std::count(samples.begin(), samples.end(), 0.025), FirstRun);
        UNIT_ASSERT_VALUES_EQUAL(std::count(samples.begin(), samples.end(), 0.035), SecondRun);
        metrics->StopOldestAgeGauge();
    }

    Y_UNIT_TEST(AckHistogramPreservesDistinctDurationsAcrossAStalledExportAndClose) {
        constexpr size_t sampleCount = 65541;
        auto publishing = NThreading::NewPromise();
        auto resume = NThreading::NewPromise();
        auto registry = std::make_shared<TWriterBufferMetricRegistry>(nullptr, nullptr, nullptr,
            [publishing, resume](auto histogram) {
                return std::make_shared<TGatedAckHistogram>(std::move(histogram), publishing, resume.GetFuture());
            });
        Y_DEFER { resume.TrySetValue(); };
        const auto labels = WriterLabels(Topic, "ack-backlog");
        auto executor = TWriterMetrics::CreateExecutor();
        auto metrics = TWriterMetrics::Create(WriteSettings("ack-backlog", "ack-backlog"), registry, executor);
        UNIT_ASSERT(metrics);
        RecordAckSamples(*metrics, 1, std::chrono::milliseconds(0));
        UNIT_ASSERT(publishing.GetFuture().Wait(Timeout));

        TWriterMetrics::TAckBatch batch;
        const auto receivedAt = TWriterMetrics::TClock::now();
        std::vector<double> expected{0};
        expected.reserve(sampleCount);
        for (size_t i = 1; i < sampleCount; ++i) {
            auto message = TWriterMetrics::MakeMessageMetrics();
            UNIT_ASSERT(message);
            const auto sentAt = receivedAt - std::chrono::microseconds(470 * i);
            expected.push_back(std::chrono::duration<double>(receivedAt - sentAt).count());
            message->FirstSentAt.store(sentAt);
            metrics->CollectAcknowledgement(batch, message, receivedAt, true);
        }
        metrics->RecordAckBatch(std::move(batch));
        metrics.reset();
        UNIT_ASSERT(!TWriterMetrics::Flush(executor, TDuration::Zero()));
        UNIT_ASSERT(GetAckDurations(*registry, labels).empty());
        resume.SetValue();
        UNIT_ASSERT(TWriterMetrics::Flush(executor, Timeout));

        UNIT_ASSERT_VALUES_EQUAL(GetAckDurations(*registry, labels), expected);
        auto written = registry->GetCounter(std::string(MetricName::kTopicWriterWrittenMessages), labels);
        UNIT_ASSERT(written);
        UNIT_ASSERT_VALUES_EQUAL(written->Get(), sampleCount);
    }

    Y_UNIT_TEST(FinalAckHistogramRetainsAllSamplesAcrossRegistrationFailures) {
        constexpr auto ack = MetricName::kTopicWriterMessageAckDuration;
        auto registry = std::make_shared<TWriterBufferMetricRegistry>(nullptr,
            [](std::string_view name, const NMetrics::TLabels&, size_t attempt) {
                if (name == MetricName::kTopicWriterMessageAckDuration && attempt == 2) {
                    throw std::runtime_error("Histogram registration failed");
                }
                return name != MetricName::kTopicWriterMessageAckDuration || attempt > 2;
            });
        const auto labels = WriterLabels(Topic, "retry-final-ack");
        TMetricBufferSettings bufferSettings;
        bufferSettings.ThreadPendingLimit = 2;
        auto buffered = CreateBufferedMetricRegistry(CreateBufferedMetricRegistry(registry, bufferSettings), bufferSettings);
        auto executor = TWriterMetrics::CreateExecutor();
        auto metrics = TWriterMetrics::Create(WriteSettings("retry-final-ack", "retry-final-ack"), buffered, executor);
        UNIT_ASSERT(metrics);
        RecordAckSamples(*metrics, 5);
        metrics.reset();
        UNIT_ASSERT(TWriterMetrics::Flush(executor, Timeout));
        UNIT_ASSERT_VALUES_EQUAL(GetAckDurations(*registry, labels),
            (std::vector<double>{0.001, 0.002, 0.003, 0.004, 0.005}));
        UNIT_ASSERT_VALUES_EQUAL(registry->GetAttempts(ack, labels).size(), 3);
    }

    Y_UNIT_TEST(LegacyAckHistogramKeepsUnattemptedTailAfterWriterRelease) {
        auto registry = std::make_shared<TWriterBufferMetricRegistry>(nullptr, nullptr, nullptr,
            [](auto histogram) { return std::make_shared<TPartiallyFailingHistogram>(std::move(histogram)); });
        const auto labels = WriterLabels(Topic, "partial-final-ack");
        auto executor = TWriterMetrics::CreateExecutor();
        auto metrics = TWriterMetrics::Create(WriteSettings("partial-final-ack", "partial-final-ack"), registry, executor);
        UNIT_ASSERT(metrics);
        constexpr size_t sampleCount = 2050;
        RecordAckSamples(*metrics, sampleCount);
        metrics.reset();
        UNIT_ASSERT(TWriterMetrics::Flush(executor, Timeout));

        std::vector<double> expected;
        for (size_t i = 1; i <= sampleCount; ++i) {
            if (i != 2) {
                expected.push_back(std::chrono::duration<double>(std::chrono::milliseconds(i)).count());
            }
        }
        UNIT_ASSERT_VALUES_EQUAL(GetAckDurations(*registry, labels), expected);
    }

    Y_UNIT_TEST(RecordsEveryAckDurationInOneLargeKafkaBatch) {
        TWriterMetricServer server;
        auto registry = std::make_shared<TWriterMetricRegistry>(nullptr, nullptr, TWriterMetricRegistry::EBytesCounter::Bulk, 1024);
        TDriver driver(server.MakeConfig().SetMetricRegistry(registry));
        TTopicClient client(driver);
        auto writer = client.CreateWriteSession(WriteSettings("large-kafka-packed", "large-kafka-packed")
            .Codec(ECodec::KAFKA_BATCH)
            .BatchFlushInterval(TDuration::Hours(1))
            .BatchFlushMessageCount(LargeBatchSize));
        for (std::uint32_t i = 0; i < LargeBatchSize; ++i) {
            writer->Write(WaitForToken(*writer), "value");
        }
        auto flushed = writer->Flush();
        UNIT_ASSERT(flushed.Wait(Timeout) && flushed.GetValue());
        UNIT_ASSERT(writer->Close(Timeout));
        const auto labels = WriterLabels(Topic, "large-kafka-packed");
        WaitUntil([&] { return GetAckDurations(*registry, labels).size() == LargeBatchSize; });
        AssertWritten(*registry, labels, LargeBatchSize, 5 * LargeBatchSize);
    }

    Y_UNIT_TEST(BlockingWriterReportsEncodedBudgetAndRecordsOnlyAdmittedWait) {
        TWriterMetricServer server;
        auto registry = std::make_shared<TWriterBufferMetricRegistry>();
        TDriver driver(server.MakeConfig().SetMetricRegistry(registry));
        TTopicClient client(driver);
        const auto labels = WriterLabels(Topic, "writer-buffer");
        auto writer = client.CreateSimpleBlockingWriteSession(WriteSettings("held-buffer", "writer-buffer").MaxMemoryUsage(4));
        Y_DEFER { server.Service.AllowAck.TrySetValue(); };

        WaitUntil([&] {
            return registry->Observe(MetricName::kTopicWriterBufferUsedBytes, labels) == 0.0
                && registry->Observe(MetricName::kTopicWriterBufferLimitBytes, labels) == 4.0;
        });
        // Hold the initial token until the blocking call has entered WaitForToken.
        // Consuming it below starts that call's buffer wait with the encoded write.
        auto& stream = TBlockingWriterBufferMetricsTestHelper::GetWriter(*writer);
        auto firstToken = WaitForToken(stream);
        auto waiting = std::async(std::launch::async, [&] {
            return writer->Write("admitted", std::nullopt, std::nullopt, Timeout);
        });
        Y_DEFER { server.Service.AllowAck.TrySetValue(); };
        WaitUntil([&] { return TBlockingWriterBufferMetricsTestHelper::GetWaiterCount(*writer) == 1; });
        stream.WriteEncoded(std::move(firstToken), TWriteMessage::CompressedMessage("encoded", ECodec::GZIP, 77));
        UNIT_ASSERT(server.Service.HeldRequest.GetFuture().Wait(Timeout));
        WaitUntil([&] { return registry->Observe(MetricName::kTopicWriterBufferUsedBytes, labels) == 7.0; });
        UNIT_ASSERT(!writer->Write("timeout", std::nullopt, std::nullopt, TDuration::MilliSeconds(20)));
        UNIT_ASSERT(registry->GetWaits(labels).empty());
        server.Service.AllowAck.TrySetValue();
        UNIT_ASSERT(waiting.wait_for(std::chrono::seconds(15)) == std::future_status::ready && waiting.get());
        WaitUntil([&] { return registry->Observe(MetricName::kTopicWriterBufferUsedBytes, labels) == 0.0; });
        UNIT_ASSERT(writer->Close(Timeout));
        UNIT_ASSERT(!registry->Observe(MetricName::kTopicWriterBufferUsedBytes, labels));
        UNIT_ASSERT(!registry->Observe(MetricName::kTopicWriterBufferLimitBytes, labels));
        WaitUntil([&] { return !registry->GetWaits(labels).empty(); });
        const auto waits = registry->GetWaits(labels);
        UNIT_ASSERT_VALUES_EQUAL(waits.size(), 1);
        UNIT_ASSERT(waits.front() > 0);
    }

    Y_UNIT_TEST(FlushWriterMetricsWaitsForBufferWaitRegistrationRecoveryAfterClose) {
        TWriterMetricServer server;
        auto histogramStarted = NThreading::NewPromise();
        auto closeComplete = NThreading::NewPromise();
        auto registrationRecovered = NThreading::NewPromise();
        auto unblock = NThreading::NewPromise();
        auto registry = std::make_shared<TWriterBufferMetricRegistry>(nullptr,
            [histogramStarted, closeComplete, registrationRecovered, unblock](
                std::string_view name, const NMetrics::TLabels&, size_t attempt) mutable {
                if (name != MetricName::kTopicWriterBufferWaitDuration) {
                    return name != MetricName::kTopicWriterBufferUsedBytes;
                }
                if (attempt == 1) {
                    histogramStarted.TrySetValue();
                    closeComplete.GetFuture().Wait(Timeout * 4);
                }
                if (attempt <= 5) {
                    if (attempt % 2 == 0) {
                        throw std::runtime_error("Histogram registration failed");
                    }
                    return false;
                }
                registrationRecovered.TrySetValue();
                unblock.GetFuture().Wait(Timeout * 4);
                return true;
            });
        TDriver driver(server.MakeConfig().SetMetricRegistry(registry));
        TTopicClient client(driver);
        const auto labels = WriterLabels(Topic, "flush-buffer-wait");
        auto writer = client.CreateSimpleBlockingWriteSession(WriteSettings("held-buffer-flush", "flush-buffer-wait").MaxMemoryUsage(4));
        Y_DEFER { server.Service.AllowAck.TrySetValue(); };
        auto& stream = TBlockingWriterBufferMetricsTestHelper::GetWriter(*writer);
        auto firstToken = WaitForToken(stream);
        auto waiting = std::async(std::launch::async, [&] {
            return writer->Write("admitted", std::nullopt, std::nullopt, Timeout);
        });
        Y_DEFER {
            server.Service.AllowAck.TrySetValue();
            closeComplete.TrySetValue();
            unblock.TrySetValue();
        };
        WaitUntil([&] { return TBlockingWriterBufferMetricsTestHelper::GetWaiterCount(*writer) == 1; });
        stream.Write(std::move(firstToken), "oversize");
        UNIT_ASSERT(server.Service.HeldRequest.GetFuture().Wait(Timeout));
        WaitUntil([&] {
            return registry->Observe(MetricName::kTopicWriterBufferLimitBytes, labels) == 4.0
                && registry->Observe(MetricName::kTopicWriterSendingOldestAge, labels).value_or(0) > 0;
        });
        // The rejected registration of the active used gauge does not keep Flush pending.
        UNIT_ASSERT(client.FlushWriterMetrics(Timeout));
        server.Service.AllowAck.TrySetValue();
        UNIT_ASSERT(waiting.wait_for(std::chrono::seconds(15)) == std::future_status::ready && waiting.get());
        UNIT_ASSERT(histogramStarted.GetFuture().Wait(Timeout));
        UNIT_ASSERT(writer->Close(Timeout));
        writer.reset();

        UNIT_ASSERT(!client.FlushWriterMetrics(TDuration::Zero()));
        UNIT_ASSERT(!client.FlushWriterMetrics(TDuration::MilliSeconds(5)));
        closeComplete.SetValue();
        UNIT_ASSERT(registrationRecovered.GetFuture().Wait(Timeout));
        UNIT_ASSERT(!client.FlushWriterMetrics(TDuration::Zero()));
        UNIT_ASSERT(registry->GetWaits(labels).empty());
        unblock.SetValue();
        UNIT_ASSERT(client.FlushWriterMetrics(Timeout));
        const auto waits = registry->GetWaits(labels);
        UNIT_ASSERT_VALUES_EQUAL(waits.size(), 1u);
        UNIT_ASSERT(waits.front() > 0);
        UNIT_ASSERT_VALUES_EQUAL(registry->GetRetiredCount(), 2u);
        UNIT_ASSERT_VALUES_EQUAL(registry->GetAttempts(MetricName::kTopicWriterBufferWaitDuration, labels).size(), 6u);
    }

    Y_UNIT_TEST(BlockingWriteTimeoutIsIndependentOfSynchronousCompression) {
        TWriterMetricServer server;
        auto registry = std::make_shared<TWriterBufferMetricRegistry>();
        TDriver driver(server.MakeConfig().SetMetricRegistry(registry));
        TTopicClient client(driver);
        auto entered = NThreading::NewPromise();
        auto release = NThreading::NewPromise();
        constexpr auto codec = static_cast<ECodec>(static_cast<std::uint32_t>(ECodec::CUSTOM) + 171);
        TCodecMap::GetTheCodecMap().Set(static_cast<ui32>(codec), std::make_unique<TGatedWriterCodec>(entered, release.GetFuture()));
        auto writer = client.CreateSimpleBlockingWriteSession(WriteSettings("compression-gate", "compression-gate")
            .Codec(codec).MaxMemoryUsage(4).BatchFlushMessageCount(10).BatchFlushSizeBytes(1 << 20)
            .BatchFlushInterval(TDuration::MilliSeconds(100)).CompressionExecutor(CreateSyncExecutor()));
        Y_DEFER { release.TrySetValue(); };
        UNIT_ASSERT(writer->Write("oversize", std::nullopt, std::nullopt, Timeout));
        UNIT_ASSERT(entered.GetFuture().Wait(Timeout));
        auto second = std::async(std::launch::async, [&] {
            return writer->Write("timeout", std::nullopt, std::nullopt, TDuration::MilliSeconds(10));
        });
        const auto status = second.wait_for(std::chrono::seconds(2));
        release.TrySetValue();
        UNIT_ASSERT_C(status == std::future_status::ready, "Write timed out while trying to enter the compression lock");
        UNIT_ASSERT(!second.get());
        UNIT_ASSERT(writer->Close(Timeout));
        UNIT_ASSERT(registry->GetWaits(WriterLabels(Topic, "compression-gate")).empty());
    }

    Y_UNIT_TEST(BlockingWritesStartWaitingWhenAnotherCallFillsTheBudget) {
        TWriterMetricServer server;
        auto registry = std::make_shared<TWriterBufferMetricRegistry>();
        TDriver driver(server.MakeConfig().SetMetricRegistry(registry));
        TTopicClient client(driver);
        const auto labels = WriterLabels(Topic, "competing-writer");
        auto writer = client.CreateSimpleBlockingWriteSession(WriteSettings("held-buffer-compete", "competing-writer").MaxMemoryUsage(4));
        Y_DEFER {
            server.Service.AllowInit.TrySetValue();
            server.Service.AllowAck.TrySetValue();
        };
        UNIT_ASSERT(server.Service.InitHeld.GetFuture().Wait(Timeout));
        const auto write = [&] { return writer->Write("oversize", std::nullopt, std::nullopt, Timeout); };
        auto first = std::async(std::launch::async, write);
        auto second = std::async(std::launch::async, write);
        Y_DEFER {
            server.Service.AllowInit.TrySetValue();
            server.Service.AllowAck.TrySetValue();
        };
        WaitUntil([&] { return TBlockingWriterBufferMetricsTestHelper::GetWaiterCount(*writer) == 2; });
        WaitUntil([&] { return registry->Observe(MetricName::kTopicWriterBufferUsedBytes, labels) == 0.0; });
        server.Service.AllowInit.TrySetValue();
        UNIT_ASSERT(server.Service.HeldRequest.GetFuture().Wait(Timeout));
        UNIT_ASSERT(registry->GetWaits(labels).empty());
        server.Service.AllowAck.TrySetValue();
        UNIT_ASSERT(first.wait_for(std::chrono::seconds(15)) == std::future_status::ready && first.get());
        UNIT_ASSERT(second.wait_for(std::chrono::seconds(15)) == std::future_status::ready && second.get());
        UNIT_ASSERT(writer->Close(Timeout));
        WaitUntil([&] { return !registry->GetWaits(labels).empty(); });
        const auto waits = registry->GetWaits(labels);
        UNIT_ASSERT_VALUES_EQUAL(waits.size(), 1);
        UNIT_ASSERT(waits.front() > 0);
    }

    Y_UNIT_TEST(TerminalWriterStopsPublishingWhileTheObjectIsAlive) {
        TWriterMetricServer server;
        auto registry = std::make_shared<TWriterBufferMetricRegistry>();
        TDriver driver(server.MakeConfig().SetMetricRegistry(registry));
        TTopicClient client(driver);
        const auto labels = WriterLabels(Topic, "reused-buffer");
        auto writer = client.CreateWriteSession(WriteSettings("held-buffer-terminal", "reused-buffer").MaxMemoryUsage(4));
        Y_DEFER { server.Service.AllowAck.TrySetValue(); };
        writer->Write(WaitForToken(*writer), "oversize");
        UNIT_ASSERT(server.Service.HeldRequest.GetFuture().Wait(Timeout));
        WaitUntil([&] {
            return registry->Observe(MetricName::kTopicWriterBufferLimitBytes, labels) == 4.0
                && registry->Observe(MetricName::kTopicWriterSendingOldestAge, labels).value_or(0) > 0;
        });
        auto previous = registry->GetObserver(MetricName::kTopicWriterBufferLimitBytes, labels);
        auto previousAge = registry->GetObserver(MetricName::kTopicWriterSendingOldestAge, labels);
        UNIT_ASSERT(previous && previous() == 4.0);
        UNIT_ASSERT(previousAge && previousAge().value() > 0.0);
        server.Service.AllowAck.TrySetValue();
        UNIT_ASSERT_VALUES_EQUAL(WaitForClose(*writer).GetStatus(), EStatus::BAD_REQUEST);
        UNIT_ASSERT(!previous());
        UNIT_ASSERT(!previousAge());
        UNIT_ASSERT(GetAckDurations(*registry, labels).empty());

        auto replacement = client.CreateWriteSession(WriteSettings("replacement-buffer", "reused-buffer").MaxMemoryUsage(9));
        WaitUntil([&] {
            return registry->Observe(MetricName::kTopicWriterBufferLimitBytes, labels) == 9.0
                && registry->Observe(MetricName::kTopicWriterSendingOldestAge, labels) == 0.0;
        });
        UNIT_ASSERT(!previous());
        UNIT_ASSERT(!previousAge());
        UNIT_ASSERT(replacement->Close(Timeout));
    }

    Y_UNIT_TEST(DirectDescribeFailureDeactivatesGaugesBeforeTerminalEvent) {
        TWriterMetricServer server;
        auto registry = std::make_shared<TWriterBufferMetricRegistry>();
        auto abortStarted = NThreading::NewPromise();
        auto allowAbort = NThreading::NewPromise();
        TDriver driver(server.MakeConfig().SetMetricRegistry(registry).SetLog(
            std::make_unique<TGateWriterAbortLog>(abortStarted, allowAbort.GetFuture())));
        TTopicClient client(driver);
        const auto labels = WriterLabels(TerminalDescribeTopic, "terminal-describe");
        auto writer = client.CreateWriteSession(WriteSettings("terminal-describe", "terminal-describe")
            .Path(std::string(TerminalDescribeTopic)).PartitionId(0).DirectWriteToPartition(true).MaxMemoryUsage(4)
            .RetryPolicy(IRetryPolicy::GetNoRetryPolicy()));
        Y_DEFER {
            server.Service.TerminalDescribeGate.Release.TrySetValue();
            allowAbort.TrySetValue();
        };
        UNIT_ASSERT(server.Service.TerminalDescribeGate.Entered.GetFuture().Wait(Timeout));
        WaitUntil([&] {
            return registry->Observe(MetricName::kTopicWriterBufferUsedBytes, labels) == 0.0
                && registry->Observe(MetricName::kTopicWriterBufferLimitBytes, labels) == 4.0
                && registry->Observe(MetricName::kTopicWriterSendingOldestAge, labels) == 0.0;
        });
        const auto used = registry->GetObserver(MetricName::kTopicWriterBufferUsedBytes, labels);
        const auto limit = registry->GetObserver(MetricName::kTopicWriterBufferLimitBytes, labels);
        const auto oldest = registry->GetObserver(MetricName::kTopicWriterSendingOldestAge, labels);
        UNIT_ASSERT(used && limit && oldest);
        server.Service.TerminalDescribeGate.Release.SetValue();
        UNIT_ASSERT(abortStarted.GetFuture().Wait(Timeout));

        // The abort log gates teardown on the RPC thread, after the fatal
        // event has become visible to a public nonblocking GetEvent call.
        const auto event = writer->GetEvent(false);
        UNIT_ASSERT(event);
        const auto* terminal = std::get_if<TSessionClosedEvent>(&*event);
        UNIT_ASSERT(terminal);
        UNIT_ASSERT_VALUES_EQUAL(terminal->GetStatus(), EStatus::BAD_REQUEST);
        UNIT_ASSERT(!used());
        UNIT_ASSERT(!limit());
        UNIT_ASSERT(!oldest());
    }

    Y_UNIT_TEST(ProducerReportsActualBudgetAndOneAdmittedWait) {
        TWriterMetricServer server;
        auto registry = std::make_shared<TWriterBufferMetricRegistry>();
        TDriver driver(server.MakeConfig().SetMetricRegistry(registry));
        TTopicClient client(driver);
        const auto labels = WriterLabels(Topic, "producer-buffer");
        TProducerSettings settings;
        settings.Path(std::string(Topic)).WriterName("producer-buffer").Codec(ECodec::RAW).MaxMemoryUsage(9);
        settings.ProducerIdPrefix("held-buffer-producer").MaxBlockTimeout(Timeout).AsyncExecutionMode(true);
        auto producer = client.CreateProducer(settings);
        Y_DEFER { server.Service.AllowAck.TrySetValue(); };
        WaitUntil([&] {
            return registry->Observe(MetricName::kTopicWriterBufferUsedBytes, labels) == 0.0
                && registry->Observe(MetricName::kTopicWriterBufferLimitBytes, labels) == 4.0;
        });
        UNIT_ASSERT(producer->Write(TWriteMessage("oversize")).IsQueued());
        UNIT_ASSERT(server.Service.HeldRequest.GetFuture().Wait(Timeout));
        UNIT_ASSERT_VALUES_EQUAL(registry->Observe(MetricName::kTopicWriterBufferUsedBytes, labels).value(), 8);
        UNIT_ASSERT_VALUES_EQUAL(registry->Observe(MetricName::kTopicWriterBufferLimitBytes, labels).value(), 4);

        auto waiting = std::async(std::launch::async, [&] { return producer->Write(TWriteMessage(0, "waiting")); });
        Y_DEFER { server.Service.AllowAck.TrySetValue(); };
        // Observe actual repeated refusals so the sample covers several
        // backoff intervals and the ACK cannot race ahead of the first refusal.
        WaitUntil([&] { return TProducerBufferMetricsTestHelper::GetFailedReservations(*producer) >= 6; });
        UNIT_ASSERT(registry->GetWaits(labels).empty());
        server.Service.AllowAck.TrySetValue();
        UNIT_ASSERT(waiting.wait_for(std::chrono::seconds(15)) == std::future_status::ready);
        UNIT_ASSERT(waiting.get().IsQueued());
        auto flushed = producer->Flush();
        UNIT_ASSERT(flushed.Wait(Timeout) && flushed.GetValue().IsSuccess());
        WaitUntil([&] { return registry->Observe(MetricName::kTopicWriterBufferUsedBytes, labels) == 0.0; });
        UNIT_ASSERT(producer->Close(Timeout).IsSuccess());
        UNIT_ASSERT(!registry->Observe(MetricName::kTopicWriterBufferUsedBytes, labels));
        UNIT_ASSERT(!registry->Observe(MetricName::kTopicWriterBufferLimitBytes, labels));
        WaitUntil([&] { return !registry->GetWaits(labels).empty(); });
        const auto waits = registry->GetWaits(labels);
        UNIT_ASSERT_VALUES_EQUAL(waits.size(), 1);
        UNIT_ASSERT_C(waits.front() >= 0.02 && waits.front() < 15.0, "expected duration in seconds, got " << waits.front());
    }

    Y_UNIT_TEST(ProducerObservesBudgetThroughGracefulDrain) {
        TWriterMetricServer server;
        auto registry = std::make_shared<TWriterBufferMetricRegistry>();
        TDriver driver(server.MakeConfig().SetMetricRegistry(registry));
        TTopicClient client(driver);
        const auto labels = WriterLabels(Topic, "draining-producer");
        TProducerSettings settings;
        settings.Path(std::string(Topic)).WriterName("draining-producer").Codec(ECodec::RAW).MaxMemoryUsage(9);
        settings.ProducerIdPrefix("held-buffer-drain").AsyncExecutionMode(true);
        auto producer = client.CreateProducer(settings);
        Y_DEFER { server.Service.AllowAck.TrySetValue(); };
        UNIT_ASSERT(producer->Write(TWriteMessage("oversize")).IsQueued());
        UNIT_ASSERT(server.Service.HeldRequest.GetFuture().Wait(Timeout));
        auto closing = std::async(std::launch::async, [&] { return producer->Close(Timeout); });
        Y_DEFER { server.Service.AllowAck.TrySetValue(); };
        WaitUntil([&] {
            return TProducerBufferMetricsTestHelper::IsClosing(*producer)
                && registry->Observe(MetricName::kTopicWriterBufferLimitBytes, labels) == 4.0
                && registry->Observe(MetricName::kTopicWriterSendingOldestAge, labels).value_or(0) > 0;
        });
        UNIT_ASSERT_VALUES_EQUAL(registry->Observe(MetricName::kTopicWriterBufferUsedBytes, labels).value(), 8);
        UNIT_ASSERT_VALUES_EQUAL(registry->Observe(MetricName::kTopicWriterBufferLimitBytes, labels).value(), 4);
        server.Service.AllowAck.TrySetValue();
        UNIT_ASSERT(closing.wait_for(std::chrono::seconds(15)) == std::future_status::ready);
        UNIT_ASSERT(closing.get().IsSuccess());
        UNIT_ASSERT(!registry->Observe(MetricName::kTopicWriterBufferUsedBytes, labels));
        UNIT_ASSERT(!registry->Observe(MetricName::kTopicWriterSendingOldestAge, labels));
    }

    Y_UNIT_TEST(ProducerGaugesAreInactiveInTerminalHandler) {
        struct TCloseObservation {
            EStatus Status;
            std::optional<double> UsedBytes;
            std::optional<double> LimitBytes;
            std::optional<double> OldestAge;
        };

        TWriterMetricServer server;
        auto registry = std::make_shared<TWriterBufferMetricRegistry>();
        TDriver driver(server.MakeConfig().SetMetricRegistry(registry));
        TTopicClient client(driver);
        const auto labels = WriterLabels(Topic, "terminal-buffer-producer");
        auto atClose = NThreading::NewPromise<TCloseObservation>();
        TProducerSettings settings;
        settings.Path(std::string(Topic)).WriterName("terminal-buffer-producer").Codec(ECodec::RAW).MaxMemoryUsage(9);
        settings.ProducerIdPrefix("terminal-buffer-producer");
        settings.EventHandlers_.HandlersExecutor(CreateSyncExecutor()).SessionClosedHandler(
            [registry, labels, atClose](const TSessionClosedEvent& event) mutable {
                atClose.TrySetValue(TCloseObservation{
                    event.GetStatus(),
                    registry->Observe(MetricName::kTopicWriterBufferUsedBytes, labels),
                    registry->Observe(MetricName::kTopicWriterBufferLimitBytes, labels),
                    registry->Observe(MetricName::kTopicWriterSendingOldestAge, labels),
                });
            });
        auto producer = client.CreateProducer(settings);
        WaitUntil([&] {
            return registry->Observe(MetricName::kTopicWriterBufferUsedBytes, labels) == 0.0
                && registry->Observe(MetricName::kTopicWriterBufferLimitBytes, labels) == 4.0
                && registry->Observe(MetricName::kTopicWriterSendingOldestAge, labels) == 0.0;
        });

        UNIT_ASSERT(producer->Close(Timeout).IsSuccess());
        const auto observation = atClose.GetFuture();
        UNIT_ASSERT(observation.Wait(Timeout));
        UNIT_ASSERT_VALUES_EQUAL(observation.GetValue().Status, EStatus::SUCCESS);
        UNIT_ASSERT(!observation.GetValue().UsedBytes);
        UNIT_ASSERT(!observation.GetValue().LimitBytes);
        UNIT_ASSERT(!observation.GetValue().OldestAge);
    }

    Y_UNIT_TEST(BufferWaitBacklogPreservesOriginalSamplesWhilePublishingIsStalled) {
        auto publishing = NThreading::NewPromise();
        auto resume = NThreading::NewPromise();
        auto registry = std::make_shared<TWriterBufferMetricRegistry>(nullptr,
            [publishing, resume](std::string_view name, const NMetrics::TLabels&, size_t) mutable {
                if (name == MetricName::kTopicWriterBufferWaitDuration) {
                    publishing.TrySetValue();
                    resume.GetFuture().Wait(Timeout * 4);
                }
                return true;
            });
        const auto labels = WriterLabels(Topic, "wait-backlog");
        auto executor = TWriterMetrics::CreateExecutor();
        auto metrics = TWriterMetrics::Create(WriteSettings("wait-backlog", "wait-backlog"), registry, executor);
        UNIT_ASSERT(metrics);
        Y_DEFER { resume.TrySetValue(); };

        constexpr size_t writes = 9001;
        const auto acceptedAt = TWriterMetrics::TClock::now();
        std::vector<double> expected;
        expected.reserve(writes);
        for (size_t i = 0; i < writes; ++i) {
            // Vary the duration within and across buckets, straddling several
            // of the defaults while retaining every raw value.
            const auto elapsed = std::chrono::microseconds(1 + i * (1 + i % 7));
            const auto began = acceptedAt - elapsed;
            expected.push_back(std::chrono::duration<double>(acceptedAt - began).count());
            metrics->RecordAccepted(1, acceptedAt, began);
            if (i == 0) {
                UNIT_ASSERT(publishing.GetFuture().Wait(Timeout));
            }
        }
        metrics.reset();
        UNIT_ASSERT(!TWriterMetrics::Flush(executor, TDuration::Zero()));
        UNIT_ASSERT(registry->GetWaits(labels).empty());
        resume.TrySetValue();
        UNIT_ASSERT(TWriterMetrics::Flush(executor, Timeout));

        const auto counter = registry->GetCounter(std::string(MetricName::kTopicWriterSendingMessages), labels);
        UNIT_ASSERT(counter);
        UNIT_ASSERT_VALUES_EQUAL(counter->Get(), static_cast<std::int64_t>(writes));
        UNIT_ASSERT_VALUES_EQUAL(registry->GetWaits(labels), expected);
    }

    Y_UNIT_TEST(RegistryCanCloseWriterWhileHoldingTheGaugeRetirementMutex) {
        TWriterMetricServer server;
        auto closed = NThreading::NewPromise<bool>();
        auto observed = std::make_shared<std::weak_ptr<IWriteSession>>();
        auto registry = std::make_shared<TWriterBufferMetricRegistry>([closed, observed]() mutable {
            if (auto writer = observed->lock()) {
                observed->reset();
                closed.TrySetValue(writer->Close(TDuration::Zero()));
            }
        });
        TDriver driver(server.MakeConfig().SetMetricRegistry(registry));
        TTopicClient client(driver);
        const auto labels = WriterLabels(Topic, "reentrant-gauge");
        auto writer = client.CreateWriteSession(WriteSettings("reentrant-gauge", "reentrant-gauge"));
        *observed = writer;
        WaitUntil([&] {
            return registry->Observe(MetricName::kTopicWriterBufferLimitBytes, labels).has_value()
                && registry->Observe(MetricName::kTopicWriterSendingOldestAge, labels) == 0.0;
        });
        const auto oldLimit = registry->GetObserver(MetricName::kTopicWriterBufferLimitBytes, labels);
        const auto oldAge = registry->GetObserver(MetricName::kTopicWriterSendingOldestAge, labels);
        UNIT_ASSERT(oldLimit && oldLimit());
        UNIT_ASSERT(oldAge && oldAge() == 0.0);
        writer->Write(WaitForToken(*writer), "body");
        const auto closedFuture = closed.GetFuture();
        UNIT_ASSERT_C(closedFuture.Wait(Timeout) && closedFuture.GetValue(), "backend reentered Writer::Close");
        UNIT_ASSERT(!oldLimit());
        UNIT_ASSERT(!oldAge());
        UNIT_ASSERT(!registry->Observe(MetricName::kTopicWriterBufferUsedBytes, labels));

        auto replacement = client.CreateWriteSession(WriteSettings("replacement-gauge", "reentrant-gauge").MaxMemoryUsage(17));
        WaitUntil([&] { return registry->Observe(MetricName::kTopicWriterBufferLimitBytes, labels) == 17.0; });
        UNIT_ASSERT(!oldLimit());
        auto healthy = client.CreateWriteSession(WriteSettings("healthy-gauge", "healthy-gauge"));
        healthy->Write(WaitForToken(*healthy), "body");
        WaitUntil([&] {
            auto written = registry->GetCounter(std::string(MetricName::kTopicWriterWrittenMessages), WriterLabels(Topic, "healthy-gauge"));
            return written && written->Get() == 1;
        });
        WaitUntil([&] { return registry->GetRetiredCount() >= 3; });
        UNIT_ASSERT(replacement->Close(Timeout));
        UNIT_ASSERT(healthy->Close(Timeout));
    }

    Y_UNIT_TEST(BufferGaugesRetryIndependentlyWhileWriterIsIdle) {
        for (const bool failUsed : {true, false}) {
            constexpr auto used = MetricName::kTopicWriterBufferUsedBytes;
            constexpr auto limit = MetricName::kTopicWriterBufferLimitBytes;
            const auto failed = failUsed ? used : limit;
            auto registry = std::make_shared<TWriterBufferMetricRegistry>(nullptr,
                [failed, failUsed](std::string_view name, const NMetrics::TLabels&, size_t attempt) {
                    if (name != failed || attempt > 1) {
                        return true;
                    }
                    if (failUsed) {
                        throw std::runtime_error("Failed to register used gauge");
                    }
                    return false;
                });
            const auto labels = WriterLabels(Topic, "idle-buffer");
            auto executor = TWriterMetrics::CreateExecutor();
            auto metrics = TWriterMetrics::Create(WriteSettings("idle-buffer", "idle-buffer"), registry, executor);
            UNIT_ASSERT(metrics);
            TWriterBufferMetrics buffer(7);
            buffer.Register(metrics);
            WaitUntil([&] { return registry->Observe(used, labels) == 0.0 && registry->Observe(limit, labels) == 7.0; });
            const auto attempts = registry->GetAttempts(failed, labels);
            UNIT_ASSERT_VALUES_EQUAL(attempts.size(), 2);
            UNIT_ASSERT(attempts[1] - attempts[0] >= std::chrono::milliseconds(10));
            UNIT_ASSERT_VALUES_EQUAL(registry->GetAttempts(failUsed ? limit : used, labels).size(), 1);
        }
    }

    Y_UNIT_TEST(OldestAgeScrapeDoesNotWaitForAdmissionAndSeesOnlyCommittedMessages) {
        constexpr auto age = MetricName::kTopicWriterSendingOldestAge;
        auto registry = std::make_shared<TWriterBufferMetricRegistry>();
        const auto labels = WriterLabels(Topic, "age-admission");
        auto metrics = TWriterMetrics::Create(WriteSettings("age-admission", "age-admission"), registry,
            TWriterMetrics::CreateExecutor());
        UNIT_ASSERT(metrics);
        metrics->StartOldestAgeGauge();
        WaitUntil([&] { return registry->Observe(age, labels) == 0.0; });
        auto observer = registry->GetObserver(age, labels);
        UNIT_ASSERT(observer);

        auto message = TWriterMetrics::MakeMessageMetrics();
        UNIT_ASSERT(message);
        std::future<std::optional<double>> scrape;
        bool completedBeforeAdmission;
        {
            TWriterMetrics::TAdmission admission(metrics.get(), message);
            scrape = std::async(std::launch::async, observer);
            completedBeforeAdmission = scrape.wait_for(std::chrono::seconds(2)) == std::future_status::ready;
            const auto insertedAt = TWriterMetrics::TClock::now();
            admission.Commit();
            UNIT_ASSERT(admission.GetAcceptedAt() >= insertedAt);
            UNIT_ASSERT(message->AcceptedAt == admission.GetAcceptedAt());
        }
        UNIT_ASSERT(completedBeforeAdmission);
        UNIT_ASSERT(scrape.get() == 0.0);
        UNIT_ASSERT(observer().value_or(0) > 0);
        metrics->StopOldestAgeGauge();
        UNIT_ASSERT(!observer());
    }

    Y_UNIT_TEST(ConcurrentAdmissionsUseTheSuccessfulInsertionOrder) {
        auto registry = std::make_shared<TWriterBufferMetricRegistry>();
        auto metrics = TWriterMetrics::Create(WriteSettings("age-order", "age-order"), registry,
            TWriterMetrics::CreateExecutor());
        UNIT_ASSERT(metrics);
        metrics->StartOldestAgeGauge();
        auto first = TWriterMetrics::MakeMessageMetrics();
        auto second = TWriterMetrics::MakeMessageMetrics();
        UNIT_ASSERT(first && second);

        auto starting = NThreading::NewPromise();
        TWriterMetrics::TAdmission firstAdmission(metrics.get(), first);
        auto following = std::async(std::launch::async, [&] {
            starting.SetValue();
            TWriterMetrics::TAdmission secondAdmission(metrics.get(), second);
            const auto insertedAt = TWriterMetrics::TClock::now();
            secondAdmission.Commit();
            return insertedAt;
        });
        const auto started = starting.GetFuture().Wait(Timeout);
        const auto insertedAt = TWriterMetrics::TClock::now();
        firstAdmission.Commit();
        UNIT_ASSERT(started);
        UNIT_ASSERT(first->AcceptedAt >= insertedAt);
        const auto secondInsertedAt = following.get();
        UNIT_ASSERT(second->AcceptedAt >= secondInsertedAt);
        UNIT_ASSERT(second->AcceptedAt >= first->AcceptedAt);
        metrics->StopOldestAgeGauge();
    }

    Y_UNIT_TEST(OldestAgeIsUnknownUntilWritesWithoutMetricStateRetire) {
        constexpr auto age = MetricName::kTopicWriterSendingOldestAge;
        auto registry = std::make_shared<TWriterBufferMetricRegistry>();
        const auto labels = WriterLabels(Topic, "age-missing-message");
        auto metrics = TWriterMetrics::Create(WriteSettings("age-missing-message", "age-missing-message"), registry,
            TWriterMetrics::CreateExecutor());
        UNIT_ASSERT(metrics);
        metrics->StartOldestAgeGauge();
        WaitUntil([&] { return registry->Observe(age, labels) == 0.0; });
        auto observer = registry->GetObserver(age, labels);
        UNIT_ASSERT(observer);

        {
            // A null record models failure to allocate per-message metric state.
            // If enqueue also fails, unwinding must preserve the previous sample.
            TWriterMetrics::TAdmission failed(metrics.get(), {});
            UNIT_ASSERT(observer() == 0.0);
        }
        UNIT_ASSERT(observer() == 0.0);
        for (size_t i = 0; i < 2; ++i) {
            TWriterMetrics::TAdmission admitted(metrics.get(), {});
            admitted.Commit();
        }
        UNIT_ASSERT(!observer());

        auto tracked = TWriterMetrics::MakeMessageMetrics();
        UNIT_ASSERT(tracked);
        TWriterMetrics::TAdmission admission(metrics.get(), tracked);
        admission.Commit();
        UNIT_ASSERT(!observer());
        metrics->RetireUntrackedMessage();
        UNIT_ASSERT(!observer());
        metrics->RetireUntrackedMessage();
        UNIT_ASSERT(observer().value_or(0) > 0);

        TWriterMetrics::TAckBatch completed;
        metrics->CollectAcknowledgement(completed, tracked, std::nullopt, false);
        metrics->RecordAckBatch(std::move(completed));
        UNIT_ASSERT(observer() == 0.0);
        metrics->StopOldestAgeGauge();
        UNIT_ASSERT(!observer());
    }

    Y_UNIT_TEST(OldestAgeGaugeRetriesRegistrationWhileIdleAndReportsInitialZero) {
        constexpr auto age = MetricName::kTopicWriterSendingOldestAge;
        TWriterMetricServer server;
        auto registry = std::make_shared<TWriterBufferMetricRegistry>(nullptr,
            [](std::string_view name, const NMetrics::TLabels&, size_t attempt) {
                if (name != MetricName::kTopicWriterSendingOldestAge || attempt > 2) {
                    return true;
                }
                if (attempt == 2) {
                    throw std::runtime_error("Oldest age gauge registration failed");
                }
                return false;
            });
        TDriver driver(server.MakeConfig().SetMetricRegistry(registry));
        TTopicClient client(driver);
        const auto labels = WriterLabels(Topic, "retry-idle-age");
        const auto settings = WriteSettings("held-buffer-retry-idle-age", "retry-idle-age");
        auto writer = client.CreateWriteSession(settings);
        Y_DEFER { server.Service.AllowAck.TrySetValue(); };
        WaitUntil([&] { return registry->Observe(age, labels) == 0.0; });
        UNIT_ASSERT_VALUES_EQUAL(registry->GetAttempts(age, labels).size(), 3);
        auto previous = registry->GetObserver(age, labels);

        writer->Write(WaitForToken(*writer), "in flight");
        UNIT_ASSERT(server.Service.HeldRequest.GetFuture().Wait(Timeout));
        UNIT_ASSERT(previous().value_or(0) > 0);
        server.Service.AllowAck.TrySetValue();
        UNIT_ASSERT(writer->Close(Timeout));
        UNIT_ASSERT(!previous());

        auto replacement = client.CreateWriteSession(settings);
        WaitUntil([&] { return registry->Observe(age, labels) == 0.0; });
        UNIT_ASSERT(!previous());
        UNIT_ASSERT(replacement->Close(Timeout));
    }

    Y_UNIT_TEST(OldestAgeGaugeRetiresWhenClosedDuringRegistrationRetry) {
        constexpr auto age = MetricName::kTopicWriterSendingOldestAge;
        TWriterMetricServer server;
        auto entered = NThreading::NewPromise();
        auto release = NThreading::NewPromise();
        auto registry = std::make_shared<TWriterBufferMetricRegistry>(nullptr,
            [entered, release](std::string_view name, const NMetrics::TLabels&, size_t attempt) mutable {
                if (name != MetricName::kTopicWriterSendingOldestAge) {
                    return true;
                }
                if (attempt == 1) {
                    return false;
                }
                entered.TrySetValue();
                release.GetFuture().Wait(Timeout);
                return true;
            });
        TDriver driver(server.MakeConfig().SetMetricRegistry(registry));
        const auto labels = WriterLabels(Topic, "close-retrying-age");
        TTopicClient client(driver);
        auto writer = client.CreateWriteSession(WriteSettings("close-retrying-age", "close-retrying-age"));
        Y_DEFER { release.TrySetValue(); };
        UNIT_ASSERT(entered.GetFuture().Wait(Timeout));
        UNIT_ASSERT(client.FlushWriterMetrics(TDuration::Zero()));
        UNIT_ASSERT(writer->Close(TDuration::Zero()));
        UNIT_ASSERT(!client.FlushWriterMetrics(TDuration::Zero()));
        release.TrySetValue();
        UNIT_ASSERT(client.FlushWriterMetrics(Timeout));
        UNIT_ASSERT_VALUES_EQUAL(registry->GetRetiredCount(), 3);
        UNIT_ASSERT(!registry->Observe(age, labels));
    }

    Y_UNIT_TEST(WriterClosesWhileGaugeRegistrationIsInFlight) {
        TWriterMetricServer server;
        auto entered = NThreading::NewPromise();
        auto release = NThreading::NewPromise();
        auto registry = std::make_shared<TWriterBufferMetricRegistry>(nullptr,
            [entered, release](std::string_view name, const NMetrics::TLabels&, size_t attempt) mutable {
                if (name == MetricName::kTopicWriterBufferLimitBytes && attempt == 1) {
                    entered.TrySetValue();
                    release.GetFuture().Wait(Timeout);
                }
                return true;
            });
        TDriver driver(server.MakeConfig().SetMetricRegistry(registry));
        TTopicClient client(driver);
        const auto labels = WriterLabels(Topic, "inflight-gauge");
        auto creating = std::async(std::launch::async, [&] {
            return client.CreateWriteSession(WriteSettings("inflight-gauge", "inflight-gauge").MaxMemoryUsage(4));
        });
        Y_DEFER { release.TrySetValue(); };
        UNIT_ASSERT(entered.GetFuture().Wait(Timeout));
        UNIT_ASSERT(creating.wait_for(std::chrono::seconds(2)) == std::future_status::ready);
        auto writer = creating.get();
        auto previous = registry->GetObserver(MetricName::kTopicWriterBufferUsedBytes, labels);
        UNIT_ASSERT(previous && previous() == 0.0);
        auto closing = std::async(std::launch::async, [&] { return writer->Close(TDuration::Zero()); });
        const auto closed = closing.wait_for(std::chrono::seconds(2));
        release.TrySetValue();
        UNIT_ASSERT(closed == std::future_status::ready && closing.get());
        UNIT_ASSERT(!previous());
        WaitUntil([&] { return registry->GetRetiredCount() == 2; });
        UNIT_ASSERT(!registry->Observe(MetricName::kTopicWriterBufferLimitBytes, labels));
    }

    Y_UNIT_TEST(BufferWaitRegistrationRetriesWhileIdleAndKeepsSamples) {
        constexpr auto waitMetric = MetricName::kTopicWriterBufferWaitDuration;
        auto registry = std::make_shared<TWriterBufferMetricRegistry>(nullptr,
            [](std::string_view name, const NMetrics::TLabels&, size_t attempt) {
                if (name == MetricName::kTopicWriterBufferWaitDuration && attempt == 2) {
                    throw std::runtime_error("Histogram registration failed");
                }
                return name != MetricName::kTopicWriterBufferWaitDuration || attempt > 2;
            });
        const auto labels = WriterLabels(Topic, "retry-wait");
        TMetricBufferSettings bufferSettings;
        bufferSettings.ThreadPendingLimit = 1;
        auto buffered = CreateBufferedMetricRegistry(registry, bufferSettings);
        auto executor = TWriterMetrics::CreateExecutor();
        auto metrics = TWriterMetrics::Create(WriteSettings("retry-wait", "retry-wait"), buffered, executor);
        UNIT_ASSERT(metrics);
        const auto acceptedAt = TWriterMetrics::TClock::now();
        metrics->RecordAccepted(1, acceptedAt, acceptedAt - std::chrono::milliseconds(100));
        metrics->RecordAccepted(1, acceptedAt, acceptedAt - std::chrono::seconds(4));
        WaitUntil([&] { return registry->GetWaits(labels).size() >= 2; });
        UNIT_ASSERT_VALUES_EQUAL(registry->GetWaits(labels), (std::vector<double>{0.1, 4.0}));
        const auto attempts = registry->GetAttempts(waitMetric, labels);
        UNIT_ASSERT_VALUES_EQUAL(attempts.size(), 3);
        UNIT_ASSERT(attempts[1] - attempts[0] >= std::chrono::milliseconds(10));
        UNIT_ASSERT(attempts[2] - attempts[1] >= std::chrono::milliseconds(10));
    }

    Y_UNIT_TEST(WriterReleaseDrainsWaitSamplesThroughNestedBufferedRegistries) {
        auto publishing = NThreading::NewPromise();
        auto release = NThreading::NewPromise();
        auto registry = std::make_shared<TWriterBufferMetricRegistry>(nullptr,
            [publishing, release](std::string_view name, const NMetrics::TLabels&, size_t) mutable {
                if (name == MetricName::kTopicWriterBufferWaitDuration) {
                    publishing.TrySetValue();
                    release.GetFuture().Wait(Timeout);
                }
                return true;
            });
        TMetricBufferSettings bufferSettings;
        bufferSettings.ThreadPendingLimit = 1;
        auto buffered = CreateBufferedMetricRegistry(CreateBufferedMetricRegistry(registry, bufferSettings), bufferSettings);
        const auto labels = WriterLabels(Topic, "drain-wait");
        auto executor = TWriterMetrics::CreateExecutor();
        auto metrics = TWriterMetrics::Create(WriteSettings("drain-wait", "drain-wait"), buffered, executor);
        UNIT_ASSERT(metrics);
        Y_DEFER { release.TrySetValue(); };
        const auto acceptedAt = TWriterMetrics::TClock::now();
        metrics->RecordAccepted(1, acceptedAt, acceptedAt - std::chrono::seconds(1));
        UNIT_ASSERT(publishing.GetFuture().Wait(Timeout));
        std::vector<double> expected{1.0};
        for (int i = 2; i <= 65; ++i) {
            metrics->RecordAccepted(1, acceptedAt, acceptedAt - std::chrono::seconds(i));
            expected.push_back(i);
        }
        metrics.reset();
        release.TrySetValue();
        WaitUntil([&] { return registry->GetWaits(labels).size() >= expected.size(); });
        UNIT_ASSERT_VALUES_EQUAL(registry->GetWaits(labels), expected);
    }

    Y_UNIT_TEST(WriterHistogramRegistrationDoesNotBlockAnotherWriterOnTheSameBufferedRegistry) {
        auto publishing = NThreading::NewPromise();
        auto release = NThreading::NewPromise();
        const auto stalledLabels = WriterLabels(Topic, "stalled-wait");
        const auto healthyLabels = WriterLabels(Topic, "healthy-wait");
        auto registry = std::make_shared<TWriterBufferMetricRegistry>(nullptr,
            [publishing, release, stalledLabels](std::string_view name, const NMetrics::TLabels& labels, size_t) mutable {
                if (name == MetricName::kTopicWriterBufferWaitDuration && labels == stalledLabels) {
                    publishing.TrySetValue();
                    release.GetFuture().Wait(TDuration::Seconds(30));
                }
                return true;
            });
        auto buffered = CreateBufferedMetricRegistry(registry);
        auto executor = TWriterMetrics::CreateExecutor();
        auto stalled = TWriterMetrics::Create(WriteSettings("stalled-wait", "stalled-wait"), buffered, executor);
        auto healthy = TWriterMetrics::Create(WriteSettings("healthy-wait", "healthy-wait"), buffered, executor);
        UNIT_ASSERT(stalled && healthy);
        Y_DEFER { release.TrySetValue(); };
        const auto acceptedAt = TWriterMetrics::TClock::now();
        stalled->RecordAccepted(1, acceptedAt, acceptedAt - std::chrono::seconds(4));
        UNIT_ASSERT(publishing.GetFuture().Wait(Timeout));
        healthy->RecordAccepted(1, acceptedAt, acceptedAt - std::chrono::seconds(1));
        WaitUntil([&] { return !registry->GetWaits(healthyLabels).empty(); });
        UNIT_ASSERT(registry->GetWaits(stalledLabels).empty());
        release.TrySetValue();
        WaitUntil([&] { return !registry->GetWaits(stalledLabels).empty(); });
        UNIT_ASSERT_VALUES_EQUAL(registry->GetWaits(healthyLabels), (std::vector<double>{1.0}));
        UNIT_ASSERT_VALUES_EQUAL(registry->GetWaits(stalledLabels), (std::vector<double>{4.0}));
    }

    Y_UNIT_TEST(LegacyHistogramKeepsUnattemptedWaitSamplesAfterRepeatedRecordFailures) {
        class TPartialHistogram final : public NYdb::NTests::TFakeHistogram {
        public:
            void Record(double value) override {
                if (value == 2.0) {
                    throw std::runtime_error("Histogram threw before recording");
                }
                TFakeHistogram::Record(value);
                if (value <= 6.0) {
                    throw std::runtime_error("Histogram threw after recording");
                }
            }

            void RecordMany(const std::vector<double>& values) override {
                TFakeHistogram::Record(values.front());
                throw std::runtime_error("Histogram recorded only the prefix");
            }
        };
        auto publishing = NThreading::NewPromise();
        auto release = NThreading::NewPromise();
        auto histogram = std::make_shared<TPartialHistogram>();
        auto registry = std::make_shared<TWriterBufferMetricRegistry>(nullptr,
            [publishing, release](std::string_view, const NMetrics::TLabels&, size_t) mutable {
                publishing.TrySetValue();
                release.GetFuture().Wait(Timeout * 4);
                return true;
            }, histogram);
        auto executor = TWriterMetrics::CreateExecutor();
        auto metrics = TWriterMetrics::Create(WriteSettings("partial-wait", "partial-wait"), registry, executor);
        UNIT_ASSERT(metrics);
        Y_DEFER { release.TrySetValue(); };
        const auto acceptedAt = TWriterMetrics::TClock::now();
        metrics->RecordAccepted(1, acceptedAt, acceptedAt - std::chrono::seconds(1));
        UNIT_ASSERT(publishing.GetFuture().Wait(Timeout));
        std::vector<double> expected{1.0};
        for (int i = 2; i <= 2050; ++i) {
            metrics->RecordAccepted(1, acceptedAt, acceptedAt - std::chrono::seconds(i));
            if (i != 2) {
                expected.push_back(i);
            }
        }
        metrics.reset();
        release.TrySetValue();
        UNIT_ASSERT(TWriterMetrics::Flush(executor, Timeout));
        UNIT_ASSERT_VALUES_EQUAL(histogram->GetValues(), expected);
    }

    Y_UNIT_TEST(CountsAcceptedBodiesAndAcknowledgedMessages) {
        TWriterMetricServer server;
        auto registry = std::make_shared<TWriterMetricRegistry>();
        TDriver driver(server.MakeConfig().SetMetricRegistry(registry));
        TTopicClient client(driver);
        auto writer = client.CreateWriteSession(WriteSettings("direct", "writer"));

        auto raw = TWriteMessage("raw").MessageMeta({{"trace", "metadata"}}).SeqNo(1);
        writer->Write(WaitForToken(*writer), std::move(raw));
        writer->WriteEncoded(WaitForToken(*writer), "encoded", ECodec::GZIP, 77, 2);
        writer->Write(WaitForToken(*writer), "", 2); // Accepted again and acknowledged as Skipped.
        auto flushed = writer->Flush();
        UNIT_ASSERT(flushed.Wait(Timeout) && flushed.GetValue());
        UNIT_ASSERT(writer->Close(Timeout));
        const auto writerLabels = WriterLabels(Topic, "writer");
        AssertWritten(*registry, writerLabels, 3, 80);
        WaitUntil([&] { return GetAckDurations(*registry, writerLabels).size() == 3; });

        auto blocking = client.CreateSimpleBlockingWriteSession(WriteSettings("blocking", "blocking-writer"));
        UNIT_ASSERT(blocking->Write("body", std::nullopt, std::nullopt, Timeout));
        UNIT_ASSERT(blocking->Close(Timeout));
        AssertWritten(*registry, WriterLabels(Topic, "blocking-writer"), 1, 4);
        registry->AssertSeriesCount(6);
    }

    Y_UNIT_TEST(ObservesZeroBytesOnlyOnceForEmptyWrites) {
        using EBytesCounter = TWriterMetricRegistry::EBytesCounter;
        for (const auto backend : {EBytesCounter::Bulk, EBytesCounter::LegacyObservesZero}) {
            TWriterMetricServer server;
            auto zeroAdds = std::make_shared<std::atomic<unsigned>>(0);
            auto positiveAdds = std::make_shared<std::atomic<unsigned>>(0);
            auto registry = std::make_shared<TWriterMetricRegistry>(TWriterMetricRegistry::TRegistrationHook{},
                [zeroAdds, positiveAdds](const auto& key, std::uint64_t delta) -> std::optional<std::uint64_t> {
                    if (key.Name == MetricName::kTopicWriterSendingBytes) {
                        auto& adds = delta == 0 ? *zeroAdds : *positiveAdds;
                        ++adds;
                    }
                    return std::nullopt;
                }, backend);
            TDriver driver(server.MakeConfig().SetMetricRegistry(registry));
            TTopicClient client(driver);
            auto writer = client.CreateWriteSession(WriteSettings("empty", "empty"));
            const auto labels = WriterLabels(Topic, "empty");
            writer->Write(WaitForToken(*writer), "");
            registry->AssertCounter(MetricName::kTopicWriterSendingBytes, labels, MetricUnit::kBytes, 0);
            writer->Write(WaitForToken(*writer), "");
            writer->Write(WaitForToken(*writer), "more");
            UNIT_ASSERT(writer->Close(Timeout));

            AssertWritten(*registry, labels, 3, 4);
            UNIT_ASSERT_VALUES_EQUAL(zeroAdds->load(), 1u);
            UNIT_ASSERT_VALUES_EQUAL(positiveAdds->load(), backend == EBytesCounter::Bulk ? 1u : 4u);
        }
    }

    Y_UNIT_TEST(CountsIndividualRawAndPackedKafkaAcknowledgements) {
        TWriterMetricServer server;
        auto registry = std::make_shared<TWriterMetricRegistry>();
        TDriver driver(server.MakeConfig().SetMetricRegistry(registry));
        TTopicClient client(driver);
        for (const auto codec : {ECodec::RAW, ECodec::KAFKA_BATCH}) {
            for (const bool named : {false, true}) {
                const bool kafka = codec == ECodec::KAFKA_BATCH;
                const std::string_view producerId = kafka ? "kafka-packed" : "raw-individual";
                auto settings = WriteSettings(producerId, named ? producerId : "").Codec(codec);
                if (kafka) {
                    settings.BatchFlushInterval(TDuration::Hours(1)).BatchFlushMessageCount(2);
                }
                auto acksReceived = NThreading::NewPromise<std::vector<TWriteSessionEvent::TWriteAck>>();
                auto pending = std::make_shared<std::vector<TWriteSessionEvent::TWriteAck>>();
                settings.EventHandlers_.HandlersExecutor(CreateSyncExecutor()).AcksHandler([acksReceived, pending](auto& event) mutable {
                    pending->insert(pending->end(), event.Acks.begin(), event.Acks.end());
                    if (pending->size() >= 2) {
                        acksReceived.TrySetValue(std::move(*pending));
                    }
                });
                auto writer = client.CreateWriteSession(settings);
                const uint64_t lastSeqNo = kafka ? 8 : 11;
                writer->Write(WaitForToken(*writer), "pack", 7);
                writer->Write(WaitForToken(*writer), "me", lastSeqNo);
                auto flushed = writer->Flush();
                UNIT_ASSERT(flushed.Wait(Timeout) && flushed.GetValue());
                std::vector<uint64_t> acknowledged;
                std::vector<uint64_t> offsets;
                const auto acks = acksReceived.GetFuture();
                UNIT_ASSERT(acks.Wait(Timeout));
                for (const auto& ack : acks.GetValue()) {
                    UNIT_ASSERT_VALUES_EQUAL(ack.State, TWriteSessionEvent::TWriteAck::EES_WRITTEN);
                    UNIT_ASSERT(ack.Details);
                    acknowledged.push_back(ack.SeqNo);
                    offsets.push_back(ack.Details->Offset);
                }
                UNIT_ASSERT_VALUES_EQUAL(acknowledged, (std::vector<uint64_t>{7, lastSeqNo}));
                UNIT_ASSERT_VALUES_EQUAL(offsets, (std::vector<uint64_t>{0, 1}));
                UNIT_ASSERT(writer->Close(Timeout));
                if (named) {
                    const auto labels = WriterLabels(Topic, producerId);
                    AssertWritten(*registry, labels, 2, 6);
                    WaitUntil([&] { return GetAckDurations(*registry, labels).size() == 2; });
                }
            }
        }
        registry->AssertSeriesCount(6);
    }

    Y_UNIT_TEST(CountsWrittenInTransactionBeforeCommit) {
        TWriterMetricServer server;
        auto registry = std::make_shared<TWriterMetricRegistry>();
        TDriver driver(server.MakeConfig().SetMetricRegistry(registry));
        TTopicClient client(driver);
        TUncommittedWriterTransaction tx;
        auto ackReceived = NThreading::NewPromise<TWriteSessionEvent::TWriteAck>();
        auto settings = WriteSettings("transactional", "transactional");
        settings.EventHandlers_.AcksHandler([ackReceived](auto& event) mutable {
            if (!event.Acks.empty()) {
                ackReceived.TrySetValue(event.Acks.front());
            }
        });
        auto writer = client.CreateWriteSession(settings);
        writer->Write(WaitForToken(*writer), TWriteMessage("transactional"), &tx);
        const auto ack = ackReceived.GetFuture();
        UNIT_ASSERT(ack.Wait(Timeout));
        UNIT_ASSERT_VALUES_EQUAL(ack.GetValue().State, TWriteSessionEvent::TWriteAck::EES_WRITTEN_IN_TX);
        UNIT_ASSERT(writer->Close(Timeout));
        AssertWritten(*registry, WriterLabels(Topic, "transactional"), 1, 13);
    }

    Y_UNIT_TEST(ReportsRetryAndTerminalErrorsBeforeAnyWrite) {
        TWriterMetricServer server;
        auto registry = std::make_shared<TWriterMetricRegistry>();
        TDriver driver(server.MakeConfig().SetMetricRegistry(registry));
        TTopicClient client(driver);
        auto writer = client.CreateWriteSession(WriteSettings("fails-before-write", "writer")
            .RetryPolicy(IRetryPolicy::GetFixedIntervalPolicy(TDuration::MilliSeconds(1))));
        UNIT_ASSERT_VALUES_EQUAL(WaitForClose(*writer).GetStatus(), EStatus::BAD_REQUEST);
        UNIT_ASSERT_VALUES_EQUAL(server.Service.FailedInitAttempts.load(), 2);
        auto labels = WriterLabels(Topic, "writer");
        labels.emplace(MetricLabel::kStatusCode, "TRANSPORT_UNAVAILABLE");
        labels.emplace(MetricLabel::kRetryDecision, MetricValue::kSessionErrorRetryDecisionRetry);
        labels.emplace(MetricLabel::kErrorType, kErrorTypeTransport);
        registry->AssertCounter(MetricName::kTopicWriterSessionErrors, labels, MetricUnit::kError, 1);
        labels[std::string(MetricLabel::kStatusCode)] = "BAD_REQUEST";
        labels[std::string(MetricLabel::kRetryDecision)] = MetricValue::kSessionErrorRetryDecisionStop;
        labels[std::string(MetricLabel::kErrorType)] = kErrorTypeYdb;
        registry->AssertCounter(MetricName::kTopicWriterSessionErrors, labels, MetricUnit::kError, 1);
        auto unknownStatus = client.CreateWriteSession(WriteSettings("unknown-status", "unknown-status")
            .RetryPolicy(IRetryPolicy::GetNoRetryPolicy()));
        UNIT_ASSERT(!WaitForClose(*unknownStatus).IsSuccess());
        labels[std::string(MetricLabel::kWriterName)] = "unknown-status";
        labels[std::string(MetricLabel::kStatusCode)] = MetricValue::kUnknownStatus;
        registry->AssertCounter(MetricName::kTopicWriterSessionErrors, labels, MetricUnit::kError, 1);
        registry->AssertSeriesCount(3);
    }

    Y_UNIT_TEST(ReportsOnlyStopWhenRetryIsSupersededBeforeRestart) {
        TWriterMetricServer server;
        auto registry = std::make_shared<TWriterMetricRegistry>();
        TDriver driver(server.MakeConfig().SetMetricRegistry(registry));
        TTopicClient client(driver);
        auto writer = client.CreateWriteSession(WriteSettings("two-callbacks", "two-callbacks").RetryPolicy(
            IRetryPolicy::GetFixedIntervalPolicy(TDuration::MilliSeconds(1), TDuration::MilliSeconds(1), 1)));
        Y_UNUSED(WaitForToken(*writer));
        TWriteSessionMetricsTestHelper::ReportTwoErrorsBeforeRestart(*writer);
        UNIT_ASSERT_VALUES_EQUAL(WaitForClose(*writer).GetStatus(), EStatus::TRANSPORT_UNAVAILABLE);
        auto labels = WriterLabels(Topic, "two-callbacks");
        labels.emplace(MetricLabel::kStatusCode, "TRANSPORT_UNAVAILABLE");
        labels.emplace(MetricLabel::kRetryDecision, MetricValue::kSessionErrorRetryDecisionStop);
        labels.emplace(MetricLabel::kErrorType, kErrorTypeTransport);
        registry->AssertCounter(MetricName::kTopicWriterSessionErrors, labels, MetricUnit::kError, 1);
        registry->AssertSeriesCount(1);
    }

    Y_UNIT_TEST(ReadFromPreviousGenerationDoesNotDuplicateReconnectError) {
        TWriterMetricServer server;
        auto registry = std::make_shared<TWriterMetricRegistry>();
        TDriver driver(server.MakeConfig().SetMetricRegistry(registry));
        TTopicClient client(driver);

        for (const auto name : {"", "reconnect"}) {
            auto writer = client.CreateWriteSession(WriteSettings("reconnect", name).RetryPolicy(
                IRetryPolicy::GetFixedIntervalPolicy(TDuration::MilliSeconds(1))));
            UNIT_ASSERT(writer->GetInitSeqNo().Wait(Timeout));
            TWriteSessionMetricsTestHelper::FinishOldReadAfterWriteReconnect(*writer);
            UNIT_ASSERT(writer->Close(Timeout));
        }

        auto labels = WriterLabels(Topic, "reconnect");
        labels.emplace(MetricLabel::kStatusCode, "TRANSPORT_UNAVAILABLE");
        labels.emplace(MetricLabel::kRetryDecision, MetricValue::kSessionErrorRetryDecisionRetry);
        labels.emplace(MetricLabel::kErrorType, kErrorTypeTransport);
        registry->AssertCounter(MetricName::kTopicWriterSessionErrors, labels, MetricUnit::kError, 1);
        registry->AssertSeriesCount(1);
    }

    Y_UNIT_TEST(ReportsStopWhenReadFromPreviousGenerationClosesWriter) {
        TWriterMetricServer server;
        auto registry = std::make_shared<TWriterMetricRegistry>();
        TDriver driver(server.MakeConfig().SetMetricRegistry(registry));
        TTopicClient client(driver);

        for (const auto& [name, status] : {
                std::pair{"reconnect-budget", EStatus::TRANSPORT_UNAVAILABLE},
                std::pair{"reconnect-bad-request", EStatus::BAD_REQUEST},
            }) {
            auto writer = client.CreateWriteSession(WriteSettings(name, name).RetryPolicy(
                IRetryPolicy::GetFixedIntervalPolicy(TDuration::MilliSeconds(1), TDuration::MilliSeconds(1), 1)));
            UNIT_ASSERT(writer->GetInitSeqNo().Wait(Timeout));
            TWriteSessionMetricsTestHelper::FinishOldReadAfterWriteReconnect(*writer, status, true);
            UNIT_ASSERT_VALUES_EQUAL(WaitForClose(*writer).GetStatus(), status);

            auto labels = WriterLabels(Topic, name);
            labels.emplace(MetricLabel::kStatusCode, "TRANSPORT_UNAVAILABLE");
            labels.emplace(MetricLabel::kRetryDecision, MetricValue::kSessionErrorRetryDecisionRetry);
            labels.emplace(MetricLabel::kErrorType, kErrorTypeTransport);
            registry->AssertCounter(MetricName::kTopicWriterSessionErrors, labels, MetricUnit::kError, 1);

            if (status == EStatus::BAD_REQUEST) {
                labels[std::string(MetricLabel::kStatusCode)] = "BAD_REQUEST";
                labels[std::string(MetricLabel::kErrorType)] = kErrorTypeYdb;
            }
            labels[std::string(MetricLabel::kRetryDecision)] = MetricValue::kSessionErrorRetryDecisionStop;
            registry->AssertCounter(MetricName::kTopicWriterSessionErrors, labels, MetricUnit::kError, 1);
        }
        registry->AssertSeriesCount(4);
    }

    Y_UNIT_TEST(ReportsPendingNewConnectionErrorWhenPreviousReadStopsWriter) {
        TWriterMetricServer server;
        auto registry = std::make_shared<TWriterMetricRegistry>();
        TDriver driver(server.MakeConfig().SetMetricRegistry(registry));
        TTopicClient client(driver);
        auto writer = client.CreateWriteSession(WriteSettings("reconnect-budget", "separate-errors").RetryPolicy(
            IRetryPolicy::GetFixedIntervalPolicy(TDuration::MilliSeconds(1))));
        UNIT_ASSERT(writer->GetInitSeqNo().Wait(Timeout));
        TWriteSessionMetricsTestHelper::FinishOldReadWithPendingNewConnectionError(*writer);
        UNIT_ASSERT_VALUES_EQUAL(WaitForClose(*writer).GetStatus(), EStatus::BAD_REQUEST);

        auto labels = WriterLabels(Topic, "separate-errors");
        labels.emplace(MetricLabel::kStatusCode, "TRANSPORT_UNAVAILABLE");
        labels.emplace(MetricLabel::kRetryDecision, MetricValue::kSessionErrorRetryDecisionRetry);
        labels.emplace(MetricLabel::kErrorType, kErrorTypeTransport);
        registry->AssertCounter(MetricName::kTopicWriterSessionErrors, labels, MetricUnit::kError, 1);

        labels[std::string(MetricLabel::kRetryDecision)] = MetricValue::kSessionErrorRetryDecisionStop;
        labels[std::string(MetricLabel::kErrorType)] = kErrorTypeYdb;
        for (const auto* status : {"BAD_REQUEST", "UNAVAILABLE"}) {
            labels[std::string(MetricLabel::kStatusCode)] = status;
            registry->AssertCounter(MetricName::kTopicWriterSessionErrors, labels, MetricUnit::kError, 1);
        }
        registry->AssertSeriesCount(3);
    }

    Y_UNIT_TEST(StoppedDriverRejectsDelayedRetryDespiteExistingRequestContext) {
        TWriterMetricServer server;
        TDriver driver(server.MakeConfig());
        const auto connections = CreateInternalInterface(driver);
        const auto requestContext = connections->CreateContext();
        UNIT_ASSERT(requestContext);
        driver.Stop(false);

        auto called = NThreading::NewPromise();
        UNIT_ASSERT(!connections->TryScheduleDelayedTask([called]() mutable { called.TrySetValue(); }, TDeadline::Now()));
        UNIT_ASSERT(!called.GetFuture().IsReady());
    }

    Y_UNIT_TEST(DirectRetryImmediatePostAcknowledgesAdmissionBeforeStop) {
        TWriterMetricServer server;
        for (const bool stopFirst : {true, false}) {
            auto executor = std::make_shared<TInterceptPostExecutor>();
            TDriver driver(server.MakeConfig().SetExecutor(executor));
            const auto connections = CreateInternalInterface(driver);
            bool intercepted = false;
            executor->NextPost = [&](IExecutor::TFunction function) {
                intercepted = true;
                if (stopFirst) {
                    driver.Stop(false);
                }
                function();
                if (!stopFirst) {
                    driver.Stop(false);
                }
            };

            auto called = NThreading::NewPromise();
            const auto accepted = connections->TryScheduleDelayedTask(
                [called]() mutable { called.SetValue(); }, TDeadline::Now());
            UNIT_ASSERT(intercepted);
            UNIT_ASSERT_VALUES_EQUAL(accepted, !stopFirst);
            UNIT_ASSERT_VALUES_EQUAL(called.GetFuture().IsReady(), !stopFirst);
        }
    }

    Y_UNIT_TEST(DirectRetryDelayedAlarmAcknowledgesAdmissionBeforeStop) {
        TWriterMetricServer server;
        for (const bool stopFirst : {true, false}) {
            TDriver driver(server.MakeConfig());
            const auto connections = CreateInternalInterface(driver);
            const auto context = connections->CreateContext();
            UNIT_ASSERT(context);

            bool childCreated = false;
            auto intercepted = std::make_shared<TInterceptChildContext>(context, [&] {
                childCreated = true;
                if (stopFirst) {
                    driver.Stop(false);
                }
            });
            auto called = NThreading::NewPromise();
            const auto accepted = connections->TryScheduleDelayedTask(
                [called]() mutable { called.SetValue(); },
                TDeadline::AfterDuration(std::chrono::hours(1)), intercepted);
            UNIT_ASSERT(childCreated);
            if (!stopFirst) {
                driver.Stop(false);
            }
            UNIT_ASSERT_VALUES_EQUAL(accepted, !stopFirst);
            UNIT_ASSERT(!called.GetFuture().IsReady());
        }
    }

    Y_UNIT_TEST(DelayedRetryReceiptPreservesAcceptanceAcrossCancellation) {
        TWriterMetricServer server;
        for (const bool stopFirst : {true, false}) {
            TDriver driver(server.MakeConfig());
            const auto connections = CreateInternalInterface(driver);
            const auto context = connections->CreateContext();
            UNIT_ASSERT(context);

            if (stopFirst) {
                driver.Stop(false);
            }
            auto completed = NThreading::NewPromise<bool>();
            auto notified = NThreading::NewPromise();
            auto start = std::make_shared<NYdbGrpc::TRequestStart>();
            start->Notify = [notified]() mutable { notified.SetValue(); };
            connections->ScheduleCallback(TDuration::Hours(1),
                [completed](bool ok) mutable { completed.SetValue(ok); }, context, start);
            if (!stopFirst) {
                driver.Stop(false);
            }
            UNIT_ASSERT(completed.GetFuture().Wait(Timeout));
            UNIT_ASSERT(!completed.GetFuture().GetValue());
            UNIT_ASSERT_VALUES_EQUAL(start->Finalize(), !stopFirst);
            UNIT_ASSERT_VALUES_EQUAL(notified.GetFuture().IsReady(), !stopFirst);
        }
    }

    Y_UNIT_TEST(ReportsStopWhenClosePreventsScheduledRetry) {
        TWriterMetricServer server;
        auto registry = std::make_shared<TWriterMetricRegistry>();
        TDriver driver(server.MakeConfig().SetMetricRegistry(registry));
        TTopicClient client(driver);
        auto writer = client.CreateWriteSession(WriteSettings("closed-before-retry", "closed-before-retry"));
        Y_UNUSED(WaitForToken(*writer));
        TWriteSessionMetricsTestHelper::ReportErrorAndCloseBeforeRestart(*writer);
        UNIT_ASSERT(WaitForClose(*writer).IsSuccess());
        auto labels = WriterLabels(Topic, "closed-before-retry");
        labels.emplace(MetricLabel::kStatusCode, "TRANSPORT_UNAVAILABLE");
        labels.emplace(MetricLabel::kRetryDecision, MetricValue::kSessionErrorRetryDecisionStop);
        labels.emplace(MetricLabel::kErrorType, kErrorTypeTransport);
        registry->AssertCounter(MetricName::kTopicWriterSessionErrors, labels, MetricUnit::kError, 1);
        registry->AssertSeriesCount(1);
    }

    Y_UNIT_TEST(ReportsOneStopWhenCloseOrDriverStopWinsBeforeIndirectRpcSubmission) {
        TWriterMetricServer server;
        for (const bool stopDriver : {false, true}) {
            auto registry = std::make_shared<TWriterMetricRegistry>();
            auto credentials = std::make_shared<TGateWriterCredentialsFactory>();
            TDriver driver(server.MakeConfig().SetMetricRegistry(registry).SetCredentialsProviderFactory(credentials));
            TTopicClient client(driver);
            auto writer = client.CreateWriteSession(WriteSettings("close-before-rpc", "close-before-rpc").RetryPolicy(
                IRetryPolicy::GetFixedIntervalPolicy(TDuration::MilliSeconds(1), TDuration::MilliSeconds(1), 1)));
            Y_UNUSED(WaitForToken(*writer));

            auto reconnect = std::async(std::launch::async, [&] {
                TWriteSessionMetricsTestHelper::ReportErrorAndReconnectImmediately(*writer, [&] {
                    credentials->Provider->Armed = true;
                });
            });
            Y_DEFER { credentials->Provider->Release.TrySetValue(); };
            UNIT_ASSERT(credentials->Provider->Entered.GetFuture().Wait(Timeout));
            if (stopDriver) {
                driver.Stop(false);
            } else {
                UNIT_ASSERT(writer->Close(TDuration::Zero()));
            }
            credentials->Provider->Release.SetValue();
            reconnect.get();
            UNIT_ASSERT_VALUES_EQUAL(WaitForClose(*writer).GetStatus(),
                stopDriver ? EStatus::CLIENT_CANCELLED : EStatus::SUCCESS);
            UNIT_ASSERT(client.FlushWriterMetrics(Timeout));

            auto labels = WriterLabels(Topic, "close-before-rpc");
            labels.emplace(MetricLabel::kStatusCode, "TRANSPORT_UNAVAILABLE");
            labels.emplace(MetricLabel::kRetryDecision, MetricValue::kSessionErrorRetryDecisionStop);
            labels.emplace(MetricLabel::kErrorType, kErrorTypeTransport);
            registry->AssertCounter(MetricName::kTopicWriterSessionErrors, labels, MetricUnit::kError, 1);
            registry->AssertSeriesCount(1);
        }
    }

    Y_UNIT_TEST(CredentialFutureErrorsUseStableExceptionClasses) {
        TWriterMetricServer server;
        auto registry = std::make_shared<TWriterMetricRegistry>();
        TDriver driver(server.MakeConfig().SetMetricRegistry(registry));
        TTopicClient client(driver);

        for (const auto& [error, errorType] : {
                std::pair{std::make_exception_ptr(TAuthenticationError("private authentication detail")), "TAuthenticationError"},
                std::pair{std::make_exception_ptr(std::runtime_error("private runtime detail")), "std::runtime_error"},
                std::pair{std::make_exception_ptr(std::invalid_argument("private argument detail")), "std::invalid_argument"},
                std::pair{std::make_exception_ptr(42), "unknown_exception"},
            }) {
            auto writer = client.CreateWriteSession(WriteSettings(errorType, errorType));
            Y_UNUSED(WaitForToken(*writer));
            TWriteSessionMetricsTestHelper::CompleteTokenUpdateWithError(*writer, error);
            UNIT_ASSERT_VALUES_EQUAL(WaitForClose(*writer).GetStatus(), EStatus::CLIENT_UNAUTHENTICATED);

            auto labels = WriterLabels(Topic, errorType);
            labels.emplace(MetricLabel::kStatusCode, "CLIENT_UNAUTHENTICATED");
            labels.emplace(MetricLabel::kRetryDecision, MetricValue::kSessionErrorRetryDecisionStop);
            labels.emplace(MetricLabel::kErrorType, errorType);
            registry->AssertCounter(MetricName::kTopicWriterSessionErrors, labels, MetricUnit::kError, 1);
        }
        UNIT_ASSERT(client.FlushWriterMetrics(Timeout));
        registry->AssertSeriesCount(4);
    }

    Y_UNIT_TEST(CountsProducerAdmissionAndAckOnce) {
        TTopicSdkTestSetup setup(TEST_CASE_NAME);
        auto registry = std::make_shared<TWriterMetricRegistry>();
        TDriver driver(setup.MakeDriverConfig().SetMetricRegistry(registry));
        TTopicClient client(driver);
        TProducerSettings settings;
        settings.Path(setup.GetTopicPath()).WriterName("producer").Codec(ECodec::RAW);
        settings.ProducerIdPrefix("metric-producer");
        auto writer = client.CreateProducer(settings);
        UNIT_ASSERT(writer->Write(TWriteMessage("no key")).IsQueued());
        UNIT_ASSERT(writer->Write(TWriteMessage("key", "keyed")).IsQueued());
        UNIT_ASSERT(writer->Write(TWriteMessage(0, "explicit")).IsQueued());
        UNIT_ASSERT(writer->Write(TWriteMessage(12345, "rejected")).IsError());
        auto flushed = writer->Flush();
        UNIT_ASSERT(flushed.Wait(Timeout) && flushed.GetValue().IsSuccess());
        UNIT_ASSERT(writer->Close(Timeout).IsSuccess());
        AssertWritten(*registry, WriterLabels(setup.GetTopicPath(), "producer"), 3, 19);
        registry->AssertSeriesCount(3);
    }

    Y_UNIT_TEST(ReportsProducerInitializationRetry) {
        TWriterMetricServer server;
        auto registry = std::make_shared<TWriterMetricRegistry>();
        TDriver driver(server.MakeConfig().SetMetricRegistry(registry));
        TTopicClient client(driver);
        TProducerSettings settings;
        settings.Path("describe-retry").WriterName("producer");
        settings.ProducerIdPrefix("describe-retry");
        auto writer = client.CreateProducer(settings);
        UNIT_ASSERT(writer->Close(Timeout).IsSuccess());
        UNIT_ASSERT_VALUES_EQUAL(server.Service.StartupDescribeAttempts.load(), 2);
        auto labels = WriterLabels("describe-retry", "producer");
        labels.emplace(MetricLabel::kStatusCode, "UNAVAILABLE");
        labels.emplace(MetricLabel::kRetryDecision, MetricValue::kSessionErrorRetryDecisionRetry);
        labels.emplace(MetricLabel::kErrorType, kErrorTypeYdb);
        registry->AssertCounter(MetricName::kTopicWriterSessionErrors, labels, MetricUnit::kError, 1);
        registry->AssertSeriesCount(1);
    }

    Y_UNIT_TEST(ResendAndCloseBeforeAck) {
        TWriterMetricServer server;
        auto registry = std::make_shared<TWriterMetricRegistry>();
        TDriver driver(server.MakeConfig().SetMetricRegistry(registry));
        TTopicClient client(driver);
        auto writer = client.CreateWriteSession(WriteSettings("retry-write", "retry-write")
            .RetryPolicy(IRetryPolicy::GetFixedIntervalPolicy(TDuration::MilliSeconds(100))));
        writer->Write(WaitForToken(*writer), "retry body");
        auto flushed = writer->Flush();
        UNIT_ASSERT(flushed.Wait(Timeout) && flushed.GetValue());
        UNIT_ASSERT_VALUES_EQUAL(server.Service.RetryWrites.load(), 2);
        UNIT_ASSERT(writer->Close(Timeout));
        auto labels = WriterLabels(Topic, "retry-write");
        AssertWritten(*registry, labels, 1, 10);
        WaitUntil([&] { return GetAckDurations(*registry, labels).size() == 1; });
        UNIT_ASSERT_C(GetAckDurations(*registry, labels).front() >= 0.075, "ACK duration must include retry backoff");
        labels.emplace(MetricLabel::kStatusCode, "TRANSPORT_UNAVAILABLE");
        labels.emplace(MetricLabel::kRetryDecision, MetricValue::kSessionErrorRetryDecisionRetry);
        labels.emplace(MetricLabel::kErrorType, kErrorTypeTransport);
        registry->AssertCounter(MetricName::kTopicWriterSessionErrors, labels, MetricUnit::kError, 1);

        auto unacknowledged = client.CreateWriteSession(WriteSettings("withhold-ack", "withhold-ack"));
        unacknowledged->Write(WaitForToken(*unacknowledged), "unacknowledged");
        UNIT_ASSERT(server.Service.WithheldWrite.GetFuture().Wait(Timeout));
        UNIT_ASSERT(!unacknowledged->Close(TDuration::Zero()));
        labels = WriterLabels(Topic, "withhold-ack");
        registry->AssertCounter(MetricName::kTopicWriterSendingMessages, labels, MetricUnit::kMessage, 1);
        registry->AssertCounter(MetricName::kTopicWriterSendingBytes, labels, MetricUnit::kBytes, 14);
        UNIT_ASSERT(GetAckDurations(*registry, labels).empty());
        registry->AssertSeriesCount(6);
    }

    Y_UNIT_TEST(ProducerSplitConfirmsOnlyTheSentPrefixAndResendsSuffix) {
        TWriterMetricServer server;
        auto registry = std::make_shared<TWriterMetricRegistry>();
        TDriver driver(server.MakeConfig().SetMetricRegistry(registry));
        TTopicClient client(driver);
        TProducerSettings settings;
        settings.Path(std::string(Topic)).WriterName("split").Codec(ECodec::RAW).DirectWriteToPartition(false)
            .BatchFlushInterval(TDuration::Zero()).RetryPolicy(IRetryPolicy::GetFixedIntervalPolicy(TDuration::MilliSeconds(1)));
        settings.ProducerIdPrefix("split").AsyncExecutionMode(true);
        auto writer = client.CreateProducer(settings);
        for (const uint64_t seqNo : {1, 2, 3}) {
            auto message = TWriteMessage("key", "data").SeqNo(seqNo);
            UNIT_ASSERT(writer->Write(std::move(message)).IsQueued());
        }
        auto flushed = writer->Flush();
        UNIT_ASSERT(flushed.Wait(Timeout) && flushed.GetValue().IsSuccess());
        UNIT_ASSERT(writer->Close(Timeout).IsSuccess());
        UNIT_ASSERT_VALUES_EQUAL(server.Service.SplitWrites.load(), 3);
        UNIT_ASSERT_VALUES_EQUAL(server.Service.ChildWrites.load(), 1);
        UNIT_ASSERT_VALUES_EQUAL(server.Service.RecoveredStreams.load(), 1);
        UNIT_ASSERT_VALUES_EQUAL(server.Service.RecoveryDescribeAttempts.load(), 3);
        auto labels = WriterLabels(Topic, "split");
        AssertWritten(*registry, labels, 3, 12);
        WaitUntil([&] { return GetAckDurations(*registry, labels).size() == 3; });
        labels.emplace(MetricLabel::kStatusCode, "OVERLOADED");
        labels.emplace(MetricLabel::kRetryDecision, MetricValue::kSessionErrorRetryDecisionRetry);
        labels.emplace(MetricLabel::kErrorType, kErrorTypeYdb);
        registry->AssertCounter(MetricName::kTopicWriterSessionErrors, labels, MetricUnit::kError, 1);
        labels[std::string(MetricLabel::kStatusCode)] = "UNAVAILABLE";
        registry->AssertCounter(MetricName::kTopicWriterSessionErrors, labels, MetricUnit::kError, 2);
        labels[std::string(MetricLabel::kStatusCode)] = "CLIENT_CALL_UNIMPLEMENTED";
        labels[std::string(MetricLabel::kErrorType)] = kErrorTypeTransport;
        registry->AssertCounter(MetricName::kTopicWriterSessionErrors, labels, MetricUnit::kError, 2);
    }

    Y_UNIT_TEST(ProducerSplitReportsAncestorBootstrapFailureOnce) {
        TWriterMetricServer server;
        auto registry = std::make_shared<TWriterMetricRegistry>();
        TDriver driver(server.MakeConfig().SetMetricRegistry(registry));
        TTopicClient client(driver);
        const std::string topic = "split-bootstrap-overloaded";
        TProducerSettings settings;
        settings.Path(topic).WriterName("split");
        settings.ProducerIdPrefix("split");
        auto writer = client.CreateProducer(settings);
        auto ancestor = WriteSettings("split_0", "split").Path(topic).RetryPolicy(
            IRetryPolicy::GetFixedIntervalPolicy(TDuration::MilliSeconds(1), TDuration::MilliSeconds(1), 1));
        TProducerMetricsTestHelper::HandleFailedAncestorBootstrap(*writer, ancestor, Timeout);

        const auto flushed = writer->Flush();
        UNIT_ASSERT(flushed.Wait(Timeout));
        const auto& result = flushed.GetValue();
        UNIT_ASSERT(result.IsClosed() && result.ClosedDescription);
        UNIT_ASSERT_VALUES_EQUAL(result.ClosedDescription->GetStatus(), EStatus::INTERNAL_ERROR);
        UNIT_ASSERT(writer->Close(Timeout).IsAlreadyClosed());
        writer.reset();
        UNIT_ASSERT(client.FlushWriterMetrics(Timeout));
        UNIT_ASSERT_VALUES_EQUAL(server.Service.FailedAncestorBootstrapAttempts.load(), 2);

        auto labels = WriterLabels(topic, "split");
        labels.emplace(MetricLabel::kStatusCode, "OVERLOADED");
        labels.emplace(MetricLabel::kRetryDecision, MetricValue::kSessionErrorRetryDecisionRetry);
        labels.emplace(MetricLabel::kErrorType, kErrorTypeYdb);
        registry->AssertCounter(MetricName::kTopicWriterSessionErrors, labels, MetricUnit::kError, 1);

        labels[std::string(MetricLabel::kRetryDecision)] = MetricValue::kSessionErrorRetryDecisionStop;
        registry->AssertCounter(MetricName::kTopicWriterSessionErrors, labels, MetricUnit::kError, 1);
        labels[std::string(MetricLabel::kStatusCode)] = "INTERNAL_ERROR";
        registry->AssertNoCounter(MetricName::kTopicWriterSessionErrors, labels);
    }

    Y_UNIT_TEST(ProducerSplitReportsOlderFailureAsRetryWhenSecondPartitionWakesItAfterClose) {
        TProducerSplitCloseTest test("split-close-two", true);
        auto& gates = test.Server.Service.RecoveryDescribeGates;
        test.Write(0, {1, 2, 3});
        UNIT_ASSERT(gates[0].Entered.GetFuture().Wait(Timeout));
        test.Write(1, {4});
        UNIT_ASSERT(gates[1].Entered.GetFuture().Wait(Timeout));

        UNIT_ASSERT(test.Writer->Close(TDuration::Zero()).IsTimeout());
        gates[0].Release.SetValue();
        UNIT_ASSERT(test.FirstDescribeProcessed.GetFuture().Wait(Timeout));
        test.WaitForResponseCallbacks();

        const auto stop = test.ErrorLabels("UNAVAILABLE", MetricValue::kSessionErrorRetryDecisionStop);
        const auto retry = test.ErrorLabels("UNAVAILABLE", MetricValue::kSessionErrorRetryDecisionRetry);
        UNIT_ASSERT(test.Client.FlushWriterMetrics(Timeout));
        test.Registry->AssertNoCounter(MetricName::kTopicWriterSessionErrors, stop);
        test.Registry->AssertNoCounter(MetricName::kTopicWriterSessionErrors, retry);
        UNIT_ASSERT_VALUES_EQUAL(test.Server.Service.RecoveryDescribeAttempts.load(), 2);

        gates[1].Release.SetValue();
        UNIT_ASSERT(gates[2].Entered.GetFuture().Wait(Timeout));
        test.WaitForResponseCallbacks();
        UNIT_ASSERT(test.Client.FlushWriterMetrics(Timeout));
        test.Registry->AssertCounter(MetricName::kTopicWriterSessionErrors, retry, MetricUnit::kError, 1);
        test.Registry->AssertNoCounter(MetricName::kTopicWriterSessionErrors, stop);

        // Partition 1's failure is still pending. Its worker ends without a
        // new Describe when the last owner of the Producer releases it.
        const auto secondStop = test.ErrorLabels("ABORTED", MetricValue::kSessionErrorRetryDecisionStop);
        test.Registry->AssertNoCounter(MetricName::kTopicWriterSessionErrors, secondStop);
        test.Writer.reset();
        UNIT_ASSERT(test.Client.FlushWriterMetrics(Timeout));
        test.Registry->AssertCounter(MetricName::kTopicWriterSessionErrors, secondStop, MetricUnit::kError, 1);
        test.Registry->AssertNoCounter(MetricName::kTopicWriterSessionErrors, stop);
        UNIT_ASSERT_VALUES_EQUAL(test.Server.Service.RecoveryDescribeAttempts.load(), 3);
    }

    Y_UNIT_TEST(ProducerSplitRecordsUnretriedFailureOnOwnerReleaseAfterClose) {
        TProducerSplitCloseTest test("split-close", true);
        auto& gate = test.Server.Service.RecoveryDescribeGates.front();
        test.Write(0, {1, 2, 3});
        UNIT_ASSERT(gate.Entered.GetFuture().Wait(Timeout));

        UNIT_ASSERT(test.Writer->Close(TDuration::Zero()).IsTimeout());
        gate.Release.SetValue();
        UNIT_ASSERT(test.FirstDescribeProcessed.GetFuture().Wait(Timeout));
        test.WaitForResponseCallbacks();

        const auto stop = test.ErrorLabels("UNAVAILABLE", MetricValue::kSessionErrorRetryDecisionStop);
        const auto retry = test.ErrorLabels("UNAVAILABLE", MetricValue::kSessionErrorRetryDecisionRetry);
        UNIT_ASSERT(test.Client.FlushWriterMetrics(Timeout));
        test.Registry->AssertNoCounter(MetricName::kTopicWriterSessionErrors, stop);
        test.Registry->AssertNoCounter(MetricName::kTopicWriterSessionErrors, retry);
        UNIT_ASSERT_VALUES_EQUAL(test.Server.Service.RecoveryDescribeAttempts.load(), 1);

        test.Writer.reset();
        UNIT_ASSERT(test.Client.FlushWriterMetrics(Timeout));
        test.Registry->AssertCounter(MetricName::kTopicWriterSessionErrors, stop, MetricUnit::kError, 1);
        test.Registry->AssertNoCounter(MetricName::kTopicWriterSessionErrors, retry);
        UNIT_ASSERT_VALUES_EQUAL(test.Server.Service.RecoveryDescribeAttempts.load(), 1);
    }

    Y_UNIT_TEST(ProducerSplitProcessesLateDescribeWithMetricsDisabled) {
        TProducerSplitCloseTest test("split-close", false);
        auto& gate = test.Server.Service.RecoveryDescribeGates.front();
        test.Write(0, {1, 2, 3});
        UNIT_ASSERT(gate.Entered.GetFuture().Wait(Timeout));

        UNIT_ASSERT(test.Writer->Close(TDuration::Zero()).IsTimeout());
        gate.Release.SetValue();
        UNIT_ASSERT(test.FirstDescribeProcessed.GetFuture().Wait(Timeout));
        test.WaitForResponseCallbacks();
        test.Writer.reset();

        UNIT_ASSERT(test.Client.FlushWriterMetrics(TDuration::Zero()));
        test.Registry->AssertSeriesCount(0);
        UNIT_ASSERT_VALUES_EQUAL(test.Server.Service.RecoveryDescribeAttempts.load(), 1);
        UNIT_ASSERT_VALUES_EQUAL(test.Server.Service.RecoveredStreams.load(), 0);
        UNIT_ASSERT_VALUES_EQUAL(test.Server.Service.ChildWrites.load(), 0);
    }

    Y_UNIT_TEST(ReportsSplitRecoveryRetryBudgetAndMalformedTopology) {
        for (const bool unavailable : {true, false}) {
            TWriterMetricServer server;
            auto registry = std::make_shared<TWriterMetricRegistry>();
            TDriver driver(server.MakeConfig().SetMetricRegistry(registry));
            TTopicClient client(driver);
            const std::string topic = unavailable ? "split-unavailable" : "split-missing-child";
            TProducerSettings settings;
            settings.Path(topic).WriterName("split").Codec(ECodec::RAW).DirectWriteToPartition(false)
                .BatchFlushInterval(TDuration::Zero()).RetryPolicy(IRetryPolicy::GetFixedIntervalPolicy(TDuration::MilliSeconds(1)));
            settings.ProducerIdPrefix("split").AsyncExecutionMode(true);
            auto writer = client.CreateProducer(settings);
            for (const uint64_t seqNo : {1, 2, 3}) {
                auto message = TWriteMessage("key", "data").SeqNo(seqNo);
                UNIT_ASSERT(writer->Write(std::move(message)).IsQueued());
            }

            auto labels = WriterLabels(topic, "split");
            labels.emplace(MetricLabel::kStatusCode, unavailable ? "UNAVAILABLE" : "INTERNAL_ERROR");
            labels.emplace(MetricLabel::kRetryDecision, MetricValue::kSessionErrorRetryDecisionStop);
            labels.emplace(MetricLabel::kErrorType, kErrorTypeYdb);
            registry->AssertCounter(MetricName::kTopicWriterSessionErrors, labels, MetricUnit::kError, 1);
            labels[std::string(MetricLabel::kRetryDecision)] = MetricValue::kSessionErrorRetryDecisionRetry;
            if (unavailable) {
                registry->AssertCounter(MetricName::kTopicWriterSessionErrors, labels, MetricUnit::kError, 39);
            }
            labels[std::string(MetricLabel::kStatusCode)] = "OVERLOADED";
            registry->AssertCounter(MetricName::kTopicWriterSessionErrors, labels, MetricUnit::kError, 1);
            labels[std::string(MetricLabel::kStatusCode)] = "CLIENT_CALL_UNIMPLEMENTED";
            labels[std::string(MetricLabel::kErrorType)] = kErrorTypeTransport;
            registry->AssertCounter(MetricName::kTopicWriterSessionErrors, labels, MetricUnit::kError, 1);
            UNIT_ASSERT_VALUES_EQUAL(server.Service.RecoveryDescribeAttempts.load(), unavailable ? 40 : 1);
            UNIT_ASSERT_VALUES_EQUAL(server.Service.RecoveredStreams.load(), 0);
            UNIT_ASSERT_VALUES_EQUAL(server.Service.ChildWrites.load(), 0);
            UNIT_ASSERT(writer->Close(TDuration::Zero()).IsTimeout());
        }
    }

    Y_UNIT_TEST(RetriesRegistrationAfterLastEventAndOwnerRelease) {
        TWriterMetricServer server;
        auto allowRegistration = NThreading::NewPromise();
        Y_DEFER { allowRegistration.TrySetValue(); };
        auto registry = std::make_shared<TWriterMetricRegistry>(
            [ready = allowRegistration.GetFuture(), attempts = std::map<std::string, unsigned>{}](const auto& key) mutable {
                if (++attempts[key.Name] == 1) {
                    ready.Wait(Timeout);
                    if (key.Name == MetricName::kTopicWriterSendingBytes) {
                        return false;
                    }
                    throw std::runtime_error("Initial registration failed");
                }
                return true;
            });
        {
            auto buffered = CreateBufferedMetricRegistry(CreateBufferedMetricRegistry(registry));
            TDriver driver(server.MakeConfig().SetMetricRegistry(buffered));
            TTopicClient client(driver);
            auto writer = client.CreateSimpleBlockingWriteSession(WriteSettings("last-event", "last-event"));
            UNIT_ASSERT(writer->Write("last", std::nullopt, std::nullopt, Timeout));
            UNIT_ASSERT(writer->Close(Timeout));
        }
        allowRegistration.SetValue();
        AssertWritten(*registry, WriterLabels(Topic, "last-event"), 1, 4);
        registry->AssertSeriesCount(3);
    }

    Y_UNIT_TEST(KeepsPendingUpdatesThroughProlongedRegistrationFailureAfterOwnerRelease) {
        TWriterMetricServer server;
        struct TRegistrationState {
            std::atomic<bool> OwnerReleased = false;
            std::atomic<bool> RegistryAvailable = false;
            NThreading::TPromise<void> RejectedAfterRelease = NThreading::NewPromise();
        };
        auto state = std::make_shared<TRegistrationState>();
        auto registry = std::make_shared<TWriterMetricRegistry>(
            [state, rejected = 0u](const auto& key) mutable {
                if (key.Name != MetricName::kTopicWriterSendingBytes || state->RegistryAvailable.load()) {
                    return true;
                }
                if (state->OwnerReleased.load() && ++rejected == 6) {
                    state->RejectedAfterRelease.TrySetValue();
                }
                return false;
            });
        TDriver driver(server.MakeConfig().SetMetricRegistry(registry));
        TTopicClient client(driver);
        auto writer = client.CreateSimpleBlockingWriteSession(WriteSettings("recover-registry", "recover-registry"));
        UNIT_ASSERT(writer->Write("keep", std::nullopt, std::nullopt, Timeout));
        UNIT_ASSERT(writer->Close(Timeout));
        writer.reset();
        state->OwnerReleased = true;

        UNIT_ASSERT(state->RejectedAfterRelease.GetFuture().Wait(Timeout));
        UNIT_ASSERT(!client.FlushWriterMetrics(TDuration::Zero()));
        state->RegistryAvailable = true;
        UNIT_ASSERT(client.FlushWriterMetrics(Timeout));
        AssertWritten(*registry, WriterLabels(Topic, "recover-registry"), 1, 4);
        registry->AssertSeriesCount(3);
    }

    Y_UNIT_TEST(UnavailableRegistryIsReleasedAfterClientDestruction) {
        TWriterMetricServer server;
        auto attempted = NThreading::NewPromise();
        auto released = NThreading::NewPromise();
        auto notifyRelease = std::shared_ptr<void>(nullptr, [released](void*) mutable {
            released.TrySetValue();
        });
        auto registry = std::make_shared<TWriterMetricRegistry>(
            [attempted, notifyRelease = std::move(notifyRelease)](const auto&) mutable {
                Y_UNUSED(notifyRelease);
                attempted.TrySetValue();
                return false;
            });
        {
            TDriver driver(server.MakeConfig().SetMetricRegistry(registry));
            TTopicClient client(driver);
            auto writer = client.CreateSimpleBlockingWriteSession(WriteSettings("shutdown-registry", "shutdown-registry"));
            UNIT_ASSERT(writer->Write("data", std::nullopt, std::nullopt, Timeout));
            UNIT_ASSERT(writer->Close(Timeout));
            writer.reset();
            UNIT_ASSERT(attempted.GetFuture().Wait(Timeout));
            UNIT_ASSERT(!client.FlushWriterMetrics(TDuration::Zero()));
        }
        registry.reset();
        UNIT_ASSERT(released.GetFuture().Wait(Timeout));
    }

    Y_UNIT_TEST(FlushWriterMetricsWaitsForFinalUpdateWithATimeout) {
        TWriterMetricServer server;
        auto backendStarted = NThreading::NewPromise<bool>();
        auto unblock = NThreading::NewPromise();
        Y_DEFER { unblock.TrySetValue(); };
        auto observedClient = std::make_shared<std::weak_ptr<TTopicClient>>();
        auto registry = std::make_shared<TWriterMetricRegistry>(TWriterMetricRegistry::TRegistrationHook{},
            [backendStarted, unblock, observedClient](const auto& key, std::uint64_t) mutable -> std::optional<std::uint64_t> {
                if (key.Name == MetricName::kTopicWriterWrittenMessages) {
                    const auto client = observedClient->lock();
                    backendStarted.TrySetValue(client && client->FlushWriterMetrics(Timeout * 4));
                    unblock.GetFuture().Wait(Timeout * 4);
                }
                return std::nullopt;
            });
        TDriver driver(server.MakeConfig().SetMetricRegistry(registry));
        auto client = std::make_shared<TTopicClient>(driver);
        UNIT_ASSERT(client->FlushWriterMetrics(TDuration::Zero()));
        *observedClient = client;

        auto writer = client->CreateSimpleBlockingWriteSession(WriteSettings("flush-metrics", "flush-metrics"));
        UNIT_ASSERT(writer->Write("final", std::nullopt, std::nullopt, Timeout));
        UNIT_ASSERT(writer->Close(Timeout));
        writer.reset();
        const auto started = backendStarted.GetFuture();
        UNIT_ASSERT(started.Wait(Timeout));
        UNIT_ASSERT(!started.GetValue());
        driver.Stop(true);

        UNIT_ASSERT(!client->FlushWriterMetrics(TDuration::Zero()));
        UNIT_ASSERT(!client->FlushWriterMetrics(TDuration::MilliSeconds(5)));
        unblock.SetValue();
        UNIT_ASSERT(client->FlushWriterMetrics(Timeout));

        const auto labels = WriterLabels(Topic, "flush-metrics");
        UNIT_ASSERT_VALUES_EQUAL(registry->GetCounterValue(MetricName::kTopicWriterSendingMessages, labels), 1u);
        UNIT_ASSERT_VALUES_EQUAL(registry->GetCounterValue(MetricName::kTopicWriterSendingBytes, labels), 5u);
        UNIT_ASSERT_VALUES_EQUAL(registry->GetCounterValue(MetricName::kTopicWriterWrittenMessages, labels), 1u);
        UNIT_ASSERT(client->FlushWriterMetrics(TDuration::Zero()));
    }

    Y_UNIT_TEST(FlushWriterMetricsWaitsForFinalAckHistogramAndGaugeRetirement) {
        TWriterMetricServer server;
        auto ackStarted = NThreading::NewPromise();
        auto releaseAck = NThreading::NewPromise();
        auto retireStarted = NThreading::NewPromise();
        auto releaseRetire = NThreading::NewPromise();
        Y_DEFER {
            releaseAck.TrySetValue();
            releaseRetire.TrySetValue();
        };
        auto registry = std::make_shared<TWriterBufferMetricRegistry>(nullptr,
            [ackStarted, releaseAck](std::string_view name, const NMetrics::TLabels&, size_t) mutable {
                if (name == MetricName::kTopicWriterMessageAckDuration && ackStarted.TrySetValue()) {
                    releaseAck.GetFuture().Wait(Timeout * 4);
                }
                return true;
            }, nullptr, nullptr, [retireStarted, releaseRetire]() mutable {
                if (retireStarted.TrySetValue()) {
                    releaseRetire.GetFuture().Wait(Timeout * 4);
                }
            });
        TDriver driver(server.MakeConfig().SetMetricRegistry(registry));
        TTopicClient client(driver);
        const auto labels = WriterLabels(Topic, "drain-ack-and-age");
        auto writer = client.CreateWriteSession(WriteSettings("drain-ack-and-age", "drain-ack-and-age"));
        WaitUntil([&] { return registry->Observe(MetricName::kTopicWriterSendingOldestAge, labels) == 0.0; });

        writer->Write(WaitForToken(*writer), "final ACK");
        UNIT_ASSERT(ackStarted.GetFuture().Wait(Timeout));
        UNIT_ASSERT(writer->Close(Timeout));
        writer.reset();
        UNIT_ASSERT(!client.FlushWriterMetrics(TDuration::Zero()));
        UNIT_ASSERT(!client.FlushWriterMetrics(TDuration::MilliSeconds(5)));

        releaseAck.SetValue();
        UNIT_ASSERT(retireStarted.GetFuture().Wait(Timeout));
        UNIT_ASSERT_VALUES_EQUAL(GetAckDurations(*registry, labels).size(), 1);
        UNIT_ASSERT(!client.FlushWriterMetrics(TDuration::Zero()));
        UNIT_ASSERT(!client.FlushWriterMetrics(TDuration::MilliSeconds(5)));

        releaseRetire.SetValue();
        UNIT_ASSERT(client.FlushWriterMetrics(Timeout));
        UNIT_ASSERT_VALUES_EQUAL(registry->GetRetiredCount(), 3);
        UNIT_ASSERT(!registry->Observe(MetricName::kTopicWriterSendingOldestAge, labels));
    }

    Y_UNIT_TEST(DoesNotReplayAddThatAppliedPartOfItsDelta) {
        TWriterMetricServer server;
        auto firstBulk = NThreading::NewPromise<std::uint64_t>();
        auto registry = std::make_shared<TWriterMetricRegistry>(TWriterMetricRegistry::TRegistrationHook{},
            [firstBulk](const auto& key, std::uint64_t delta) mutable -> std::optional<std::uint64_t> {
                if (key.Name == MetricName::kTopicWriterSendingBytes && firstBulk.TrySetValue(delta)) {
                    return 1;
                }
                return std::nullopt;
            });
        TDriver driver(server.MakeConfig().SetMetricRegistry(registry));
        TTopicClient client(driver);
        auto writer = client.CreateWriteSession(WriteSettings("partial-add", "partial-add"));
        constexpr ui32 originalSize = 1 << 20;
        writer->WriteEncoded(WaitForToken(*writer), "encoded", ECodec::GZIP, originalSize);
        const auto first = firstBulk.GetFuture();
        UNIT_ASSERT(first.Wait(Timeout));
        UNIT_ASSERT_VALUES_EQUAL(first.GetValue(), originalSize);
        writer->Write(WaitForToken(*writer), "next");
        UNIT_ASSERT(writer->Close(Timeout));
        writer.reset();

        const auto labels = WriterLabels(Topic, "partial-add");
        registry->AssertCounter(MetricName::kTopicWriterSendingBytes, labels, MetricUnit::kBytes, 5);
        registry->AssertCounter(MetricName::kTopicWriterSendingMessages, labels, MetricUnit::kMessage, 2);
    }

    Y_UNIT_TEST(ContinuesUncalledLegacyIncrementsAfterPartialFailure) {
        TWriterMetricServer server;
        auto calls = std::make_shared<std::atomic<unsigned>>(0);
        auto registry = std::make_shared<TWriterMetricRegistry>(TWriterMetricRegistry::TRegistrationHook{},
            [calls](const auto& key, std::uint64_t delta) -> std::optional<std::uint64_t> {
                if (key.Name == MetricName::kTopicWriterSendingBytes && ++*calls == 3) {
                    UNIT_ASSERT_VALUES_EQUAL(delta, 1u);
                    return 1; // Apply the third Inc before throwing.
                }
                return std::nullopt;
            }, TWriterMetricRegistry::EBytesCounter::IncOnly);
        TDriver driver(server.MakeConfig().SetMetricRegistry(registry));
        TTopicClient client(driver);
        auto writer = client.CreateSimpleBlockingWriteSession(WriteSettings("legacy-tail", "legacy-tail"));
        UNIT_ASSERT(writer->Write("all bytes", std::nullopt, std::nullopt, Timeout));
        UNIT_ASSERT(writer->Close(Timeout));
        writer.reset();

        UNIT_ASSERT(client.FlushWriterMetrics(Timeout));
        AssertWritten(*registry, WriterLabels(Topic, "legacy-tail"), 1, 9);
        UNIT_ASSERT_VALUES_EQUAL(calls->load(), 9u);
    }

    Y_UNIT_TEST(PublicBufferedCounterBatchesWriterMetricNames) {
        auto registry = std::make_shared<NYdb::NTests::TFakeMetricRegistry>();
        TMetricBufferSettings settings;
        settings.FlushInterval = std::chrono::hours(1);
        settings.ThreadPendingThreshold = 0;
        auto buffered = CreateBufferedMetricRegistry(registry, settings);

        const std::string name(MetricName::kTopicWriterSendingBytes);
        auto counter = buffered->Counter(name);
        auto underlying = registry->GetCounter(name);
        UNIT_ASSERT(underlying);
        counter->Add(12);
        counter->Add(7);
        UNIT_ASSERT_VALUES_EQUAL(underlying->Get(), 0);
        UNIT_ASSERT(FlushBufferedMetricRegistry(buffered));
        UNIT_ASSERT_VALUES_EQUAL(underlying->Get(), 19);
        UNIT_ASSERT_VALUES_EQUAL(underlying->AddCalls(), 1);
    }

    Y_UNIT_TEST(BlockedLegacyCounterDoesNotStallOtherWritersWithBufferedRegistry) {
        TWriterMetricServer server;
        auto started = NThreading::NewPromise();
        auto unblock = NThreading::NewPromise();
        Y_DEFER { unblock.TrySetValue(); };
        const auto slowLabels = WriterLabels(Topic, "slow");
        auto registry = std::make_shared<TWriterMetricRegistry>(TWriterMetricRegistry::TRegistrationHook{},
            [slowLabels, started, unblock](const auto& key, std::uint64_t) mutable -> std::optional<std::uint64_t> {
                if (key.Name == MetricName::kTopicWriterSendingBytes && key.Labels == slowLabels && started.TrySetValue()) {
                    unblock.GetFuture().Wait(Timeout * 4);
                }
                return std::nullopt;
            }, TWriterMetricRegistry::EBytesCounter::IncOnly);
        auto buffered = CreateBufferedMetricRegistry(CreateBufferedMetricRegistry(registry));
        TDriver driver(server.MakeConfig().SetMetricRegistry(buffered));
        TTopicClient client(driver);
        auto slow = client.CreateWriteSession(WriteSettings("slow", "slow"));
        constexpr ui32 originalSize = 16'385;
        slow->WriteEncoded(WaitForToken(*slow), "encoded", ECodec::GZIP, originalSize);
        UNIT_ASSERT(started.GetFuture().Wait(Timeout));

        auto fast = client.CreateSimpleBlockingWriteSession(WriteSettings("fast", "fast"));
        UNIT_ASSERT(fast->Write("fast", std::nullopt, std::nullopt, Timeout));
        UNIT_ASSERT(fast->Close(Timeout));
        AssertWritten(*registry, WriterLabels(Topic, "fast"), 1, 4);
        UNIT_ASSERT(slow->Close(Timeout));
        slow.reset();

        unblock.SetValue();
        AssertWritten(*registry, slowLabels, 1, originalSize);
    }

    Y_UNIT_TEST(CountsProducerStopWhenQueuedDeferredPublicationIsRejected) {
        TTopicSdkTestSetup setup(TEST_CASE_NAME);
        auto registry = std::make_shared<TWriterMetricRegistry>();
        TDriver driver(setup.MakeDriverConfig().SetMetricRegistry(registry));
        TTopicClient client(driver);

        for (const bool sealed : {false, true}) {
            const std::string name = sealed ? "sealed-publication" : "invalid-publication";
            TDeferredPublication publication(sealed ? 42u : 0u);
            if (sealed) {
                const auto& ackState = TDeferredPublication::TAccess::AckState(publication);
                UNIT_ASSERT(ackState->TryOnWrite());
                ackState->OnAck();
                UNIT_ASSERT(ackState->WaitAllAcks().GetValue().IsSuccess());
            }
            TProducerSettings settings;
            settings.Path(setup.GetTopicPath()).WriterName(name).Codec(ECodec::RAW);
            settings.ProducerIdPrefix(name);
            auto writer = client.CreateProducer(settings);
            auto message = TWriteMessage("queued").DeferredPublication(publication);
            UNIT_ASSERT(writer->Write(std::move(message)).IsQueued());
            const auto flushed = writer->Flush();
            UNIT_ASSERT(flushed.Wait(Timeout));
            const auto& result = flushed.GetValue();
            UNIT_ASSERT(result.IsClosed() && result.ClosedDescription);
            UNIT_ASSERT_VALUES_EQUAL(result.ClosedDescription->GetStatus(), EStatus::BAD_REQUEST);
            UNIT_ASSERT(writer->Close(Timeout).IsAlreadyClosed());
            writer.reset();

            auto labels = WriterLabels(setup.GetTopicPath(), name);
            registry->AssertCounter(MetricName::kTopicWriterSendingMessages, labels, MetricUnit::kMessage, 1);
            registry->AssertCounter(MetricName::kTopicWriterSendingBytes, labels, MetricUnit::kBytes, 6);
            labels.emplace(MetricLabel::kStatusCode, "BAD_REQUEST");
            labels.emplace(MetricLabel::kRetryDecision, MetricValue::kSessionErrorRetryDecisionStop);
            labels.emplace(MetricLabel::kErrorType, kErrorTypeYdb);
            registry->AssertCounter(MetricName::kTopicWriterSessionErrors, labels, MetricUnit::kError, 1);
        }
        registry->AssertSeriesCount(6);
    }

    Y_UNIT_TEST(DisabledAndReentrantRegistry) {
        TWriterMetricServer server;
        auto closedByCallback = NThreading::NewPromise<bool>();
        auto observedWriter = std::make_shared<std::weak_ptr<ISimpleBlockingWriteSession>>();
        auto registry = std::make_shared<TWriterMetricRegistry>([observedWriter, closedByCallback](const auto& key) mutable {
            if (key.Name == MetricName::kTopicWriterWrittenMessages && !closedByCallback.GetFuture().IsReady()) {
                if (auto writer = observedWriter->lock()) {
                    closedByCallback.TrySetValue(writer->Close(Timeout));
                }
                throw std::runtime_error("writer registry test");
            }
            return true;
        });
        TDriver driver(server.MakeConfig().SetMetricRegistry(registry));
        TTopicClient client(driver);
        auto unnamed = client.CreateSimpleBlockingWriteSession(WriteSettings("unnamed", ""));
        UNIT_ASSERT(unnamed->Write("unnamed", std::nullopt, std::nullopt, Timeout));
        UNIT_ASSERT(unnamed->Close(Timeout));
        registry->AssertSeriesCount(0);

        TDriver noRegistry(server.MakeConfig());
        TTopicClient noRegistryClient(noRegistry);
        auto unobserved = noRegistryClient.CreateSimpleBlockingWriteSession(WriteSettings("unobserved", "unobserved"));
        UNIT_ASSERT(unobserved->Write("unobserved", std::nullopt, std::nullopt, Timeout));
        UNIT_ASSERT(unobserved->Close(Timeout));
        UNIT_ASSERT(noRegistryClient.FlushWriterMetrics(TDuration::Zero()));

        auto writer = client.CreateSimpleBlockingWriteSession(WriteSettings("reentrant", "reentrant"));
        *observedWriter = writer;
        UNIT_ASSERT(writer->Write("test", std::nullopt, std::nullopt, Timeout));
        const auto closed = closedByCallback.GetFuture();
        UNIT_ASSERT(closed.Wait(Timeout) && closed.GetValue());
        const auto labels = WriterLabels(Topic, "reentrant");
        AssertWritten(*registry, labels, 1, 4);
        registry->AssertSeriesCount(3);
    }
}

} // namespace NTests
} // namespace NYdb::NTopic
