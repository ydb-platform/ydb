#include "ut_utils/topic_sdk_test_setup.h"

#include <ydb/public/api/grpc/ydb_topic_v1.grpc.pb.h>
#include <ydb/public/api/protos/persqueue_error_codes_v1.pb.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/metrics/metric_buffer.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/topic/executor.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/types/credentials/credentials.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/types/exceptions/exceptions.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/types/executor/executor.h>
#include <ydb/public/sdk/cpp/src/client/impl/observability/constants.h>
#include <ydb/public/sdk/cpp/src/client/impl/observability/error_category/error_category.h>
#include <ydb/public/sdk/cpp/src/client/topic/impl/deferred_publication_ack_tracker.h>
#include <ydb/public/sdk/cpp/src/client/topic/impl/producer.h>
#include <ydb/public/sdk/cpp/src/client/topic/impl/write_session.h>
#include <ydb/public/sdk/cpp/tests/common/fake_metric_registry.h>
#include <ydb/public/sdk/cpp/src/library/kafka/kafka_records.h>

#include <grpcpp/server.h>
#include <grpcpp/server_builder.h>

#include <library/cpp/logger/record.h>
#include <library/cpp/testing/unittest/registar.h>
#include <util/generic/scope.h>

#include <array>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <deque>
#include <functional>
#include <future>
#include <initializer_list>
#include <limits>
#include <stdexcept>
#include <thread>
#include <tuple>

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
    static void AssertNoSentProcessingHandle(IWriteSession& session) {
        auto impl = static_cast<TWriteSession&>(session).TryGetImpl();
        const std::lock_guard lock(impl->Lock);
        UNIT_ASSERT(!impl->SentOriginalMessages.empty());
        UNIT_ASSERT(!impl->SentOriginalMessages.front().Metrics);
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

} // namespace NYdb::inline Dev::NTopic

namespace NYdb::inline Dev::NTopic::NTests {
namespace {

using namespace NObservability;

constexpr auto Timeout = TDuration::Seconds(15);
constexpr std::string_view Topic = "writer-metrics-topic";
constexpr std::uint32_t OrdinaryBatchSize = 2048;
constexpr std::uint32_t LargeBatchSize = 9000;
constexpr auto TimingCodec = static_cast<ECodec>(static_cast<std::uint32_t>(ECodec::CUSTOM) + 1);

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

    struct THistogramSeries {
        std::string Unit;
        int Registrations = 0;
        std::vector<double> Buckets;
        std::vector<double> Samples;
    };

    struct TState {
        std::mutex Lock;
        std::condition_variable Changed;
        std::map<TKey, TSeries> Series;
        std::map<TKey, THistogramSeries> Histograms;
    };

public:
    using TRegistrationHook = std::function<bool(const TKey&)>;

    using TAddHook = std::function<std::optional<std::uint64_t>(const TKey&, std::uint64_t)>;

    enum class EBytesCounter {
        Bulk,
        IncOnly,
        LegacyObservesZero,
    };

    enum class ERecordAction {
        Record,
        ThrowBeforeRecord,
        ThrowAfterRecord,
    };

    using TRecordHook = std::function<ERecordAction(const TKey&, double)>;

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

    class THistogram final : public NMetrics::IHistogram {
    public:
        THistogram(std::shared_ptr<TState> state, TKey key, TRecordHook recordHook)
            : State(std::move(state))
            , Key(std::move(key))
            , RecordHook(std::move(recordHook))
        {
        }

        void Record(double value) override {
            const auto action = RecordHook ? RecordHook(Key, value) : ERecordAction::Record;
            if (action == ERecordAction::ThrowBeforeRecord) {
                throw std::runtime_error("Histogram write failed before applying the value");
            }
            {
                const std::lock_guard lock(State->Lock);
                State->Histograms.at(Key).Samples.push_back(value);
            }
            State->Changed.notify_all();
            if (action == ERecordAction::ThrowAfterRecord) {
                throw std::runtime_error("Histogram write failed after applying the value");
            }
        }

    private:
        const std::shared_ptr<TState> State;
        const TKey Key;
        const TRecordHook RecordHook;
    };

public:
    explicit TWriterMetricRegistry(TRegistrationHook registerHook = {}, TAddHook addHook = {},
        EBytesCounter bytesCounter = EBytesCounter::Bulk)
        : RegisterHook(std::move(registerHook))
        , AddHook(std::move(addHook))
        , BytesCounter(bytesCounter)
    {
    }

    struct THistogramOptions {
        std::function<bool(const TKey&)> OnRegister = {};
        TRecordHook OnRecord = {};
    };

    explicit TWriterMetricRegistry(THistogramOptions options)
        : HistogramOptions(std::move(options))
    {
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

    std::shared_ptr<NMetrics::IHistogram> Histogram(const std::string& name, const std::vector<double>& buckets,
        const NMetrics::TLabels& labels, const std::string& description, const std::string& unit) override
    {
        if (!name.starts_with("ydb.topic.writer.")) {
            return TFakeMetricRegistry::Histogram(name, buckets, labels, description, unit);
        }
        TKey key{name, labels};
        if (HistogramOptions.OnRegister && !HistogramOptions.OnRegister(key)) {
            return {};
        }
        {
            const std::lock_guard lock(State->Lock);
            auto& series = State->Histograms[key];
            series.Unit = unit;
            series.Buckets = buckets;
            ++series.Registrations;
        }
        return std::make_shared<THistogram>(State, std::move(key), HistogramOptions.OnRecord);
    }

    std::vector<double> WaitForHistogram(std::string_view name, const NMetrics::TLabels& labels, std::size_t count) {
        const TKey key{std::string(name), labels};
        std::unique_lock lock(State->Lock);
        UNIT_ASSERT_C(State->Changed.wait_for(lock, std::chrono::seconds(15), [&] {
            const auto it = State->Histograms.find(key);
            return it != State->Histograms.end() && it->second.Samples.size() >= count;
        }), "Missing or incomplete histogram " << name);
        const auto& series = State->Histograms.at(key);
        UNIT_ASSERT_VALUES_EQUAL(series.Samples.size(), count);
        UNIT_ASSERT_VALUES_EQUAL(series.Unit, MetricUnit::kSeconds);
        UNIT_ASSERT_VALUES_EQUAL(series.Registrations, 1);
        UNIT_ASSERT_VALUES_EQUAL(series.Buckets, GetTopicWriterDurationBuckets());
        return series.Samples;
    }

    void AssertHistogramCount(std::size_t count) {
        const std::lock_guard lock(State->Lock);
        UNIT_ASSERT_VALUES_EQUAL(State->Histograms.size(), count);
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

    bool HasCounter(std::string_view name, const NMetrics::TLabels& labels) const {
        const std::lock_guard lock(State->Lock);
        return State->Series.contains(TKey{std::string(name), labels});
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
    const EBytesCounter BytesCounter = EBytesCounter::Bulk;
    const THistogramOptions HistogramOptions;
};

void AssertWritten(TWriterMetricRegistry& registry, const NMetrics::TLabels& labels, size_t count, size_t bytes) {
    registry.AssertCounter(MetricName::kTopicWriterSendingMessages, labels, MetricUnit::kMessage, count);
    registry.AssertCounter(MetricName::kTopicWriterSendingBytes, labels, MetricUnit::kBytes, bytes);
    registry.AssertCounter(MetricName::kTopicWriterWrittenMessages, labels, MetricUnit::kMessage, count);
}

NMetrics::TLabels ProcessingLabels(std::string_view name, std::string_view codec, std::string_view error = {},
    std::string_view topic = Topic)
{
    auto labels = WriterLabels(topic, name);
    labels.emplace(MetricLabel::kCodec, codec);
    labels.emplace(MetricLabel::kOutcome, error.empty() ? MetricValue::kOutcomeOk : MetricValue::kOutcomeError);
    if (!error.empty()) {
        labels.emplace(MetricLabel::kErrorType, error);
    }
    return labels;
}

class TControlledWriterExecutor final : public IExecutor {
public:
    bool IsAsync() const override { return true; }
    void Stop() override {}

    void Post(TFunction&& task) override {
        {
            const std::lock_guard lock(Lock);
            Tasks.push_back(std::move(task));
        }
        Updated.notify_one();
    }

    TFunction Take() {
        std::unique_lock lock(Lock);
        UNIT_ASSERT_C(Updated.wait_for(lock, std::chrono::seconds(15), [&] { return !Tasks.empty(); }),
            "No task reached the compression executor");
        auto task = std::move(Tasks.front());
        Tasks.pop_front();
        return task;
    }

private:
    void DoStart() override {}

    std::mutex Lock;
    std::condition_variable Updated;
    std::deque<TFunction> Tasks;
};

class TControlledWriterCodec final : public ICodec {
public:
    explicit TControlledWriterCodec(std::function<void()> beforeCompress,
        std::function<void(const TWriteBlockCompression&)> afterCompress = {})
        : BeforeCompress(std::move(beforeCompress))
        , AfterCompress(std::move(afterCompress))
    {
    }

    std::string Decompress(const std::string& data) const override {
        return static_cast<const ICodec&>(Gzip).Decompress(data);
    }

    std::unique_ptr<IOutputStream> CreateCoder(TBuffer& data, int quality) const override {
        return static_cast<const ICodec&>(Gzip).CreateCoder(data, quality);
    }

    void CompressWriteBlock(TWriteBlockCompression& context) const override {
        BeforeCompress();
        ICodec::CompressWriteBlock(context);
        if (AfterCompress) {
            AfterCompress(context);
        }
    }

private:
    const std::function<void()> BeforeCompress;
    const std::function<void(const TWriteBlockCompression&)> AfterCompress;
    const TGzipCodec Gzip;
};

class TGzipWithRawFallback final : public ICodec {
public:
    std::string Decompress(const std::string& data) const override {
        return static_cast<const ICodec&>(Gzip).Decompress(data);
    }

    std::unique_ptr<IOutputStream> CreateCoder(TBuffer& data, int quality) const override {
        return static_cast<const ICodec&>(Gzip).CreateCoder(data, quality);
    }

    void CompressWriteBlock(TWriteBlockCompression& context) const override {
        TBuffer candidate;
        auto coder = CreateCoder(candidate, context.CompressionLevel);
        for (const auto payload : context.Payloads) {
            coder->Write(payload.data(), payload.size());
        }
        coder->Finish();
        if (candidate.size() < context.Data.size()) {
            context.Data = std::move(candidate);
            context.CodecID = static_cast<std::uint32_t>(ECodec::GZIP);
            context.Compressed = true;
        }
    }

private:
    const TGzipCodec Gzip;
};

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
        }
        operation->set_status(Ydb::StatusIds::SUCCESS);
        operation->mutable_result()->PackFrom(result);
        return grpc::Status::OK;
    }

    grpc::Status StreamWrite(grpc::ServerContext*, grpc::ServerReaderWriter<TServerMessage, TClientMessage>* stream) override {
        TClientMessage request;
        if (!stream->Read(&request) || !request.has_init_request()) {
            return {grpc::StatusCode::INVALID_ARGUMENT, "Expected InitRequest"};
        }
        const std::string producerId(request.init_request().producer_id());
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
        if (producerId == "split_0" && SplitStarted.load()) {
            init->set_last_seq_no(2);
            ++RecoveredStreams;
        }
        if (!stream->Write(response)) {
            return grpc::Status::OK;
        }
        uint64_t maxSeqNo = 0;
        while (stream->Read(&request) && request.has_write_request()) {
            response.Clear();
            response.set_status(Ydb::StatusIds::SUCCESS);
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
                if (producerId == "timing") {
                    const auto encoded = TimingEncodedPayload.GetFuture();
                    const bool compressed = encoded.IsReady() &&
                        request.write_request().codec() == static_cast<int>(TimingCodec) && message.data() == encoded.GetValue();
                    TimingWriteReceived.TrySetValue(compressed);
                    if (!compressed) {
                        return {grpc::StatusCode::INVALID_ARGUMENT, "Write arrived before compression finished"};
                    }
                    if (!AllowTimingAck.GetFuture().Wait(Timeout)) {
                        return {grpc::StatusCode::DEADLINE_EXCEEDED, "Timed out holding the write ACK"};
                    }
                }
                if (producerId == "singleton-kafka" &&
                    (request.write_request().codec() != static_cast<int>(ECodec::RAW) || message.data() != "single"))
                {
                    return {grpc::StatusCode::INVALID_ARGUMENT, "Expected one RAW record"};
                }
                if (producerId == "compression-raw-fallback" &&
                    (request.write_request().codec() != static_cast<int>(ECodec::RAW) || message.data() != "x"))
                {
                    return {grpc::StatusCode::INVALID_ARGUMENT, "Expected the original record after gzip fallback"};
                }
                auto* ack = response.mutable_write_response()->add_acks();
                if (producerId == "raw-individual") {
                    const bool first = seqNo == 7 && message.data() == "pack";
                    if (!first && !(seqNo == 11 && message.data() == "me")) {
                        return {grpc::StatusCode::INVALID_ARGUMENT, "Expected individual RAW records"};
                    }
                    ack->set_seq_no(seqNo);
                    ack->mutable_written()->set_offset(first ? 0 : 1);
                } else if (producerId == "kafka-packed" || producerId == "kafka-inner-gzip" || producerId == "kafka-inner-zstd") {
                    const auto header = NKafka::ReadKafkaBatchHeader(message.data());
                    if (request.write_request().codec() != static_cast<int>(ECodec::KAFKA_BATCH) ||
                        !header || header->RecordsCount != 2 || header->BaseSequence != 7 || seqNo != 8)
                    {
                        return {grpc::StatusCode::INVALID_ARGUMENT, "Expected a two-record Kafka batch"};
                    }
                    const auto batch = NKafka::ReadKafkaRecordBatch(message.data());
                    const auto innerCodec = producerId == "kafka-inner-gzip" ? NKafka::ECompressionType::GZIP
                        : producerId == "kafka-inner-zstd" ? NKafka::ECompressionType::ZSTD : NKafka::ECompressionType::NONE;
                    if (batch.CompressionType() != innerCodec) {
                        return {grpc::StatusCode::INVALID_ARGUMENT, "Unexpected Kafka inner codec"};
                    }
                    const auto hasBody = [](const NKafka::TKafkaBytes& value, std::string_view expected) {
                        return value && std::string_view(value->data(), value->size()) == expected;
                    };
                    if (batch.Records.size() != 2 || !hasBody(batch.Records[0].Value, "pack") || !hasBody(batch.Records[1].Value, "me")) {
                        return {grpc::StatusCode::INVALID_ARGUMENT, "Expected both Kafka record bodies"};
                    }
                    ack->set_seq_no(header->BaseSequence);
                    ack->mutable_written()->set_offset(0);
                } else if (producerId == "ordinary-kafka-packed" || producerId == "large-kafka-packed") {
                    const auto expectedSize = producerId == "ordinary-kafka-packed" ? OrdinaryBatchSize : LargeBatchSize;
                    const auto header = NKafka::ReadKafkaBatchHeader(message.data());
                    if (!header || header->RecordsCount != static_cast<std::int32_t>(expectedSize) ||
                        header->BaseSequence != 1 || seqNo != expectedSize)
                    {
                        return {grpc::StatusCode::INVALID_ARGUMENT, "Expected one Kafka batch with all records"};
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
            if (response.has_write_response() && !stream->Write(response)) {
                break;
            }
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
    NThreading::TPromise<void> WithheldWrite = NThreading::NewPromise();
    NThreading::TPromise<std::string> TimingEncodedPayload = NThreading::NewPromise<std::string>();
    NThreading::TPromise<bool> TimingWriteReceived = NThreading::NewPromise<bool>();
    NThreading::TPromise<void> AllowTimingAck = NThreading::NewPromise();

private:
    static void SetInactivePartitionError(TServerMessage& response) {
        response.set_status(Ydb::StatusIds::OVERLOADED);
        response.add_issues()->set_issue_code(Ydb::PersQueue::ErrorCode::WRITE_ERROR_PARTITION_INACTIVE);
    }

    std::atomic<bool> SplitStarted = false;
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

struct TUnserializableWriterMessage {
    friend std::string Serialize(const TUnserializableWriterMessage&) {
        throw std::runtime_error("Cannot serialize the message");
    }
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
        AssertWritten(*registry, WriterLabels(Topic, "writer"), 3, 80);
        registry->WaitForHistogram(MetricName::kTopicWriterMessageProcessingDuration, ProcessingLabels("writer", "raw"), 2);
        registry->WaitForHistogram(MetricName::kTopicWriterMessageProcessingDuration, ProcessingLabels("writer", "gzip"), 1);
        registry->AssertHistogramCount(2);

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
                    AssertWritten(*registry, WriterLabels(Topic, producerId), 2, 6);
                    const auto labels = ProcessingLabels(producerId, kafka ? "kafka_batch" : "raw");
                    registry->WaitForHistogram(MetricName::kTopicWriterMessageProcessingDuration, labels, 2);
                }
            }
        }
        registry->AssertSeriesCount(6);
        registry->AssertHistogramCount(2);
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
            .RetryPolicy(IRetryPolicy::GetFixedIntervalPolicy(TDuration::MilliSeconds(1))));
        writer->Write(WaitForToken(*writer), "retry body");
        auto flushed = writer->Flush();
        UNIT_ASSERT(flushed.Wait(Timeout) && flushed.GetValue());
        UNIT_ASSERT_VALUES_EQUAL(server.Service.RetryWrites.load(), 2);
        UNIT_ASSERT(writer->Close(Timeout));
        UNIT_ASSERT(client.FlushWriterMetrics(Timeout));
        registry->WaitForHistogram(MetricName::kTopicWriterMessageProcessingDuration,
            ProcessingLabels("retry-write", "raw"), 1);
        AssertWritten(*registry, WriterLabels(Topic, "retry-write"), 1, 10);
        auto labels = WriterLabels(Topic, "retry-write");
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
        registry->AssertSeriesCount(6);
    }

    Y_UNIT_TEST(ProducerSplitConfirmsOnlyTheSentPrefixAndResendsSuffix) {
        TWriterMetricServer server;
        auto registry = std::make_shared<TWriterMetricRegistry>();
        TDriver driver(server.MakeConfig().SetMetricRegistry(registry));
        TTopicClient client(driver);
        TProducerSettings settings;
        settings.Path(std::string(Topic)).WriterName("split").Codec(ECodec::GZIP).DirectWriteToPartition(false)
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
        const auto processingLabels = ProcessingLabels("split", "gzip");
        registry->WaitForHistogram(MetricName::kTopicWriterMessageProcessingDuration, processingLabels, 3);
        registry->WaitForHistogram(MetricName::kTopicWriterCompressionDuration, processingLabels, 4);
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

    Y_UNIT_TEST(ProcessingIncludesQueueAndDoesNotWaitForAck) {
        TWriterMetricServer server;
        auto entered = NThreading::NewPromise();
        auto release = NThreading::NewPromise();
        TCodecMap::GetTheCodecMap().Set(static_cast<std::uint32_t>(TimingCodec), std::make_unique<TControlledWriterCodec>(
            [entered, release]() mutable {
                entered.TrySetValue();
                release.GetFuture().Wait(Timeout);
            },
            [encoded = server.Service.TimingEncodedPayload](const TWriteBlockCompression& context) mutable {
                encoded.TrySetValue(std::string(context.Data.data(), context.Data.size()));
            }));
        auto registry = std::make_shared<TWriterMetricRegistry>();
        TDriver driver(server.MakeConfig().SetMetricRegistry(CreateBufferedMetricRegistry(registry)));
        TTopicClient client(driver);
        auto executor = std::make_shared<TControlledWriterExecutor>();
        auto writer = client.CreateWriteSession(WriteSettings("timing", "timing").Codec(TimingCodec).CompressionExecutor(executor));
        Y_DEFER { server.Service.AllowTimingAck.TrySetValue(); };
        const auto received = server.Service.TimingWriteReceived.GetFuture();
        writer->Write(WaitForToken(*writer), "payload", std::nullopt, TInstant::Seconds(1));
        const auto afterAdmission = std::chrono::steady_clock::now();
        auto compression = executor->Take();
        // Hold the ready task in the test executor long enough to make an omitted queue interval observable.
        UNIT_ASSERT(!entered.GetFuture().Wait(TDuration::MilliSeconds(40)));
        const auto beforeExecution = std::chrono::steady_clock::now();
        std::jthread worker(std::move(compression));
        Y_DEFER { release.TrySetValue(); };
        UNIT_ASSERT(entered.GetFuture().Wait(Timeout));
        UNIT_ASSERT(!received.IsReady());
        registry->AssertHistogramCount(0);
        release.TrySetValue();
        worker.join();

        // The usual wakeup can also send a prepared block. The server holds the ACK regardless of which path sent it.
        executor->Take()();
        auto flushed = writer->Flush();
        UNIT_ASSERT(received.Wait(Timeout) && received.GetValue());
        TWriteSessionMetricsTestHelper::AssertNoSentProcessingHandle(*writer);
        const auto labels = ProcessingLabels("timing", "custom");
        const auto compress = registry->WaitForHistogram(MetricName::kTopicWriterCompressionDuration, labels, 1).front();
        const auto processing = registry->WaitForHistogram(MetricName::kTopicWriterMessageProcessingDuration, labels, 1).front();
        const auto knownQueueInterval = std::chrono::duration<double>(beforeExecution - afterAdmission).count();
        UNIT_ASSERT_GE(processing - compress, knownQueueInterval * 0.9);
        const auto baseLabels = WriterLabels(Topic, "timing");
        UNIT_ASSERT(!flushed.IsReady());
        UNIT_ASSERT(!registry->HasCounter(MetricName::kTopicWriterWrittenMessages, baseLabels));
        server.Service.AllowTimingAck.TrySetValue();
        UNIT_ASSERT(flushed.Wait(Timeout) && flushed.GetValue());
        AssertWritten(*registry, baseLabels, 1, 7);
        UNIT_ASSERT(writer->Close(Timeout));
    }

    Y_UNIT_TEST(RecordsCodecErrorAndPropagatesItToExecutor) {
        constexpr auto throwing = ECodec::CUSTOM;
        struct TCase {
            ECodec Codec;
            std::string_view WriterName;
            std::string_view CodecLabel;
        };
        constexpr TCase cases[]{
            {throwing, "throwing", "custom"},
            {static_cast<ECodec>(19999), "last-custom", "custom"},
            {static_cast<ECodec>(9999), "below-custom", "unknown"},
            {static_cast<ECodec>(20000), "above-custom", "unknown"},
            {static_cast<ECodec>(std::numeric_limits<std::uint32_t>::max()), "largest-unknown", "unknown"},
        };
        TCodecMap::GetTheCodecMap().Set(static_cast<std::uint32_t>(throwing), std::make_unique<TControlledWriterCodec>([] {
            ythrow yexception() << "test compressor failed";
        }));

        TWriterMetricServer server;
        auto registry = std::make_shared<TWriterMetricRegistry>();
        TDriver driver(server.MakeConfig().SetMetricRegistry(registry));
        TTopicClient client(driver);
        for (const auto& [codec, writerName, codecLabel] : cases) {
            auto executor = std::make_shared<TControlledWriterExecutor>();
            const bool throwsInCall = codec == throwing;
            auto writer = client.CreateWriteSession(WriteSettings(writerName, writerName).Codec(codec).CompressionExecutor(executor));
            writer->Write(WaitForToken(*writer), "payload");
            auto compression = executor->Take();
            try {
                compression();
                UNIT_FAIL("Expected a codec error");
            } catch (const yexception& error) {
                UNIT_ASSERT_STRING_CONTAINS(error.what(), throwsInCall ? "test compressor failed" : "not provided");
            }
            UNIT_ASSERT(!writer->Close(TDuration::Zero()));
            const auto labels = ProcessingLabels(writerName, codecLabel,
                throwsInCall ? MetricValue::kCompressionError : MetricValue::kCodecLookupError);
            registry->WaitForHistogram(MetricName::kTopicWriterMessageProcessingDuration, labels, 1);
            if (throwsInCall) {
                registry->WaitForHistogram(MetricName::kTopicWriterCompressionDuration, labels, 1);
            }
        }
        registry->AssertHistogramCount(std::size(cases) + 1);
    }

    Y_UNIT_TEST(PostedCodecCallStillRecordsCompressionAfterClose) {
        TWriterMetricServer server;
        auto registry = std::make_shared<TWriterMetricRegistry>();
        TDriver driver(server.MakeConfig().SetMetricRegistry(registry));
        TTopicClient client(driver);
        auto executor = std::make_shared<TControlledWriterExecutor>();
        auto writer = client.CreateWriteSession(WriteSettings("closed", "closed").Codec(ECodec::GZIP).CompressionExecutor(executor));
        writer->Write(WaitForToken(*writer), "payload");
        auto compression = executor->Take();
        UNIT_ASSERT(!writer->Close(TDuration::Zero()));
        writer.reset();
        UNIT_ASSERT(client.FlushWriterMetrics(Timeout));
        registry->AssertHistogramCount(0);

        compression();
        UNIT_ASSERT(client.FlushWriterMetrics(Timeout));
        const auto labels = ProcessingLabels("closed", "gzip");
        registry->WaitForHistogram(MetricName::kTopicWriterCompressionDuration, labels, 1);
        registry->AssertHistogramCount(1);
    }

    Y_UNIT_TEST(ReleasedWriterCanDrainStandardCompressionPoolBeforeMetricsFlush) {
        constexpr auto codec = static_cast<ECodec>(static_cast<std::uint32_t>(ECodec::CUSTOM) + 4);
        auto entered = NThreading::NewPromise();
        auto release = NThreading::NewPromise();
        TCodecMap::GetTheCodecMap().Set(static_cast<std::uint32_t>(codec), std::make_unique<TControlledWriterCodec>(
            [entered, release]() mutable {
                entered.TrySetValue();
                release.GetFuture().GetValueSync();
            }));

        TWriterMetricServer server;
        auto registry = std::make_shared<TWriterMetricRegistry>();
        TDriver driver(server.MakeConfig().SetMetricRegistry(registry));
        auto pool = CreateThreadPoolExecutor(2);
        TTopicClientSettings settings;
        settings.DefaultCompressionExecutor(pool);
        TTopicClient client(driver, settings);
        std::jthread stopThread;
        Y_DEFER { release.TrySetValue(); };

        auto writer = client.CreateWriteSession(WriteSettings("stop-compression-pool", "stop-compression-pool").Codec(codec));
        writer->Write(WaitForToken(*writer), "payload");
        UNIT_ASSERT(entered.GetFuture().Wait(Timeout));
        UNIT_ASSERT(!writer->Close(TDuration::Zero()));
        std::weak_ptr<IWriteSession> owner = writer;
        writer.reset();
        UNIT_ASSERT(owner.expired());

        auto stopping = NThreading::NewPromise();
        auto stopped = NThreading::NewPromise();
        stopThread = std::jthread([pool, stopping, stopped]() mutable {
            stopping.SetValue();
            pool->Stop();
            stopped.SetValue();
        });
        UNIT_ASSERT(stopping.GetFuture().Wait(Timeout));
        UNIT_ASSERT(!stopped.GetFuture().IsReady());
        release.SetValue();
        UNIT_ASSERT(stopped.GetFuture().Wait(Timeout));
        stopThread.join();

        UNIT_ASSERT(client.FlushWriterMetrics(Timeout));
        registry->WaitForHistogram(MetricName::kTopicWriterCompressionDuration,
            ProcessingLabels("stop-compression-pool", "custom"), 1);
        registry->AssertHistogramCount(1);
    }

    Y_UNIT_TEST(SingleRecordKafkaCodecLeavesRawProcessingOnly) {
        TWriterMetricServer server;
        auto registry = std::make_shared<TWriterMetricRegistry>();
        TDriver driver(server.MakeConfig().SetMetricRegistry(registry));
        TTopicClient client(driver);
        auto writer = client.CreateWriteSession(WriteSettings("singleton-kafka", "singleton-kafka").Codec(ECodec::KAFKA_BATCH));
        writer->Write(WaitForToken(*writer), "single");
        auto flushed = writer->Flush();
        UNIT_ASSERT(flushed.Wait(Timeout) && flushed.GetValue());
        UNIT_ASSERT(writer->Close(Timeout));
        AssertWritten(*registry, WriterLabels(Topic, "singleton-kafka"), 1, 6);
        registry->WaitForHistogram(MetricName::kTopicWriterMessageProcessingDuration, ProcessingLabels("singleton-kafka", "raw"), 1);
        registry->AssertHistogramCount(1);
    }

    Y_UNIT_TEST(KafkaInnerCompressionUsesCompressorLabels) {
        TWriterMetricServer server;
        auto registry = std::make_shared<TWriterMetricRegistry>();
        TDriver driver(server.MakeConfig().SetMetricRegistry(registry));
        TTopicClient client(driver);
        for (const auto& [codec, codecLabel, writerName] : {
            std::tuple{ECodec::GZIP, "gzip", "kafka-inner-gzip"},
            std::tuple{ECodec::ZSTD, "zstd", "kafka-inner-zstd"},
        }) {
            auto writer = client.CreateWriteSession(WriteSettings(writerName, writerName)
                .Codec(ECodec::KAFKA_BATCH).BatchInnerCodec(codec)
                .BatchFlushInterval(TDuration::Hours(1)).BatchFlushMessageCount(2));
            writer->Write(WaitForToken(*writer), "pack", 7);
            writer->Write(WaitForToken(*writer), "me", 8);
            auto flushed = writer->Flush();
            UNIT_ASSERT(flushed.Wait(Timeout) && flushed.GetValue());
            UNIT_ASSERT(writer->Close(Timeout));
            registry->WaitForHistogram(MetricName::kTopicWriterMessageProcessingDuration, ProcessingLabels(writerName, "kafka_batch"), 2);
            // Kafka compresses the records once for the size and once for serialization.
            registry->WaitForHistogram(MetricName::kTopicWriterCompressionDuration, ProcessingLabels(writerName, codecLabel), 2);
        }
        registry->AssertHistogramCount(4);
    }

    Y_UNIT_TEST(KafkaFramingUnderCustomIdDoesNotReportCompression) {
        constexpr auto alias = static_cast<ECodec>(static_cast<std::uint32_t>(ECodec::CUSTOM) + 2);
        TCodecMap::GetTheCodecMap().Set(static_cast<std::uint32_t>(alias), std::make_unique<TKafkaBatchCodec>());
        TWriterMetricServer server;
        auto registry = std::make_shared<TWriterMetricRegistry>();
        TDriver driver(server.MakeConfig().SetMetricRegistry(registry));
        TTopicClient client(driver);
        auto writer = client.CreateWriteSession(WriteSettings("kafka-packed", "kafka-alias")
            .Codec(alias).BatchFlushInterval(TDuration::Hours(1)).BatchFlushMessageCount(2));
        writer->Write(WaitForToken(*writer), "pack", 7);
        writer->Write(WaitForToken(*writer), "me", 8);
        auto flushed = writer->Flush();
        UNIT_ASSERT(flushed.Wait(Timeout) && flushed.GetValue());
        UNIT_ASSERT(writer->Close(Timeout));
        registry->WaitForHistogram(MetricName::kTopicWriterMessageProcessingDuration,
            ProcessingLabels("kafka-alias", "kafka_batch"), 2);
        registry->AssertHistogramCount(1);
    }

    Y_UNIT_TEST(CompressorUnderKafkaIdReportsActualCodec) {
        constexpr auto kafkaId = static_cast<std::uint32_t>(ECodec::KAFKA_BATCH);
        TCodecMap::GetTheCodecMap().Set(kafkaId, std::make_unique<TControlledWriterCodec>(
            [] {}, [](const TWriteBlockCompression& context) {
                context.CodecID = static_cast<std::uint32_t>(ECodec::GZIP);
            }));
        Y_DEFER { TCodecMap::GetTheCodecMap().Set(kafkaId, std::make_unique<TKafkaBatchCodec>()); };
        TWriterMetricServer server;
        auto registry = std::make_shared<TWriterMetricRegistry>();
        TDriver driver(server.MakeConfig().SetMetricRegistry(registry));
        TTopicClient client(driver);
        auto writer = client.CreateWriteSession(WriteSettings("gzip-under-kafka-id", "gzip-under-kafka-id")
            .Codec(ECodec::KAFKA_BATCH));
        writer->Write(WaitForToken(*writer), "payload");
        auto flushed = writer->Flush();
        UNIT_ASSERT(flushed.Wait(Timeout) && flushed.GetValue());
        UNIT_ASSERT(writer->Close(Timeout));
        const auto labels = ProcessingLabels("gzip-under-kafka-id", "gzip");
        registry->WaitForHistogram(MetricName::kTopicWriterMessageProcessingDuration, labels, 1);
        registry->WaitForHistogram(MetricName::kTopicWriterCompressionDuration, labels, 1);
        registry->AssertHistogramCount(2);
    }

    Y_UNIT_TEST(CustomCompressorReportsAttemptWhenItKeepsRawPayload) {
        constexpr auto codec = static_cast<ECodec>(static_cast<std::uint32_t>(ECodec::CUSTOM) + 3);
        TCodecMap::GetTheCodecMap().Set(static_cast<std::uint32_t>(codec), std::make_unique<TGzipWithRawFallback>());
        TWriterMetricServer server;
        auto registry = std::make_shared<TWriterMetricRegistry>();
        TDriver driver(server.MakeConfig().SetMetricRegistry(registry));
        TTopicClient client(driver);
        constexpr std::string_view writerName = "compression-raw-fallback";
        auto writer = client.CreateWriteSession(WriteSettings(writerName, writerName).Codec(codec));
        // A complete gzip stream is larger than this one-byte input.
        writer->Write(WaitForToken(*writer), "x");
        auto flushed = writer->Flush();
        UNIT_ASSERT(flushed.Wait(Timeout) && flushed.GetValue());
        UNIT_ASSERT(writer->Close(Timeout));
        registry->WaitForHistogram(MetricName::kTopicWriterCompressionDuration, ProcessingLabels(writerName, "custom"), 1);
        registry->WaitForHistogram(MetricName::kTopicWriterMessageProcessingDuration, ProcessingLabels(writerName, "raw"), 1);
        registry->AssertHistogramCount(2);
    }

    Y_UNIT_TEST(OrdinaryKafkaBatchPublishesThroughSmallMetricBuffer) {
        TWriterMetricServer server;
        auto registry = std::make_shared<TWriterMetricRegistry>();
        auto buffered = CreateBufferedMetricRegistry(registry, {
            .FlushInterval = std::chrono::milliseconds(20),
            .ThreadPendingThreshold = 0,
            .ThreadPendingLimit = 512,
        });
        TDriver driver(server.MakeConfig().SetMetricRegistry(buffered));
        TTopicClient client(driver);
        auto writer = client.CreateWriteSession(WriteSettings("ordinary-kafka-packed", "ordinary-kafka-packed")
            .Codec(ECodec::KAFKA_BATCH)
            .BatchFlushInterval(TDuration::Hours(1))
            .BatchFlushMessageCount(OrdinaryBatchSize));
        constexpr std::string_view body = "value";
        for (std::uint32_t i = 0; i < OrdinaryBatchSize; ++i) {
            writer->Write(WaitForToken(*writer), body);
        }
        auto flushed = writer->Flush();
        UNIT_ASSERT(flushed.Wait(Timeout) && flushed.GetValue());
        UNIT_ASSERT(writer->Close(Timeout));
        const auto labels = ProcessingLabels("ordinary-kafka-packed", "kafka_batch");
        registry->WaitForHistogram(MetricName::kTopicWriterMessageProcessingDuration, labels, OrdinaryBatchSize);
        AssertWritten(*registry, WriterLabels(Topic, "ordinary-kafka-packed"), OrdinaryBatchSize, body.size() * OrdinaryBatchSize);
    }

    Y_UNIT_TEST(RecordsEveryMessageInOneLargeKafkaBatch) {
        TWriterMetricServer server;
        auto registry = std::make_shared<TWriterMetricRegistry>();
        TDriver driver(server.MakeConfig().SetMetricRegistry(registry));
        TTopicClient client(driver);
        auto writer = client.CreateWriteSession(WriteSettings("large-kafka-packed", "large-kafka-packed")
            .Codec(ECodec::KAFKA_BATCH)
            .BatchFlushInterval(TDuration::Hours(1))
            .BatchFlushMessageCount(LargeBatchSize));
        constexpr std::string_view body = "value";
        for (std::uint32_t i = 0; i < LargeBatchSize; ++i) {
            writer->Write(WaitForToken(*writer), body);
        }
        auto flushed = writer->Flush();
        UNIT_ASSERT(flushed.Wait(Timeout) && flushed.GetValue());
        UNIT_ASSERT(writer->Close(Timeout));
        const auto labels = ProcessingLabels("large-kafka-packed", "kafka_batch");
        registry->WaitForHistogram(MetricName::kTopicWriterMessageProcessingDuration, labels, LargeBatchSize);
        AssertWritten(*registry, WriterLabels(Topic, "large-kafka-packed"), LargeBatchSize, body.size() * LargeBatchSize);
    }

    Y_UNIT_TEST(ProcessingRetriesUnavailableHistogramAfterOwnerRelease) {
        using TMetrics = TWriterMetrics;
        auto firstFailure = NThreading::NewPromise();
        auto sixthFailure = NThreading::NewPromise();
        auto available = NThreading::NewPromise();
        auto registry = std::make_shared<TWriterMetricRegistry>(TWriterMetricRegistry::THistogramOptions{
            .OnRegister = [firstFailure, sixthFailure, available, attempts = 0u](const auto& key) mutable {
                if (key.Name == MetricName::kTopicWriterMessageProcessingDuration) {
                    if (++attempts == 1) {
                        firstFailure.SetValue();
                        throw std::runtime_error("Unable to register histogram");
                    }
                    if (attempts == 6) {
                        sixthFailure.SetValue();
                    }
                    return available.GetFuture().IsReady();
                }
                return true;
            },
        });
        Y_DEFER { available.TrySetValue(); };
        auto executor = TMetrics::CreateExecutor();
        auto metrics = TMetrics::Create(WriteSettings("registration-retry", "registration-retry"),
            CreateBufferedMetricRegistry(registry), executor);
        const auto finishedAt = TMetrics::TClock::now();
        std::vector<TWriterMessageMetricsPtr> messages{
            MakeIntrusive<TWriterMessageMetrics>(finishedAt - std::chrono::seconds(60)),
            MakeIntrusive<TWriterMessageMetrics>(finishedAt - std::chrono::seconds(120)),
        };
        metrics->RecordProcessing(std::move(messages), ECodec::RAW, TMetrics::EProcessingError::None, finishedAt);
        UNIT_ASSERT(firstFailure.GetFuture().Wait(Timeout));
        metrics->RecordCompression(ECodec::GZIP, TMetrics::EProcessingError::None, std::chrono::milliseconds(1));
        metrics.reset();
        registry->WaitForHistogram(MetricName::kTopicWriterCompressionDuration,
            ProcessingLabels("registration-retry", "gzip"), 1);
        UNIT_ASSERT(sixthFailure.GetFuture().Wait(Timeout));
        UNIT_ASSERT(!TMetrics::Flush(executor, TDuration::Zero()));
        available.SetValue();
        UNIT_ASSERT(TMetrics::Flush(executor, Timeout));
        const auto recorded = registry->WaitForHistogram(MetricName::kTopicWriterMessageProcessingDuration,
            ProcessingLabels("registration-retry", "raw"), 2);
        UNIT_ASSERT_VALUES_EQUAL(recorded, (std::vector<double>{60, 120}));
    }

    Y_UNIT_TEST(ProcessingKeepsUnattemptedSamplesAfterLegacyHistogramThrows) {
        using TMetrics = TWriterMetrics;
        using ERecordAction = TWriterMetricRegistry::ERecordAction;
        constexpr std::size_t throwBefore = 32;
        constexpr std::size_t throwAfter = 64;
        auto calls = std::make_shared<std::atomic<unsigned>>(0);
        auto registry = std::make_shared<TWriterMetricRegistry>(TWriterMetricRegistry::THistogramOptions{
            .OnRecord = [calls](const auto&, double) {
                switch (calls->fetch_add(1)) {
                    case throwBefore:
                        return ERecordAction::ThrowBeforeRecord;
                    case throwAfter:
                        return ERecordAction::ThrowAfterRecord;
                    default:
                        return ERecordAction::Record;
                }
            },
        });
        auto executor = TMetrics::CreateExecutor();
        auto metrics = TMetrics::Create(WriteSettings("partial-write", "partial-write"), registry, executor);
        const auto finishedAt = TMetrics::TClock::now();
        std::vector<TWriterMessageMetricsPtr> messages;
        messages.reserve(OrdinaryBatchSize);
        std::vector<double> expected;
        expected.reserve(OrdinaryBatchSize - 1);
        for (std::size_t i = 0; i < OrdinaryBatchSize; ++i) {
            const auto elapsed = std::chrono::duration_cast<TMetrics::TClock::duration>(std::chrono::microseconds(i + 1));
            messages.push_back(MakeIntrusive<TWriterMessageMetrics>(finishedAt - elapsed));
            if (i != throwBefore) {
                expected.push_back(std::chrono::duration<double>(elapsed).count());
            }
        }
        metrics->RecordProcessing(std::move(messages), ECodec::RAW, TMetrics::EProcessingError::None, finishedAt);
        UNIT_ASSERT(TMetrics::Flush(executor, Timeout));
        const auto recorded = registry->WaitForHistogram(MetricName::kTopicWriterMessageProcessingDuration,
            ProcessingLabels("partial-write", "raw"), expected.size());
        UNIT_ASSERT_VALUES_EQUAL(recorded, expected);
        UNIT_ASSERT_VALUES_EQUAL(calls->load(), OrdinaryBatchSize);
    }

    Y_UNIT_TEST(AnotherWriterPublishesWhileProcessingExportIsBlocked) {
        using TMetrics = TWriterMetrics;
        auto blocked = NThreading::NewPromise();
        auto release = NThreading::NewPromise();
        auto registry = std::make_shared<TWriterMetricRegistry>(TWriterMetricRegistry::THistogramOptions{
            .OnRegister = [blocked, release](const auto& key) mutable {
                if (key.Labels == ProcessingLabels("slow-processing", "raw")) {
                    blocked.TrySetValue();
                    release.GetFuture().GetValueSync();
                }
                return true;
            },
        });
        TMetricBufferSettings settings;
        settings.ThreadPendingLimit = 8;
        settings.ThreadPendingThreshold = 0;
        settings.FlushInterval = std::chrono::hours(1);
        auto buffered = CreateBufferedMetricRegistry(CreateBufferedMetricRegistry(registry, settings), settings);
        Y_DEFER { release.TrySetValue(); };
        auto executor = TMetrics::CreateExecutor();
        auto slowMetrics = TMetrics::Create(WriteSettings("slow-processing", "slow-processing"), buffered, executor);
        const auto now = TMetrics::TClock::now();
        slowMetrics->RecordProcessing({MakeIntrusive<TWriterMessageMetrics>(now)},
            ECodec::RAW, TMetrics::EProcessingError::None, now);
        UNIT_ASSERT(blocked.GetFuture().Wait(Timeout));

        auto fastMetrics = TMetrics::Create(WriteSettings("fast-processing", "fast-processing"), buffered, executor);
        std::vector<TWriterMessageMetricsPtr> fastMessages;
        fastMessages.reserve(OrdinaryBatchSize);
        for (std::size_t i = 0; i < OrdinaryBatchSize; ++i) {
            fastMessages.push_back(MakeIntrusive<TWriterMessageMetrics>(now));
        }
        fastMetrics->RecordProcessing(std::move(fastMessages), ECodec::RAW, TMetrics::EProcessingError::None, now);
        registry->WaitForHistogram(MetricName::kTopicWriterMessageProcessingDuration,
            ProcessingLabels("fast-processing", "raw"), OrdinaryBatchSize);
        UNIT_ASSERT(!release.GetFuture().IsReady());
        release.TrySetValue();
        registry->WaitForHistogram(MetricName::kTopicWriterMessageProcessingDuration,
            ProcessingLabels("slow-processing", "raw"), 1);
    }

    Y_UNIT_TEST(ProcessingPublisherDeliversAllBatchesAfterBlockedRegistration) {
        using TMetrics = TWriterMetrics;
        auto blocked = NThreading::NewPromise();
        auto release = NThreading::NewPromise();
        auto gzipCountBeforeZstd = NThreading::NewPromise<std::size_t>();
        auto gzipCount = std::make_shared<std::atomic_size_t>(0);
        auto registry = std::make_shared<TWriterMetricRegistry>(TWriterMetricRegistry::THistogramOptions{
            .OnRegister = [blocked, release](const auto&) mutable {
                blocked.TrySetValue();
                release.GetFuture().Wait(Timeout);
                return true;
            },
            .OnRecord = [gzipCountBeforeZstd, gzipCount](const auto& key, double) mutable {
                if (key.Labels.at(std::string(MetricLabel::kCodec)) == "gzip") {
                    ++*gzipCount;
                } else if (key.Labels.at(std::string(MetricLabel::kCodec)) == "zstd") {
                    gzipCountBeforeZstd.TrySetValue(gzipCount->load());
                }
                return TWriterMetricRegistry::ERecordAction::Record;
            },
        });
        Y_DEFER { release.TrySetValue(); };
        auto executor = TMetrics::CreateExecutor();
        auto metrics = TMetrics::Create(WriteSettings("processing-backlog", "processing-backlog"), registry, executor);
        const auto finishedAt = TMetrics::TClock::now();
        auto recordBatch = [&](ECodec codec, std::size_t offset) {
            std::vector<TWriterMessageMetricsPtr> messages;
            std::vector<double> expected;
            messages.reserve(LargeBatchSize);
            expected.reserve(LargeBatchSize);
            for (std::size_t i = 0; i < LargeBatchSize; ++i) {
                const auto elapsed = std::chrono::duration_cast<TMetrics::TClock::duration>(
                    std::chrono::microseconds(offset + i));
                messages.push_back(MakeIntrusive<TWriterMessageMetrics>(finishedAt - elapsed));
                expected.push_back(std::chrono::duration<double>(elapsed).count());
            }
            metrics->RecordProcessing(std::move(messages), codec, TMetrics::EProcessingError::None, finishedAt);
            return expected;
        };
        const auto gzip = recordBatch(ECodec::GZIP, 0);
        UNIT_ASSERT(blocked.GetFuture().Wait(Timeout));
        const auto zstd = recordBatch(ECodec::ZSTD, LargeBatchSize);
        const auto kafka = recordBatch(ECodec::KAFKA_BATCH, LargeBatchSize * 2);
        metrics.reset();
        UNIT_ASSERT(!TMetrics::Flush(executor, TDuration::Zero()));
        release.SetValue();
        UNIT_ASSERT(TMetrics::Flush(executor, Timeout));

        const auto gzipRecorded = registry->WaitForHistogram(MetricName::kTopicWriterMessageProcessingDuration,
            ProcessingLabels("processing-backlog", "gzip"), LargeBatchSize);
        const auto zstdRecorded = registry->WaitForHistogram(MetricName::kTopicWriterMessageProcessingDuration,
            ProcessingLabels("processing-backlog", "zstd"), LargeBatchSize);
        const auto kafkaRecorded = registry->WaitForHistogram(MetricName::kTopicWriterMessageProcessingDuration,
            ProcessingLabels("processing-backlog", "kafka_batch"), LargeBatchSize);
        UNIT_ASSERT_VALUES_EQUAL(gzipRecorded, gzip);
        UNIT_ASSERT_VALUES_EQUAL(zstdRecorded, zstd);
        UNIT_ASSERT_VALUES_EQUAL(kafkaRecorded, kafka);
        UNIT_ASSERT_LT(gzipCountBeforeZstd.GetFuture().GetValue(), LargeBatchSize);
        registry->AssertHistogramCount(3);
    }

    Y_UNIT_TEST(CompressionPublisherDeliversAllSamplesAfterBlockedRegistration) {
        using TMetrics = TWriterMetrics;
        auto blocked = NThreading::NewPromise();
        auto release = NThreading::NewPromise();
        auto registry = std::make_shared<TWriterMetricRegistry>(TWriterMetricRegistry::THistogramOptions{
            .OnRegister = [blocked, release](const auto&) mutable {
                blocked.TrySetValue();
                release.GetFuture().Wait(Timeout);
                return true;
            },
        });
        Y_DEFER { release.TrySetValue(); };
        auto executor = TMetrics::CreateExecutor();
        auto metrics = TMetrics::Create(WriteSettings("compression-backlog", "compression-backlog"), registry, executor);
        metrics->RecordCompression(ECodec::GZIP, TMetrics::EProcessingError::None, TMetrics::TClock::duration::zero());
        UNIT_ASSERT(blocked.GetFuture().Wait(Timeout));
        std::vector<double> gzip{0};
        std::vector<double> zstd;
        for (size_t i = 0; i < LargeBatchSize; ++i) {
            const auto elapsed = std::chrono::duration_cast<TMetrics::TClock::duration>(std::chrono::microseconds(i + 1));
            const bool error = i % 2 == 1;
            auto& expected = error ? zstd : gzip;
            expected.push_back(std::chrono::duration<double>(elapsed).count());
            metrics->RecordCompression(error ? ECodec::ZSTD : ECodec::GZIP,
                error ? TMetrics::EProcessingError::Compression : TMetrics::EProcessingError::None, elapsed);
            metrics->RecordAccepted(1);
        }
        metrics.reset();
        release.SetValue();
        UNIT_ASSERT(TMetrics::Flush(executor, Timeout));
        const auto gzipRecorded = registry->WaitForHistogram(MetricName::kTopicWriterCompressionDuration,
            ProcessingLabels("compression-backlog", "gzip"), gzip.size());
        const auto zstdRecorded = registry->WaitForHistogram(MetricName::kTopicWriterCompressionDuration,
            ProcessingLabels("compression-backlog", "zstd", MetricValue::kCompressionError), zstd.size());
        UNIT_ASSERT_VALUES_EQUAL(gzipRecorded, gzip);
        UNIT_ASSERT_VALUES_EQUAL(zstdRecorded, zstd);
        registry->AssertCounter(MetricName::kTopicWriterSendingMessages, WriterLabels(Topic, "compression-backlog"),
            MetricUnit::kMessage, LargeBatchSize);
        registry->AssertHistogramCount(2);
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

    Y_UNIT_TEST(FlushWriterMetricsWaitsForRetriedRegistrationAndLastHistogramPortion) {
        using TMetrics = TWriterMetrics;
        auto executor = TMetrics::CreateExecutor();
        auto registrationRefused = NThreading::NewPromise();
        auto allowRegistration = NThreading::NewPromise();
        auto lastPortionStarted = NThreading::NewPromise<bool>();
        auto releaseLastPortion = NThreading::NewPromise();
        Y_DEFER {
            allowRegistration.TrySetValue();
            releaseLastPortion.TrySetValue();
        };
        auto registry = std::make_shared<TWriterMetricRegistry>(TWriterMetricRegistry::THistogramOptions{
            .OnRegister = [registrationRefused, allowRegistration](const auto& key) mutable {
                if (key.Name == MetricName::kTopicWriterMessageProcessingDuration && !allowRegistration.GetFuture().IsReady()) {
                    registrationRefused.TrySetValue();
                    return false;
                }
                return true;
            },
            .OnRecord = [lastPortionStarted, releaseLastPortion, processingCalls = 0u,
                exporter = std::weak_ptr(executor)](const auto& key, double) mutable {
                if (key.Name == MetricName::kTopicWriterMessageProcessingDuration && ++processingCalls == OrdinaryBatchSize) {
                    lastPortionStarted.TrySetValue(TMetrics::Flush(exporter.lock(), Timeout * 4));
                    releaseLastPortion.GetFuture().Wait(Timeout * 4);
                }
                return TWriterMetricRegistry::ERecordAction::Record;
            },
        });
        auto slow = TMetrics::Create(WriteSettings("flush-processing", "flush-processing"), registry, executor);
        const auto now = TMetrics::TClock::now();
        std::vector<TWriterMessageMetricsPtr> messages;
        messages.reserve(OrdinaryBatchSize);
        for (std::size_t i = 0; i < OrdinaryBatchSize; ++i) {
            messages.push_back(MakeIntrusive<TWriterMessageMetrics>(now));
        }
        slow->RecordProcessing(std::move(messages), ECodec::RAW, TMetrics::EProcessingError::None, now);
        UNIT_ASSERT(registrationRefused.GetFuture().Wait(Timeout));
        UNIT_ASSERT(!TMetrics::Flush(executor, TDuration::Zero()));
        allowRegistration.SetValue();

        const auto lastPortion = lastPortionStarted.GetFuture();
        UNIT_ASSERT(lastPortion.Wait(Timeout));
        UNIT_ASSERT(!lastPortion.GetValue());
        slow.reset();
        auto fast = TMetrics::Create(WriteSettings("flush-compression", "flush-compression"), registry, executor);
        fast->RecordCompression(ECodec::GZIP, TMetrics::EProcessingError::None, std::chrono::milliseconds(1));
        registry->WaitForHistogram(MetricName::kTopicWriterCompressionDuration, ProcessingLabels("flush-compression", "gzip"), 1);
        UNIT_ASSERT(!TMetrics::Flush(executor, TDuration::MilliSeconds(5)));
        releaseLastPortion.SetValue();
        UNIT_ASSERT(TMetrics::Flush(executor, Timeout));
        registry->WaitForHistogram(MetricName::kTopicWriterMessageProcessingDuration,
            ProcessingLabels("flush-processing", "raw"), OrdinaryBatchSize);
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

    Y_UNIT_TEST(ReportsProcessingErrorWhenQueuedDeferredPublicationIsRejected) {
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
            settings.Path(setup.GetTopicPath()).WriterName(name).Codec(ECodec::GZIP);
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
            UNIT_ASSERT(client.FlushWriterMetrics(Timeout));

            const auto processingLabels = ProcessingLabels(name, "gzip", MetricValue::kDeferredPublicationError,
                setup.GetTopicPath());
            registry->WaitForHistogram(MetricName::kTopicWriterMessageProcessingDuration, processingLabels, 1);
            auto labels = WriterLabels(setup.GetTopicPath(), name);
            registry->AssertCounter(MetricName::kTopicWriterSendingMessages, labels, MetricUnit::kMessage, 1);
            registry->AssertCounter(MetricName::kTopicWriterSendingBytes, labels, MetricUnit::kBytes, 6);
            labels.emplace(MetricLabel::kStatusCode, "BAD_REQUEST");
            labels.emplace(MetricLabel::kRetryDecision, MetricValue::kSessionErrorRetryDecisionStop);
            labels.emplace(MetricLabel::kErrorType, kErrorTypeYdb);
            registry->AssertCounter(MetricName::kTopicWriterSessionErrors, labels, MetricUnit::kError, 1);
        }
        registry->AssertHistogramCount(2);
        registry->AssertSeriesCount(6);
    }

    Y_UNIT_TEST(RefusalsBeforeAdmissionHaveNoProcessingOutcome) {
        TTopicSdkTestSetup setup(TEST_CASE_NAME);
        auto registry = std::make_shared<TWriterMetricRegistry>();
        TDriver driver(setup.MakeDriverConfig().SetMetricRegistry(registry));
        TTopicClient client(driver);

        auto writer = client.CreateWriteSession(
            WriteSettings("invalid-direct", "invalid-direct").Path(setup.GetTopicPath()).Codec(ECodec::GZIP));
        auto message = TWriteMessage("rejected").DeferredPublication(TDeferredPublication(0u));
        writer->Write(WaitForToken(*writer), std::move(message));
        writer.reset();

        TProducerSettings settings;
        settings.Path(setup.GetTopicPath()).WriterName("failed-serialization").Codec(ECodec::GZIP);
        settings.ProducerIdPrefix("failed-serialization");
        auto producer = client.CreateTypedProducer<TUnserializableWriterMessage>(settings);
        UNIT_ASSERT_EXCEPTION_CONTAINS(
            producer->Write(TUnserializableWriterMessage{}), std::runtime_error, "Cannot serialize the message");
        producer.reset();

        UNIT_ASSERT(client.FlushWriterMetrics(Timeout));
        registry->AssertHistogramCount(0);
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

} // namespace NYdb::NTopic::NTests
