#include "ut_utils/producer_retry_policy_test_helper.h"
#include "ut_utils/topic_sdk_test_setup.h"

#include <ydb/public/api/grpc/ydb_topic_v1.grpc.pb.h>
#include <ydb/public/api/protos/persqueue_error_codes_v1.pb.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/topic/executor.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/types/exceptions/exceptions.h>
#include <ydb/public/sdk/cpp/src/client/topic/impl/deferred_publication_ack_tracker.h>
#include <ydb/public/sdk/cpp/src/client/topic/impl/writer_metrics.h>
#include <ydb/public/sdk/cpp/tests/common/fake_metric_registry.h>
#include <ydb/public/sdk/cpp/tests/integration/topic/utils/managed_executor.h>

#include <grpcpp/server.h>
#include <grpcpp/server_builder.h>

#include <library/cpp/testing/unittest/registar.h>

#include <atomic>
#include <chrono>
#include <functional>
#include <initializer_list>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <variant>
#include <vector>

namespace NYdb::inline Dev::NTopic::NTests {

namespace {

using NYdb::NTests::TFakeMetricRegistry;
using NYdb::NTests::TFakeMetricUpdates;
using NYdb::NTests::TFakeObservableGaugeRegistry;
using NYdb::NTests::TMetricKey;

constexpr auto Timeout = TDuration::Seconds(30);

const std::string Topic = "writer-metrics-topic";
const std::string SendingMessages = "ydb.topic.writer.sending.messages";
const std::string SendingBytes = "ydb.topic.writer.sending.bytes";
const std::string WrittenMessages = "ydb.topic.writer.written.messages";
const std::string SessionErrors = "ydb.topic.writer.session.errors";
const std::string BufferUsed = "ydb.topic.writer.buffer.used.bytes";
const std::string BufferLimit = "ydb.topic.writer.buffer.limit.bytes";
const std::string BufferWait = "ydb.topic.writer.buffer.wait.duration";
const std::string AckDuration = "ydb.topic.writer.message.ack.duration";
const std::string OldestAge = "ydb.topic.writer.sending.oldest_age";
const std::string ProcessingDuration = "ydb.topic.writer.message.processing.duration";
const std::string CompressionDuration = "ydb.topic.writer.compression.duration";

NMetrics::TLabels WriterLabels(const std::string& topic, const std::string& name) {
    return {{"topic", topic}, {"writer.name", name}};
}

NMetrics::TLabels ErrorLabels(const std::string& topic, const std::string& name, const std::string& decision,
    const std::string& status, const std::string& errorType)
{
    auto labels = WriterLabels(topic, name);
    labels.emplace("retry_decision", decision);
    labels.emplace("status_code", status);
    labels.emplace("error.type", errorType);
    return labels;
}

// The labels of a writer duration series; outcome=error when `errorType` is set.
NMetrics::TLabels DurationLabels(const std::string& name, const std::string& codec, const std::string& errorType = {}) {
    auto labels = WriterLabels(Topic, name);
    labels.emplace("codec", codec);
    labels.emplace("outcome", errorType.empty() ? "ok" : "error");
    if (!errorType.empty()) {
        labels.emplace("error.type", errorType);
    }
    return labels;
}

struct TRegistration {
    std::string Name;
    NMetrics::TLabels Labels;
    std::string Unit;
    std::thread::id Thread;
};

class TWriterRegistry final : public TFakeMetricRegistry {
public:
    std::shared_ptr<NMetrics::ICounter> Counter(const std::string& name, const NMetrics::TLabels& labels,
        const std::string& description, const std::string& unit) override
    {
        auto counter = TFakeMetricRegistry::Counter(name, labels, description, unit);
        if (Register(name, labels, unit) && OnCounter) {
            return OnCounter(name, std::move(counter));
        }
        return counter;
    }

    std::shared_ptr<NMetrics::IHistogram> Histogram(const std::string& name, const std::vector<double>& buckets,
        const NMetrics::TLabels& labels, const std::string& description, const std::string& unit) override
    {
        auto histogram = TFakeMetricRegistry::Histogram(name, buckets, labels, description, unit);
        if (Register(name, labels, unit) && OnHistogram) {
            return OnHistogram(name, std::move(histogram));
        }
        return histogram;
    }

    std::vector<TRegistration> GetRegistrations() {
        std::lock_guard guard(Lock);
        return Registrations;
    }

    size_t CountRegistrations(const std::string& name) {
        size_t count = 0;
        for (const auto& registration : GetRegistrations()) {
            count += registration.Name == name;
        }
        return count;
    }

    std::function<std::shared_ptr<NMetrics::ICounter>(const std::string&, std::shared_ptr<NMetrics::ICounter>)> OnCounter;
    std::function<std::shared_ptr<NMetrics::IHistogram>(const std::string&, std::shared_ptr<NMetrics::IHistogram>)> OnHistogram;

private:
    // Records the registration of a writer instrument; false for any other instrument.
    bool Register(const std::string& name, const NMetrics::TLabels& labels, const std::string& unit) {
        if (!name.starts_with("ydb.topic.writer.")) {
            return false;
        }
        std::lock_guard guard(Lock);
        Registrations.push_back({name, labels, unit, std::this_thread::get_id()});
        return true;
    }

    std::mutex Lock;
    std::vector<TRegistration> Registrations;
};

// The published total; -1 when the instrument was never registered.
std::int64_t Value(const TFakeMetricRegistry& registry, const std::string& name, const NMetrics::TLabels& labels) {
    const auto counter = registry.GetCounter(name, labels);
    return counter ? counter->Get() : -1;
}

TContinuationToken WaitForToken(IWriteSession& session) {
    const auto deadline = TInstant::Now() + Timeout;
    while (session.WaitEvent().Wait(deadline)) {
        while (auto event = session.GetEvent()) {
            if (auto* ready = std::get_if<TWriteSessionEvent::TReadyToAcceptEvent>(&*event)) {
                return std::move(ready->ContinuationToken);
            }
            if (auto* closed = std::get_if<TSessionClosedEvent>(&*event)) {
                UNIT_FAIL("Unexpected session close: " << closed->DebugString());
            }
        }
    }
    ythrow yexception() << "Timed out waiting for a continuation token";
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
    ythrow yexception() << "Timed out waiting for the session close";
}

void Flush(IWriteSession& session) {
    auto flushed = session.Flush();
    UNIT_ASSERT(flushed.Wait(Timeout) && flushed.GetValue());
}

class TWriterMetricService final : public Ydb::Topic::V1::TopicService::Service {
    using TClientMessage = Ydb::Topic::StreamWriteMessage::FromClient;
    using TServerMessage = Ydb::Topic::StreamWriteMessage::FromServer;

public:
    grpc::Status DescribeTopic(grpc::ServerContext*, const Ydb::Topic::DescribeTopicRequest*,
                               Ydb::Topic::DescribeTopicResponse* response) override {
        auto* operation = response->mutable_operation();
        operation->set_ready(true);
        const bool splitStarted = SplitStarted.load();
        if (splitStarted && ++RecoveryDescribeAttempts <= 2) {
            operation->set_status(Ydb::StatusIds::UNAVAILABLE);
            return grpc::Status::OK;
        }
        Ydb::Topic::DescribeTopicResult result;
        auto* root = result.add_partitions();
        root->set_partition_id(0);
        root->set_active(!splitStarted);
        if (splitStarted) {
            root->add_child_partition_ids(1);
            auto* child = result.add_partitions();
            child->set_partition_id(1);
            child->set_active(true);
            child->add_parent_partition_ids(0);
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
        // The "reconnect" scripts drop their first stream; the second one starts when the test releases it.
        const int reconnectStream = producerId.starts_with("reconnect") ? ++ReconnectStreams : 0;
        if (reconnectStream == 2 && !ReleaseInit.GetFuture().Wait(Timeout)) {
            return {grpc::StatusCode::DEADLINE_EXCEEDED, "The test did not release the init response"};
        }
        TServerMessage response;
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
        if (producerId == "reconnect-idle" && reconnectStream == 1) {
            return {grpc::StatusCode::UNAVAILABLE, "Disconnect after init"};
        }
        size_t ackEach = 0;
        while (stream->Read(&request) && request.has_write_request()) {
            if (producerId == "retry-write" && ++RetryWrites == 1) {
                return {grpc::StatusCode::UNAVAILABLE, "Disconnect without ACK"};
            }
            response.Clear();
            response.set_status(Ydb::StatusIds::SUCCESS);
            for (const auto& message : request.write_request().messages()) {
                const uint64_t seqNo = message.seq_no();
                if (producerId == "split_0") {
                    if (++SplitWrites > 3) {
                        return {grpc::StatusCode::INVALID_ARGUMENT, "Split ancestor received an unexpected write"};
                    }
                    if (seqNo == 2) {
                        continue; // persisted; its ACK comes from the recovered last_seq_no
                    }
                    if (seqNo == 3) {
                        SuffixSentAt.store(std::chrono::steady_clock::now());
                        if (response.has_write_response() && !stream->Write(response)) {
                            return grpc::Status::OK;
                        }
                        response.Clear();
                        response.set_status(Ydb::StatusIds::OVERLOADED);
                        response.add_issues()->set_issue_code(Ydb::PersQueue::ErrorCode::WRITE_ERROR_PARTITION_INACTIVE);
                        SplitStarted.store(true);
                        stream->Write(response);
                        return grpc::Status::OK;
                    }
                } else if (producerId == "split_1") {
                    if (seqNo != 3 || ++ChildWrites != 1) {
                        return {grpc::StatusCode::INVALID_ARGUMENT, "Split child should receive only the unconfirmed suffix"};
                    }
                    SuffixResentAt.store(std::chrono::steady_clock::now());
                } else if (producerId == "reconnect-written" && reconnectStream == 1) {
                    return {grpc::StatusCode::UNAVAILABLE, "Disconnect without ACK"};
                } else if (producerId == "withhold-ack") {
                    WithheldWrite.TrySetValue();
                    continue;
                }
                auto* ack = response.mutable_write_response()->add_acks();
                ack->set_seq_no(seqNo);
                if (producerId == "kafka-packed") {
                    // One wire record carries both writes (seqNo 7 and 8).
                    ++WireAcks;
                    ack->mutable_written()->set_offset(0);
                } else if (request.write_request().has_tx()) {
                    ack->mutable_written_in_tx();
                } else if (producerId == "skip-second" && seqNo == 2) {
                    ack->mutable_skipped()->set_reason(
                        Ydb::Topic::StreamWriteMessage::WriteResponse::WriteAck::Skipped::REASON_ALREADY_WRITTEN);
                } else {
                    ack->mutable_written()->set_offset(seqNo);
                }
                if (producerId == "ack-each") { // one response per ACK, each released by the test
                    if (!AckReleases[ackEach++].GetFuture().Wait(Timeout) || !stream->Write(response)) {
                        return grpc::Status::OK;
                    }
                    response.Clear();
                    response.set_status(Ydb::StatusIds::SUCCESS);
                }
            }
            for (const auto& batch : request.write_request().encoded_batch()) {
                auto* ack = response.mutable_write_response()->add_acks();
                ack->set_seq_no(batch.min_seq_no());
                if (producerId == "kafka-packed") {
                    ++WireAcks;
                    ack->mutable_written()->set_offset(0);
                } else if (request.write_request().has_tx()) {
                    ack->mutable_written_in_tx();
                } else {
                    ack->mutable_written()->set_offset(batch.min_seq_no());
                }
            }
            if (producerId.starts_with("terminal") && ReleaseAcks.GetFuture().Wait(Timeout)) {
                response.Clear();
                response.set_status(Ydb::StatusIds::BAD_REQUEST); // the default retry policy does not retry it
                stream->Write(response);
                return grpc::Status::OK;
            }
            if (producerId.starts_with("admission") && !ReleaseAcks.GetFuture().Wait(Timeout)) {
                return {grpc::StatusCode::DEADLINE_EXCEEDED, "The test did not release the ACKs"};
            }
            if (response.has_write_response() && !stream->Write(response)) {
                break;
            }
        }
        return grpc::Status::OK;
    }

    std::atomic<int> RetryWrites = 0;
    std::atomic<int> WireAcks = 0;
    std::atomic<int> SplitWrites = 0;
    std::atomic<int> ChildWrites = 0;
    std::atomic<int> RecoveredStreams = 0;
    std::atomic<int> RecoveryDescribeAttempts = 0;
    std::atomic<int> ReconnectStreams = 0;
    // The split script: when the parent and the child received seqNo 3.
    std::atomic<std::chrono::steady_clock::time_point> SuffixSentAt{};
    std::atomic<std::chrono::steady_clock::time_point> SuffixResentAt{};
    NThreading::TPromise<void> WithheldWrite = NThreading::NewPromise();
    NThreading::TPromise<void> ReleaseAcks = NThreading::NewPromise();
    NThreading::TPromise<void> ReleaseInit = NThreading::NewPromise();
    std::vector<NThreading::TPromise<void>> AckReleases{NThreading::NewPromise(), NThreading::NewPromise()};

private:
    std::atomic<bool> SplitStarted = false;
};

struct TWriterMetricServer {
    TWriterMetricServer() {
        grpc::ServerBuilder builder;
        builder.AddListeningPort("localhost:0", grpc::InsecureServerCredentials(), &Port);
        Server = builder.RegisterService(&Service).BuildAndStart();
        UNIT_ASSERT(Server);
    }

    ~TWriterMetricServer() {
        Service.ReleaseAcks.TrySetValue();
        Service.ReleaseInit.TrySetValue();
        for (auto& release : Service.AckReleases) {
            release.TrySetValue();
        }
        Server->Shutdown(std::chrono::system_clock::now());
    }

    TDriverConfig MakeConfig() const {
        return TDriverConfig().SetEndpoint("localhost:" + std::to_string(Port)).SetDatabase("/Root")
            .SetDiscoveryMode(EDiscoveryMode::Off);
    }

    TWriterMetricService Service;
    int Port = 0;
    std::unique_ptr<grpc::Server> Server;
};

TWriteSessionSettings WriteSettings(const std::string& producerId, const std::string& name) {
    return TWriteSessionSettings().Path(Topic).ProducerId(producerId).WriterName(name)
        .Codec(ECodec::RAW).DirectWriteToPartition(false).BatchFlushInterval(TDuration::Zero());
}

// Makes the session report, from its session-closed handler, whether writer `name` is free at that moment. A sync
// executor runs the handler inside the close, where an application would create the next writer.
NThreading::TFuture<bool> ProbeNameAtClose(TWriteSessionSettings& settings, std::shared_ptr<TWriterRegistry> registry,
    std::string name)
{
    auto isFree = NThreading::NewPromise<bool>();
    settings.EventHandlers_.HandlersExecutor(CreateSyncExecutor()).SessionClosedHandler(
        [registry = std::move(registry), name = std::move(name), isFree](const TSessionClosedEvent&) mutable {
            TWriterNameLease probe;
            isFree.TrySetValue(probe.TryAcquire(registry.get(), name));
        });
    return isFree.GetFuture();
}

class TUncommittedTransaction final : public TTransactionBase {
public:
    TUncommittedTransaction() {
        SessionId_ = &SessionId;
        TxId_ = &Id;
    }

    void AddPrecommitCallback(TPrecommitTransactionCallback) override {}
    void AddOnFailureCallback(TOnFailureTransactionCallback) override {}

private:
    const std::string SessionId = "session";
    const std::string Id = "tx";
};

// Implements only Inc(), so the default Add() is one Inc() per unit.
class TIncOnlyCounter final : public NMetrics::ICounter {
public:
    explicit TIncOnlyCounter(std::shared_ptr<NMetrics::ICounter> counter)
        : Counter(std::move(counter))
    {}

    void Inc() override {
        ++IncCalls;
        Counter->Inc();
    }

    std::atomic<std::uint64_t> IncCalls = 0;

private:
    const std::shared_ptr<NMetrics::ICounter> Counter;
};

// Forwards to the registry's counter and reports when its holder lets it go.
class TReleaseProbeCounter final : public NMetrics::IDeltaCounter {
public:
    TReleaseProbeCounter(std::shared_ptr<NMetrics::ICounter> counter, std::function<void()> onRelease)
        : Counter(std::move(counter))
        , OnRelease(std::move(onRelease))
    {}

    ~TReleaseProbeCounter() override {
        OnRelease();
    }

    void Inc() override {
        Counter->Inc();
    }

    void Add(std::uint64_t delta) override {
        Counter->Add(delta);
    }

private:
    const std::shared_ptr<NMetrics::ICounter> Counter;
    const std::function<void()> OnRelease;
};

// Applies the deltas a writer adds to its series and wakes the registry's waiters.
class TSummingGauge final : public NMetrics::IGauge {
public:
    explicit TSummingGauge(std::shared_ptr<TFakeMetricUpdates> updates)
        : Updates(std::move(updates))
    {}

    void Add(double delta) override {
        {
            std::lock_guard guard(Lock);
            Value += delta;
        }
        Updates->Notify();
    }

    void Set(double value) override {
        {
            std::lock_guard guard(Lock);
            Value = value;
            ++SetCalls;
        }
        Updates->Notify();
    }

    double Get() {
        std::lock_guard guard(Lock);
        return Value;
    }

    size_t GetSetCalls() {
        std::lock_guard guard(Lock);
        return SetCalls;
    }

private:
    const std::shared_ptr<TFakeMetricUpdates> Updates;
    std::mutex Lock;
    double Value = 0;
    size_t SetCalls = 0;
};

class TBufferRegistry final : public TFakeObservableGaugeRegistry {
public:
    std::shared_ptr<NMetrics::IGauge> Gauge(const std::string& name, const NMetrics::TLabels& labels,
        const std::string&, const std::string& unit) override
    {
        std::lock_guard guard(Lock);
        Units[name] = unit;
        auto& gauge = Gauges[TMetricKey{name, labels}];
        if (!gauge) {
            gauge = std::make_shared<TSummingGauge>(Updates_);
        }
        return gauge;
    }

    std::shared_ptr<NMetrics::IHistogram> Histogram(const std::string& name, const std::vector<double>& buckets,
        const NMetrics::TLabels& labels, const std::string& description, const std::string& unit) override
    {
        {
            std::lock_guard guard(Lock);
            Units[name] = unit;
            Buckets[name] = buckets;
            HistogramThreads[name] = std::this_thread::get_id();
        }
        return TFakeMetricRegistry::Histogram(name, buckets, labels, description, unit);
    }

    std::shared_ptr<NMetrics::IObservableGauge> ObservableGauge(const std::string& name,
        TObservableGaugeCallback callback, const NMetrics::TLabels& labels, const std::string& description,
        const std::string& unit) override
    {
        {
            std::lock_guard guard(Lock);
            Units[name] = unit;
        }
        return TFakeObservableGaugeRegistry::ObservableGauge(name, std::move(callback), labels, description, unit);
    }

    // Empty while the used gauge is not registered.
    std::optional<double> Used(const NMetrics::TLabels& labels) {
        const auto gauge = Find(labels);
        return gauge ? std::optional<double>(gauge->Get()) : std::nullopt;
    }

    size_t UsedSetCalls(const NMetrics::TLabels& labels) {
        const auto gauge = Find(labels);
        return gauge ? gauge->GetSetCalls() : 0;
    }

    std::string Unit(const std::string& name) {
        std::lock_guard guard(Lock);
        return Units[name];
    }

    std::vector<double> GetBuckets(const std::string& name) {
        std::lock_guard guard(Lock);
        return Buckets[name];
    }

    // The thread that registered the histogram.
    std::thread::id HistogramThread(const std::string& name) {
        std::lock_guard guard(Lock);
        return HistogramThreads[name];
    }

    // False when the series does not hold exactly `used` and `limit` within 30 s; an empty `limit` is no point.
    bool WaitBuffer(const NMetrics::TLabels& labels, double used, std::optional<double> limit) {
        return WaitUntil([&] { return Used(labels) == used && Observe(BufferLimit, labels) == limit; });
    }

private:
    std::shared_ptr<TSummingGauge> Find(const NMetrics::TLabels& labels) {
        std::lock_guard guard(Lock);
        const auto it = Gauges.find(TMetricKey{BufferUsed, labels});
        return it != Gauges.end() ? it->second : nullptr;
    }

    std::mutex Lock;
    std::map<TMetricKey, std::shared_ptr<TSummingGauge>> Gauges;
    std::map<std::string, std::string> Units;
    std::map<std::string, std::vector<double>> Buckets;
    std::map<std::string, std::thread::id> HistogramThreads;
};

TProducerSettings BufferProducerSettings(const std::string& prefix, const std::string& name, std::uint64_t memory) {
    TProducerSettings settings;
    settings.Path(Topic).WriterName(name).Codec(ECodec::RAW).DirectWriteToPartition(false)
        .BatchFlushInterval(TDuration::Zero()).MaxMemoryUsage(memory);
    settings.ProducerIdPrefix(prefix);
    return settings;
}

// Waits for the first ACK event and returns the continuation token issued before it, still unused.
TContinuationToken WaitForAckHoldingToken(IWriteSession& session) {
    std::optional<TContinuationToken> token;
    bool acked = false;
    const auto deadline = TInstant::Now() + Timeout;
    while (!(acked && token) && session.WaitEvent().Wait(deadline)) {
        while (auto event = session.GetEvent()) {
            if (auto* ready = std::get_if<TWriteSessionEvent::TReadyToAcceptEvent>(&*event)) {
                token = std::move(ready->ContinuationToken);
            } else if (std::holds_alternative<TWriteSessionEvent::TAcksEvent>(*event)) {
                acked = true;
            }
        }
    }
    UNIT_ASSERT(acked && token);
    return std::move(*token);
}

void WaitForAck(IWriteSession& session) {
    const auto deadline = TInstant::Now() + Timeout;
    while (session.WaitEvent().Wait(deadline)) {
        while (auto event = session.GetEvent()) {
            if (std::holds_alternative<TWriteSessionEvent::TAcksEvent>(*event)) {
                return;
            }
        }
    }
    ythrow yexception() << "Timed out waiting for an ACK";
}

// The session chose to retry its first stream, so it sends nothing until the second one starts.
void WaitForRetry(TFakeMetricRegistry& registry, const std::string& name) {
    UNIT_ASSERT(registry.WaitCounter(SessionErrors, ErrorLabels(Topic, name, "retry", "TRANSPORT_UNAVAILABLE", "transport_error"), 1));
}

TWriteSessionSettings ReconnectSettings(const std::string& producerId, const std::string& name) {
    return WriteSettings(producerId, name).RetryPolicy(IRetryPolicy::GetFixedIntervalPolicy(TDuration::MilliSeconds(1)));
}

// Forwards to a histogram; its first RecordMany throws after recording, as a backend that applied a part may.
class TThrowOnceHistogram final : public NMetrics::IHistogram {
public:
    explicit TThrowOnceHistogram(std::shared_ptr<NMetrics::IHistogram> histogram)
        : Histogram(std::move(histogram))
    {}

    void Record(double value) override {
        RecordMany({value});
    }

    void RecordMany(const std::vector<double>& values) override {
        Histogram->RecordMany(values);
        if (!Thrown.exchange(true)) {
            throw std::runtime_error("RecordMany failed");
        }
    }

private:
    const std::shared_ptr<NMetrics::IHistogram> Histogram;
    std::atomic<bool> Thrown = false;
};

// A writer whose messages the SDK compresses.
TWriteSessionSettings CompressingSettings(const std::string& name) {
    auto settings = WriteSettings("direct", name);
    settings.Codec(ECodec::GZIP);
    return settings;
}

// A writer that puts two messages into one block. Of the SDK codecs only KAFKA_BATCH frames such a block as
// separate records, which the server acknowledges by the first sequence number the SDK expects.
TWriteSessionSettings BatchingSettings(const std::string& name) {
    auto settings = WriteSettings("direct", name);
    settings.Codec(ECodec::KAFKA_BATCH).BatchFlushMessageCount(2).BatchFlushInterval(TDuration::Hours(1));
    return settings;
}

double Seconds(std::chrono::steady_clock::duration duration) {
    return std::chrono::duration<double>(duration).count();
}

// The values of a writer duration histogram in hand-over order, once it holds at least `count` of them.
std::vector<double> WaitDurations(const TFakeMetricRegistry& registry, const std::string& name,
    const NMetrics::TLabels& labels, size_t count)
{
    UNIT_ASSERT(registry.WaitUntil([&] {
        const auto histogram = registry.GetHistogram(name, labels);
        return histogram && histogram->Count() >= count;
    }));
    return registry.GetHistogram(name, labels)->GetValues();
}

// Seconds between two test clock stamps around a real RPC round trip.
double RpcGap(TTopicClient& client) {
    const auto from = std::chrono::steady_clock::now();
    UNIT_ASSERT(client.DescribeTopic(Topic).GetValueSync().IsSuccess());
    return Seconds(std::chrono::steady_clock::now() - from);
}

} // namespace

Y_UNIT_TEST_SUITE(WriterMetrics) {
    Y_UNIT_TEST(AcceptedBytesAreOriginalBodyOnly) {
        TWriterMetricServer server;
        auto registry = std::make_shared<TWriterRegistry>();
        TDriver driver(server.MakeConfig().SetMetricRegistry(registry));
        TTopicClient client(driver);
        auto writer = client.CreateWriteSession(WriteSettings("direct", "writer"));

        auto raw = TWriteMessage("abc").MessageMeta({{"trace", "metadata"}}).SeqNo(1);
        writer->Write(WaitForToken(*writer), std::move(raw));
        auto encoded = TWriteMessage::CompressedMessage("encoded", ECodec::GZIP, 77).SeqNo(2);
        writer->WriteEncoded(WaitForToken(*writer), std::move(encoded));
        auto empty = TWriteMessage("").SeqNo(3);
        writer->Write(WaitForToken(*writer), std::move(empty));
        Flush(*writer);
        UNIT_ASSERT(writer->Close(Timeout));
        driver.Stop(true);

        const auto labels = WriterLabels(Topic, "writer");
        UNIT_ASSERT_VALUES_EQUAL(Value(*registry, SendingMessages, labels), 3);
        UNIT_ASSERT_VALUES_EQUAL(Value(*registry, SendingBytes, labels), 80);
        UNIT_ASSERT_VALUES_EQUAL(Value(*registry, WrittenMessages, labels), 3);
        const std::map<std::string, std::string> units{
            {SendingMessages, "{message}"}, {SendingBytes, "By"}, {WrittenMessages, "{message}"}, {AckDuration, "s"}};
        const auto registrations = registry->GetRegistrations();
        UNIT_ASSERT_VALUES_EQUAL(registrations.size(), units.size());
        for (const auto& registration : registrations) {
            UNIT_ASSERT(registration.Labels == labels);
            UNIT_ASSERT_VALUES_EQUAL(registration.Unit, units.at(registration.Name));
        }
    }

    Y_UNIT_TEST(EmptyBodyDoesNotMaterializeBytes) {
        TWriterMetricServer server;
        auto registry = std::make_shared<TWriterRegistry>();
        TDriver driver(server.MakeConfig().SetMetricRegistry(registry));
        TTopicClient client(driver);
        auto writer = client.CreateWriteSession(WriteSettings("direct", "empty"));

        writer->Write(WaitForToken(*writer), TWriteMessage(""));
        Flush(*writer);
        UNIT_ASSERT(writer->Close(Timeout));
        driver.Stop(true);

        UNIT_ASSERT_VALUES_EQUAL(Value(*registry, SendingMessages, WriterLabels(Topic, "empty")), 1);
        UNIT_ASSERT_VALUES_EQUAL(registry->CountRegistrations(SendingBytes), 0u);
    }

    Y_UNIT_TEST(BlockingWriterUsesOneSource) {
        TWriterMetricServer server;
        auto registry = std::make_shared<TWriterRegistry>();
        TDriver driver(server.MakeConfig().SetMetricRegistry(registry));
        TTopicClient client(driver);
        auto writer = client.CreateSimpleBlockingWriteSession(WriteSettings("blocking", "blocking"));

        UNIT_ASSERT(writer->Write("body", std::nullopt, std::nullopt, Timeout));
        UNIT_ASSERT(writer->Close(Timeout));
        driver.Stop(true);

        const auto labels = WriterLabels(Topic, "blocking");
        UNIT_ASSERT_VALUES_EQUAL(Value(*registry, SendingMessages, labels), 1);
        UNIT_ASSERT_VALUES_EQUAL(Value(*registry, SendingBytes, labels), 4);
        UNIT_ASSERT_VALUES_EQUAL(Value(*registry, WrittenMessages, labels), 1);
    }

    Y_UNIT_TEST(SkippedAckCountsAsWritten) {
        TWriterMetricServer server;
        auto registry = std::make_shared<TWriterRegistry>();
        auto received = NThreading::NewPromise<std::vector<TWriteSessionEvent::TWriteAck>>();
        TDriver driver(server.MakeConfig().SetMetricRegistry(registry));
        TTopicClient client(driver);
        auto settings = WriteSettings("skip-second", "skip");
        auto acks = std::make_shared<std::vector<TWriteSessionEvent::TWriteAck>>();
        settings.EventHandlers_.HandlersExecutor(CreateSyncExecutor()).AcksHandler([received, acks](auto& event) mutable {
            acks->insert(acks->end(), event.Acks.begin(), event.Acks.end());
            if (acks->size() >= 2) {
                received.TrySetValue(*acks);
            }
        });
        auto writer = client.CreateWriteSession(settings);

        auto first = TWriteMessage("first").SeqNo(1);
        writer->Write(WaitForToken(*writer), std::move(first));
        auto second = TWriteMessage("second").SeqNo(2);
        writer->Write(WaitForToken(*writer), std::move(second));
        const auto delivered = received.GetFuture();
        UNIT_ASSERT(delivered.Wait(Timeout));
        UNIT_ASSERT_VALUES_EQUAL(delivered.GetValue().size(), 2u);
        UNIT_ASSERT_VALUES_EQUAL(delivered.GetValue()[0].State, TWriteSessionEvent::TWriteAck::EES_WRITTEN);
        UNIT_ASSERT_VALUES_EQUAL(delivered.GetValue()[1].State, TWriteSessionEvent::TWriteAck::EES_ALREADY_WRITTEN);
        UNIT_ASSERT(writer->Close(Timeout));
        driver.Stop(true);

        UNIT_ASSERT_VALUES_EQUAL(Value(*registry, WrittenMessages, WriterLabels(Topic, "skip")), 2);
    }

    Y_UNIT_TEST(PackedAckCountsLogicalRecords) {
        TWriterMetricServer server;
        auto registry = std::make_shared<TWriterRegistry>();
        auto received = NThreading::NewPromise<std::vector<std::uint64_t>>();
        TDriver driver(server.MakeConfig().SetMetricRegistry(registry));
        TTopicClient client(driver);
        auto settings = WriteSettings("kafka-packed", "packed").Codec(ECodec::KAFKA_BATCH)
            .BatchFlushInterval(TDuration::Hours(1)).BatchFlushMessageCount(2);
        auto seqNos = std::make_shared<std::vector<std::uint64_t>>();
        settings.EventHandlers_.HandlersExecutor(CreateSyncExecutor()).AcksHandler([received, seqNos](auto& event) mutable {
            for (const auto& ack : event.Acks) {
                seqNos->push_back(ack.SeqNo);
            }
            if (seqNos->size() >= 2) {
                received.TrySetValue(*seqNos);
            }
        });
        auto writer = client.CreateWriteSession(settings);

        auto first = TWriteMessage("pack").SeqNo(7);
        writer->Write(WaitForToken(*writer), std::move(first));
        auto second = TWriteMessage("me").SeqNo(8);
        writer->Write(WaitForToken(*writer), std::move(second));
        const auto delivered = received.GetFuture();
        UNIT_ASSERT(delivered.Wait(Timeout));
        UNIT_ASSERT_VALUES_EQUAL(delivered.GetValue(), (std::vector<std::uint64_t>{7, 8}));
        UNIT_ASSERT_VALUES_EQUAL(server.Service.WireAcks.load(), 1);
        UNIT_ASSERT(writer->Close(Timeout));
        driver.Stop(true);

        const auto labels = WriterLabels(Topic, "packed");
        UNIT_ASSERT_VALUES_EQUAL(Value(*registry, SendingMessages, labels), 2);
        UNIT_ASSERT_VALUES_EQUAL(Value(*registry, SendingBytes, labels), 6);
        UNIT_ASSERT_VALUES_EQUAL(Value(*registry, WrittenMessages, labels), 2);
    }

    Y_UNIT_TEST(TxAckCountsBeforeCommit) {
        TWriterMetricServer server;
        auto registry = std::make_shared<TWriterRegistry>();
        TUncommittedTransaction tx;
        auto received = NThreading::NewPromise<TWriteSessionEvent::TWriteAck::EEventState>();
        TDriver driver(server.MakeConfig().SetMetricRegistry(registry));
        TTopicClient client(driver);
        auto settings = WriteSettings("transactional", "tx");
        settings.EventHandlers_.AcksHandler([received](auto& event) mutable {
            if (!event.Acks.empty()) {
                received.TrySetValue(event.Acks.front().State);
            }
        });
        auto writer = client.CreateWriteSession(settings);

        writer->Write(WaitForToken(*writer), TWriteMessage("transactional"), &tx);
        const auto state = received.GetFuture();
        UNIT_ASSERT(state.Wait(Timeout));
        UNIT_ASSERT_VALUES_EQUAL(state.GetValue(), TWriteSessionEvent::TWriteAck::EES_WRITTEN_IN_TX);
        const auto labels = WriterLabels(Topic, "tx");
        UNIT_ASSERT(registry->WaitCounter(WrittenMessages, labels, 1));
        UNIT_ASSERT(writer->Close(Timeout));
        driver.Stop(true);

        UNIT_ASSERT_VALUES_EQUAL(Value(*registry, WrittenMessages, labels), 1);
    }

    Y_UNIT_TEST(ResendDoesNotReadmit) {
        TWriterMetricServer server;
        auto registry = std::make_shared<TWriterRegistry>();
        TDriver driver(server.MakeConfig().SetMetricRegistry(registry));
        TTopicClient client(driver);
        auto writer = client.CreateWriteSession(WriteSettings("retry-write", "resend")
            .RetryPolicy(IRetryPolicy::GetFixedIntervalPolicy(TDuration::MilliSeconds(1))));

        writer->Write(WaitForToken(*writer), TWriteMessage("retry body"));
        Flush(*writer);
        UNIT_ASSERT_VALUES_EQUAL(server.Service.RetryWrites.load(), 2);
        UNIT_ASSERT(writer->Close(Timeout));
        driver.Stop(true);

        const auto labels = WriterLabels(Topic, "resend");
        UNIT_ASSERT_VALUES_EQUAL(Value(*registry, SendingMessages, labels), 1);
        UNIT_ASSERT_VALUES_EQUAL(Value(*registry, SendingBytes, labels), 10);
        UNIT_ASSERT_VALUES_EQUAL(Value(*registry, WrittenMessages, labels), 1);
    }

    Y_UNIT_TEST(CloseWithoutAckIsNotWritten) {
        TWriterMetricServer server;
        auto registry = std::make_shared<TWriterRegistry>();
        TDriver driver(server.MakeConfig().SetMetricRegistry(registry));
        TTopicClient client(driver);
        auto writer = client.CreateWriteSession(WriteSettings("withhold-ack", "unacknowledged"));

        writer->Write(WaitForToken(*writer), TWriteMessage("unacknowledged"));
        UNIT_ASSERT(server.Service.WithheldWrite.GetFuture().Wait(Timeout));
        UNIT_ASSERT(!writer->Close(TDuration::Zero()));
        driver.Stop(true);

        UNIT_ASSERT_VALUES_EQUAL(Value(*registry, SendingMessages, WriterLabels(Topic, "unacknowledged")), 1);
        UNIT_ASSERT_VALUES_EQUAL(registry->CountRegistrations(WrittenMessages), 0u);
    }

    Y_UNIT_TEST(RetryMeansPolicyChoseDelay) {
        TWriterMetricServer server;
        auto registry = std::make_shared<TWriterRegistry>();
        TDriver driver(server.MakeConfig().SetMetricRegistry(registry));
        TTopicClient client(driver);
        // The three messages leave in one write request, so all of them are in flight when the stream breaks.
        auto writer = client.CreateWriteSession(WriteSettings("retry-write", "retry")
            .Codec(ECodec::KAFKA_BATCH)
            .BatchFlushInterval(TDuration::Hours(1)).BatchFlushMessageCount(3)
            .RetryPolicy(IRetryPolicy::GetFixedIntervalPolicy(TDuration::Hours(1), TDuration::Hours(1))));

        for (std::string_view body : {"one", "two", "three"}) {
            writer->Write(WaitForToken(*writer), TWriteMessage(body));
        }
        const auto labels = ErrorLabels(Topic, "retry", "retry", "TRANSPORT_UNAVAILABLE", "transport_error");
        UNIT_ASSERT(registry->WaitCounter(SessionErrors, labels, 1));
        UNIT_ASSERT(!writer->Close(TDuration::Zero()));
        driver.Stop(true);

        UNIT_ASSERT_VALUES_EQUAL(Value(*registry, SessionErrors, labels), 1);
        UNIT_ASSERT_VALUES_EQUAL(registry->CountRegistrations(SessionErrors), 1u);
    }

    Y_UNIT_TEST(OneStopForTerminalPolicyDecision) {
        TWriterMetricServer server;
        auto registry = std::make_shared<TWriterRegistry>();
        TDriver driver(server.MakeConfig().SetMetricRegistry(registry));
        TTopicClient client(driver);
        auto writer = client.CreateWriteSession(WriteSettings("direct", "stop")
            .RetryPolicy(IRetryPolicy::GetNoRetryPolicy()));

        WaitForToken(*writer);
        TProducerRetryPolicyTestHelper::ReportOverload(*writer);
        UNIT_ASSERT_VALUES_EQUAL(WaitForClose(*writer).GetStatus(), EStatus::OVERLOADED);
        driver.Stop(true);

        UNIT_ASSERT_VALUES_EQUAL(Value(*registry, SessionErrors, ErrorLabels(Topic, "stop", "stop", "OVERLOADED", "ydb_error")), 1);
        UNIT_ASSERT_VALUES_EQUAL(registry->CountRegistrations(SessionErrors), 1u);
    }

    Y_UNIT_TEST(InvalidSettingsExportNothing) {
        TWriterMetricServer server;
        auto registry = std::make_shared<TWriterRegistry>();
        TDriver driver(server.MakeConfig().SetMetricRegistry(registry));
        TTopicClient client(driver);
        auto writer = client.CreateWriteSession(WriteSettings("direct", "invalid").BatchInnerCodec(ECodec::GZIP));

        UNIT_ASSERT_VALUES_EQUAL(WaitForClose(*writer).GetStatus(), EStatus::BAD_REQUEST);
        driver.Stop(true);

        UNIT_ASSERT(registry->GetRegistrations().empty());
    }

    Y_UNIT_TEST(RefusedWriteIsNotAccepted) {
        TWriterMetricServer server;
        auto registry = std::make_shared<TWriterRegistry>();
        TDeferredPublication publication(42u);
        const auto& ackState = TDeferredPublication::TAccess::AckState(publication);
        UNIT_ASSERT(ackState->TryOnWrite());
        ackState->OnAck();
        UNIT_ASSERT(ackState->WaitAllAcks().GetValue().IsSuccess());
        TDriver driver(server.MakeConfig().SetMetricRegistry(registry));
        TTopicClient client(driver);
        auto writer = client.CreateWriteSession(WriteSettings("direct", "refused"));

        auto message = TWriteMessage("refused").DeferredPublication(publication);
        writer->Write(WaitForToken(*writer), std::move(message));
        UNIT_ASSERT_VALUES_EQUAL(WaitForClose(*writer).GetStatus(), EStatus::BAD_REQUEST);
        driver.Stop(true);

        UNIT_ASSERT_VALUES_EQUAL(registry->CountRegistrations(SendingMessages), 0u);
        UNIT_ASSERT_VALUES_EQUAL(Value(*registry, SessionErrors, ErrorLabels(Topic, "refused", "stop", "BAD_REQUEST", "ydb_error")), 1);
    }

    Y_UNIT_TEST(GracefulCloseIsNotAnError) {
        TWriterMetricServer server;
        auto registry = std::make_shared<TWriterRegistry>();
        TDriver driver(server.MakeConfig().SetMetricRegistry(registry));
        TTopicClient client(driver);
        auto writer = client.CreateWriteSession(WriteSettings("direct", "graceful"));

        WaitForToken(*writer);
        UNIT_ASSERT(writer->Close(Timeout));
        writer.reset();
        driver.Stop(true);

        UNIT_ASSERT_VALUES_EQUAL(registry->CountRegistrations(SessionErrors), 0u);
    }

    Y_UNIT_TEST(ProducerCountsAtAdmission) {
        TWriterMetricServer server;
        auto registry = std::make_shared<TWriterRegistry>();
        TDriver driver(server.MakeConfig().SetMetricRegistry(registry));
        TTopicClient client(driver);
        TProducerSettings settings;
        settings.Path(Topic).WriterName("admission").Codec(ECodec::RAW).DirectWriteToPartition(false)
            .BatchFlushInterval(TDuration::Zero());
        settings.ProducerIdPrefix("admission");
        auto writer = client.CreateProducer(settings);

        UNIT_ASSERT(writer->Write(TWriteMessage::CompressedMessage("zz", ECodec::GZIP, 11)).IsQueued());
        UNIT_ASSERT(writer->Write(TWriteMessage("key", "keyed")).IsQueued());
        TWriteMessage explicitEncoded(0u, "ex");
        explicitEncoded.Codec = ECodec::GZIP;
        explicitEncoded.OriginalSize = 20;
        UNIT_ASSERT(writer->Write(std::move(explicitEncoded)).IsQueued());
        UNIT_ASSERT(writer->Write(TWriteMessage(12345u, "rejected")).IsError());

        const auto labels = WriterLabels(Topic, "admission");
        UNIT_ASSERT(registry->WaitUntil([&] {
            return Value(*registry, SendingMessages, labels) >= 3 && Value(*registry, SendingBytes, labels) >= 36;
        }));
        UNIT_ASSERT_VALUES_EQUAL(Value(*registry, SendingMessages, labels), 3);
        UNIT_ASSERT_VALUES_EQUAL(Value(*registry, SendingBytes, labels), 36);
        UNIT_ASSERT_VALUES_EQUAL(Value(*registry, WrittenMessages, labels), -1);

        server.Service.ReleaseAcks.SetValue();
        const auto flushed = writer->Flush();
        UNIT_ASSERT(flushed.Wait(Timeout) && flushed.GetValue().IsSuccess());
        UNIT_ASSERT(writer->Close(Timeout).IsSuccess());
        driver.Stop(true);

        UNIT_ASSERT_VALUES_EQUAL(Value(*registry, SendingMessages, labels), 3);
        UNIT_ASSERT_VALUES_EQUAL(Value(*registry, SendingBytes, labels), 36);
        UNIT_ASSERT_VALUES_EQUAL(Value(*registry, WrittenMessages, labels), 3);
    }

    Y_UNIT_TEST(ProducerSplitCompletesConfirmedPrefixAndResentSuffixOnce) {
        TWriterMetricServer server;
        auto registry = std::make_shared<TWriterRegistry>();
        TDriver driver(server.MakeConfig().SetMetricRegistry(registry));
        TTopicClient client(driver);
        TProducerSettings settings;
        settings.Path(Topic).WriterName("split").Codec(ECodec::RAW).DirectWriteToPartition(false)
            .BatchFlushInterval(TDuration::Zero()).RetryPolicy(IRetryPolicy::GetFixedIntervalPolicy(TDuration::MilliSeconds(1)));
        settings.ProducerIdPrefix("split").AsyncExecutionMode(true);
        auto writer = client.CreateProducer(settings);

        for (const std::uint64_t seqNo : {1, 2, 3}) {
            auto message = TWriteMessage("key", "data").SeqNo(seqNo);
            UNIT_ASSERT(writer->Write(std::move(message)).IsQueued());
        }
        const auto flushed = writer->Flush();
        UNIT_ASSERT(flushed.Wait(Timeout) && flushed.GetValue().IsSuccess());
        UNIT_ASSERT(writer->Close(Timeout).IsSuccess());
        driver.Stop(true);

        UNIT_ASSERT_VALUES_EQUAL(server.Service.RecoveredStreams.load(), 1);
        UNIT_ASSERT_VALUES_EQUAL(server.Service.ChildWrites.load(), 1);
        UNIT_ASSERT_VALUES_EQUAL(server.Service.RecoveryDescribeAttempts.load(), 3);
        const auto labels = WriterLabels(Topic, "split");
        UNIT_ASSERT_VALUES_EQUAL(Value(*registry, SendingMessages, labels), 3);
        UNIT_ASSERT_VALUES_EQUAL(Value(*registry, SendingBytes, labels), 12);
        UNIT_ASSERT_VALUES_EQUAL(Value(*registry, WrittenMessages, labels), 3);
        UNIT_ASSERT_VALUES_EQUAL(Value(*registry, SessionErrors, ErrorLabels(Topic, "split", "retry", "OVERLOADED", "ydb_error")), 1);
        UNIT_ASSERT_VALUES_EQUAL(registry->CountRegistrations(SessionErrors), 1u);
    }

    Y_UNIT_TEST(ProducerTerminalChildCloseCountsOnce) {
        TTopicSdkTestSetup setup(TEST_CASE_NAME);
        auto registry = std::make_shared<TWriterRegistry>();
        TDeferredPublication publication(42u);
        const auto& ackState = TDeferredPublication::TAccess::AckState(publication);
        UNIT_ASSERT(ackState->TryOnWrite());
        ackState->OnAck();
        UNIT_ASSERT(ackState->WaitAllAcks().GetValue().IsSuccess());
        TDriver driver(setup.MakeDriverConfig().SetMetricRegistry(registry));
        TTopicClient client(driver);
        TProducerSettings settings;
        settings.Path(setup.GetTopicPath()).WriterName("deferred").Codec(ECodec::RAW);
        settings.ProducerIdPrefix("deferred");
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
        driver.Stop(true);

        const auto labels = WriterLabels(setup.GetTopicPath(), "deferred");
        UNIT_ASSERT_VALUES_EQUAL(Value(*registry, SendingMessages, labels), 1);
        UNIT_ASSERT_VALUES_EQUAL(Value(*registry, SendingBytes, labels), 6);
        UNIT_ASSERT_VALUES_EQUAL(registry->CountRegistrations(WrittenMessages), 0u);
        UNIT_ASSERT_VALUES_EQUAL(Value(*registry, SessionErrors,
            ErrorLabels(setup.GetTopicPath(), "deferred", "stop", "BAD_REQUEST", "ydb_error")), 1);
        UNIT_ASSERT_VALUES_EQUAL(registry->CountRegistrations(SessionErrors), 1u);
    }

    Y_UNIT_TEST(UnnamedWriterCreatesNoSeries) {
        TWriterMetricServer server;
        auto registry = std::make_shared<TWriterRegistry>();
        TDriver driver(server.MakeConfig().SetMetricRegistry(registry));
        TTopicClient client(driver);
        auto unnamed = client.CreateSimpleBlockingWriteSession(WriteSettings("unnamed", ""));
        UNIT_ASSERT(unnamed->Write("unnamed", std::nullopt, std::nullopt, Timeout));
        UNIT_ASSERT(unnamed->Close(Timeout));
        driver.Stop(true);
        UNIT_ASSERT(registry->GetRegistrations().empty());

        TDriver noRegistry(server.MakeConfig());
        TTopicClient noRegistryClient(noRegistry);
        auto named = noRegistryClient.CreateSimpleBlockingWriteSession(WriteSettings("named", "named"));
        UNIT_ASSERT(named->Write("named", std::nullopt, std::nullopt, Timeout));
        UNIT_ASSERT(named->Close(Timeout));
    }

    Y_UNIT_TEST(TakenNameRefusesSecondSession) {
        TWriterMetricServer server;
        auto registry = std::make_shared<TWriterRegistry>();
        TDriver driver(server.MakeConfig().SetMetricRegistry(registry));
        TTopicClient client(driver);
        auto first = client.CreateWriteSession(WriteSettings("taken-first", "taken"));
        auto second = client.CreateWriteSession(WriteSettings("taken-second", "taken"));

        UNIT_ASSERT_VALUES_EQUAL(WaitForClose(*second).GetStatus(), EStatus::BAD_REQUEST);
        WaitForToken(*first);
        UNIT_ASSERT(first->Close(Timeout));
        driver.Stop(true);

        UNIT_ASSERT(registry->GetRegistrations().empty());
    }

    Y_UNIT_TEST(ClosedWriterFreesItsName) {
        TWriterMetricServer server;
        auto registry = std::make_shared<TWriterRegistry>();
        TDriver driver(server.MakeConfig().SetMetricRegistry(registry));
        TTopicClient client(driver);
        auto settings = WriteSettings("reuse-first", "reused");
        const auto freeAtClose = ProbeNameAtClose(settings, registry, "reused");
        auto first = client.CreateWriteSession(settings);
        first->Write(WaitForToken(*first), TWriteMessage("one"));
        Flush(*first);
        UNIT_ASSERT(first->Close(Timeout));
        UNIT_ASSERT(freeAtClose.Wait(Timeout));
        UNIT_ASSERT(freeAtClose.GetValue());

        // `first` is closed and still alive.
        auto second = client.CreateWriteSession(WriteSettings("reuse-second", "reused"));
        second->Write(WaitForToken(*second), TWriteMessage("two"));
        Flush(*second);
        UNIT_ASSERT(second->Close(Timeout));
        driver.Stop(true);

        const auto labels = WriterLabels(Topic, "reused");
        UNIT_ASSERT_VALUES_EQUAL(Value(*registry, SendingMessages, labels), 2);
        UNIT_ASSERT_VALUES_EQUAL(Value(*registry, SendingBytes, labels), 6);
        UNIT_ASSERT_VALUES_EQUAL(Value(*registry, WrittenMessages, labels), 2);
    }

    Y_UNIT_TEST(FatalStreamErrorFreesTheName) {
        TWriterMetricServer server;
        auto registry = std::make_shared<TWriterRegistry>();
        TDriver driver(server.MakeConfig().SetMetricRegistry(registry));
        TTopicClient client(driver);
        auto settings = WriteSettings("retry-write", "fatal").RetryPolicy(IRetryPolicy::GetNoRetryPolicy());
        const auto freeAtClose = ProbeNameAtClose(settings, registry, "fatal");
        auto writer = client.CreateWriteSession(settings);

        writer->Write(WaitForToken(*writer), TWriteMessage("body")); // the server drops the stream without an ACK
        UNIT_ASSERT(freeAtClose.Wait(Timeout));
        UNIT_ASSERT(freeAtClose.GetValue());
    }

    Y_UNIT_TEST(ProducerNameIsTakenUntilClose) {
        TWriterMetricServer server;
        auto registry = std::make_shared<TWriterRegistry>();
        TDriver driver(server.MakeConfig().SetMetricRegistry(registry));
        TTopicClient client(driver);
        TProducerSettings settings;
        settings.Path(Topic).WriterName("taken-producer").Codec(ECodec::RAW).DirectWriteToPartition(false);
        settings.ProducerIdPrefix("taken-producer");
        auto first = client.CreateProducer(settings);

        UNIT_ASSERT_EXCEPTION(client.CreateProducer(settings), TContractViolation);
        UNIT_ASSERT(first->Close(Timeout).IsSuccess());
        // `first` is closed and still alive.
        auto second = client.CreateProducer(settings);
        UNIT_ASSERT(second->Close(Timeout).IsSuccess());
    }

    Y_UNIT_TEST(BytesRequireADeltaCounter) {
        TWriterMetricServer server;
        auto registry = std::make_shared<TWriterRegistry>();
        auto bytesCounter = std::make_shared<std::shared_ptr<TIncOnlyCounter>>();
        registry->OnCounter = [bytesCounter](const std::string& name, std::shared_ptr<NMetrics::ICounter> counter)
            -> std::shared_ptr<NMetrics::ICounter>
        {
            if (name != SendingBytes) {
                return counter;
            }
            *bytesCounter = std::make_shared<TIncOnlyCounter>(std::move(counter));
            return *bytesCounter;
        };
        TDriver driver(server.MakeConfig().SetMetricRegistry(registry));
        TTopicClient client(driver);
        auto writer = client.CreateWriteSession(WriteSettings("direct", "inc-only"));

        writer->Write(WaitForToken(*writer), TWriteMessage("payload"));
        Flush(*writer);
        UNIT_ASSERT(writer->Close(Timeout));
        driver.Stop(true);

        const auto labels = WriterLabels(Topic, "inc-only");
        UNIT_ASSERT(*bytesCounter);
        UNIT_ASSERT_VALUES_EQUAL((*bytesCounter)->IncCalls.load(), 0u);
        UNIT_ASSERT_VALUES_EQUAL(Value(*registry, SendingBytes, labels), 0);
        UNIT_ASSERT_VALUES_EQUAL(Value(*registry, SendingMessages, labels), 1);
    }

    Y_UNIT_TEST(DriverStopDrainsWriterAndReleasesHandles) {
        TWriterMetricServer server;
        auto registry = std::make_shared<TWriterRegistry>();
        struct TProbes {
            std::mutex Lock;
            size_t Created = 0;
            size_t Released = 0;
            std::vector<std::thread::id> ReleaseThreads;
        };
        auto probes = std::make_shared<TProbes>();
        registry->OnCounter = [probes](const std::string&, std::shared_ptr<NMetrics::ICounter> counter)
            -> std::shared_ptr<NMetrics::ICounter>
        {
            {
                std::lock_guard guard(probes->Lock);
                ++probes->Created;
            }
            return std::make_shared<TReleaseProbeCounter>(std::move(counter), [probes] {
                std::lock_guard guard(probes->Lock);
                ++probes->Released;
                probes->ReleaseThreads.push_back(std::this_thread::get_id());
            });
        };
        auto ackThread = NThreading::NewPromise<std::thread::id>();
        TDriver driver(server.MakeConfig().SetMetricRegistry(registry));
        TTopicClient client(driver);
        auto settings = WriteSettings("direct", "drain");
        // A sync executor runs the handler on the thread that pushes the ACK, which is where the ACK hook runs.
        settings.EventHandlers_.HandlersExecutor(CreateSyncExecutor()).AcksHandler([ackThread](auto&) mutable {
            ackThread.TrySetValue(std::this_thread::get_id());
        });
        auto writer = client.CreateWriteSession(settings);

        writer->Write(WaitForToken(*writer), TWriteMessage("body"));
        const auto acked = ackThread.GetFuture();
        UNIT_ASSERT(acked.Wait(Timeout));
        driver.Stop(true);

        const auto labels = WriterLabels(Topic, "drain");
        UNIT_ASSERT_VALUES_EQUAL(Value(*registry, SendingMessages, labels), 1);
        UNIT_ASSERT_VALUES_EQUAL(Value(*registry, SendingBytes, labels), 4);
        UNIT_ASSERT_VALUES_EQUAL(Value(*registry, WrittenMessages, labels), 1);
        const auto registrations = registry->GetRegistrations();
        size_t released = 0;
        {
            std::lock_guard guard(probes->Lock);
            // The registrations are the probed counters and the acknowledgement histogram.
            UNIT_ASSERT_VALUES_EQUAL(registry->CountRegistrations(AckDuration), 1u);
            UNIT_ASSERT_VALUES_EQUAL(probes->Created + 1, registrations.size());
            UNIT_ASSERT_VALUES_EQUAL(probes->Released, probes->Created);
            for (const auto& thread : probes->ReleaseThreads) {
                UNIT_ASSERT(thread != std::this_thread::get_id());
            }
            released = probes->Released;
        }
        for (const auto& registration : registrations) {
            UNIT_ASSERT(registration.Thread != std::this_thread::get_id());
            UNIT_ASSERT(registration.Thread != acked.GetValue());
        }

        writer.reset();
        UNIT_ASSERT_VALUES_EQUAL(registry->GetRegistrations().size(), registrations.size());
        std::lock_guard guard(probes->Lock);
        UNIT_ASSERT_VALUES_EQUAL(probes->Released, released);
    }

    Y_UNIT_TEST(BufferLimitPublishedForIdleWriter) {
        TWriterMetricServer server;
        auto registry = std::make_shared<TBufferRegistry>();
        TDriver driver(server.MakeConfig().SetMetricRegistry(registry));
        TTopicClient client(driver);
        auto writer = client.CreateWriteSession(WriteSettings("direct", "idle").MaxMemoryUsage(1000));

        UNIT_ASSERT(registry->WaitBuffer(WriterLabels(Topic, "idle"), 0, 1000));
        UNIT_ASSERT_VALUES_EQUAL(registry->Unit(BufferLimit), "By");
        UNIT_ASSERT(writer->Close(Timeout));
    }

    Y_UNIT_TEST(BufferUsedFollowsBudgetUntilAck) {
        TWriterMetricServer server;
        auto registry = std::make_shared<TBufferRegistry>();
        TDriver driver(server.MakeConfig().SetMetricRegistry(registry));
        TTopicClient client(driver);
        auto writer = client.CreateWriteSession(WriteSettings("admission-used", "used"));

        writer->Write(WaitForToken(*writer), TWriteMessage("body"));
        const auto labels = WriterLabels(Topic, "used");
        UNIT_ASSERT(registry->WaitUntil([&] { return registry->Used(labels) >= 4; })); // request bytes may add
        UNIT_ASSERT_VALUES_EQUAL(registry->Unit(BufferUsed), "By");
        server.Service.ReleaseAcks.SetValue();
        UNIT_ASSERT(registry->WaitUntil([&] { return registry->Used(labels) == 0; }));
        UNIT_ASSERT(writer->Close(Timeout));
    }

    Y_UNIT_TEST(ProducerBufferIsItsOwnBudget) {
        TWriterMetricServer server;
        auto registry = std::make_shared<TBufferRegistry>();
        TDriver driver(server.MakeConfig().SetMetricRegistry(registry));
        TTopicClient client(driver);
        auto producer = client.CreateProducer(BufferProducerSettings("admission", "producer", 1000));

        UNIT_ASSERT(producer->Write(TWriteMessage("key", "first")).IsQueued());
        UNIT_ASSERT(producer->Write(TWriteMessage("key", "second")).IsQueued());
        const auto labels = WriterLabels(Topic, "producer");
        UNIT_ASSERT(registry->WaitBuffer(labels, 11, 500));
        server.Service.ReleaseAcks.SetValue();
        const auto flushed = producer->Flush();
        UNIT_ASSERT(flushed.Wait(Timeout) && flushed.GetValue().IsSuccess());
        UNIT_ASSERT(registry->WaitBuffer(labels, 0, 500));
        UNIT_ASSERT(producer->Close(Timeout).IsSuccess());
    }

    Y_UNIT_TEST(ClosedWriterRemovesContribution) {
        TWriterMetricServer server;
        auto registry = std::make_shared<TBufferRegistry>();
        TDriver driver(server.MakeConfig().SetMetricRegistry(registry));
        TTopicClient client(driver);
        auto writer = client.CreateWriteSession(WriteSettings("withhold-ack", "closed").MaxMemoryUsage(1000));

        writer->Write(WaitForToken(*writer), TWriteMessage("body"));
        const auto labels = WriterLabels(Topic, "closed");
        UNIT_ASSERT(registry->WaitUntil([&] {
            return registry->Used(labels) >= 4 && registry->Observe(BufferLimit, labels) == 1000;
        }));
        UNIT_ASSERT(!writer->Close(TDuration::Zero()));
        UNIT_ASSERT(registry->WaitBuffer(labels, 0, std::nullopt)); // the session object is still alive
        UNIT_ASSERT(!registry->HasGauge(BufferLimit, labels));
        UNIT_ASSERT_VALUES_EQUAL(registry->UsedSetCalls(labels), 0u); // published as deltas, never Set
    }

    Y_UNIT_TEST(DirectWaitRecordedOnAdmission) {
        TWriterMetricServer server;
        auto registry = std::make_shared<TBufferRegistry>();
        TDriver driver(server.MakeConfig().SetMetricRegistry(registry));
        TTopicClient client(driver);
        auto writer = client.CreateWriteSession(WriteSettings("admission-wait", "wait").MaxMemoryUsage(1));
        const auto labels = WriterLabels(Topic, "wait");

        writer->Write(WaitForToken(*writer), TWriteMessage("over budget")); // the next token waits for its ACK
        // The budget is checked before a message is added, so used exceeds the limit until the ACK.
        UNIT_ASSERT(registry->WaitUntil([&] {
            return registry->Used(labels) >= 11 && registry->Observe(BufferLimit, labels) == 1;
        }));
        server.Service.ReleaseAcks.SetValue();
        writer->Write(WaitForToken(*writer), TWriteMessage("admitted"));
        Flush(*writer);
        UNIT_ASSERT(writer->Close(Timeout));
        driver.Stop(true);

        const auto histogram = registry->GetHistogram(BufferWait, labels);
        UNIT_ASSERT(histogram);
        const auto waits = histogram->GetValues();
        UNIT_ASSERT_VALUES_EQUAL(waits.size(), 1u);
        UNIT_ASSERT(waits.front() > 0);
        UNIT_ASSERT_VALUES_EQUAL(registry->Unit(BufferWait), "s");
        UNIT_ASSERT(registry->GetBuckets(BufferWait) == (std::vector<double>{0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1, 5, 10}));
    }

    Y_UNIT_TEST(WaitWithoutAdmissionIsNotRecorded) {
        TWriterMetricServer server;
        auto registry = std::make_shared<TBufferRegistry>();
        TDriver driver(server.MakeConfig().SetMetricRegistry(registry));
        TTopicClient client(driver);
        auto writer = client.CreateWriteSession(WriteSettings("direct", "unused").MaxMemoryUsage(1));

        writer->Write(WaitForToken(*writer), TWriteMessage("over budget"));
        WaitForToken(*writer);
        UNIT_ASSERT(writer->Close(Timeout));
        driver.Stop(true);

        UNIT_ASSERT(!registry->GetHistogram(BufferWait, WriterLabels(Topic, "unused")));
    }

    Y_UNIT_TEST(HeldTokenIsNotAWait) {
        TWriterMetricServer server;
        auto registry = std::make_shared<TBufferRegistry>();
        TDriver driver(server.MakeConfig().SetMetricRegistry(registry));
        TTopicClient client(driver);
        auto writer = client.CreateWriteSession(WriteSettings("direct", "held"));

        writer->Write(WaitForToken(*writer), TWriteMessage("first"));
        writer->Write(WaitForAckHoldingToken(*writer), TWriteMessage("second"));
        writer->Write(WaitForToken(*writer), TWriteMessage("third"));
        Flush(*writer);
        UNIT_ASSERT(writer->Close(Timeout));
        driver.Stop(true);

        UNIT_ASSERT(!registry->GetHistogram(BufferWait, WriterLabels(Topic, "held")));
    }

    Y_UNIT_TEST(ProducerTimedOutWriteRecordsNoWait) {
        TWriterMetricServer server;
        auto registry = std::make_shared<TBufferRegistry>();
        TDriver driver(server.MakeConfig().SetMetricRegistry(registry));
        TTopicClient client(driver);
        auto settings = BufferProducerSettings("admission-timeout", "timeout", 2);
        settings.MaxBlockTimeout(TDuration::MilliSeconds(10));
        auto producer = client.CreateProducer(settings);

        UNIT_ASSERT(producer->Write(TWriteMessage("key", "over")).IsQueued());
        UNIT_ASSERT(producer->Write(TWriteMessage("key", "full")).IsTimeout()); // the ACK of the first is withheld
        server.Service.ReleaseAcks.SetValue();
        const auto flushed = producer->Flush();
        UNIT_ASSERT(flushed.Wait(Timeout) && flushed.GetValue().IsSuccess());
        UNIT_ASSERT(producer->Close(Timeout).IsSuccess());
        driver.Stop(true);

        UNIT_ASSERT(!registry->GetHistogram(BufferWait, WriterLabels(Topic, "timeout")));
    }

    Y_UNIT_TEST(AckDurationStartsAtFirstSend) {
        TWriterMetricServer server;
        auto registry = std::make_shared<TBufferRegistry>();
        TDriver driver(server.MakeConfig().SetMetricRegistry(registry));
        TTopicClient client(driver);
        auto writer = client.CreateWriteSession(ReconnectSettings("reconnect-idle", "first-send"));

        auto token = WaitForToken(*writer);
        WaitForRetry(*registry, "first-send");
        writer->Write(std::move(token), TWriteMessage("A")); // both wait for the second stream
        writer->Write(WaitForToken(*writer), TWriteMessage("B"));
        server.Service.ReleaseInit.SetValue();
        Flush(*writer);
        UNIT_ASSERT(writer->Close(Timeout));
        driver.Stop(true);

        const auto histogram = registry->GetHistogram(AckDuration, WriterLabels(Topic, "first-send"));
        UNIT_ASSERT(histogram);
        const auto values = histogram->GetValues();
        UNIT_ASSERT_VALUES_EQUAL(values.size(), 2u);
        UNIT_ASSERT_VALUES_EQUAL(values[0], values[1]); // one send pass, one ACK response
        UNIT_ASSERT_VALUES_EQUAL(registry->Unit(AckDuration), "s");
    }

    Y_UNIT_TEST(RetryKeepsFirstSend) {
        TWriterMetricServer server;
        auto registry = std::make_shared<TBufferRegistry>();
        TDriver driver(server.MakeConfig().SetMetricRegistry(registry));
        TTopicClient client(driver);
        auto writer = client.CreateWriteSession(ReconnectSettings("reconnect-written", "retry-send"));

        writer->Write(WaitForToken(*writer), TWriteMessage("A")); // the first stream drops it without an ACK
        auto token = WaitForToken(*writer);
        WaitForRetry(*registry, "retry-send");
        writer->Write(std::move(token), TWriteMessage("B")); // first sent with A's resend
        server.Service.ReleaseInit.SetValue();
        Flush(*writer);
        UNIT_ASSERT(writer->Close(Timeout));
        driver.Stop(true);

        const auto histogram = registry->GetHistogram(AckDuration, WriterLabels(Topic, "retry-send"));
        UNIT_ASSERT(histogram);
        const auto values = histogram->GetValues();
        UNIT_ASSERT_VALUES_EQUAL(values.size(), 2u);
        UNIT_ASSERT(values[0] > values[1]);
    }

    Y_UNIT_TEST(PackedAckRecordsEveryLogicalRecord) {
        TWriterMetricServer server;
        auto registry = std::make_shared<TBufferRegistry>();
        TDriver driver(server.MakeConfig().SetMetricRegistry(registry));
        TTopicClient client(driver);
        auto writer = client.CreateWriteSession(WriteSettings("kafka-packed", "packed").Codec(ECodec::KAFKA_BATCH)
            .BatchFlushInterval(TDuration::Hours(1)).BatchFlushMessageCount(2));

        auto first = TWriteMessage("pack").SeqNo(7);
        writer->Write(WaitForToken(*writer), std::move(first));
        auto second = TWriteMessage("me").SeqNo(8);
        writer->Write(WaitForToken(*writer), std::move(second));
        WaitForAck(*writer);
        const auto labels = WriterLabels(Topic, "packed");
        UNIT_ASSERT(registry->WaitUntil([&] { return registry->Observe(OldestAge, labels) == 0.0; }));
        UNIT_ASSERT_VALUES_EQUAL(server.Service.WireAcks.load(), 1);
        UNIT_ASSERT(writer->Close(Timeout));
        driver.Stop(true);

        const auto histogram = registry->GetHistogram(AckDuration, labels);
        UNIT_ASSERT(histogram);
        UNIT_ASSERT_VALUES_EQUAL(histogram->GetValues().size(), 2u);
    }

    Y_UNIT_TEST(OldestAgeFollowsOldestUnfinished) {
        TWriterMetricServer server;
        auto registry = std::make_shared<TBufferRegistry>();
        TDriver driver(server.MakeConfig().SetMetricRegistry(registry));
        TTopicClient client(driver);
        auto writer = client.CreateWriteSession(WriteSettings("ack-each", "oldest"));

        const auto labels = WriterLabels(Topic, "oldest");
        UNIT_ASSERT(registry->WaitUntil([&] { return registry->Observe(OldestAge, labels) == 0.0; })); // idle
        UNIT_ASSERT_VALUES_EQUAL(registry->Unit(OldestAge), "s");
        writer->Write(WaitForToken(*writer), TWriteMessage("A"));
        const double aloneAge = registry->Observe(OldestAge, labels).value_or(0);
        writer->Write(WaitForToken(*writer), TWriteMessage("B"));
        UNIT_ASSERT(registry->Observe(OldestAge, labels).value_or(0) >= aloneAge); // still A's age, not B's

        server.Service.AckReleases[0].SetValue();
        WaitForAck(*writer);
        UNIT_ASSERT(registry->Observe(OldestAge, labels).value_or(0) > 0); // B is not acknowledged
        server.Service.AckReleases[1].SetValue();
        WaitForAck(*writer);
        UNIT_ASSERT(registry->Observe(OldestAge, labels) == 0.0);
        UNIT_ASSERT(writer->Close(Timeout));
    }

    Y_UNIT_TEST(OldestAgeIncludesUnsentWork) {
        TWriterMetricServer server;
        auto registry = std::make_shared<TBufferRegistry>();
        TDriver driver(server.MakeConfig().SetMetricRegistry(registry));
        TTopicClient client(driver);
        auto writer = client.CreateWriteSession(ReconnectSettings("reconnect-idle", "unsent"));

        auto token = WaitForToken(*writer);
        WaitForRetry(*registry, "unsent");
        writer->Write(std::move(token), TWriteMessage("A")); // no stream receives it before ReleaseInit
        const auto labels = WriterLabels(Topic, "unsent");
        UNIT_ASSERT(registry->WaitUntil([&] { return registry->Observe(OldestAge, labels).value_or(0) > 0; }));
        server.Service.ReleaseInit.SetValue();
        Flush(*writer);
        UNIT_ASSERT(writer->Close(Timeout));
    }

    Y_UNIT_TEST(CloseRemovesOnlyThisWriter) {
        TWriterMetricServer server;
        auto registry = std::make_shared<TBufferRegistry>();
        TDriver driver(server.MakeConfig().SetMetricRegistry(registry));
        TTopicClient client(driver);
        auto closed = client.CreateWriteSession(WriteSettings("withhold-ack", "closed"));
        auto open = client.CreateWriteSession(WriteSettings("withhold-ack", "open"));
        auto producer = client.CreateProducer(BufferProducerSettings("admission-close", "producer", 1000));

        closed->Write(WaitForToken(*closed), TWriteMessage("one"));
        open->Write(WaitForToken(*open), TWriteMessage("two"));
        UNIT_ASSERT(producer->Write(TWriteMessage("key", "three")).IsQueued()); // its ACK is withheld
        const auto closedLabels = WriterLabels(Topic, "closed");
        const auto openLabels = WriterLabels(Topic, "open");
        const auto producerLabels = WriterLabels(Topic, "producer");
        UNIT_ASSERT(registry->WaitUntil([&] {
            return registry->HasGauge(OldestAge, closedLabels) && registry->HasGauge(OldestAge, openLabels)
                && registry->HasGauge(OldestAge, producerLabels);
        }));
        UNIT_ASSERT(!closed->Close(TDuration::Zero()));
        UNIT_ASSERT(!producer->Close(TDuration::Zero()).IsSuccess());
        UNIT_ASSERT(registry->WaitUntil([&] {
            return !registry->HasGauge(OldestAge, closedLabels) && !registry->HasGauge(OldestAge, producerLabels);
        }));
        UNIT_ASSERT(registry->Observe(OldestAge, openLabels).value_or(0) > 0); // its message is not acknowledged
        UNIT_ASSERT(!open->Close(TDuration::Zero()));
        driver.Stop(true);

        // Abandoned messages have no sample.
        UNIT_ASSERT(!registry->GetHistogram(AckDuration, closedLabels));
        UNIT_ASSERT(!registry->GetHistogram(AckDuration, producerLabels));
    }

    Y_UNIT_TEST(ProducerAckFromFirstHandOff) {
        TWriterMetricServer server;
        auto registry = std::make_shared<TBufferRegistry>();
        TDriver driver(server.MakeConfig().SetMetricRegistry(registry));
        TTopicClient client(driver);
        auto producer = client.CreateProducer(BufferProducerSettings("admission", "handoff", 1000));

        UNIT_ASSERT(producer->Write(TWriteMessage("key", "keyed")).IsQueued());
        UNIT_ASSERT(producer->Write(TWriteMessage(0u, "explicit")).IsQueued());
        const auto labels = WriterLabels(Topic, "handoff");
        UNIT_ASSERT(registry->WaitUntil([&] { return registry->Observe(OldestAge, labels).value_or(0) > 0; }));
        server.Service.ReleaseAcks.SetValue();
        UNIT_ASSERT(registry->WaitUntil([&] {
            return Value(*registry, WrittenMessages, labels) == 2 && registry->Observe(OldestAge, labels) == 0.0;
        }));
        UNIT_ASSERT(producer->Close(Timeout).IsSuccess());
        driver.Stop(true);

        const auto histogram = registry->GetHistogram(AckDuration, labels);
        UNIT_ASSERT(histogram);
        UNIT_ASSERT_VALUES_EQUAL(histogram->GetValues().size(), 2u);
    }

    Y_UNIT_TEST(ProducerSplitCompletesWithoutExtraSamples) {
        TWriterMetricServer server;
        auto registry = std::make_shared<TBufferRegistry>();
        TDriver driver(server.MakeConfig().SetMetricRegistry(registry));
        TTopicClient client(driver);
        TProducerSettings settings;
        settings.Path(Topic).WriterName("split").Codec(ECodec::RAW).DirectWriteToPartition(false)
            .BatchFlushInterval(TDuration::Zero()).RetryPolicy(IRetryPolicy::GetFixedIntervalPolicy(TDuration::MilliSeconds(1)));
        settings.ProducerIdPrefix("split").AsyncExecutionMode(true);
        auto writer = client.CreateProducer(settings);

        for (const std::uint64_t seqNo : {1, 2, 3}) {
            auto message = TWriteMessage("key", "data").SeqNo(seqNo);
            UNIT_ASSERT(writer->Write(std::move(message)).IsQueued());
        }
        const auto flushed = writer->Flush();
        UNIT_ASSERT(flushed.Wait(Timeout) && flushed.GetValue().IsSuccess());
        const auto labels = WriterLabels(Topic, "split");
        UNIT_ASSERT(registry->WaitUntil([&] {
            return Value(*registry, WrittenMessages, labels) == 3 && registry->Observe(OldestAge, labels) == 0.0;
        }));
        UNIT_ASSERT(writer->Close(Timeout).IsSuccess());
        driver.Stop(true);

        UNIT_ASSERT_VALUES_EQUAL(server.Service.ChildWrites.load(), 1);
        const auto histogram = registry->GetHistogram(AckDuration, labels);
        UNIT_ASSERT(histogram);
        UNIT_ASSERT_VALUES_EQUAL(histogram->GetValues().size(), 3u);
    }

    Y_UNIT_TEST(ProducerResendKeepsFirstHandOff) {
        TWriterMetricServer server;
        auto registry = std::make_shared<TBufferRegistry>();
        TDriver driver(server.MakeConfig().SetMetricRegistry(registry));
        TTopicClient client(driver);
        TProducerSettings settings;
        settings.Path(Topic).WriterName("resend").Codec(ECodec::RAW).DirectWriteToPartition(false)
            .BatchFlushInterval(TDuration::Zero()).RetryPolicy(IRetryPolicy::GetFixedIntervalPolicy(TDuration::MilliSeconds(1)));
        settings.ProducerIdPrefix("split").AsyncExecutionMode(true);
        auto writer = client.CreateProducer(settings);

        for (const std::uint64_t seqNo : {1, 2, 3}) { // seqNo 3 goes to the parent, then again to the split child
            auto message = TWriteMessage("key", "data").SeqNo(seqNo);
            UNIT_ASSERT(writer->Write(std::move(message)).IsQueued());
        }
        const auto flushed = writer->Flush();
        UNIT_ASSERT(flushed.Wait(Timeout) && flushed.GetValue().IsSuccess());
        UNIT_ASSERT(writer->Close(Timeout).IsSuccess());
        driver.Stop(true);

        const auto histogram = registry->GetHistogram(AckDuration, WriterLabels(Topic, "resend"));
        UNIT_ASSERT(histogram);
        const auto values = histogram->GetValues();
        UNIT_ASSERT_VALUES_EQUAL(values.size(), 3u);
        // Handed off before the parent received it, completed after the child received it.
        const std::chrono::duration<double> resendGap =
            server.Service.SuffixResentAt.load() - server.Service.SuffixSentAt.load();
        UNIT_ASSERT(values[2] >= resendGap.count());
    }

    Y_UNIT_TEST(AckDurationWithoutObservableRegistry) {
        TWriterMetricServer server;
        auto registry = std::make_shared<TWriterRegistry>();
        TDriver driver(server.MakeConfig().SetMetricRegistry(registry));
        TTopicClient client(driver);
        auto writer = client.CreateWriteSession(WriteSettings("direct", "plain"));

        writer->Write(WaitForToken(*writer), TWriteMessage("body"));
        Flush(*writer);
        UNIT_ASSERT(writer->Close(Timeout));
        driver.Stop(true);

        const auto histogram = registry->GetHistogram(AckDuration, WriterLabels(Topic, "plain"));
        UNIT_ASSERT(histogram);
        UNIT_ASSERT_VALUES_EQUAL(histogram->GetValues().size(), 1u);
    }

    Y_UNIT_TEST(DriverStopDrainsAckSamplesOnExportThread) {
        TWriterMetricServer server;
        auto registry = std::make_shared<TBufferRegistry>();
        auto ackThread = NThreading::NewPromise<std::thread::id>();
        TDriver driver(server.MakeConfig().SetMetricRegistry(registry));
        TTopicClient client(driver);
        auto settings = WriteSettings("direct", "ack-drain");
        settings.EventHandlers_.HandlersExecutor(CreateSyncExecutor()).AcksHandler([ackThread](auto&) mutable {
            ackThread.TrySetValue(std::this_thread::get_id()); // the thread that ran the ACK hook
        });
        auto writer = client.CreateWriteSession(settings);

        writer->Write(WaitForToken(*writer), TWriteMessage("body"));
        const auto acked = ackThread.GetFuture();
        UNIT_ASSERT(acked.Wait(Timeout));
        driver.Stop(true);

        const auto histogram = registry->GetHistogram(AckDuration, WriterLabels(Topic, "ack-drain"));
        UNIT_ASSERT(histogram);
        UNIT_ASSERT_VALUES_EQUAL(histogram->GetValues().size(), 1u);
        UNIT_ASSERT(registry->HistogramThread(AckDuration) != acked.GetValue());
        UNIT_ASSERT(registry->HistogramThread(AckDuration) != std::this_thread::get_id());
    }

    Y_UNIT_TEST(ProducerTerminalErrorRemovesContribution) {
        TWriterMetricServer server;
        auto registry = std::make_shared<TBufferRegistry>();
        TDriver driver(server.MakeConfig().SetMetricRegistry(registry));
        TTopicClient client(driver);
        // The default retry policy: the child's first DescribePartition is unimplemented by this server, and only a
        // retry falls back to an indirect write.
        auto producer = client.CreateProducer(BufferProducerSettings("terminal", "terminal", 1000));

        UNIT_ASSERT(producer->Write(TWriteMessage("key", "abc")).IsQueued());
        const auto labels = WriterLabels(Topic, "terminal");
        UNIT_ASSERT(registry->WaitBuffer(labels, 3, 500));
        server.Service.ReleaseAcks.SetValue(); // the child stream ends with BAD_REQUEST: the producer closes itself
        UNIT_ASSERT(registry->WaitBuffer(labels, 0, std::nullopt)); // the producer object is still alive
    }

    Y_UNIT_TEST(ProcessingIncludesBatchWait) {
        TWriterMetricServer server;
        auto registry = std::make_shared<TWriterRegistry>();
        auto executor = CreateThreadPoolManagedExecutor(1);
        TDriver driver(server.MakeConfig().SetMetricRegistry(registry));
        TTopicClient client(driver);
        auto settings = BatchingSettings("batch");
        settings.CompressionExecutor(executor);
        auto writer = client.CreateWriteSession(settings);

        writer->Write(WaitForToken(*writer), TWriteMessage("a"));
        UNIT_ASSERT_VALUES_EQUAL(executor->GetFuncsCount(), 0u);
        const double gap = RpcGap(client);
        writer->Write(WaitForToken(*writer), TWriteMessage("b"));
        UNIT_ASSERT_VALUES_EQUAL(executor->GetFuncsCount(), 1u);
        executor->RunAllTasks();
        const auto labels = DurationLabels("batch", "kafka_batch");
        const auto processing = WaitDurations(*registry, ProcessingDuration, labels, 2);
        const auto compression = WaitDurations(*registry, CompressionDuration, labels, 1);
        writer->Close(TDuration::Zero());
        driver.Stop(true);
        executor->Stop();

        UNIT_ASSERT_VALUES_EQUAL(processing.size(), 2u);
        UNIT_ASSERT_VALUES_EQUAL(compression.size(), 1u);
        UNIT_ASSERT_GE(processing[0] - processing[1], gap);
        UNIT_ASSERT_GE(processing[1], compression[0]);
        size_t durations = 0;
        for (const auto& registration : registry->GetRegistrations()) {
            if (registration.Name == ProcessingDuration || registration.Name == CompressionDuration) {
                ++durations;
                UNIT_ASSERT(registration.Labels == labels);
                UNIT_ASSERT_VALUES_EQUAL(registration.Unit, "s");
            }
        }
        UNIT_ASSERT_VALUES_EQUAL(durations, 2u);
    }

    Y_UNIT_TEST(CompressionExcludesExecutorQueue) {
        TWriterMetricServer server;
        auto registry = std::make_shared<TWriterRegistry>();
        auto executor = CreateThreadPoolManagedExecutor(1);
        TDriver driver(server.MakeConfig().SetMetricRegistry(registry));
        TTopicClient client(driver);
        auto settings = CompressingSettings("queue");
        settings.CompressionExecutor(executor);
        auto writer = client.CreateWriteSession(settings);

        writer->Write(WaitForToken(*writer), TWriteMessage("a"));
        UNIT_ASSERT_VALUES_EQUAL(executor->GetFuncsCount(), 1u);
        const double gap = RpcGap(client);
        executor->RunAllTasks();
        const auto labels = DurationLabels("queue", "gzip");
        const auto processing = WaitDurations(*registry, ProcessingDuration, labels, 1);
        const auto compression = WaitDurations(*registry, CompressionDuration, labels, 1);
        writer->Close(TDuration::Zero());
        driver.Stop(true);
        executor->Stop();

        UNIT_ASSERT_GE(processing[0] - compression[0], gap);
    }

    Y_UNIT_TEST(KafkaBatchWithDefaultBatchingTimesProcessingOnly) {
        TWriterMetricServer server;
        auto registry = std::make_shared<TWriterRegistry>();
        TDriver driver(server.MakeConfig().SetMetricRegistry(registry));
        TTopicClient client(driver);
        auto settings = WriteSettings("direct", "kafka");
        settings.Codec(ECodec::KAFKA_BATCH);
        auto writer = client.CreateWriteSession(settings);

        writer->Write(WaitForToken(*writer), TWriteMessage("a"));
        const auto labels = DurationLabels("kafka", "kafka_batch");
        WaitDurations(*registry, ProcessingDuration, labels, 1);
        Flush(*writer);
        UNIT_ASSERT(writer->Close(Timeout));
        driver.Stop(true);

        UNIT_ASSERT_VALUES_EQUAL(registry->CountRegistrations(ProcessingDuration), 1u);
        UNIT_ASSERT_VALUES_EQUAL(registry->CountRegistrations(CompressionDuration), 0u);
    }

    Y_UNIT_TEST(CompressionTimingRecordsEachOutcome) {
        TWriterMetricServer server;
        auto registry = std::make_shared<TWriterRegistry>();
        TDriver driver(server.MakeConfig().SetMetricRegistry(registry));
        const auto metrics = TWriterMetrics::Create(CreateInternalInterface(driver), CompressingSettings("timing"),
            /* bufferLimit */ 1000);
        UNIT_ASSERT(metrics);
        for (int i = 0; i < 4; ++i) {
            metrics->OnAccepted(TWriteMessage("a"), ECodec::GZIP);
        }

        auto dropped = TWriterMetrics::TimeCompression(metrics, 1); // the task never ran
        auto closed = TWriterMetrics::TimeCompression(metrics, 1); // the session was gone after the codec call
        closed->OnStarted();
        closed->OnFinished();
        auto failed = TWriterMetrics::TimeCompression(metrics, 2); // the codec call threw
        failed->OnStarted();
        dropped.reset();
        closed.reset();
        failed.reset();
        driver.Stop(true);

        const auto ok = DurationLabels("timing", "gzip");
        const auto error = DurationLabels("timing", "gzip", "compression_error");
        UNIT_ASSERT_VALUES_EQUAL(WaitDurations(*registry, CompressionDuration, ok, 1).size(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(WaitDurations(*registry, CompressionDuration, error, 1).size(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(WaitDurations(*registry, ProcessingDuration, error, 2).size(), 2u);
        UNIT_ASSERT_VALUES_EQUAL(registry->CountRegistrations(CompressionDuration), 2u);
        UNIT_ASSERT_VALUES_EQUAL(registry->CountRegistrations(ProcessingDuration), 1u);
    }

    Y_UNIT_TEST(RawCodecRecordsNoDurations) {
        TWriterMetricServer server;
        auto registry = std::make_shared<TWriterRegistry>();
        TDriver driver(server.MakeConfig().SetMetricRegistry(registry));
        TTopicClient client(driver);
        auto writer = client.CreateWriteSession(WriteSettings("direct", "raw"));

        writer->Write(WaitForToken(*writer), TWriteMessage("a"));
        Flush(*writer);
        UNIT_ASSERT(writer->Close(Timeout));
        driver.Stop(true);

        UNIT_ASSERT_VALUES_EQUAL(Value(*registry, WrittenMessages, WriterLabels(Topic, "raw")), 1);
        UNIT_ASSERT_VALUES_EQUAL(registry->CountRegistrations(ProcessingDuration), 0u);
        UNIT_ASSERT_VALUES_EQUAL(registry->CountRegistrations(CompressionDuration), 0u);
    }

    Y_UNIT_TEST(PreEncodedMessageIsNotTimed) {
        TWriterMetricServer server;
        auto registry = std::make_shared<TWriterRegistry>();
        TDriver driver(server.MakeConfig().SetMetricRegistry(registry));
        TTopicClient client(driver);
        auto writer = client.CreateWriteSession(BatchingSettings("encoded"));

        writer->WriteEncoded(WaitForToken(*writer), TWriteMessage::CompressedMessage("encoded", ECodec::GZIP, 3));
        UNIT_ASSERT(client.DescribeTopic(Topic).GetValueSync().IsSuccess());
        const auto from = std::chrono::steady_clock::now();
        writer->Write(WaitForToken(*writer), TWriteMessage("b"));
        writer->Write(WaitForToken(*writer), TWriteMessage("c"));
        const double written = Seconds(std::chrono::steady_clock::now() - from);
        const auto labels = DurationLabels("encoded", "kafka_batch");
        WaitDurations(*registry, ProcessingDuration, labels, 2);
        Flush(*writer);
        UNIT_ASSERT(writer->Close(Timeout));
        driver.Stop(true);

        const auto processing = registry->GetHistogram(ProcessingDuration, labels)->GetValues();
        UNIT_ASSERT_VALUES_EQUAL(processing.size(), 2u);
        UNIT_ASSERT_VALUES_EQUAL(registry->GetHistogram(CompressionDuration, labels)->Count(), 1u);
        UNIT_ASSERT_LE(processing[0] - processing[1], written);
    }

    Y_UNIT_TEST(RefusedHistogramIsNotAskedAgain) {
        TWriterMetricServer server;
        auto registry = std::make_shared<TWriterRegistry>();
        auto refused = NThreading::NewPromise();
        registry->OnHistogram = [refused](const std::string& name, std::shared_ptr<NMetrics::IHistogram> histogram) mutable
            -> std::shared_ptr<NMetrics::IHistogram>
        {
            if (name != ProcessingDuration) {
                return histogram;
            }
            refused.TrySetValue();
            return nullptr;
        };
        TDriver driver(server.MakeConfig().SetMetricRegistry(registry));
        TTopicClient client(driver);
        auto writer = client.CreateWriteSession(CompressingSettings("refused"));

        writer->Write(WaitForToken(*writer), TWriteMessage("a"));
        UNIT_ASSERT(refused.GetFuture().Wait(Timeout));
        writer->Write(WaitForToken(*writer), TWriteMessage("b"));
        const auto labels = DurationLabels("refused", "gzip");
        WaitDurations(*registry, CompressionDuration, labels, 2);
        Flush(*writer);
        UNIT_ASSERT(writer->Close(Timeout));
        driver.Stop(true);

        UNIT_ASSERT_VALUES_EQUAL(registry->CountRegistrations(ProcessingDuration), 1u);
        UNIT_ASSERT_VALUES_EQUAL(registry->GetHistogram(CompressionDuration, labels)->Count(), 2u);
    }

    Y_UNIT_TEST(ThrowingRegistrationRetriesNextCycle) {
        TWriterMetricServer server;
        auto registry = std::make_shared<TWriterRegistry>();
        auto thrown = std::make_shared<std::atomic<bool>>(false);
        registry->OnHistogram = [thrown](const std::string& name, std::shared_ptr<NMetrics::IHistogram> histogram)
            -> std::shared_ptr<NMetrics::IHistogram>
        {
            if (name == CompressionDuration && !thrown->exchange(true)) {
                throw std::runtime_error("registration failed");
            }
            return histogram;
        };
        TDriver driver(server.MakeConfig().SetMetricRegistry(registry));
        TTopicClient client(driver);
        auto writer = client.CreateWriteSession(CompressingSettings("throwing"));

        writer->Write(WaitForToken(*writer), TWriteMessage("a"));
        const auto labels = DurationLabels("throwing", "gzip");
        WaitDurations(*registry, CompressionDuration, labels, 1);
        Flush(*writer);
        UNIT_ASSERT(writer->Close(Timeout));
        driver.Stop(true);

        UNIT_ASSERT_VALUES_EQUAL(registry->GetHistogram(CompressionDuration, labels)->Count(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(registry->CountRegistrations(CompressionDuration), 2u);
    }

    Y_UNIT_TEST(ThrowingRecordManyIsNotReplayed) {
        TWriterMetricServer server;
        auto registry = std::make_shared<TWriterRegistry>();
        registry->OnHistogram = [](const std::string& name, std::shared_ptr<NMetrics::IHistogram> histogram)
            -> std::shared_ptr<NMetrics::IHistogram>
        {
            if (name != CompressionDuration) {
                return histogram;
            }
            return std::make_shared<TThrowOnceHistogram>(std::move(histogram));
        };
        TDriver driver(server.MakeConfig().SetMetricRegistry(registry));
        TTopicClient client(driver);
        auto writer = client.CreateWriteSession(CompressingSettings("replay"));

        const auto labels = DurationLabels("replay", "gzip");
        writer->Write(WaitForToken(*writer), TWriteMessage("a"));
        WaitDurations(*registry, CompressionDuration, labels, 1);
        writer->Write(WaitForToken(*writer), TWriteMessage("b"));
        WaitDurations(*registry, CompressionDuration, labels, 2);
        Flush(*writer);
        UNIT_ASSERT(writer->Close(Timeout));
        driver.Stop(true);

        UNIT_ASSERT_VALUES_EQUAL(registry->GetHistogram(CompressionDuration, labels)->Count(), 2u);
    }

    Y_UNIT_TEST(DriverStopReleasesHistogramHandles) {
        TWriterMetricServer server;
        auto registry = std::make_shared<TWriterRegistry>();
        TDriver driver(server.MakeConfig().SetMetricRegistry(registry));
        TTopicClient client(driver);
        auto writer = client.CreateWriteSession(CompressingSettings("release"));

        writer->Write(WaitForToken(*writer), TWriteMessage("a"));
        Flush(*writer);
        // The task records the processing sample after the session took the block, which can follow the ACK.
        const auto labels = DurationLabels("release", "gzip");
        WaitDurations(*registry, ProcessingDuration, labels, 1);
        WaitDurations(*registry, CompressionDuration, labels, 1);
        driver.Stop(true);

        for (const auto& name : {ProcessingDuration, CompressionDuration}) {
            const auto histogram = registry->GetHistogram(name, labels);
            UNIT_ASSERT(histogram);
            UNIT_ASSERT_VALUES_EQUAL(histogram->Count(), 1u);
            UNIT_ASSERT_VALUES_EQUAL(histogram.use_count(), 2L); // the registry's map and this copy
        }
    }
}

} // namespace NYdb::NTopic::NTests
