#include "reader_metrics.h"

#define INCLUDE_YDB_INTERNAL_H
#include <ydb/public/sdk/cpp/src/client/impl/internal/grpc_connections/grpc_connections.h>
#undef INCLUDE_YDB_INTERNAL_H

#include <ydb/public/sdk/cpp/src/client/impl/observability/constants.h>
#include <ydb/public/sdk/cpp/src/client/impl/observability/error_category/error_category.h>

#include <util/generic/serialized_enum.h>

#include <utility>

namespace NYdb::inline Dev::NTopic {

namespace NObs = NObservability;

namespace {

struct TTopicCounter {
    TReaderMetrics::TCounter TReaderMetrics::TTopic::* Counter;
    std::string_view Name;
    std::string_view Description;
};

constexpr TTopicCounter TopicCounters[] = {
    {&TReaderMetrics::TTopic::ReceivedMessages,
        NObs::MetricName::kTopicReaderReceivedMessages, NObs::MetricDescription::kTopicReaderReceivedMessages},
    {&TReaderMetrics::TTopic::DeliveredMessages,
        NObs::MetricName::kTopicReaderDeliveredMessages, NObs::MetricDescription::kTopicReaderDeliveredMessages},
    {&TReaderMetrics::TTopic::CommitQueued,
        NObs::MetricName::kTopicReaderCommitQueued, NObs::MetricDescription::kTopicReaderCommitQueued},
    {&TReaderMetrics::TTopic::CommitAcknowledged,
        NObs::MetricName::kTopicReaderCommitAcknowledged, NObs::MetricDescription::kTopicReaderCommitAcknowledged},
};

} // namespace

TReaderMetrics::TTopic::TTopic(NMetrics::TLabels labels)
    : Labels(std::move(labels))
{
}

std::shared_ptr<TReaderMetrics> TReaderMetrics::Create(
    std::shared_ptr<TGRpcConnectionsImpl> connections,
    const std::string& endpoint,
    const std::string& database,
    const TReadSessionSettings& settings)
{
    auto registry = connections->GetExternalMetricRegistry();
    if (!registry || settings.ReaderName_.empty()) {
        return nullptr;
    }

    NMetrics::TLabels labels{
        {std::string(NObs::MetricLabel::kEndpoint), endpoint},
        {std::string(NObs::MetricLabel::kDatabase), database},
        {std::string(NObs::MetricLabel::kReaderName), settings.ReaderName_},
    };
    if (!settings.WithoutConsumer_) {
        labels.emplace(std::string(NObs::MetricLabel::kConsumer), settings.ConsumerName_);
    }
    auto metrics = std::make_shared<TReaderMetrics>(std::move(registry), std::move(labels));
    metrics->Connections = std::move(connections);
    metrics->Arm();
    return metrics;
}

TReaderMetrics::TReaderMetrics(std::shared_ptr<NMetrics::IMetricRegistry> registry, NMetrics::TLabels labels)
    : Registry(std::move(registry))
    , Labels(std::move(labels))
{
}

std::shared_ptr<TReaderMetrics::TTopic> TReaderMetrics::GetTopic(const std::string& path) {
    std::lock_guard guard(Lock);
    auto& topic = Topics[path];
    if (!topic) {
        auto labels = Labels;
        labels.emplace(std::string(NObs::MetricLabel::kTopic), path);
        topic.reset(new TTopic(std::move(labels)));
    }
    return topic;
}

void TReaderMetrics::AddReceivedBytes(std::int64_t bytes) noexcept {
    if (bytes > 0) {
        ReceivedBytes.Add(static_cast<std::uint64_t>(bytes));
    }
}

void TReaderMetrics::MarkSessionErrorsTerminal() noexcept {
    SessionErrorsTerminal.store(true);
}

void TReaderMetrics::RecordSessionError(ESessionErrorRetryDecision decision, EStatus status) noexcept {
    if (status == EStatus::SUCCESS || SessionErrorsTerminal.load()) {
        return;
    }
    try {
        const auto& names = GetEnumNames<EStatus>();
        if (names.find(status) == names.end()) {
            status = EStatus::STATUS_UNDEFINED;
        }
        std::lock_guard guard(SessionErrorsLock);
        if (decision == ESessionErrorRetryDecision::Stop
                ? !SessionErrorsTerminal.exchange(true) : !SessionErrorsTerminal.load()) {
            SessionErrors.try_emplace({decision, status}).first->second.Add(1);
        }
    } catch (...) {
        // Observability must not change the stream's recovery decision.
    }
}

void TReaderMetrics::Stop() {
    NYdbGrpc::IQueueClientContextPtr context;
    {
        std::lock_guard guard(Lock);
        Stopped = true;
        context = std::move(TimerContext);
    }
    if (context) {
        context->Cancel();
    }
}

void TReaderMetrics::Export() {
    for (const auto& topic : CopyTopics()) {
        for (const auto& counter : TopicCounters) {
            ExportCounter(topic.get()->*counter.Counter, topic->Labels,
                counter.Name, counter.Description, NObs::MetricUnit::kMessage);
        }
    }
    ExportCounter(ReceivedBytes, Labels, NObs::MetricName::kTopicReaderReceivedBytes,
        NObs::MetricDescription::kTopicReaderReceivedBytes, NObs::MetricUnit::kBytes);
    for (auto* error : CopySessionErrors(/* pendingOnly */ true)) {
        const auto& [decision, status] = error->first;
        ExportCounter(error->second, SessionErrorLabels(decision, status), NObs::MetricName::kTopicReaderSessionErrors,
            NObs::MetricDescription::kTopicReaderSessionErrors, NObs::MetricUnit::kError);
    }
}

bool TReaderMetrics::Arm() {
    auto context = Connections->CreateContext(); // empty once the driver is stopping
    NYdbGrpc::IQueueClientContextPtr fired; // the previous timer context is released outside Lock
    {
        std::lock_guard guard(Lock);
        fired = std::exchange(TimerContext, Stopped ? nullptr : context);
        if (!TimerContext) {
            return false;
        }
    }
    Connections->ScheduleCallback(ExportPeriod, [self = shared_from_this()](bool) {
        // gRPC completion thread: only hand the pass over to the response pool.
        self->Connections->PostToResponseQueue([self] { self->Tick(); });
    }, std::move(context));
    return true;
}

// The response pool does not catch exceptions, so none may leave Tick().
void TReaderMetrics::Tick() {
    try {
        Export();
    } catch (...) {
        // Preparing the pass failed: the deltas stay pending for the next pass.
    }
    bool armed = false;
    try {
        armed = Arm();
    } catch (...) {
        // No timer is scheduled: release its context, which would block TDriver::Stop(true).
        NYdbGrpc::IQueueClientContextPtr context;
        std::lock_guard guard(Lock);
        context = std::move(TimerContext);
    }
    if (armed) {
        return;
    }
    try {
        Export(); // values recorded while the pass above was running
    } catch (...) {
        // The final pass failed: the deltas still pending are dropped with the reader.
    }
    try {
        Release();
    } catch (...) {
        // The instruments are dropped with the topics instead.
    }
}

void TReaderMetrics::Release() {
    // Instruments are dropped on the export thread, so no registry destructor runs elsewhere.
    for (const auto& topic : CopyTopics()) {
        for (const auto& counter : TopicCounters) {
            (topic.get()->*counter.Counter).Instrument.reset();
        }
    }
    ReceivedBytes.Instrument.reset();
    for (auto* error : CopySessionErrors(/* pendingOnly */ false)) {
        error->second.Instrument.reset();
    }
}

std::vector<std::shared_ptr<TReaderMetrics::TTopic>> TReaderMetrics::CopyTopics() {
    std::vector<std::shared_ptr<TTopic>> topics;
    std::lock_guard guard(Lock);
    topics.reserve(Topics.size());
    for (const auto& [_, topic] : Topics) {
        topics.push_back(topic);
    }
    return topics;
}

std::vector<TReaderMetrics::TSessionErrors::value_type*> TReaderMetrics::CopySessionErrors(bool pendingOnly) {
    std::vector<TSessionErrors::value_type*> errors;
    std::lock_guard guard(SessionErrorsLock);
    for (auto& error : SessionErrors) {
        if (!pendingOnly || error.second.Pending.load(std::memory_order_relaxed)) {
            errors.push_back(&error);
        }
    }
    return errors;
}

NMetrics::TLabels TReaderMetrics::SessionErrorLabels(ESessionErrorRetryDecision decision, EStatus status) const {
    auto labels = Labels;
    labels.emplace(std::string(NObs::MetricLabel::kRetryDecision),
        decision == ESessionErrorRetryDecision::Retry ? "retry" : "stop");
    labels.emplace(std::string(NObs::MetricLabel::kStatusCode),
        status == EStatus::STATUS_UNDEFINED ? "unknown" : std::string(GetEnumNames<EStatus>().at(status)));
    labels.emplace(std::string(NObs::SpanAttr::kErrorType), NObs::CategorizeErrorType(status));
    return labels;
}

void TReaderMetrics::ExportCounter(TCounter& counter, const NMetrics::TLabels& labels,
    std::string_view name, std::string_view description, std::string_view unit)
{
    if (!counter.Pending.load(std::memory_order_relaxed)) {
        return;
    }
    std::uint64_t delta = 0;
    try {
        if (!counter.Instrument) {
            counter.Instrument = Registry->Counter(
                std::string(name), labels, std::string(description), std::string(unit));
        }
        if (counter.Instrument) {
            delta = counter.Pending.exchange(0, std::memory_order_relaxed);
            counter.Instrument->Add(delta);
            delta = 0;
        }
    } catch (...) {
        // The registry failed: the delta stays pending for the next pass.
    }
    if (delta) {
        counter.Pending.fetch_add(delta, std::memory_order_relaxed);
    }
}

} // namespace NYdb::NTopic
