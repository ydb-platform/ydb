#include "reader_metrics.h"

#include <ydb/public/sdk/cpp/src/client/impl/observability/constants.h>

#include <ydb/public/sdk/cpp/src/client/impl/observability/error_category/error_category.h>

#include <util/generic/serialized_enum.h>

#include <vector>

namespace NYdb::inline Dev::NTopic {

namespace NObs = NObservability;

void TReaderMetrics::TCounter::Drain() noexcept {
    const auto count = Pending.exchange(0, std::memory_order_relaxed);
    if (count && Counter) {
        try {
            Counter->Add(count);
        } catch (...) {
            // A failed measurement must not interrupt delivery or commit.
        }
    }
}

TReaderMetrics::TTopic::TTopic(std::shared_ptr<NMetrics::IMetricRegistry> registry, NMetrics::TLabels labels)
    : Registry(std::move(registry))
    , Labels(std::move(labels))
{
}

void TReaderMetrics::TTopic::Flush() {
    if (Registration.load(std::memory_order_acquire) != ERegistration::Ready) {
        auto expected = ERegistration::New;
        if (!Registration.compare_exchange_strong(expected, ERegistration::Registering)) {
            // The thread registering the counters will also drain values accumulated during registration.
            if (expected == ERegistration::Registering) {
                return;
            }
        } else {
            RegisterCounters();
            Registration.store(ERegistration::Ready, std::memory_order_release);
        }
    }

    for (auto* counter : {&ReceivedMessages, &DeliveredMessages, &CommitQueued, &CommitAcknowledged}) {
        counter->Drain();
    }
}

void TReaderMetrics::TTopic::RegisterCounters() {
    const auto makeCounter = [this](std::string_view name, std::string_view description) {
        try {
            return Registry->Counter(
                std::string(name), Labels, std::string(description), std::string(NObs::MetricUnit::kMessage));
        } catch (...) {
            return std::shared_ptr<NMetrics::ICounter>{};
        }
    };
    ReceivedMessages.Counter = makeCounter(
        NObs::MetricName::kTopicReaderReceivedMessages, NObs::MetricDescription::kTopicReaderReceivedMessages);
    DeliveredMessages.Counter = makeCounter(
        NObs::MetricName::kTopicReaderDeliveredMessages, NObs::MetricDescription::kTopicReaderDeliveredMessages);
    CommitQueued.Counter = makeCounter(
        NObs::MetricName::kTopicReaderCommitQueued, NObs::MetricDescription::kTopicReaderCommitQueued);
    CommitAcknowledged.Counter = makeCounter(
        NObs::MetricName::kTopicReaderCommitAcknowledged, NObs::MetricDescription::kTopicReaderCommitAcknowledged);
}

std::shared_ptr<TReaderMetrics> TReaderMetrics::Create(
    std::shared_ptr<NMetrics::IMetricRegistry> registry,
    const std::string& endpoint,
    const std::string& database,
    const TReadSessionSettings& settings)
{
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
    return std::make_shared<TReaderMetrics>(std::move(registry), std::move(labels));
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
        topic.reset(new TTopic(Registry, std::move(labels)));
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

void TReaderMetrics::Flush() {
    ReceivedBytes.Flush([this] {
        return Registry->Counter(
            std::string(NObs::MetricName::kTopicReaderReceivedBytes), Labels,
            std::string(NObs::MetricDescription::kTopicReaderReceivedBytes),
            std::string(NObs::MetricUnit::kBytes));
    });

    std::vector<decltype(SessionErrors)::value_type*> errors;
    try {
        std::lock_guard guard(SessionErrorsLock);
        errors.reserve(SessionErrors.size());
        for (auto& error : SessionErrors) {
            errors.push_back(&error);
        }
    } catch (...) {
        // Leave unsnapshotted counters pending for the next Flush.
    }

    for (auto* error : errors) {
        const auto [decision, status] = error->first;
        error->second.Flush([&] {
            auto labels = Labels;
            labels.emplace(std::string(NObs::MetricLabel::kRetryDecision),
                decision == ESessionErrorRetryDecision::Retry ? "retry" : "stop");
            labels.emplace(std::string(NObs::MetricLabel::kStatusCode),
                status == EStatus::STATUS_UNDEFINED ? "unknown" : std::string(GetEnumNames<EStatus>().at(status)));
            labels.emplace(std::string(NObs::SpanAttr::kErrorType), NObs::CategorizeErrorType(status));
            return Registry->Counter(
                std::string(NObs::MetricName::kTopicReaderSessionErrors), labels,
                std::string(NObs::MetricDescription::kTopicReaderSessionErrors),
                std::string(NObs::MetricUnit::kError));
        });
    }

    std::vector<std::shared_ptr<TTopic>> topics;
    {
        std::lock_guard guard(Lock);
        topics.reserve(Topics.size());
        for (const auto& [_, topic] : Topics) {
            topics.push_back(topic);
        }
    }
    for (const auto& topic : topics) {
        topic->Flush();
    }
}

} // namespace NYdb::NTopic
