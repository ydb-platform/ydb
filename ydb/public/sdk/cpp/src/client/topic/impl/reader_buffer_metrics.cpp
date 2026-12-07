#include "reader_buffer_metrics.h"

#include <ydb/public/sdk/cpp/src/client/impl/observability/constants.h>

#include <algorithm>
#include <string>
#include <string_view>
#include <utility>

namespace NYdb::inline Dev::NTopic {

namespace NObs = NObservability;

TReaderBufferMetrics::TReaderBufferMetrics(std::shared_ptr<NMetrics::IMetricRegistry> registry, NMetrics::TLabels labels)
    : Registry_(std::move(registry))
    , Labels_(std::move(labels))
{
}

void TReaderBufferMetrics::Receive(std::uint64_t partition, std::uint64_t firstOffset, std::uint64_t endOffset,
    std::uint64_t count, TClock::time_point receivedAt) noexcept
{
    if (count) {
        try {
            std::lock_guard guard(Lock_);
            Pending_[partition].push_back({firstOffset, endOffset, count, receivedAt});
            Count_ += count;
        } catch (...) {
        }
    }
}

void TReaderBufferMetrics::Deliver(std::uint64_t partition, std::uint64_t offset, std::uint64_t count) noexcept {
    std::lock_guard guard(Lock_);
    const auto it = Pending_.find(partition);
    if (it == Pending_.end()) {
        return;
    }
    auto& receipts = it->second;
    // Concurrent handlers may report a later event first. Only consume from the
    // response that contains this message, never from an older undelivered one.
    // Replication service messages have a dummy zero offset and do not advance
    // the read position. Consume those (and ordinary offset zero) in FIFO order.
    auto receipt = offset == 0 ? receipts.begin() : std::upper_bound(receipts.begin(), receipts.end(), offset,
        [](std::uint64_t start, const TReceipt& entry) { return start < entry.EndOffset; });
    if (receipt == receipts.end() || (offset && offset < receipt->FirstOffset)) {
        return;
    }
    const auto delivered = std::min(count, receipt->Remaining);
    Count_ -= delivered;
    receipt->Remaining -= delivered;
    while (!receipts.empty() && !receipts.front().Remaining) {
        receipts.pop_front();
    }
    if (receipts.empty()) {
        Pending_.erase(it);
    }
}

void TReaderBufferMetrics::RemovePartition(std::uint64_t partition) noexcept {
    std::lock_guard guard(Lock_);
    if (auto node = Pending_.extract(partition)) {
        for (const auto& receipt : node.mapped()) {
            Count_ -= receipt.Remaining;
        }
    }
}

void TReaderBufferMetrics::ClearPartitions() noexcept {
    std::lock_guard guard(Lock_);
    Pending_.clear();
    Count_ = 0;
    Oldest_->store(TClock::time_point::max());
}

void TReaderBufferMetrics::StartCreditStream(size_t generation) noexcept {
    std::lock_guard guard(Lock_);
    Generation_ = generation;
    Credit_ = 0;
}

void TReaderBufferMetrics::FinishCreditStream(size_t generation) noexcept {
    std::lock_guard guard(Lock_);
    if (Generation_ == generation) {
        Generation_.reset();
        Credit_ = 0;
    }
}

void TReaderBufferMetrics::AdjustCredit(size_t generation, std::int64_t delta) noexcept {
    std::lock_guard guard(Lock_);
    if (Generation_ == generation) {
        Credit_ += delta;
    }
}

void TReaderBufferMetrics::Export() noexcept {
    std::int64_t count, credit;
    {
        std::lock_guard guard(Lock_);
        count = Count_;
        credit = Credit_;
        auto oldest = TClock::time_point::max();
        for (const auto& [_, receipts] : Pending_) {
            if (!receipts.empty()) {
                oldest = std::min(oldest, receipts.front().ReceivedAt);
            }
        }
        Oldest_->store(oldest);
    }
    ExportCount(count);
    ExportCredit(credit);
    auto* registry = dynamic_cast<NMetrics::IObservableGaugeRegistry*>(Registry_.get());
    if (!AgeGauge_ && registry) {
        try {
            AgeGauge_ = registry->ObservableGauge(std::string(NObs::MetricName::kTopicReaderLocalBufferMessageAgeMax),
                [weak = std::weak_ptr(Oldest_)]() -> std::optional<double> {
                    const auto oldest = weak.lock();
                    if (!oldest) {
                        return std::nullopt;
                    }
                    const auto receivedAt = oldest->load();
                    return receivedAt == TClock::time_point::max() ? 0.0
                        : std::chrono::duration<double>(TClock::now() - receivedAt).count();
                }, Labels_, std::string(NObs::MetricDescription::kTopicReaderLocalBufferMessageAgeMax),
                std::string(NObs::MetricUnit::kSeconds));
        } catch (...) {
            // The next pass retries this gauge.
        }
    }
}

void TReaderBufferMetrics::Unregister() noexcept {
    // A released reader contributes zero, so its name can be reused.
    ExportCount(0);
    ExportCredit(0);
    CountGauge_.reset();
    CreditGauge_.reset();
    AgeGauge_.reset();
}

void TReaderBufferMetrics::ExportCount(std::int64_t value) noexcept {
    ExportUpDownCounter(CountGauge_, value, PublishedCount_, NObs::MetricName::kTopicReaderLocalBufferMessages,
        NObs::MetricDescription::kTopicReaderLocalBufferMessages, NObs::MetricUnit::kMessage);
}

void TReaderBufferMetrics::ExportCredit(std::int64_t value) noexcept {
    ExportUpDownCounter(CreditGauge_, value, PublishedCredit_, NObs::MetricName::kTopicReaderCreditBalanceBytes,
        NObs::MetricDescription::kTopicReaderCreditBalanceBytes, NObs::MetricUnit::kBytes);
}

void TReaderBufferMetrics::ExportUpDownCounter(std::shared_ptr<NMetrics::IGauge>& gauge, std::int64_t value,
    std::int64_t& published, std::string_view name, std::string_view description, std::string_view unit) noexcept
{
    if (value == published) {
        return;
    }
    try {
        if (!gauge) {
            gauge = Registry_->Gauge(std::string(name), Labels_, std::string(description), std::string(unit));
        }
        if (gauge) {
            gauge->Add(static_cast<double>(value - published));
            published = value;
        }
    } catch (...) {
        // The registry failed: the next pass publishes the whole change.
    }
}

} // namespace NYdb::NTopic
