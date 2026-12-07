#include "reader_buffer_metrics.h"

#include <ydb/public/sdk/cpp/src/client/impl/observability/constants.h>

#include <algorithm>
#include <string>
#include <utility>

namespace NYdb::inline Dev::NTopic {

namespace NObs = NObservability;

TReaderBufferMetrics::TReaderBufferMetrics(std::shared_ptr<NMetrics::IMetricRegistry> registry, NMetrics::TLabels labels)
    : Registry_(std::move(registry))
    , GaugeRegistry_(dynamic_cast<NMetrics::IObservableGaugeRegistry*>(Registry_.get()))
    , Labels_(std::move(labels))
{
}

void TReaderBufferMetrics::Receive(const void* response, std::uint64_t count, TClock::time_point receivedAt) noexcept {
    if (!count) {
        return;
    }
    std::lock_guard guard(Lock_);
    try {
        const auto [receipt, inserted] = ByResponse_.try_emplace(response, Receipts_.end());
        if (!inserted) {
            return;
        }
        try {
            receipt->second = Receipts_.insert(Receipts_.end(), TReceipt{count, receivedAt});
        } catch (...) {
            ByResponse_.erase(receipt);
            throw;
        }
    } catch (...) {
        return; // out of memory: the response stays out of the metric
    }
    Count_ += count;
    if (Receipts_.size() == 1) {
        Oldest_->store(receivedAt);
    }
}

void TReaderBufferMetrics::Take(const void* response, std::uint64_t count) noexcept {
    std::lock_guard guard(Lock_);
    const auto receipt = ByResponse_.find(response);
    if (receipt == ByResponse_.end()) {
        return;
    }
    auto& remaining = receipt->second->Remaining;
    const auto taken = std::min(count, remaining);
    remaining -= taken;
    Count_ -= taken;
    if (!remaining) {
        Erase(receipt);
    }
}

void TReaderBufferMetrics::Release(const void* response) noexcept {
    std::lock_guard guard(Lock_);
    if (const auto receipt = ByResponse_.find(response); receipt != ByResponse_.end()) {
        Count_ -= receipt->second->Remaining;
        Erase(receipt);
    }
}

void TReaderBufferMetrics::Erase(TReceiptsByResponse::iterator receipt) noexcept {
    const bool oldest = receipt->second == Receipts_.begin();
    Receipts_.erase(receipt->second);
    ByResponse_.erase(receipt);
    if (oldest) {
        Oldest_->store(Receipts_.empty() ? TClock::time_point::max() : Receipts_.front().ReceivedAt);
    }
}

void TReaderBufferMetrics::Clear() noexcept {
    std::lock_guard guard(Lock_);
    ByResponse_.clear();
    Receipts_.clear();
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
    std::int64_t count = 0;
    std::int64_t credit = 0;
    {
        std::lock_guard guard(Lock_);
        count = static_cast<std::int64_t>(Count_);
        credit = Credit_;
    }
    ExportCount(count);
    ExportCredit(credit);
    if (AgeGauge_ || !GaugeRegistry_) {
        return;
    }
    try {
        AgeGauge_ = GaugeRegistry_->ObservableGauge(std::string(NObs::MetricName::kTopicReaderLocalBufferMessageAgeMax),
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
