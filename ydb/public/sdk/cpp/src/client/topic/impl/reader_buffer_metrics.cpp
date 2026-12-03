#include "reader_buffer_metrics.h"

#include <ydb/public/sdk/cpp/src/client/impl/observability/constants.h>

#include <algorithm>
#include <utility>

namespace NYdb::inline Dev::NTopic {

namespace NObs = NObservability;

TReaderBufferMetrics::TReaderBufferMetrics(std::shared_ptr<NMetrics::IMetricRegistry> registry, NMetrics::TLabels labels)
    : Registry_(std::move(registry))
    , Labels_(std::move(labels))
{
}

TReaderBufferMetrics::~TReaderBufferMetrics() {
    // Balance signed Add()s before the reader name can be reused.
    ClearPartitions();
    Credit_ = 0;
    if (Registered_) {
        Publish();
    }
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

void TReaderBufferMetrics::RegisterGauges() noexcept {
    const auto makeGauge = [&](auto name, auto description, auto unit) {
        try {
            return Registry_->Gauge(std::string(name), Labels_, std::string(description), std::string(unit));
        } catch (...) {
            return std::shared_ptr<NMetrics::IGauge>{};
        }
    };
    CountGauge_ = makeGauge(NObs::MetricName::kTopicReaderLocalBufferMessages,
        NObs::MetricDescription::kTopicReaderLocalBufferMessages, NObs::MetricUnit::kMessage);
    CreditGauge_ = makeGauge(NObs::MetricName::kTopicReaderCreditBalanceBytes,
        NObs::MetricDescription::kTopicReaderCreditBalanceBytes, NObs::MetricUnit::kBytes);
    if (auto* registry = dynamic_cast<NMetrics::IObservableGaugeRegistry*>(Registry_.get())) {
        try {
            AgeGauge_ = registry->ObservableGauge(std::string(NObs::MetricName::kTopicReaderLocalBufferMessageAgeMax),
                [weak = std::weak_ptr(Oldest_)]() -> std::optional<double> {
                    const auto snapshot = weak.lock();
                    if (!snapshot) {
                        return std::nullopt;
                    }
                    const auto oldest = snapshot->load();
                    return oldest == TClock::time_point::max() ? 0.0
                        : std::chrono::duration<double>(TClock::now() - oldest).count();
                }, Labels_, std::string(NObs::MetricDescription::kTopicReaderLocalBufferMessageAgeMax),
                std::string(NObs::MetricUnit::kSeconds));
        } catch (...) {
        }
    }
    Registered_ = true;
}

void TReaderBufferMetrics::Publish() noexcept {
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
    const auto publish = [](const auto& gauge, std::int64_t value, std::int64_t& published) {
        if (gauge && value != published) {
            try {
                gauge->Add(static_cast<double>(value - published));
                published = value;
            } catch (...) {
            }
        }
    };
    publish(CreditGauge_, credit, PublishedCredit_);
    publish(CountGauge_, count, PublishedCount_);
}

void TReaderBufferMetrics::Flush(bool allowGaugeRegistryCalls) noexcept {
    std::unique_lock lock(FlushLock_);
    RegistrationRequested_ |= allowGaugeRegistryCalls;
    if (Flushing_) {
        FlushRequested_ = true;
        return;
    }
    Flushing_ = true;
    do {
        const bool registerGauges = std::exchange(RegistrationRequested_, false) && !Registered_;
        FlushRequested_ = false;
        lock.unlock(); // registry callbacks can reenter Flush
        if (registerGauges) {
            RegisterGauges();
        }
        if (Registered_) {
            Publish();
        }
        lock.lock();
    } while (FlushRequested_);
    Flushing_ = false;
}

} // namespace NYdb::NTopic
