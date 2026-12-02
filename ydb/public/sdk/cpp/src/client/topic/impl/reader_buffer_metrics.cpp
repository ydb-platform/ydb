#include "reader_buffer_metrics.h"

#include <ydb/public/sdk/cpp/src/client/impl/observability/constants.h>
#include <ydb/public/sdk/cpp/src/client/impl/observability/shared_observable_gauge_registry.h>

#include <algorithm>

namespace NYdb::inline Dev::NTopic {

namespace NObs = NObservability;

TLocalBufferLease::TLocalBufferLease(
    std::shared_ptr<TLocalBufferLedger> ledger, TReadReceipt receivedAt, std::uint64_t count) noexcept
    : Ledger_(std::move(ledger))
    , ReceivedAt_(receivedAt)
    , Count_(count)
{
}

TLocalBufferLease::TLocalBufferLease(TLocalBufferLease&& other) noexcept
    : Ledger_(std::move(other.Ledger_))
    , ReceivedAt_(other.ReceivedAt_)
    , Count_(std::exchange(other.Count_, 0))
{
}

TLocalBufferLease& TLocalBufferLease::operator=(TLocalBufferLease&& other) noexcept {
    if (this != &other) {
        Resize(0);
        Ledger_ = std::move(other.Ledger_);
        ReceivedAt_ = other.ReceivedAt_;
        Count_ = std::exchange(other.Count_, 0);
    }
    return *this;
}

TLocalBufferLease::~TLocalBufferLease() {
    Resize(0);
}

TLocalBufferLease TLocalBufferLease::Split(std::uint64_t count) noexcept {
    count = std::min(count, Count_);
    Count_ -= count;
    return TLocalBufferLease(Ledger_, ReceivedAt_, count);
}

void TLocalBufferLease::Resize(std::uint64_t count) noexcept {
    if (Count_ && Count_ != count) {
        Ledger_->Resize(ReceivedAt_, Count_, count);
        Count_ = count;
    }
}

TLocalBufferLease TLocalBufferLedger::Acquire(std::uint64_t count, TReadReceipt receivedAt) noexcept {
    if (count) {
        try {
            auto self = shared_from_this();
            std::lock_guard guard(Lock_);
            Entries_[receivedAt] += static_cast<std::int64_t>(count);
            Count_ += static_cast<std::int64_t>(count);
            return TLocalBufferLease(std::move(self), receivedAt, count);
        } catch (...) {
        }
    }
    return {};
}

void TLocalBufferLedger::Resize(TReadReceipt receivedAt, std::uint64_t from, std::uint64_t to) noexcept {
    std::lock_guard guard(Lock_);
    const auto it = Entries_.find(receivedAt);
    const auto delta = static_cast<std::int64_t>(to) - static_cast<std::int64_t>(from);
    Count_ += delta;
    it->second += delta;
    if (!it->second) {
        Entries_.erase(it);
    }
}

std::int64_t TLocalBufferLedger::Publish() noexcept {
    std::lock_guard guard(Lock_);
    PublishedOldest_ = Entries_.empty() ? TReadReceipt::max() : Entries_.begin()->first;
    return Count_;
}

TReadReceipt TLocalBufferLedger::PublishedOldest() const noexcept {
    std::lock_guard guard(Lock_);
    return PublishedOldest_;
}

void TDirectReadBuffer::Put(std::uint64_t partition, std::int64_t readId, TLocalBufferLease lease) noexcept {
    try {
        std::lock_guard guard(Lock_);
        Pending_.try_emplace({partition, readId}, std::move(lease));
    } catch (...) {
    }
}

TLocalBufferLease TDirectReadBuffer::Take(std::uint64_t partition, std::int64_t readId) noexcept {
    std::lock_guard guard(Lock_);
    auto node = Pending_.extract({partition, readId});
    return node.empty() ? TLocalBufferLease{} : std::move(node.mapped());
}

class TLocalBufferAgeSeries {
    struct TSnapshot {
        std::mutex Lock;
        std::vector<std::weak_ptr<TLocalBufferLedger>> Ledgers;

        std::optional<double> Observe() {
            auto oldest = TReadReceipt::max();
            std::lock_guard guard(Lock);
            bool active = false;
            for (const auto& entry : Ledgers) {
                if (auto ledger = entry.lock()) {
                    active = true;
                    oldest = std::min(oldest, ledger->PublishedOldest());
                }
            }
            if (!active) {
                return std::nullopt;
            }
            return oldest == TReadReceipt::max() ? 0.0
                : std::chrono::duration<double>(std::chrono::steady_clock::now() - oldest).count();
        }
    };

public:
    static std::shared_ptr<TLocalBufferAgeSeries> Attach(
        const std::shared_ptr<NMetrics::IMetricRegistry>& registry, const NMetrics::TLabels& labels,
        const std::shared_ptr<TLocalBufferLedger>& ledger)
    {
        auto sharedRegistry = NMetrics::ResolveSharedObservableGaugeRegistry(registry);
        auto* observable = dynamic_cast<NMetrics::IObservableGaugeRegistry*>(sharedRegistry.get());
        if (!observable) {
            return {};
        }

        using TKey = std::pair<const NMetrics::IMetricRegistry*, NMetrics::TLabels>;
        static std::mutex cacheLock;
        static std::map<TKey, std::weak_ptr<TLocalBufferAgeSeries>> cache;
        std::shared_ptr<TLocalBufferAgeSeries> series;
        {
            std::lock_guard guard(cacheLock);
            std::erase_if(cache, [](const auto& entry) { return entry.second.expired(); });
            auto& slot = cache[{sharedRegistry.get(), labels}];
            series = slot.lock();
            if (!series) {
                series = std::make_shared<TLocalBufferAgeSeries>();
                series->Registry_ = std::move(sharedRegistry);
                slot = series;
            }
        }
        {
            std::lock_guard guard(series->Snapshot_->Lock);
            auto& ledgers = series->Snapshot_->Ledgers;
            std::erase_if(ledgers, [](const auto& entry) { return entry.expired(); });
            ledgers.emplace_back(ledger);
        }
        if (!series->Registering_.test_and_set()) {
            series->Registration_ = observable->ObservableGauge(
                std::string(NObs::MetricName::kTopicReaderLocalBufferMessageAgeMax),
                [weak = std::weak_ptr(series->Snapshot_)]() -> std::optional<double> {
                    const auto snapshot = weak.lock();
                    return snapshot ? snapshot->Observe() : std::nullopt;
                },
                labels, std::string(NObs::MetricDescription::kTopicReaderLocalBufferMessageAgeMax),
                std::string(NObs::MetricUnit::kSeconds));
        }
        return series;
    }

    void Detach(const std::shared_ptr<TLocalBufferLedger>& ledger) noexcept {
        std::lock_guard guard(Snapshot_->Lock);
        std::erase_if(Snapshot_->Ledgers, [&](const auto& entry) {
            const auto existing = entry.lock();
            return !existing || existing == ledger;
        });
    }

private:
    std::shared_ptr<NMetrics::IMetricRegistry> Registry_;
    std::shared_ptr<TSnapshot> Snapshot_ = std::make_shared<TSnapshot>();
    std::atomic_flag Registering_{};
    std::shared_ptr<NMetrics::IObservableGauge> Registration_;
};

TReaderBufferMetrics::TReaderBufferMetrics(std::shared_ptr<NMetrics::IMetricRegistry> registry, NMetrics::TLabels labels)
    : Registry_(std::move(registry))
    , Labels_(std::move(labels))
{
    Labels_.erase(std::string(NObs::MetricLabel::kEndpoint));
}

TReaderBufferMetrics::~TReaderBufferMetrics() {
    if (AgeSeries_) {
        AgeSeries_->Detach(Ledger_);
    }
}

void TReaderBufferMetrics::StartCreditStream(size_t generation) noexcept {
    std::lock_guard guard(CreditLock_);
    Generation_ = generation;
    Credit_ = 0;
}

void TReaderBufferMetrics::FinishCreditStream(size_t generation) noexcept {
    std::lock_guard guard(CreditLock_);
    if (Generation_ == generation) {
        Generation_.reset();
        Credit_ = 0;
    }
}

void TReaderBufferMetrics::AdjustCredit(size_t generation, std::int64_t delta) noexcept {
    std::lock_guard guard(CreditLock_);
    if (Generation_ == generation) {
        Credit_ += delta;
    }
}

void TReaderBufferMetrics::Flush(bool allowGaugeRegistryCalls) noexcept {
    if (Flushing_.test_and_set(std::memory_order_acquire)) {
        return;
    }
    if (allowGaugeRegistryCalls && !Registered_) {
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
        try {
            AgeSeries_ = TLocalBufferAgeSeries::Attach(Registry_, Labels_, Ledger_);
        } catch (...) {
        }
        Registered_ = true;
    }
    if (Registered_) {
        const auto count = Ledger_->Publish();
        std::int64_t credit;
        {
            std::lock_guard guard(CreditLock_);
            credit = Credit_;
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
    Flushing_.clear(std::memory_order_release);
}

} // namespace NYdb::NTopic
