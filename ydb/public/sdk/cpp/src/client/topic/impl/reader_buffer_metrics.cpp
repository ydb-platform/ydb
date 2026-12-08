#include "reader_buffer_metrics.h"

#include <ydb/public/sdk/cpp/src/client/impl/observability/constants.h>
#include <ydb/public/sdk/cpp/src/library/kafka/kafka_records.h>

#include <algorithm>
#include <string>

namespace NYdb::inline Dev::NTopic {

namespace NObs = NObservability;

TReaderBufferMetrics::TReaderBufferMetrics(TReaderMetrics& owner)
    : TNode(owner)
    , SeriesClaim(owner.GetExporter().ClaimSeries(owner.Labels))
{
    Enlist();
}

TReaderBufferMetrics::~TReaderBufferMetrics() {
    Owner.GetExporter().ReleaseSeries(Owner.Labels, SeriesClaim);
}

void TReaderBufferMetrics::Receive(const void* response, std::uint64_t count, TClock::time_point receivedAt,
    std::vector<const void*> kafkaBatches) noexcept
{
    if (!count) {
        return;
    }
    {
        std::lock_guard guard(Lock_);
        try {
            const auto [receipt, inserted] = ByResponse_.try_emplace(response, Receipts_.end());
            if (!inserted) {
                return;
            }
            try {
                // Direct Read responses of different subsessions can be handed over out of their receipt order.
                receipt->second = Receipts_.emplace(receivedAt, TReceipt{count, std::move(kafkaBatches)});
            } catch (...) {
                ByResponse_.erase(receipt);
                throw;
            }
            if (receipt->second == Receipts_.begin()) {
                Oldest_->store(receivedAt);
            }
        } catch (...) {
            return; // out of memory: the response stays out of the metric
        }
        Count_ += count;
    }
    MarkDirty();
}

bool TReaderBufferMetrics::TakeLocked(TReceiptsByResponse::iterator receipt, std::uint64_t records) noexcept {
    auto& remaining = receipt->second->second.Remaining;
    const auto taken = std::min(records, remaining);
    remaining -= taken;
    Count_ -= taken;
    if (!remaining) {
        Erase(receipt); // a fully taken response leaves no key behind that a new response at its address would hit
    }
    return taken != 0;
}

void TReaderBufferMetrics::DropUndecoded(const void* response, int codec, const std::string& blob) noexcept {
    // The receipt counted the records the blob's header announced, as GetReadMessageCount does.
    std::uint64_t announced = 1;
    if (codec == Ydb::Topic::CODEC_KAFKA_BATCH) {
        try {
            if (const auto records = NKafka::ReadKafkaBatchRecordsCount(blob)) {
                announced = static_cast<std::uint64_t>(*records);
            }
        } catch (...) {
            return; // out of memory reading a legacy batch: the rest leaves with the response object
        }
    }
    if (announced == 1) {
        return;
    }
    bool changed = false;
    {
        std::lock_guard guard(Lock_);
        if (const auto receipt = ByResponse_.find(response); receipt != ByResponse_.end()) {
            if (announced) {
                changed = TakeLocked(receipt, announced - 1);
            } else {
                // The message that carries the error was not counted; its delivery takes it, not a sibling's count.
                ++receipt->second->second.Remaining;
                ++Count_;
                changed = true;
            }
        }
    }
    if (changed) {
        MarkDirty();
    }
}

void TReaderBufferMetrics::Release(const void* response) noexcept {
    {
        std::lock_guard guard(Lock_);
        const auto receipt = ByResponse_.find(response);
        if (receipt == ByResponse_.end()) {
            return;
        }
        Count_ -= receipt->second->second.Remaining;
        Erase(receipt);
    }
    MarkDirty();
}

void TReaderBufferMetrics::Erase(TReceiptsByResponse::iterator receipt) noexcept {
    const bool oldest = receipt->second == Receipts_.begin();
    Receipts_.erase(receipt->second);
    ByResponse_.erase(receipt);
    if (oldest) {
        Oldest_->store(Receipts_.empty() ? TClock::time_point::max() : Receipts_.begin()->first);
    }
}

void TReaderBufferMetrics::Clear() noexcept {
    {
        std::lock_guard guard(Lock_);
        if (!Count_) {
            return;
        }
        ByResponse_.clear();
        Receipts_.clear();
        Count_ = 0;
        Oldest_->store(TClock::time_point::max());
    }
    MarkDirty();
}

void TReaderBufferMetrics::StartCreditStream(size_t generation) noexcept {
    {
        std::lock_guard guard(Lock_);
        Generation_ = generation;
        if (!Credit_) {
            return;
        }
        Credit_ = 0;
    }
    MarkDirty();
}

void TReaderBufferMetrics::FinishCreditStream(size_t generation) noexcept {
    {
        std::lock_guard guard(Lock_);
        if (Generation_ != generation) {
            return;
        }
        Generation_.reset();
        if (!Credit_) {
            return;
        }
        Credit_ = 0;
    }
    MarkDirty();
}

void TReaderBufferMetrics::AdjustCredit(size_t generation, std::int64_t delta) noexcept {
    {
        std::lock_guard guard(Lock_);
        if (Generation_ != generation || !delta) {
            return;
        }
        Credit_ += delta;
    }
    MarkDirty();
}

bool TReaderBufferMetrics::Export(size_t& budget, bool final) {
    std::int64_t count = 0;
    std::int64_t credit = 0;
    if (!final) { // a released reader contributes zero
        std::lock_guard guard(Lock_);
        count = static_cast<std::int64_t>(Count_);
        credit = Credit_;
    }
    bool done = PublishGauge(CountGauge_, count, NObs::MetricName::kTopicReaderLocalBufferMessages,
        NObs::MetricDescription::kTopicReaderLocalBufferMessages, NObs::MetricUnit::kMessage, budget, final);
    done = PublishGauge(CreditGauge_, credit, NObs::MetricName::kTopicReaderCreditBalanceBytes,
        NObs::MetricDescription::kTopicReaderCreditBalanceBytes, NObs::MetricUnit::kBytes, budget, final) && done;
    return ExportAgeGauge(budget, final) && done;
}

bool TReaderBufferMetrics::PublishGauge(TGauge& gauge, std::int64_t value, std::string_view name,
    std::string_view description, std::string_view unit, size_t& budget, bool final)
{
    // A final pass brings a series back to zero; one that was never sent stays absent. Once a successor with the
    // same labels exists, it publishes these series, and what is left here would only write over its values.
    if (gauge.Refused || gauge.Published == value || (final && !gauge.Sent)
        || !Owner.GetExporter().OwnsSeries(Owner.Labels, SeriesClaim))
    {
        return true;
    }
    if (!gauge.Instrument) {
        if (!budget) {
            return false;
        }
        --budget;
        try {
            gauge.Instrument = Owner.Registry->Gauge(std::string(name), Owner.Labels, std::string(description), std::string(unit));
        } catch (...) {
            MarkDirty(); // retried next cycle
            return false;
        }
        if (!gauge.Instrument) {
            gauge.Refused = true; // null: the registry does not provide this gauge
            return true;
        }
    }
    if (!budget) {
        return false;
    }
    --budget;
    // A Set that throws may have written: until one returns, the next pass sends the current value again.
    gauge.Sent = true;
    gauge.Published.reset();
    try {
        gauge.Instrument->Set(static_cast<double>(value));
    } catch (...) {
        MarkDirty(); // Set is absolute, so sending it again cannot count twice
        return false;
    }
    gauge.Published = value;
    return true;
}

bool TReaderBufferMetrics::ExportAgeGauge(size_t& budget, bool final) {
    if (final || AgeGauge_ || !Owner.GaugeRegistry || Owner.GaugesRefused) {
        return true;
    }
    if (!budget) {
        return false;
    }
    --budget;
    try {
        AgeGauge_ = Owner.GaugeRegistry->ObservableGauge(std::string(NObs::MetricName::kTopicReaderLocalBufferMessageAgeMax),
            [oldest = Oldest_]() -> std::optional<double> {
                const auto receivedAt = oldest->load();
                return receivedAt == TClock::time_point::max() ? 0.0
                    : std::chrono::duration<double>(TClock::now() - receivedAt).count();
            }, Owner.Labels, std::string(NObs::MetricDescription::kTopicReaderLocalBufferMessageAgeMax),
            std::string(NObs::MetricUnit::kSeconds));
    } catch (...) {
        MarkDirty(); // retried next cycle
        return false;
    }
    Owner.GaugesRefused = !AgeGauge_;
    return true;
}

void TReaderBufferMetrics::Release() noexcept {
    CountGauge_.Instrument.reset();
    CreditGauge_.Instrument.reset();
    AgeGauge_.reset();
}

} // namespace NYdb::NTopic
