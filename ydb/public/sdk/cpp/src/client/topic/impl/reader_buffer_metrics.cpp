#include "reader_buffer_metrics.h"

#include <ydb/public/sdk/cpp/src/client/impl/observability/constants.h>
#include <ydb/public/sdk/cpp/src/library/kafka/kafka_records.h>

#include <algorithm>
#include <string>
#include <utility>

namespace NYdb::inline Dev::NTopic {

namespace NObs = NObservability;

TReaderBufferMetrics::TReaderBufferMetrics(TReaderMetrics& owner)
    : TNode(owner)
    , SeriesGeneration(owner.GetExporter().NewGeneration())
{
    Enlist();
}

TReaderBufferMetrics::~TReaderBufferMetrics() {
    // A series this reader never sent was never claimed by it.
    if (CountGauge_.Sent) {
        Owner.GetExporter().ReleaseSeries(NObs::MetricName::kTopicReaderLocalBufferMessages, Owner.Labels, SeriesGeneration);
    }
    if (CreditGauge_.Sent) {
        Owner.GetExporter().ReleaseSeries(NObs::MetricName::kTopicReaderCreditBalanceBytes, Owner.Labels, SeriesGeneration);
    }
}

void TReaderBufferMetrics::Receive(const void* response, std::uint64_t count, TClock::time_point receivedAt,
    std::vector<const void*> kafkaBatches) noexcept
{
    {
        std::lock_guard guard(Lock_);
        try {
            const auto [receipt, inserted] = Receipts_.try_emplace(response,
                TReceipt{receivedAt, count, std::move(kafkaBatches), {}});
            if (!inserted) {
                return;
            }
            try {
                for (const void* meta : receipt->second.KafkaBatches) {
                    KafkaBatches_.emplace(meta, &receipt->second);
                }
                if (count) {
                    // Direct Read responses of different subsessions can be handed over out of their receipt order.
                    receipt->second.Age = Ages_.insert(receivedAt);
                }
            } catch (...) {
                EraseLocked(receipt);
                throw;
            }
        } catch (...) {
            return; // out of memory: the response stays out of the metric
        }
        Count_ += count;
        StoreOldestLocked();
    }
    MarkDirty();
}

bool TReaderBufferMetrics::TakeLocked(TReceipt& receipt, std::uint64_t records) noexcept {
    const auto taken = std::min(records, receipt.Remaining);
    receipt.Remaining -= taken;
    Count_ -= taken;
    if (taken && !receipt.Remaining) {
        Ages_.erase(receipt.Age);
        StoreOldestLocked();
    }
    return taken != 0;
}

void TReaderBufferMetrics::DropUndecoded(const void* response, int codec, const std::string& blob) noexcept {
    // The receipt counted the records the blob's header announced, as GetReadMessageCount does.
    std::uint64_t announced = 1;
    if (codec == Ydb::Topic::CODEC_KAFKA_BATCH) {
        try {
            if (const auto header = NKafka::ReadKafkaBatchHeader(blob)) {
                announced = static_cast<std::uint64_t>(header->RecordsCount);
            }
        } catch (...) {
            return; // out of memory: the rest leaves with the response object
        }
    }
    if (announced == 1) {
        return;
    }
    bool changed = false;
    {
        std::lock_guard guard(Lock_);
        if (const auto found = Receipts_.find(response); found != Receipts_.end()) {
            auto& receipt = found->second;
            if (announced) {
                changed = TakeLocked(receipt, announced - 1);
            } else {
                // The message that carries the error was not counted; its delivery takes it, not a sibling's count.
                if (!receipt.Remaining) {
                    try {
                        receipt.Age = Ages_.insert(receipt.ReceivedAt);
                    } catch (...) {
                        return; // out of memory: the message stays out of the metric
                    }
                    StoreOldestLocked();
                }
                ++receipt.Remaining;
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
    bool changed = false;
    {
        std::lock_guard guard(Lock_);
        const auto receipt = Receipts_.find(response);
        if (receipt == Receipts_.end()) {
            return;
        }
        changed = TakeLocked(receipt->second, receipt->second.Remaining);
        EraseLocked(receipt);
    }
    if (changed) {
        MarkDirty();
    }
}

void TReaderBufferMetrics::EraseLocked(TReceipts::iterator receipt) noexcept {
    for (const void* meta : receipt->second.KafkaBatches) {
        KafkaBatches_.erase(meta);
    }
    Receipts_.erase(receipt);
}

void TReaderBufferMetrics::StoreOldestLocked() noexcept {
    Oldest_->store(Ages_.empty() ? TClock::time_point::max() : *Ages_.begin());
}

void TReaderBufferMetrics::Clear() noexcept {
    {
        std::lock_guard guard(Lock_);
        Receipts_.clear();
        Ages_.clear();
        KafkaBatches_.clear();
        Oldest_->store(TClock::time_point::max());
        if (!std::exchange(Count_, 0)) {
            return;
        }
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
    // A final pass brings a series back to zero; one that was never sent stays absent.
    if (gauge.Refused || gauge.Published == value || (final && !gauge.Sent)) {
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
            gauge.Refused = true;
            return true;
        }
    }
    if (!budget) {
        return false;
    }
    // While a reader created later with the same labels lives and has written this series, what is left here would only
    // write over its values. Claimed by a write, not before: a successor that never writes it leaves it to this zero.
    // Once that successor is destroyed this reader may write again; its session was closed, which cleared its buffer
    // and credit, so it writes a zero.
    if (!Owner.GetExporter().ClaimSeries(name, Owner.Labels, SeriesGeneration)) {
        return true;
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
