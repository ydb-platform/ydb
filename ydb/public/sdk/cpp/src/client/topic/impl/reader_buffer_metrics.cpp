#include "reader_buffer_metrics.h"

#include <ydb/public/sdk/cpp/src/client/impl/observability/constants.h>
#include <ydb/public/sdk/cpp/src/library/kafka/kafka_records.h>

#include <algorithm>
#include <iterator>
#include <string>

namespace NYdb::inline Dev::NTopic {

namespace NObs = NObservability;

TReaderBufferMetrics::TReaderBufferMetrics(TReaderMetrics& owner)
    : TNode(owner)
{
    Enlist();
}

void TReaderBufferMetrics::Receive(const void* response, std::uint64_t count, TClock::time_point receivedAt,
    std::vector<std::uint64_t> blobEnds) noexcept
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
            // Plain reads arrive in time order. Direct Read responses of different subsessions can be handed over
            // out of order, so walk back over the few newer ones.
            auto position = Receipts_.end();
            while (position != Receipts_.begin() && std::prev(position)->ReceivedAt > receivedAt) {
                --position;
            }
            try {
                receipt->second = Receipts_.insert(position, TReceipt{count, receivedAt, std::move(blobEnds), 0});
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
    auto& remaining = receipt->second->Remaining;
    const auto taken = std::min(records, remaining);
    remaining -= taken;
    Count_ -= taken;
    if (!remaining) {
        Erase(receipt); // a fully taken response leaves no key behind that a new response at its address would hit
    }
    return taken != 0;
}

std::uint64_t TReaderBufferMetrics::AnnouncedRecords(int codec, const std::string& blob) noexcept {
    if (codec != Ydb::Topic::CODEC_KAFKA_BATCH || blob.size() <= 16) {
        return 1;
    }
    if (static_cast<std::uint8_t>(blob[16]) < 2) {
        // A legacy batch (magic 0 or 1) has no record count in its header: the library walks its records.
        try {
            const auto header = NKafka::ReadKafkaBatchHeader(blob);
            return header ? static_cast<std::uint64_t>(header->RecordsCount) : 1;
        } catch (...) {
            return 1; // out of memory
        }
    }
    // A v2 batch starts with BaseOffset (8 bytes) and BatchLength (4); the 49 bytes from PartitionLeaderEpoch to
    // RecordsCount follow, with Magic at 16 and RecordsCount at 57. They are read in place, on the terms on which
    // ReadKafkaBatchHeader reads RecordsCount.
    if (blob.size() < 61) {
        return 1;
    }
    const auto int32 = [&blob](std::size_t at) {
        std::uint32_t value = 0;
        for (std::size_t i = at; i < at + 4; ++i) {
            value = value << 8 | std::uint32_t{static_cast<std::uint8_t>(blob[i])};
        }
        return static_cast<std::int32_t>(value);
    };
    const auto length = int32(8);
    const auto records = int32(57);
    return length >= 49 && static_cast<std::size_t>(length) <= blob.size() - 12 && records >= 0
        ? static_cast<std::uint64_t>(records) : 1;
}

void TReaderBufferMetrics::DropUndecoded(const void* response, int codec, const std::string& blob) noexcept {
    const auto announced = AnnouncedRecords(codec, blob);
    if (announced <= 1) {
        return; // the receipt counted this blob as at most the one message that carries the error
    }
    bool changed = false;
    {
        std::lock_guard guard(Lock_);
        if (const auto receipt = ByResponse_.find(response); receipt != ByResponse_.end()) {
            changed = TakeLocked(receipt, announced - 1);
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
        Count_ -= receipt->second->Remaining;
        Erase(receipt);
    }
    MarkDirty();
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
    // A final pass brings a published series back to zero; a series that never had a point stays absent.
    if (gauge.Refused || gauge.Published == value || (final && !gauge.Published)) {
        return true;
    }
    if (!budget) {
        return false;
    }
    --budget;
    try {
        if (!gauge.Instrument) {
            gauge.Instrument = Owner.Registry->Gauge(std::string(name), Owner.Labels, std::string(description), std::string(unit));
            if (!gauge.Instrument) {
                gauge.Refused = true; // null: the registry does not provide this gauge
                return true;
            }
        }
        gauge.Instrument->Set(static_cast<double>(value));
    } catch (...) {
        MarkDirty(); // Set is absolute, so repeating it next cycle cannot count twice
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
