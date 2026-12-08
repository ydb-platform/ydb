#pragma once

#include "reader_metrics.h"

#include <atomic>
#include <chrono>
#include <cstdint>
#include <list>
#include <memory>
#include <mutex>
#include <optional>
#include <string_view>
#include <unordered_map>

namespace NYdb::inline Dev::NTopic {

// local_buffer.messages, local_buffer.message_age.max and credit_balance_bytes of one reader.
class TReaderBufferMetrics final : public TReaderMetrics::TNode {
public:
    using TClock = std::chrono::steady_clock;

    explicit TReaderBufferMetrics(TReaderMetrics& owner);

    // Reader threads. A response is the object that owns one partition's data of a read response;
    // its address is only an identity.
    void Receive(const void* response, std::uint64_t count, TClock::time_point receivedAt) noexcept;
    void Take(const void* response, std::uint64_t count) noexcept;
    void Release(const void* response) noexcept;
    void Clear() noexcept;
    void StartCreditStream(size_t generation) noexcept;
    void FinishCreditStream(size_t generation) noexcept;
    void AdjustCredit(size_t generation, std::int64_t delta) noexcept;

private:
    struct TReceipt {
        std::uint64_t Remaining;
        TClock::time_point ReceivedAt;
    };
    using TReceipts = std::list<TReceipt>;
    using TReceiptsByResponse = std::unordered_map<const void*, TReceipts::iterator>;

    // An up-down series, published with absolute values. Export thread only.
    struct TGauge {
        std::shared_ptr<NMetrics::IGauge> Instrument;
        std::optional<std::int64_t> Published; // nullopt: the series has no point yet
        bool Refused = false; // Gauge() returned null, so it is never asked again
    };

    void Erase(TReceiptsByResponse::iterator receipt) noexcept;
    bool Export(size_t& budget, bool final) override;
    void Release() noexcept override;
    bool PublishGauge(TGauge& gauge, std::int64_t value, std::string_view name, std::string_view description,
        std::string_view unit, size_t& budget, bool final);
    bool ExportAgeGauge(size_t& budget, bool final);

    std::mutex Lock_; // never held across a registry call or MarkDirty()
    TReceipts Receipts_; // arrival order: Receive runs under the session lock, so the front is the oldest
    TReceiptsByResponse ByResponse_;
    std::uint64_t Count_ = 0;
    std::optional<size_t> Generation_;
    std::int64_t Credit_ = 0;

    // The only state the age callback captures.
    using TOldest = std::atomic<TClock::time_point>;
    const std::shared_ptr<TOldest> Oldest_ = std::make_shared<TOldest>(TClock::time_point::max());

    // Export thread only.
    TGauge CountGauge_;
    TGauge CreditGauge_;
    std::shared_ptr<NMetrics::IObservableGauge> AgeGauge_;
};

} // namespace NYdb::NTopic
