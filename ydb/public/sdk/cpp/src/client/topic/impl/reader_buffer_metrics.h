#pragma once

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/metrics/metrics.h>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <deque>
#include <memory>
#include <mutex>
#include <optional>
#include <string_view>
#include <unordered_map>

namespace NYdb::inline Dev::NTopic {

class TReaderBufferMetrics {
public:
    using TClock = std::chrono::steady_clock;

    TReaderBufferMetrics(std::shared_ptr<NMetrics::IMetricRegistry> registry, NMetrics::TLabels labels);

    void Receive(std::uint64_t partition, std::uint64_t firstOffset, std::uint64_t endOffset, std::uint64_t count,
        TClock::time_point receivedAt = TClock::now()) noexcept;
    void Deliver(std::uint64_t partition, std::uint64_t offset, std::uint64_t count) noexcept;
    void RemovePartition(std::uint64_t partition) noexcept;
    void ClearPartitions() noexcept;
    void StartCreditStream(size_t generation) noexcept;
    void FinishCreditStream(size_t generation) noexcept;
    void AdjustCredit(size_t generation, std::int64_t delta) noexcept;

    // Export thread only (TReaderMetrics::Export and TReaderMetrics::Release).
    void Export() noexcept;
    void Unregister() noexcept;

private:
    struct TReceipt {
        std::uint64_t FirstOffset;
        std::uint64_t EndOffset; // exclusive
        std::uint64_t Remaining;
        TClock::time_point ReceivedAt;
    };

    void ExportCount(std::int64_t value) noexcept;
    void ExportCredit(std::int64_t value) noexcept;
    void ExportUpDownCounter(std::shared_ptr<NMetrics::IGauge>& gauge, std::int64_t value, std::int64_t& published,
        std::string_view name, std::string_view description, std::string_view unit) noexcept;

    const std::shared_ptr<NMetrics::IMetricRegistry> Registry_;
    const NMetrics::TLabels Labels_;
    std::mutex Lock_;
    std::unordered_map<std::uint64_t, std::deque<TReceipt>> Pending_;
    std::int64_t Count_ = 0;
    std::optional<size_t> Generation_;
    std::int64_t Credit_ = 0;

    using TOldest = std::atomic<TClock::time_point>;
    const std::shared_ptr<TOldest> Oldest_ = std::make_shared<TOldest>(TClock::time_point::max());

    // Export thread only.
    std::shared_ptr<NMetrics::IGauge> CountGauge_;
    std::shared_ptr<NMetrics::IGauge> CreditGauge_;
    std::shared_ptr<NMetrics::IObservableGauge> AgeGauge_;
    std::int64_t PublishedCount_ = 0;
    std::int64_t PublishedCredit_ = 0;
};

} // namespace NYdb::NTopic
