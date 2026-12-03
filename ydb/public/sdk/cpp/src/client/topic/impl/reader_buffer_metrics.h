#pragma once

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/metrics/metrics.h>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <deque>
#include <mutex>
#include <optional>
#include <unordered_map>

namespace NYdb::inline Dev::NTopic {

class TReaderBufferMetrics {
public:
    using TClock = std::chrono::steady_clock;

    TReaderBufferMetrics(std::shared_ptr<NMetrics::IMetricRegistry> registry, NMetrics::TLabels labels);
    ~TReaderBufferMetrics();

    void Receive(std::uint64_t partition, std::uint64_t firstOffset, std::uint64_t endOffset, std::uint64_t count,
        TClock::time_point receivedAt = TClock::now()) noexcept;
    void Deliver(std::uint64_t partition, std::uint64_t offset, std::uint64_t count) noexcept;
    void RemovePartition(std::uint64_t partition) noexcept;
    void ClearPartitions() noexcept;
    void StartCreditStream(size_t generation) noexcept;
    void FinishCreditStream(size_t generation) noexcept;
    void AdjustCredit(size_t generation, std::int64_t delta) noexcept;
    void Flush(bool allowGaugeRegistryCalls) noexcept;

private:
    struct TReceipt {
        std::uint64_t FirstOffset;
        std::uint64_t EndOffset; // exclusive
        std::uint64_t Remaining;
        TClock::time_point ReceivedAt;
    };

    void RegisterGauges() noexcept;
    void Publish() noexcept;

    std::shared_ptr<NMetrics::IMetricRegistry> Registry_;
    NMetrics::TLabels Labels_;
    std::mutex Lock_;
    std::unordered_map<std::uint64_t, std::deque<TReceipt>> Pending_;
    std::int64_t Count_ = 0;
    std::optional<size_t> Generation_;
    std::int64_t Credit_ = 0;

    using TOldest = std::atomic<TClock::time_point>;
    std::shared_ptr<TOldest> Oldest_ = std::make_shared<TOldest>(TClock::time_point::max());
    std::shared_ptr<NMetrics::IGauge> CountGauge_;
    std::shared_ptr<NMetrics::IGauge> CreditGauge_;
    std::shared_ptr<NMetrics::IObservableGauge> AgeGauge_;
    std::int64_t PublishedCount_ = 0;
    std::int64_t PublishedCredit_ = 0;
    bool Registered_ = false;

    std::mutex FlushLock_;
    bool Flushing_ = false;
    bool FlushRequested_ = false;
    bool RegistrationRequested_ = false;
};

} // namespace NYdb::NTopic
