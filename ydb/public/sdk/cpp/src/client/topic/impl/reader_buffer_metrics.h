#pragma once

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/metrics/metrics.h>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <map>
#include <mutex>
#include <optional>
#include <utility>

namespace NYdb::inline Dev::NTopic {

using TReadReceipt = std::chrono::steady_clock::time_point;

class TLocalBufferLedger;

class TLocalBufferLease {
public:
    TLocalBufferLease() = default;
    TLocalBufferLease(TLocalBufferLease&& other) noexcept;
    TLocalBufferLease& operator=(TLocalBufferLease&& other) noexcept;
    ~TLocalBufferLease();

    explicit operator bool() const noexcept { return Count_ != 0; }
    TLocalBufferLease Split(std::uint64_t count) noexcept;
    void Resize(std::uint64_t count) noexcept;

private:
    friend class TLocalBufferLedger;
    TLocalBufferLease(std::shared_ptr<TLocalBufferLedger> ledger, TReadReceipt receivedAt, std::uint64_t count) noexcept;

    std::shared_ptr<TLocalBufferLedger> Ledger_;
    TReadReceipt ReceivedAt_;
    std::uint64_t Count_ = 0;
};

class TLocalBufferLedger : public std::enable_shared_from_this<TLocalBufferLedger> {
public:
    TLocalBufferLease Acquire(std::uint64_t count, TReadReceipt receivedAt) noexcept;
    std::int64_t Publish() noexcept;
    TReadReceipt PublishedOldest() const noexcept;

private:
    friend class TLocalBufferLease;
    void Resize(TReadReceipt receivedAt, std::uint64_t from, std::uint64_t to) noexcept;

    mutable std::mutex Lock_;
    std::map<TReadReceipt, std::int64_t> Entries_;
    std::int64_t Count_ = 0;
    TReadReceipt PublishedOldest_ = TReadReceipt::max();
};

class TDirectReadBuffer {
public:
    void Put(std::uint64_t partition, std::int64_t readId, TLocalBufferLease lease) noexcept;
    TLocalBufferLease Take(std::uint64_t partition, std::int64_t readId) noexcept;

private:
    std::mutex Lock_;
    std::map<std::pair<std::uint64_t, std::int64_t>, TLocalBufferLease> Pending_;
};

class TLocalBufferAgeSeries;

class TReaderBufferMetrics {
public:
    TReaderBufferMetrics(std::shared_ptr<NMetrics::IMetricRegistry> registry, NMetrics::TLabels labels);
    ~TReaderBufferMetrics();

    const std::shared_ptr<TLocalBufferLedger>& GetLocalBufferLedger() const noexcept { return Ledger_; }
    void StartCreditStream(size_t generation) noexcept;
    void FinishCreditStream(size_t generation) noexcept;
    void AdjustCredit(size_t generation, std::int64_t delta) noexcept;
    void Flush(bool allowGaugeRegistryCalls) noexcept;

private:
    std::shared_ptr<NMetrics::IMetricRegistry> Registry_;
    NMetrics::TLabels Labels_;
    std::shared_ptr<TLocalBufferLedger> Ledger_ = std::make_shared<TLocalBufferLedger>();

    std::mutex CreditLock_;
    std::optional<size_t> Generation_;
    std::int64_t Credit_ = 0;

    std::atomic_flag Flushing_{};
    bool Registered_ = false;
    std::shared_ptr<NMetrics::IGauge> CountGauge_;
    std::shared_ptr<NMetrics::IGauge> CreditGauge_;
    std::shared_ptr<TLocalBufferAgeSeries> AgeSeries_;
    std::int64_t PublishedCount_ = 0;
    std::int64_t PublishedCredit_ = 0;
};

} // namespace NYdb::NTopic
