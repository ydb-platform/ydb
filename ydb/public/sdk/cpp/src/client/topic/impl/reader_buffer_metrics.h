#pragma once

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/metrics/metrics.h>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <unordered_map>
#include <vector>

namespace NYdb::inline Dev::NTopic {

class TLocalBufferLedger;

class TLocalBufferLease final {
public:
    TLocalBufferLease() = default;
    TLocalBufferLease(const TLocalBufferLease&) = delete;
    TLocalBufferLease& operator=(const TLocalBufferLease&) = delete;
    TLocalBufferLease(TLocalBufferLease&& other) noexcept;
    TLocalBufferLease& operator=(TLocalBufferLease&& other) noexcept;
    ~TLocalBufferLease();

    void Deliver() noexcept;
    void Discard() noexcept;
    void Reconcile(std::uint64_t logicalMessageCount) noexcept;
    void MarkUnavailable() noexcept;
    explicit operator bool() const noexcept {
        return Ledger_ && Count_;
    }

private:
    friend class TLocalBufferLedger;
    TLocalBufferLease(std::shared_ptr<TLocalBufferLedger> ledger, std::uint64_t id, std::uint64_t count) noexcept;

    std::shared_ptr<TLocalBufferLedger> Ledger_;
    std::uint64_t Id_ = 0;
    std::uint64_t Count_ = 0;
};

// A direct producer builds this before the response waits in its queue. The
// control reader later moves its exact per-source leases into the normal
// decompression ownership path without resolving metadata under a direct lock.
class TDirectReadLocalBufferData final {
public:
    std::vector<std::vector<TLocalBufferLease>> SourceLeases;
    // Calculated beside SourceLeases on the direct producer. Reusing these
    // values in the control reader avoids parsing the same Kafka blob twice.
    std::vector<std::vector<std::uint64_t>> SourceMessageCounts;
};

class TLocalBufferDelivery final {
public:
    TLocalBufferDelivery() = default;
    TLocalBufferDelivery(const TLocalBufferDelivery&) = delete;
    TLocalBufferDelivery& operator=(const TLocalBufferDelivery&) = delete;
    TLocalBufferDelivery(TLocalBufferDelivery&&) noexcept = default;
    TLocalBufferDelivery& operator=(TLocalBufferDelivery&&) noexcept = default;

    void Add(TLocalBufferLease&& lease) noexcept;
    void Add(std::vector<TLocalBufferLease>&& leases) noexcept;
    void Deliver() noexcept;

private:
    std::vector<TLocalBufferLease> Leases_;
};

class TLocalBufferLedger final: public std::enable_shared_from_this<TLocalBufferLedger> {
public:
    struct TSnapshot {
        std::uint64_t Count = 0;
        std::optional<std::chrono::steady_clock::time_point> Oldest;
        bool Available = true;
    };


    static std::chrono::steady_clock::time_point Now() noexcept;
    TLocalBufferLease Acquire(std::uint64_t count, std::chrono::steady_clock::time_point receivedAt) noexcept;
    TSnapshot Snapshot() const noexcept;
    void Reset(bool terminal) noexcept;
    void MarkUnavailable() noexcept;

private:
    friend class TLocalBufferLease;
    void Release(std::uint64_t id, std::uint64_t count) noexcept;
    void Reconcile(std::uint64_t id, std::uint64_t count) noexcept;
    void MarkUnavailable(std::uint64_t id) noexcept;

    using TEntries = std::map<std::pair<std::chrono::steady_clock::time_point, std::uint64_t>, std::uint64_t>;
    mutable std::mutex Lock_;
    // Keep the internal aggregate wider than the exported uint64 value so a
    // saturated scrape never loses the excess needed by later releases.
    unsigned __int128 Count_ = 0;
    bool Available_ = true;
    bool Terminal_ = false;
    // Never reuse an ID on reconnect: older queues can still own leases.
    std::uint64_t NextId_ = 0;
    TEntries Entries_;
    std::unordered_map<std::uint64_t, TEntries::iterator> ById_;
};


class TLocalBufferSeries;
class TCreditBalanceContributor;
class TCreditBalanceSeries;

// One contributor per named reader. Gauges with identical labels share a registration.
class TReaderBufferMetrics {
public:
    TReaderBufferMetrics(const std::shared_ptr<NMetrics::IMetricRegistry>& registry, const NMetrics::TLabels& labels);
    ~TReaderBufferMetrics();
    const std::shared_ptr<TLocalBufferLedger>& GetLocalBufferLedger() const noexcept;
    void ResetLocalBufferMetrics() noexcept;
    void MarkLocalBufferMetricsTerminal() noexcept;
    bool HasCreditBalanceBytes() const noexcept;
    void StartCreditStream(size_t generation) noexcept;
    void FinishCreditStream(size_t generation) noexcept;
    void RecordCreditSent(size_t generation, std::int64_t bytes) noexcept;
    void RecordCreditReceived(size_t generation, std::int64_t bytes) noexcept;
    void MarkCreditBalanceBytesTerminal() noexcept;

private:
    std::shared_ptr<TLocalBufferSeries> LocalBufferSeries_;
    std::shared_ptr<TLocalBufferLedger> LocalBufferLedger_;
    std::atomic<bool> LocalBufferContributorUnavailable_{false};
    std::shared_ptr<TCreditBalanceContributor> CreditBalanceContributor;
    std::shared_ptr<TCreditBalanceSeries> CreditBalanceSeries;
    std::atomic<bool> CreditBalanceContributorUnavailable_{false};
};

} // namespace NYdb::NTopic
