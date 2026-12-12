#pragma once

#include "topic_metrics_source.h"

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/topic/write_session.h>

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <string_view>

namespace NYdb::inline Dev {

class TGRpcConnectionsImpl;

namespace NTopic {

// Holds a writer name among the named writers of one metric registry that are not closed, until Release()
// or destruction. Writer names and reader names are separate sets.
class TWriterNameLease {
public:
    TWriterNameLease() = default;
    ~TWriterNameLease();
    TWriterNameLease(const TWriterNameLease&) = delete;
    TWriterNameLease& operator=(const TWriterNameLease&) = delete;

    bool TryAcquire(const NMetrics::IMetricRegistry* registry, std::string_view name);
    // Any thread, any lock; idempotent: the writer is closed, so its name is free again.
    void Release() noexcept;

private:
    const NMetrics::IMetricRegistry* Registry = nullptr; // under the lock of the name sets
    std::string_view Name;
};

// Topic writer metrics of the SDK metrics contract for one write session or producer whose settings
// passed validation and whose name is leased. Writer threads only add to the counters; the driver's
// export thread publishes them.
class TWriterMetrics final : public TTopicMetricsSource {
public:
    // Returns nullptr unless the writer has a name and the driver has a metric registry, and when the
    // driver is stopping. `bufferLimit` is the budget the writer admits messages against.
    static std::shared_ptr<TWriterMetrics> Create(
        const std::shared_ptr<TGRpcConnectionsImpl>& connections,
        const TWriteSessionSettings& settings,
        std::uint64_t bufferLimit);

    void OnAccepted(const TWriteMessage& message) noexcept {
        Counts.Messages.Add(1);
        Counts.Bytes.Add(message.Compressed() ? message.OriginalSize : message.Data.size());
        if (BufferWaited.load() != TClock::duration{}) { // a direct writer's completed wait belongs to the write it admits
            BufferWait.Record(std::chrono::duration<double>(BufferWaited.exchange({})).count());
        }
    }

    void OnWritten(std::uint64_t count) noexcept {
        Counts.Written.Add(count);
    }

    // Any thread, any lock: the writer's buffer budget changed by `delta` bytes.
    void AddBufferUsed(std::int64_t delta) noexcept {
        Buffer.Used.fetch_add(delta);
        Buffer.MarkDirty();
    }

    // Any thread, any lock; idempotent: the writer is closed, so it leaves both buffer gauges.
    void OnBufferClosed() noexcept {
        Buffer.Closed.store(true);
        Buffer.MarkDirty();
    }

    // Direct writer, under the session lock: a continuation token is withheld (budget exceeded or session
    // aborting). `tokenIssued`: the application still holds the previous token, so nothing waits.
    void OnBufferFull(bool tokenIssued) noexcept {
        if (!tokenIssued && BufferWaitStart.load() == TClock::time_point{}) {
            BufferWaitStart.store(TClock::now());
        }
    }

    // Direct writer, under the session lock: a continuation token is issued; the withheld interval is recorded
    // with the next admitted write.
    void OnBufferSpace() noexcept {
        if (const auto start = BufferWaitStart.exchange({}); start != TClock::time_point{}) {
            BufferWaited.store(TClock::now() - start);
        }
    }

    // Producer, after each attempt of a blocking Write: `waited` is the sum of its backoff sleeps so far, recorded
    // when the attempt admitted the write after at least one sleep.
    void OnBufferWaited(bool admitted, TDuration waited) noexcept {
        if (admitted && waited != TDuration::Zero()) {
            BufferWait.Record(waited.SecondsFloat());
        }
    }

private:
    using TClock = std::chrono::steady_clock;

    class TCounts final : public TNode {
    public:
        explicit TCounts(TWriterMetrics& owner) noexcept
            : TNode(owner)
        {
            Enlist();
        }

        TCounter Messages{*this};
        TCounter Bytes{*this};
        TCounter Written{*this};

    private:
        bool Export(size_t& budget, bool final) override;
        void Release() noexcept override;
    };

    // buffer.used.bytes gets the writer's budget in use as deltas, taken back when the writer closes;
    // buffer.limit.bytes is an observable gauge of the writer's constant limit.
    class TBuffer final : public TNode {
    public:
        TBuffer(TWriterMetrics& owner, std::uint64_t limit) noexcept
            : TNode(owner)
            , Limit(static_cast<double>(limit))
        {
            Enlist();
        }

        std::atomic<std::int64_t> Used = 0;
        std::atomic<bool> Closed = false;

    private:
        bool Export(size_t& budget, bool final) override;
        void Release() noexcept override;
        bool ExportUsed(double value, bool open, size_t& budget, bool final);

        const double Limit;

        // Export thread only.
        std::shared_ptr<NMetrics::IGauge> UsedGauge;
        double UsedPublished = 0; // what this writer added to the used series
        bool UsedRefused = false; // Gauge() returned null, so it is never asked again
        std::shared_ptr<NMetrics::IObservableGauge> LimitGauge;
    };

    TWriterMetrics(std::shared_ptr<NObservability::TMetricExporter> exporter,
        std::shared_ptr<NMetrics::IMetricRegistry> registry, NMetrics::TLabels labels, std::uint64_t bufferLimit);

    TCounts Counts{*this};
    TBuffer Buffer;
    TDurationHistogram BufferWait;

    std::atomic<TClock::time_point> BufferWaitStart{}; // direct writer: the first withheld token of the current wait
    std::atomic<TClock::duration> BufferWaited{}; // direct writer: a completed wait not admitted yet
};

} // namespace NTopic
} // namespace NYdb
