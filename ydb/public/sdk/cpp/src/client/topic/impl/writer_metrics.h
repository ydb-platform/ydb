#pragma once

#include "topic_metrics_source.h"

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/topic/write_session.h>

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <memory>
#include <mutex>
#include <optional>
#include <string_view>
#include <vector>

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
        Delivery.Accept();
    }

    // Session lock, right after CurrentBatch.Add: the admission, and for a message the SDK will compress,
    // its admission time. `codec` is the session's codec.
    void OnAccepted(const TWriteMessage& message, ECodec codec) {
        OnAccepted(message);
        if (!message.Compressed() && codec != ECodec::RAW) {
            std::lock_guard guard(ProcessingLock);
            Accepted.push_back(TClock::now());
        }
    }

    // Direct writer, session lock: the `count` oldest unfinished messages are acknowledged.
    void OnWritten(std::uint64_t count) noexcept {
        Delivery.Complete(count);
        Counts.Written.Add(count);
    }

    // Direct writer, session lock, after a send pass: the `inFlight` oldest unfinished messages were sent.
    void OnSent(size_t inFlight) noexcept {
        Delivery.Sent(inFlight);
    }

    // Producer, main worker: an in-flight record goes to a partition session. `firstHandOffAt` is the record's
    // field; only the first hand-off sets it, so a resend keeps it.
    void OnHandOff(std::chrono::steady_clock::time_point& firstHandOffAt) noexcept {
        if (firstHandOffAt == TClock::time_point{}) {
            firstHandOffAt = TClock::now();
        }
    }

    // Producer, main worker: the head in-flight record completes; `firstHandOffAt` is {} if it was never handed off.
    void OnCompleted(std::chrono::steady_clock::time_point firstHandOffAt) noexcept {
        Delivery.Complete(firstHandOffAt);
        Counts.Written.Add(1);
    }

    // Any thread, any lock: the writer's buffer budget changed by `delta` bytes.
    void AddBufferUsed(std::int64_t delta) noexcept {
        Buffer.Used.fetch_add(delta);
        Buffer.MarkDirty();
    }

    // Any thread, any lock; idempotent: the writer is closed, so it leaves both buffer gauges and the age
    // gauge, and its unfinished messages get no acknowledgement sample.
    void OnClosed() noexcept {
        Buffer.Closed.store(true);
        Buffer.MarkDirty();
        Delivery.Close();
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

    // The timing of one compression task, shared by the copies of the task. When the last copy goes away
    // while a codec call that started has not finished, the call threw: the call and the block's messages
    // are recorded with outcome=error.
    class TCompressionTiming {
    public:
        TCompressionTiming(std::shared_ptr<TWriterMetrics> metrics,
            std::vector<std::chrono::steady_clock::time_point> acceptedAt) noexcept;
        TCompressionTiming(const TCompressionTiming&) = delete;
        TCompressionTiming& operator=(const TCompressionTiming&) = delete;
        ~TCompressionTiming();

        // Compression task, right before and right after the codec call.
        void OnStarted() noexcept;
        void OnFinished() noexcept;
        // Compression task, right after the session took the compressed block: it is ready to send.
        void OnReady();

    private:
        std::vector<double> SinceAccepted(std::chrono::steady_clock::time_point at) const;

        const std::shared_ptr<TWriterMetrics> Metrics;
        const std::vector<std::chrono::steady_clock::time_point> AcceptedAt; // oldest first
        std::optional<std::chrono::steady_clock::time_point> StartedAt; // while the codec call runs
    };

    // Session lock, CompressImpl: the timing of a block of `messageCount` messages, which takes their
    // admission times. Null without metrics.
    static std::shared_ptr<TCompressionTiming> TimeCompression(const std::shared_ptr<TWriterMetrics>& metrics,
        size_t messageCount);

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

    // sending.oldest_age is the age of the oldest admitted message that is not finished, 0 when there is none,
    // from the writer's creation on. message.ack.duration runs, for a write session, from the first send pass of a
    // message to its acknowledgement and, for a producer, from the record's first hand-off to a partition session to
    // its completion in write order. A message that the closed writer abandons gives no sample.
    // A producer's completions release admissions in admission order, so the age is understated for as long as a
    // partition-addressed write overtakes a keyed write that still waits for the main worker.
    class TDelivery final : public TNode {
    public:
        TDelivery(TWriterMetrics& owner, TDurationHistogram& ackDuration) noexcept
            : TNode(owner)
            , AckDuration(ackDuration)
        {
            Enlist();
        }

        void Accept() noexcept;
        void Sent(size_t inFlight) noexcept;
        void Complete(std::uint64_t count) noexcept;
        void Complete(TClock::time_point firstHandOffAt) noexcept;
        void Close() noexcept;

    private:
        struct TUnfinished {
            TClock::time_point AcceptedAt;
            TClock::time_point FirstSentAt; // direct writer; {} until the first send
        };

        // The only state the age callback captures.
        struct TAge {
            std::atomic<TClock::time_point> Oldest{TClock::time_point::max()}; // max: nothing unfinished
            std::atomic<bool> Closed = false;
        };

        bool Export(size_t& budget, bool final) override;
        void Release() noexcept override;
        void PublishLocked() noexcept;

        TDurationHistogram& AckDuration;
        std::mutex Lock; // hooks only: never taken by a pass or a collection
        std::deque<TUnfinished> Unfinished; // admission order
        size_t Stamped = 0; // direct writer: Unfinished[0, Stamped) have a FirstSentAt
        const std::shared_ptr<TAge> Age = std::make_shared<TAge>();
        std::shared_ptr<NMetrics::IObservableGauge> AgeGauge; // export thread only
    };

    TWriterMetrics(std::shared_ptr<NObservability::TMetricExporter> exporter,
        std::shared_ptr<NMetrics::IMetricRegistry> registry, NMetrics::TLabels labels, std::uint64_t bufferLimit,
        ECodec codec);

    TCounts Counts{*this};
    TBuffer Buffer;
    TDurationHistogram BufferWait;
    TDurationHistogram AckDuration;
    TDelivery Delivery{*this, AckDuration}; // after AckDuration, which it refers to

    std::atomic<TClock::time_point> BufferWaitStart{}; // direct writer: the first withheld token of the current wait
    std::atomic<TClock::duration> BufferWaited{}; // direct writer: a completed wait not admitted yet

    // A series is registered at its first sample.
    TDurationHistogram ProcessingOk;
    TDurationHistogram ProcessingError;
    TDurationHistogram CompressionOk;
    TDurationHistogram CompressionError;

    std::mutex ProcessingLock; // OnAccepted and TimeCompression only
    std::deque<TClock::time_point> Accepted; // admitted for compression, not yet in a block
};

} // namespace NTopic
} // namespace NYdb
