#pragma once

#include "topic_metrics_source.h"

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/topic/write_session.h>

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
    // driver is stopping.
    static std::shared_ptr<TWriterMetrics> Create(
        const std::shared_ptr<TGRpcConnectionsImpl>& connections,
        const TWriteSessionSettings& settings);

    void OnAccepted(const TWriteMessage& message) noexcept {
        Counts.Messages.Add(1);
        Counts.Bytes.Add(message.Compressed() ? message.OriginalSize : message.Data.size());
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

    void OnWritten(std::uint64_t count) noexcept {
        Counts.Written.Add(count);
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

    TWriterMetrics(std::shared_ptr<NObservability::TMetricExporter> exporter,
        std::shared_ptr<NMetrics::IMetricRegistry> registry, NMetrics::TLabels labels, ECodec codec);

    TCounts Counts{*this};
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
