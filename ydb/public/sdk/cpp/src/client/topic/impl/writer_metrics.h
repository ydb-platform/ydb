#pragma once

#include "topic_metrics_source.h"

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/topic/write_session.h>

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <memory>
#include <mutex>
#include <string_view>
#include <unordered_map>
#include <vector>

namespace NYdb::inline Dev {

class TGRpcConnectionsImpl;

namespace NTopic {

// Holds a writer name among the live named writers of one metric registry until it is destroyed.
// Writer names and reader names are separate sets.
class TWriterNameLease {
public:
    TWriterNameLease() = default;
    ~TWriterNameLease();
    TWriterNameLease(const TWriterNameLease&) = delete;
    TWriterNameLease& operator=(const TWriterNameLease&) = delete;

    bool TryAcquire(const NMetrics::IMetricRegistry* registry, std::string_view name);

private:
    const NMetrics::IMetricRegistry* Registry = nullptr;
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

    // Session lock, CompressImpl: the block takes the admission times of its messages, oldest first.
    void OnCompressionQueued(const void* block, size_t messageCount);
    // Compression task, right before and right after the codec call.
    void OnCompressionStarted(const void* block);
    void OnCompressionFinished(const void* block);

private:
    using TClock = std::chrono::steady_clock;

    struct TCompression {
        std::vector<TClock::time_point> AcceptedAt;
        TClock::time_point StartedAt;
    };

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
        std::shared_ptr<NMetrics::IMetricRegistry> registry, NMetrics::TLabels labels);

    TCounts Counts{*this};
    TDurationHistogram ProcessingDuration;
    TDurationHistogram CompressionDuration;

    std::mutex ProcessingLock; // the processing hooks only; never held across Record()
    std::deque<TClock::time_point> Accepted; // admitted for compression, not yet in a block
    std::unordered_map<const void*, TCompression> Compressions; // CompressImpl until the codec call ends
};

} // namespace NTopic
} // namespace NYdb
