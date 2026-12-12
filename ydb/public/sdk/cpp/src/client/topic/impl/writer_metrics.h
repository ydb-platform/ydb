#pragma once

#include "topic_metrics_source.h"

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/topic/write_session.h>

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
    // driver is stopping.
    static std::shared_ptr<TWriterMetrics> Create(
        const std::shared_ptr<TGRpcConnectionsImpl>& connections,
        const TWriteSessionSettings& settings);

    void OnAccepted(const TWriteMessage& message) noexcept {
        Counts.Messages.Add(1);
        Counts.Bytes.Add(message.Compressed() ? message.OriginalSize : message.Data.size());
    }

    void OnWritten(std::uint64_t count) noexcept {
        Counts.Written.Add(count);
    }

private:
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
};

} // namespace NTopic
} // namespace NYdb
