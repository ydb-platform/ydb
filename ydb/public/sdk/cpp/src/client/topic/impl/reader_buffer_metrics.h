#pragma once

#include "reader_metrics.h"

#include <ydb/public/api/protos/ydb_topic.pb.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <list>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

namespace NYdb::inline Dev::NTopic {

// local_buffer.messages, local_buffer.message_age.max and credit_balance_bytes of one reader.
class TReaderBufferMetrics final : public TReaderMetrics::TNode {
public:
    using TClock = std::chrono::steady_clock;

    explicit TReaderBufferMetrics(TReaderMetrics& owner);

    // Reader threads, under the session lock, before the decompression of `info` (a TDataDecompressionInfo<false>)
    // is planned. `receivedAt` is the receipt time of the whole response.
    template <class TInfo>
    void Receive(const TInfo& info, TClock::time_point receivedAt) noexcept;
    // `response` identifies one partition's data of a response by its address. `blobEnds[i]` is the number of
    // logical messages in its first i blobs; it is set only for data delivered compressed that holds Kafka batches.
    void Receive(const void* response, std::uint64_t count, TClock::time_point receivedAt,
        std::vector<std::uint64_t> blobEnds = {}) noexcept;
    // Once per handled event or GetEvent(s) call, outside every SDK lock.
    template <class TAccumulator>
    void ReleaseDelivered(const TAccumulator& accumulator) noexcept;
    // Decompression thread: a blob of `codec` failed to decompress and is delivered as one message.
    void DropUndecoded(const void* response, int codec, const std::string& blob) noexcept;
    // Any thread: the response object is destroyed.
    void Release(const void* response) noexcept;
    void Clear() noexcept;
    void StartCreditStream(size_t generation) noexcept;
    void FinishCreditStream(size_t generation) noexcept;
    void AdjustCredit(size_t generation, std::int64_t delta) noexcept;

private:
    struct TReceipt {
        std::uint64_t Remaining;
        TClock::time_point ReceivedAt;
        std::vector<std::uint64_t> BlobEnds;
        std::size_t BlobsTaken = 0;
    };
    using TReceipts = std::list<TReceipt>;
    using TReceiptsByResponse = std::unordered_map<const void*, TReceipts::iterator>;

    // An up-down series, published with absolute values. Export thread only.
    struct TGauge {
        std::shared_ptr<NMetrics::IGauge> Instrument;
        std::optional<std::int64_t> Published; // nullopt: the series has no point yet
        bool Refused = false; // Gauge() returned null, so it is never asked again
    };

    // The records the receipt counted for one blob, as GetReadMessageCount does, but without the copy of the blob
    // that NKafka::ReadKafkaBatchHeader makes. A legacy Kafka batch (magic 0 or 1) counts as 1 here.
    static std::uint64_t AnnouncedRecords(int codec, const std::string& blob) noexcept;
    bool TakeLocked(TReceiptsByResponse::iterator receipt, std::uint64_t records) noexcept;
    void Erase(TReceiptsByResponse::iterator receipt) noexcept;
    bool Export(size_t& budget, bool final) override;
    void Release() noexcept override;
    bool PublishGauge(TGauge& gauge, std::int64_t value, std::string_view name, std::string_view description,
        std::string_view unit, size_t& budget, bool final);
    bool ExportAgeGauge(size_t& budget, bool final);

    std::mutex Lock_; // never held across a registry call or MarkDirty()
    TReceipts Receipts_; // ordered by receipt time, so the front is the oldest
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

template <class TInfo>
void TReaderBufferMetrics::Receive(const TInfo& info, TClock::time_point receivedAt) noexcept {
    std::vector<std::uint64_t> blobEnds;
    if (!info.GetDoDecompress()) {
        const auto& batches = info.GetServerMessage().batches();
        const bool kafka = std::any_of(batches.begin(), batches.end(), [](const auto& batch) {
            return batch.codec() == Ydb::Topic::CODEC_KAFKA_BATCH;
        });
        if (kafka) {
            try {
                blobEnds.push_back(0);
                for (const auto& batch : batches) {
                    for (const auto& message : batch.message_data()) {
                        blobEnds.push_back(blobEnds.back() + AnnouncedRecords(batch.codec(), message.data()));
                    }
                }
            } catch (...) {
                return; // out of memory: this response stays out of the metric
            }
        }
    }
    Receive(&info, static_cast<std::uint64_t>(info.GetMessagesInflight()), receivedAt, std::move(blobEnds));
}

template <class TAccumulator>
void TReaderBufferMetrics::ReleaseDelivered(const TAccumulator& accumulator) noexcept {
    bool changed = false;
    {
        std::lock_guard guard(Lock_);
        for (const auto& [response, counter] : accumulator.GetCounters()) {
            const auto receipt = ByResponse_.find(response.get());
            if (receipt == ByResponse_.end()) {
                continue; // cleared by an abort, or never counted
            }
            auto& entry = *receipt->second;
            std::uint64_t records = counter.MessagesCount;
            if (!entry.BlobEnds.empty()) { // delivered compressed: MessagesCount counts blobs
                const auto blobs = std::min<std::size_t>(entry.BlobsTaken + counter.MessagesCount, entry.BlobEnds.size() - 1);
                records = entry.BlobEnds[blobs] - entry.BlobEnds[entry.BlobsTaken];
                entry.BlobsTaken = blobs;
            }
            changed = TakeLocked(receipt, records) || changed;
        }
    }
    if (changed) {
        MarkDirty();
    }
}

// Delivery points of the read session (read_session_impl.ipp): the responses an event took leave the buffer of
// its reader once per delivered event.

template <class TStreamPtr, class TAccumulator>
void ReleaseLocalBufferOf(const TStreamPtr& stream, const TAccumulator& accumulator) noexcept {
    if (stream && !accumulator.GetCounters().empty()) {
        if (const auto& topic = stream->GetMetricsTopic()) {
            topic->GetBufferMetrics().ReleaseDelivered(accumulator);
        }
    }
}

// Handler thread, as the data handler starts. TStream is TPartitionStreamImpl<false>, named by the caller because
// this header cannot name it.
template <class TStream, class TEvent, class TAccumulator>
void ReleaseLocalBuffer(const TEvent& event, const TAccumulator& accumulator) noexcept {
    if (const auto& topic = static_cast<const TStream&>(*event.GetPartitionSession()).GetMetricsTopic()) {
        topic->GetBufferMetrics().ReleaseDelivered(accumulator);
    }
}

// GetEvent and GetEvents, after the events queue lock is released. Every partition stream of one events queue
// belongs to the same session, so the first event that has one leads to the reader state.
template <class TEventInfo, class TAccumulator>
void ReleaseLocalBuffer(const std::optional<TEventInfo>& info, const TAccumulator& accumulator) noexcept {
    if (info) {
        ReleaseLocalBufferOf(info->PartitionStream, accumulator);
    }
}

template <class TEventInfo, class TAccumulator>
void ReleaseLocalBuffer(const std::vector<TEventInfo>& infos, const TAccumulator& accumulator) noexcept {
    // Only the session-closed event, which is always last, has no partition stream.
    if (!infos.empty()) {
        ReleaseLocalBufferOf(infos.front().PartitionStream, accumulator);
    }
}

} // namespace NYdb::NTopic
