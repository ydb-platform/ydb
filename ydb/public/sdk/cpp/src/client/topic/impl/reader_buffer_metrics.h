#pragma once

#include "reader_metrics.h"

#include <ydb/public/api/protos/ydb_topic.pb.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <unordered_map>
#include <variant>
#include <vector>

namespace NYdb::inline Dev::NTopic {

// local_buffer.messages, local_buffer.message_age.max and credit_balance_bytes of one reader.
class TReaderBufferMetrics final : public TReaderMetrics::TNode {
public:
    using TClock = std::chrono::steady_clock;

    explicit TReaderBufferMetrics(TReaderMetrics& owner);
    ~TReaderBufferMetrics() override;

    // Reader threads, under the session lock, before the decompression of `info` (a TDataDecompressionInfo<false>)
    // is planned. `receivedAt` is the receipt time of the whole response.
    template <class TInfo>
    void Receive(const TInfo& info, TClock::time_point receivedAt) noexcept;
    // `response` identifies one partition's data of a response by its address. `kafkaBatches` identifies the Kafka
    // batches of data delivered compressed by the addresses of their message meta, sorted.
    void Receive(const void* response, std::uint64_t count, TClock::time_point receivedAt,
        std::vector<const void*> kafkaBatches = {}) noexcept;
    // Once per handled event or GetEvent(s) call; under at most the partition lock (inline handlers executor).
    // `forEachEvent(release)` calls `release` with each data event that took the accumulator's messages.
    template <class TAccumulator, class TForEachEvent>
    void ReleaseDelivered(const TAccumulator& accumulator, const TForEachEvent& forEachEvent) noexcept;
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
        std::vector<const void*> KafkaBatches;
    };
    using TReceipts = std::multimap<TClock::time_point, TReceipt>; // by receipt time, so the first is the oldest
    using TReceiptsByResponse = std::unordered_map<const void*, TReceipts::iterator>;

    // An up-down series, published with absolute values. Export thread only.
    struct TGauge {
        std::shared_ptr<NMetrics::IGauge> Instrument;
        std::optional<std::int64_t> Published; // nullopt: no value is known to be in the registry
        bool Sent = false; // a Set was called, so the series may have a point
        bool Refused = false; // Gauge() returned null, so it is never asked again
    };

    bool TakeLocked(TReceiptsByResponse::iterator receipt, std::uint64_t records) noexcept;
    void Erase(TReceiptsByResponse::iterator receipt) noexcept;
    bool Export(size_t& budget, bool final) override;
    void Release() noexcept override;
    bool PublishGauge(TGauge& gauge, std::int64_t value, std::string_view name, std::string_view description,
        std::string_view unit, size_t& budget, bool final);
    bool ExportAgeGauge(size_t& budget, bool final);

    const std::uint64_t SeriesClaim;

    std::mutex Lock_; // never held across a registry call or MarkDirty()
    TReceipts Receipts_;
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
    std::vector<const void*> kafkaBatches;
    if (!info.GetDoDecompress()) {
        // Each blob has a message meta object of its own, which its delivered message keeps.
        const auto& batches = info.GetServerMessage().batches();
        try {
            for (int batch = 0; batch < batches.size(); ++batch) {
                if (batches[batch].codec() == Ydb::Topic::CODEC_KAFKA_BATCH) {
                    for (int message = 0; message < batches[batch].message_data_size(); ++message) {
                        kafkaBatches.push_back(info.GetMessageMeta(
                            static_cast<std::size_t>(batch), static_cast<std::size_t>(message)).Get());
                    }
                }
            }
        } catch (...) {
            return; // out of memory: this response stays out of the metric
        }
        std::sort(kafkaBatches.begin(), kafkaBatches.end(), std::less<>());
    }
    Receive(&info, static_cast<std::uint64_t>(info.GetMessagesInflight()), receivedAt, std::move(kafkaBatches));
}

template <class TAccumulator, class TForEachEvent>
void TReaderBufferMetrics::ReleaseDelivered(const TAccumulator& accumulator, const TForEachEvent& forEachEvent) noexcept {
    bool changed = false;
    {
        std::lock_guard guard(Lock_);
        for (const auto& [response, counter] : accumulator.GetCounters()) {
            const auto receipt = ByResponse_.find(response.get());
            if (receipt == ByResponse_.end()) {
                continue; // cleared by an abort, or never counted
            }
            // MessagesCount counts a Kafka batch delivered compressed as one message. Each batch this delivery took
            // weighs its own logical count, whatever the order in which deliveries of one response are released.
            std::uint64_t records = counter.MessagesCount;
            if (const auto& batches = receipt->second->second.KafkaBatches; !batches.empty()) {
                forEachEvent([&](const TReadSessionEvent::TDataReceivedEvent& event) {
                    if (!event.HasCompressedMessages()) {
                        return;
                    }
                    for (const auto& message : event.GetCompressedMessages()) {
                        const void* const meta = message.GetMessageMeta().Get();
                        if (std::binary_search(batches.begin(), batches.end(), meta, std::less<>())) {
                            records = records + message.GetLogicalMessageCount() - 1;
                        }
                    }
                });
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

template <class TStreamPtr, class TAccumulator, class TForEachEvent>
void ReleaseLocalBufferOf(const TStreamPtr& stream, const TAccumulator& accumulator,
    const TForEachEvent& forEachEvent) noexcept
{
    if (stream && !accumulator.GetCounters().empty()) {
        if (const auto& topic = stream->GetMetricsTopic()) {
            topic->GetBufferMetrics().ReleaseDelivered(accumulator, forEachEvent);
        }
    }
}

// Handler thread, as the handler starts: the event is delivered, and the responses it took leave the buffer.
// TStream is TPartitionStreamImpl<false>, named by the caller because this header cannot name it, and
// CountDeliveredMessages (read_session_impl.ipp) is found by argument-dependent lookup where this is instantiated.
template <class TStream, class TEvent, class TAccumulator>
void OnHandlerStart(const TEvent& event, const TAccumulator& accumulator) noexcept {
    CountDeliveredMessages(event);
    ReleaseLocalBufferOf(&static_cast<const TStream&>(*event.GetPartitionSession()), accumulator,
        [&event](const auto& release) { release(event); });
}

template <class TEventInfo, class TRelease>
void ReleaseDataEvent(const TEventInfo& info, const TRelease& release) {
    if (const auto* data = info.Event ? std::get_if<TReadSessionEvent::TDataReceivedEvent>(&*info.Event) : nullptr) {
        release(*data);
    }
}

// GetEvent and GetEvents, after the events queue lock is released. Every partition stream of one events queue
// belongs to the same session, so the first event that has one leads to the reader state.
template <class TEventInfo, class TAccumulator>
void ReleaseLocalBuffer(const std::optional<TEventInfo>& info, const TAccumulator& accumulator) noexcept {
    if (info) {
        ReleaseLocalBufferOf(info->PartitionStream, accumulator,
            [&info](const auto& release) { ReleaseDataEvent(*info, release); });
    }
}

template <class TEventInfo, class TAccumulator>
void ReleaseLocalBuffer(const std::vector<TEventInfo>& infos, const TAccumulator& accumulator) noexcept {
    // Only the session-closed event, which is always last, has no partition stream.
    if (!infos.empty()) {
        ReleaseLocalBufferOf(infos.front().PartitionStream, accumulator, [&infos](const auto& release) {
            for (const auto& info : infos) {
                ReleaseDataEvent(info, release);
            }
        });
    }
}

} // namespace NYdb::NTopic
