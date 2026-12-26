#pragma once

#include "reader_metrics.h"

#include <ydb/public/api/protos/ydb_topic.pb.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>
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
    // batches of data delivered compressed by the addresses of their message meta.
    void Receive(const void* response, std::uint64_t count, TClock::time_point receivedAt,
        std::vector<const void*> kafkaBatches = {}) noexcept;
    // Once per handled event or GetEvent(s) call; under at most the partition lock (inline handlers executor).
    // `forEachEvent(release)` calls `release` with each data event that took the accumulator's messages.
    template <class TAccumulator, class TForEachEvent>
    void ReleaseDelivered(const TAccumulator& accumulator, const TForEachEvent& forEachEvent) noexcept;
    // Decompression thread: a blob of `codec` failed to decompress and is delivered as one message.
    void DropUndecoded(const void* response, int codec, const std::string& blob) noexcept;
    // Encoded batches are admitted using the count from the wire envelope.
    void DropUndecoded(const void* response, std::uint64_t announced) noexcept;
    // Any thread: the response object is destroyed.
    void Release(const void* response) noexcept;
    void Clear() noexcept;
    void StartCreditStream(size_t generation) noexcept;
    void FinishCreditStream(size_t generation) noexcept;
    void AdjustCredit(size_t generation, std::int64_t delta) noexcept;

private:
    using TAges = std::multiset<TClock::time_point>;
    struct TReceipt {
        TClock::time_point ReceivedAt;
        std::uint64_t Remaining;
        std::vector<const void*> KafkaBatches;
        TAges::iterator Age; // in Ages_ while Remaining is not zero
    };
    using TReceipts = std::unordered_map<const void*, TReceipt>;

    // An up-down series, published with absolute values. Export thread only.
    struct TGauge {
        std::shared_ptr<NMetrics::IGauge> Instrument;
        std::optional<std::int64_t> Published; // nullopt: no value is known to be in the registry
        bool Sent = false; // a Set was called after the series was claimed, so the series may have a point
        bool Refused = false; // Gauge() returned null, so it is never asked again
    };
    struct TSeriesOwners; // who may write each up-down series of one registry

    bool TakeLocked(TReceipt& receipt, std::uint64_t records) noexcept;
    void EraseLocked(TReceipts::iterator receipt) noexcept; // a receipt that is not in Ages_
    void StoreOldestLocked() noexcept;
    bool Export(size_t& budget, bool final) override;
    void Release() noexcept override;
    bool PublishGauge(TGauge& gauge, std::int64_t value, std::string_view name, std::string_view description,
        std::string_view unit, size_t& budget, bool final);
    bool ExportAgeGauge(size_t& budget, bool final);

    std::mutex Lock_; // never held across a registry call or MarkDirty()
    // Per response until its object is destroyed: a fully taken response can still get a message that carries an error.
    TReceipts Receipts_;
    TAges Ages_; // receipt times of the responses with messages left, so the first is the oldest
    std::unordered_map<const void*, TReceipt*> KafkaBatches_; // by message meta
    std::uint64_t Count_ = 0;
    std::optional<size_t> Generation_;
    std::int64_t Credit_ = 0;

    // The only state the age callback captures.
    using TOldest = std::atomic<TClock::time_point>;
    const std::shared_ptr<TOldest> Oldest_ = std::make_shared<TOldest>(TClock::time_point::max());

    // Export thread only.
    const std::shared_ptr<TSeriesOwners> SeriesOwners; // of Owner's registry, whichever driver exports this state
    const std::uint64_t SeriesGeneration; // taken at creation: readers that write the same series are ordered by it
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
                if (batches[batch].codec() == Ydb::Topic::CODEC_BATCH_KAFKA) {
                    for (int message = 0; message < batches[batch].message_data_size(); ++message) {
                        kafkaBatches.push_back(info.GetMessageMeta(
                            static_cast<std::size_t>(batch), static_cast<std::size_t>(message)).Get());
                    }
                }
            }
        } catch (...) {
            return; // out of memory: this response stays out of the metric
        }
    }
    Receive(&info, static_cast<std::uint64_t>(info.GetMessagesInflight()), receivedAt, std::move(kafkaBatches));
}

template <class TInfo>
void TReaderMetrics::TTopic::Receive(const TInfo& info, std::chrono::steady_clock::time_point receivedAt) noexcept {
    ReceivedMessages.Add(static_cast<std::uint64_t>(info.GetMessagesInflight()));
    GetBufferMetrics().Receive(info, receivedAt);
}

template <class TAccumulator, class TForEachEvent>
void TReaderBufferMetrics::ReleaseDelivered(const TAccumulator& accumulator, const TForEachEvent& forEachEvent) noexcept {
    // MessagesCount counts a Kafka batch delivered compressed as one message. Each batch this delivery took weighs its
    // own logical count, whatever the order in which deliveries of one response are released. The events are walked
    // outside the lock, so the lock is held for one lookup per such batch and one per response.
    std::vector<std::pair<const void*, std::uint64_t>> batches;
    try {
        forEachEvent([&batches](const TReadSessionEvent::TDataReceivedEvent& event) {
            if (event.HasCompressedMessages()) {
                for (const auto& message : event.GetCompressedMessages()) {
                    if (const auto records = message.GetLogicalMessageCount(); records != 1) {
                        batches.emplace_back(message.GetMessageMeta().Get(), records);
                    }
                }
            }
        });
    } catch (...) {
        return; // out of memory: the delivered messages leave with their response objects
    }
    bool changed = false;
    {
        std::lock_guard guard(Lock_);
        for (const auto& [meta, records] : batches) {
            const auto batch = KafkaBatches_.find(meta);
            if (batch == KafkaBatches_.end()) {
                continue; // cleared by an abort, or never counted
            }
            TReceipt& receipt = *batch->second;
            if (records) {
                changed = TakeLocked(receipt, records - 1) || changed;
            } else if (receipt.Remaining) {
                // A batch of no records, which its receipt did not count: MessagesCount takes it back below.
                ++receipt.Remaining;
                ++Count_;
            }
        }
        for (const auto& [response, counter] : accumulator.GetCounters()) {
            if (const auto receipt = Receipts_.find(response.get()); receipt != Receipts_.end()) {
                changed = TakeLocked(receipt->second, counter.MessagesCount) || changed;
            }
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
// belongs to the same session, so any stream that has a metrics topic leads to the reader state.
template <class TEventInfo, class TAccumulator>
void ReleaseLocalBuffer(const std::optional<TEventInfo>& info, const TAccumulator& accumulator) noexcept {
    if (info) {
        ReleaseLocalBufferOf(info->PartitionStream, accumulator,
            [&info](const auto& release) { ReleaseDataEvent(*info, release); });
    }
}

template <class TEventInfo, class TAccumulator>
void ReleaseLocalBuffer(const std::vector<TEventInfo>& infos, const TAccumulator& accumulator) noexcept {
    if (accumulator.GetCounters().empty()) {
        return; // before the search, so a call that took no data does not walk its events
    }
    // The first such stream: the topic of another may have failed to build, and the session-closed event has no stream.
    const auto owner = std::find_if(infos.begin(), infos.end(),
        [](const TEventInfo& info) { return info.PartitionStream && info.PartitionStream->GetMetricsTopic(); });
    if (owner != infos.end()) {
        ReleaseLocalBufferOf(owner->PartitionStream, accumulator, [&infos](const auto& release) {
            for (const auto& info : infos) {
                ReleaseDataEvent(info, release);
            }
        });
    }
}

} // namespace NYdb::NTopic
