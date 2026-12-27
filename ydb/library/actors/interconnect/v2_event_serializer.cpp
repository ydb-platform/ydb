#include "v2_event_serializer.h"

#include "event_destructor.h"

#include <ydb/library/actors/util/datetime.h>
#include <ydb/library/actors/util/rope.h>
#include <ydb/library/actors/protos/interconnect.pb.h>

#include <cstring>
#include <vector>
#include <util/string/builder.h>
#include <util/string/hex.h>

namespace NActors {

    TRcBuf AllocateXdcSectionBuffer(size_t size, size_t headroom, size_t tailroom, size_t alignment) {
        // Callers on the declare path must reject out-of-range geometry first. This is the last-resort
        // check so a missed bound cannot wrap the allocation.
        Y_ABORT_UNLESS(IsXdcSectionGeometryInRange(size, headroom, tailroom, alignment),
            "section geometry out of range: size# %zu headroom# %zu tailroom# %zu alignment# %zu",
            size, headroom, tailroom, alignment);
        if (alignment > 1) {
            // Align the payload data pointer itself. TRopeAlignedBuffer gives us a 16-byte aligned base
            // buffer, but headroom may still shift the visible data away from the requested alignment, so
            // we always keep up to alignment - 1 bytes of extra slack and spend part of it as additional
            // headroom.
            const size_t extra = alignment - 1;
            TRcBuf buffer = TRcBuf(TRopeAlignedBuffer::Allocate(size + headroom + tailroom + extra));
            const uintptr_t ptr = reinterpret_cast<uintptr_t>(buffer.GetData()) + headroom;
            const size_t misalignment = ptr & (alignment - 1);
            const size_t shift = misalignment ? alignment - misalignment : 0;
            tailroom += extra - shift;
            buffer.TrimFront(size + tailroom);
            buffer.TrimBack(size);
            Y_DEBUG_ABORT_UNLESS(reinterpret_cast<uintptr_t>(buffer.GetData()) % alignment == 0);
            return buffer;
        }
        return TRcBuf::Uninitialized(size, headroom, tailroom);
    }

    TEventSerializer::TEventSerializer(bool checksumming, bool useExternalDataChannel, bool trackXdcSendCredit)
        : Checksumming(checksumming)
        , UseExternalDataChannel(useExternalDataChannel)
        , TrackXdcSendCredit(trackXdcSendCredit)
    {}

    void TEventSerializer::Push(std::unique_ptr<IEventHandle> ev) {
        const ui16 channel = ev->GetChannel();
        if (GetQueue(channel).Events.Push(std::move(ev))) {
            // place this new quota into non-zero part of the heap
            Y_ABORT_UNLESS(channel != TChunkHeader::SystemChannel);
            PerChannelQuotaHeap.push_back(TPerChannelQuota{
                .Channel = channel,
                .Quota = DefaultQuota,
            });
            std::ranges::push_heap(PerChannelQuotaHeap, std::less<ui16>{}, &TPerChannelQuota::Quota);
        }
    }

    void TEventSerializer::Push(NActorsInterconnect::TSystemPayloadV2& systemRequest) {
        TString s;
        const bool success = systemRequest.SerializeToString(&s);
        Y_ABORT_UNLESS(success);
        SystemChannelQueue.SystemRequests.push_back(TRcBuf(std::move(s)));
        if (SystemChannelQueue.SystemRequests.size() == 1) {
            PerChannelQuotaHeap.push_back(TPerChannelQuota{
                .Channel = TChunkHeader::SystemChannel,
                .Quota = Max<ui16>(),
            });
            std::ranges::push_heap(PerChannelQuotaHeap, std::less<ui16>{}, &TPerChannelQuota::Quota);
        }
    }

    size_t TEventSerializer::ProduceOutputStream(TRcBuf& buffer, std::vector<TContiguousSpan> *out,
            size_t maxBytesToProduce) {
        return ProduceOutputStream(buffer, out, nullptr, nullptr, maxBytesToProduce, 0, maxBytesToProduce);
    }

    size_t TEventSerializer::ProduceOutputStream(TRcBuf& buffer, std::vector<TContiguousSpan> *out,
            TRcBuf *xdcBuffer, std::vector<TContiguousSpan> *xdcOut, size_t maxBytesToProduce) {
        return ProduceOutputStream(buffer, out, xdcBuffer, xdcOut, maxBytesToProduce,
            xdcOut ? maxBytesToProduce : 0, maxBytesToProduce);
    }

    size_t TEventSerializer::ProduceOutputStream(TRcBuf& buffer, std::vector<TContiguousSpan> *out,
            TRcBuf *xdcBuffer, std::vector<TContiguousSpan> *xdcOut, size_t maxMainBytes, size_t maxXdcBytes) {
        // The system queue is served first. Give its next indivisible chunk enough main credit
        // to send a ping even when payload fills the window.
        if (HasOutOfBandTraffic()) {
            maxMainBytes = Max(maxMainBytes, sizeof(TChunkHeader) + SystemChannelQueue.SystemRequests.front().size());
        }
        const size_t maxTotalBytes = maxMainBytes > Max<size_t>() - maxXdcBytes
            ? Max<size_t>() : maxMainBytes + maxXdcBytes;
        return ProduceOutputStream(buffer, out, xdcBuffer, xdcOut, maxMainBytes, maxXdcBytes, maxTotalBytes);
    }

    size_t TEventSerializer::ProduceOutputStream(TRcBuf& buffer, std::vector<TContiguousSpan> *out,
            TRcBuf *xdcBuffer, std::vector<TContiguousSpan> *xdcOut, size_t maxMainBytes, size_t maxXdcBytes,
            size_t maxTotalBytes) {
        size_t totalBytesProduced = 0;
        ui64 mainBufferProduced = 0;
        ui64 xdcBufferProduced = 0;

        Y_ABORT_UNLESS(buffer.size() >= TEventSerializer::MinUsefulQuota);

        const ui64 mainProducedOnEntry = CumulativeProducedMain;
        const ui64 xdcProducedOnEntry = CumulativeProducedXdc;
        const size_t bufferSizeOnEntry = buffer.size();
        const size_t xdcBufferSizeOnEntry = xdcBuffer ? xdcBuffer->size() : 0;

        TStreamState main{
            .Buffer = buffer.UnsafeGetContiguousSpanMut(),
            .BufferOrig = buffer.UnsafeGetContiguousSpanMut(),
            .Out = out,
            .LastSpanEnd = out->empty() ? nullptr : out->back().data() + out->back().size(),
            .CumulativeProduced = &CumulativeProducedMain,
            .BufferProduced = &mainBufferProduced,
            .Enabled = true,
        };

        TStreamState xdcState;
        TStreamState *xdc = nullptr;
        if (xdcOut) {
            xdcState.Out = xdcOut;
            xdcState.LastSpanEnd = xdcOut->empty() ? nullptr : xdcOut->back().data() + xdcOut->back().size();
            xdcState.CumulativeProduced = &CumulativeProducedXdc;
            xdcState.BufferProduced = &xdcBufferProduced;
            xdcState.Enabled = true;
            if (xdcBuffer && xdcBuffer->size()) {
                xdcState.Buffer = xdcBuffer->UnsafeGetContiguousSpanMut();
                xdcState.BufferOrig = xdcState.Buffer;
            }
            xdc = &xdcState;
        }

        while (!PerChannelQuotaHeap.empty() && maxTotalBytes) {
            if (PerChannelQuotaHeap.front().Quota < MinUsefulQuota) {
                for (auto& item : PerChannelQuotaHeap) {
                    Y_ABORT_UNLESS(item.Channel != TChunkHeader::SystemChannel);
                    item.Quota += DefaultQuota;
                }
            }

            TPerChannelQuota& q = PerChannelQuotaHeap.front();
            TPerChannelQueue& queue = GetQueue(q.Channel);
            const bool isSystemChannel = q.Channel == TChunkHeader::SystemChannel;
            const size_t numBytesProduced = ProduceOutputStreamForQueue(q.Channel, queue,
                Min<size_t>(maxTotalBytes, q.Quota), maxMainBytes, maxXdcBytes, main, xdc);
            if (!numBytesProduced) {
                break;
            }
            Y_ABORT_UNLESS(numBytesProduced <= q.Quota);
            totalBytesProduced += numBytesProduced;
            maxTotalBytes -= numBytesProduced;

            std::ranges::pop_heap(PerChannelQuotaHeap, std::less<ui16>{}, &TPerChannelQuota::Quota);
            if (!queue.Events.Peek() && queue.SystemRequests.empty()) {
                PerChannelQuotaHeap.pop_back();
            } else {
                PerChannelQuotaHeap.back().Quota -= isSystemChannel ? 0 : numBytesProduced;
                std::ranges::push_heap(PerChannelQuotaHeap, std::less<ui16>{}, &TPerChannelQuota::Quota);
            }
        }

        Y_DEBUG_ABORT_UNLESS(mainProducedOnEntry + xdcProducedOnEntry + totalBytesProduced
            == CumulativeProducedMain + CumulativeProducedXdc);

        if (mainBufferProduced) {
            buffer.TrimFront(main.Buffer.size() - main.Buffer.size() % 64);
            const size_t scratchBytesUsed = bufferSizeOnEntry - buffer.size();
            RefcountItems.push_back({
                .MainEndOffset = mainBufferProduced,
                .XdcEndOffset = 0,
                .Scratch = buffer,
                .ScratchBytesUsed = scratchBytesUsed,
                .EventReceivedTimestamp = 0,
            });
            NumBytesInScratchBuffers += scratchBytesUsed;
        }

        if (xdc && xdcBuffer && xdcBufferProduced) {
            xdcBuffer->TrimFront(xdcState.Buffer.size() - xdcState.Buffer.size() % 64);
            const size_t xdcScratchUsed = xdcBufferSizeOnEntry - xdcBuffer->size();
            RefcountItems.push_back({
                .MainEndOffset = 0,
                .XdcEndOffset = xdcBufferProduced,
                .Scratch = *xdcBuffer,
                .ScratchBytesUsed = xdcScratchUsed,
                .EventReceivedTimestamp = 0,
            });
            NumBytesInScratchBuffers += xdcScratchUsed;
        }

        return totalBytesProduced;
    }

    size_t TEventSerializer::CommitProducedBytes(size_t numMainBytes, size_t numXdcBytes,
            std::vector<ui64> *eventToWireTime, IEventDestructor* eventDestructor) {
        CumulativeCommittedMain += numMainBytes;
        CumulativeCommittedXdc += numXdcBytes;
        Y_ABORT_UNLESS(CumulativeCommittedMain <= CumulativeProducedMain);
        Y_ABORT_UNLESS(CumulativeCommittedXdc <= CumulativeProducedXdc);

        size_t bytes = 0;
        const ui64 timestamp = GetCycleCountFast();
        while (!RefcountItems.empty()
                && RefcountItems.front().MainEndOffset <= CumulativeCommittedMain
                && RefcountItems.front().XdcEndOffset <= CumulativeCommittedXdc) {
            auto& front = RefcountItems.front();
            if (Y_LIKELY(eventToWireTime) && front.EventReceivedTimestamp) {
                eventToWireTime->push_back(timestamp - front.EventReceivedTimestamp);
            }
            NumBytesInScratchBuffers -= front.ScratchBytesUsed;
            if (front.Event) {
                bytes += front.Event->CalculateSerializedSizeCached();
            }
            if (front.Buffer) {
                bytes += front.Buffer->GetSize();
            }
            if (eventDestructor && (front.Event || front.Buffer)) {
                eventDestructor->DestroyEvent(std::move(front.Event), std::move(front.Buffer));
            }
            RefcountItems.pop_front();
        }
        return bytes;
    }

    void TEventSerializer::IssueMainBytes(ui64 mainEndOffset) {
        while (!MainXdcCheckpoints.empty() && MainXdcCheckpoints.front().MainEndOffset <= mainEndOffset) {
            XdcAllowedToSend = MainXdcCheckpoints.front().XdcEndOffset;
            MainXdcCheckpoints.pop_front();
        }
    }

    bool TEventSerializer::HasExternalSections(const TEventSerializationInfo *info) {
        if (!info) {
            return false;
        }
        for (const auto& s : info->Sections) {
            if (!s.IsInline) {
                return true;
            }
        }
        return false;
    }

    void TEventSerializer::EnsureSection(TPerChannelQueue& queue) {
        if (!queue.UseXdcForEvent) {
            queue.CurrentIsInline = true;
            queue.SectionBytesRemain = Max<size_t>();
            return;
        }
        const auto& sections = queue.EvSerInfo->Sections;
        while (!queue.SectionBytesRemain && queue.SectionIndex < sections.size()) {
            queue.CurrentIsInline = sections[queue.SectionIndex].IsInline;
            while (queue.SectionIndex < sections.size()
                    && sections[queue.SectionIndex].IsInline == queue.CurrentIsInline) {
                queue.SectionBytesRemain += sections[queue.SectionIndex].Size;
                ++queue.SectionIndex;
            }
        }
    }

    void TEventSerializer::ResetEventState(TPerChannelQueue& queue) {
        if (queue.CoroutineChunkSerializer.GetCurrentEvent()) {
            queue.CoroutineChunkSerializer.Abort();
        }
        queue.SerializeStage = ESerializeStage::kInitial;
        queue.EventHeaderOffset = 0;
        queue.UseXdcForEvent = false;
        queue.CurrentIsInline = true;
        queue.SectionIndex = 0;
        queue.SectionBytesRemain = 0;
        queue.XdcDeclareIndex = 0;
        queue.EventMainEnd = 0;
        queue.EventXdcEnd = 0;
        queue.ChecksumExternal = true;
        queue.EvSerInfo = nullptr;
        queue.EvSerInfoHolder = {};
        queue.Buffer = nullptr;
    }

    size_t TEventSerializer::ProduceOutputStreamForQueue(ui16 channel, TPerChannelQueue& queue, size_t maxBytesToProduce,
            size_t& maxMainBytes, size_t& maxXdcBytes, TStreamState& main, TStreamState *xdc) {
        size_t numBytesProduced = 0;

        main.EventEnd = &queue.EventMainEnd;
        if (xdc) {
            xdc->EventEnd = &queue.EventXdcEnd;
        }

        auto streamBudget = [&](TStreamState& st) -> size_t& {
            return &st == &main ? maxMainBytes : maxXdcBytes;
        };
        auto remainingAfter = [](size_t budget, size_t cost) -> size_t {
            return budget > cost ? budget - cost : 0;
        };

        auto produceOutputSpan = [&](TStreamState& st, TContiguousSpan span, bool addToChecksum) {
            if (Y_UNLIKELY(addToChecksum)) {
                XXH3_64bits_update(&queue.ChecksumState, span.data(), span.size());
            }

            bool fromBuffer = st.BufferOrig.data() && span.data() >= st.BufferOrig.data()
                && span.data() + span.size() <= st.BufferOrig.data() + st.BufferOrig.size();

            if (!fromBuffer && (reinterpret_cast<uintptr_t>(span.data()) & 63) + span.size() <= 64
                    && st.Buffer.size() >= span.size()) {
                memcpy(st.Buffer.data(), span.data(), span.size());
                span = {st.Buffer.data(), span.size()};
                st.Buffer = st.Buffer.SubSpan(span.size(), Max<size_t>());
                fromBuffer = true;
            }

            Y_ABORT_UNLESS(span.size() <= maxBytesToProduce);
            Y_ABORT_UNLESS(span.size() <= streamBudget(st));
            maxBytesToProduce -= span.size();
            streamBudget(st) -= span.size();
            numBytesProduced += span.size();
            *st.CumulativeProduced += span.size();
            *st.EventEnd = *st.CumulativeProduced;
            if (st.LastSpanEnd != span.data()) {
                st.Out->push_back(span);
            } else {
                Y_DEBUG_ABORT_UNLESS(!st.Out->empty());
                TContiguousSpan& lastSpan = st.Out->back();
                lastSpan = {lastSpan.data(), lastSpan.size() + span.size()};
            }
            st.LastSpanEnd = span.data() + span.size();

            (fromBuffer ? BytesCopied : BytesAliased) += span.size();

            if (fromBuffer) {
                Y_DEBUG_ABORT_UNLESS(*st.BufferProduced < *st.CumulativeProduced);
                *st.BufferProduced = *st.CumulativeProduced;
            }
        };

        auto takeInBuffer = [&](size_t numBytes) -> void* {
            Y_ABORT_UNLESS(numBytes <= maxBytesToProduce);
            Y_ABORT_UNLESS(numBytes <= maxMainBytes);
            Y_ABORT_UNLESS(numBytes <= main.Buffer.size());
            TMutableContiguousSpan res(main.Buffer.data(), numBytes);
            main.Buffer = main.Buffer.SubSpan(numBytes, Max<size_t>());
            produceOutputSpan(main, res, false);
            return res.data();
        };

        while (Y_UNLIKELY(!queue.SystemRequests.empty())) {
            auto& request = queue.SystemRequests.front();
            if (maxMainBytes < sizeof(TChunkHeader) + request.size()
                    || maxBytesToProduce < sizeof(TChunkHeader) + request.size()
                    || main.Buffer.size() < sizeof(TChunkHeader)) {
                break;
            }
            *static_cast<TChunkHeader*>(takeInBuffer(sizeof(TChunkHeader))) = {
                .Length = static_cast<ui16>(request.size()),
                .TypeChannel = TChunkHeader::kSystem,
            };
            produceOutputSpan(main, {request.data(), request.size()}, false);
            RefcountItems.push_back({
                .MainEndOffset = CumulativeProducedMain,
                .XdcEndOffset = 0,
                .Scratch = std::move(request),
                .EventReceivedTimestamp = 0,
            });
            queue.SystemRequests.pop_front();
        }

        while (queue.Events.Peek()
                && Min(main.Buffer.size(), maxMainBytes, maxBytesToProduce) >= MinUsefulQuota) {
            IEventHandle& ev = *queue.Events.Peek();

            TChunkHeader *header = nullptr;
            auto ensureHeader = [&](bool xdc) {
                if (!header) {
                    header = static_cast<TChunkHeader*>(takeInBuffer(sizeof(TChunkHeader)));
                    *header = {
                        .Length = 0,
                        .TypeChannel = static_cast<ui16>(channel | (xdc ? TChunkHeader::kXdcPush : TChunkHeader::kEventChunk)),
                    };
                }
            };
            auto addEventChunkBytes = [&](const char *ptr, size_t numBytes) {
                Y_DEBUG_ABORT_UNLESS(queue.CurrentIsInline || xdc);
                Y_DEBUG_ABORT_UNLESS(numBytes);

                ensureHeader(!queue.CurrentIsInline);
                Y_DEBUG_ABORT_UNLESS(header->Length + numBytes <= Max<ui16>());
                header->Length += numBytes;

                produceOutputSpan(queue.CurrentIsInline ? main : *xdc, {ptr, numBytes}, Checksumming
                    && (queue.CurrentIsInline || queue.ChecksumExternal));

                Y_ABORT_UNLESS(numBytes <= queue.SerializedBytesPending, "Type# 0x%08" PRIx32
                    " SerializedBytesPending# %zu CalculateSerializedSize# %zu CalculateSerializedSizeCached# %zu",
                    ev.Type, queue.SerializedBytesPending, ev.GetBase()->CalculateSerializedSize(),
                    ev.GetBase()->CalculateSerializedSizeCached());
                queue.SerializedBytesPending -= numBytes;
                Y_ABORT_UNLESS(numBytes <= queue.SectionBytesRemain);
                queue.SectionBytesRemain -= numBytes;
            };

            auto bodyFinished = [&] {
                if (queue.UseXdcForEvent) {
                    EnsureSection(queue);
                    return queue.SectionIndex == queue.EvSerInfo->Sections.size() && !queue.SectionBytesRemain;
                }
                return queue.SerializedBytesPending == 0;
            };

            const auto stageOnEntry = queue.SerializeStage;
            const size_t producedOnEntry = numBytesProduced;

            switch (queue.SerializeStage) {
                case ESerializeStage::kInitial:
                    if (ev.HasBuffer()) {
                        queue.SerializeStage = ESerializeStage::kBufferSerializer;
                        queue.Buffer = ev.ReleaseChainBuffer();
                        queue.Iter = queue.Buffer->GetBeginIter();
                        queue.EvSerInfo = &queue.Buffer->GetSerializationInfo();
                        queue.SerializedBytesPending = queue.Buffer->GetSize();
                    } else if (ev.HasEvent()) {
                        IEventBase *event = ev.GetBase();
                        queue.SerializeStage = ESerializeStage::kChunkSerializer;
                        queue.CoroutineChunkSerializer.SetSerializingEvent(event, /*withCachedSizes=*/ true,
                            /*withCords=*/ true);
                        queue.EvSerInfoHolder = event->CreateSerializationInfo(UseExternalDataChannel);
                        queue.EvSerInfo = &queue.EvSerInfoHolder;
                        queue.SerializedBytesPending = event->CalculateSerializedSizeCached();
                    } else {
                        queue.SerializeStage = ESerializeStage::kHeader;
                        queue.EvSerInfoHolder = {};
                        queue.EvSerInfo = &queue.EvSerInfoHolder;
                        queue.SerializedBytesPending = 0;
                    }
                    if (Checksumming) {
                        XXH3_64bits_reset(&queue.ChecksumState);
                    }

                    queue.EventHeader = {
                        .Type = ev.Type,
                        .Flags = ev.Flags | (queue.EvSerInfo->IsExtendedFormat ? IEventHandle::FlagExtendedFormat : 0),
                        .Cookie = ev.Cookie,
                        .Checksum = 0,
                        .Sender = ev.Sender,
                        .Recipient = ev.Recipient,
                    };
                    ev.TraceId.Serialize(&queue.EventHeader.TraceId);

                    queue.UseXdcForEvent = UseExternalDataChannel && xdc && HasExternalSections(queue.EvSerInfo);
                    // The peer applies the same rule off the transmitted header flag, so both ends digest
                    // the same byte range. Old v2 peers never declare sections, so they always digest
                    // everything and stay compatible.
                    queue.ChecksumExternal = !(ev.Flags & IEventHandle::FlagDisablePayloadChecksums);
                    queue.SectionIndex = 0;
                    queue.SectionBytesRemain = 0;
                    queue.XdcDeclareIndex = 0;
                    if (queue.UseXdcForEvent) {
                        if (!IsXdcDeclareWithinLimit(*queue.EvSerInfo, queue.SerializedBytesPending, EventMaxByteSize)) {
                            ResetEventState(queue);
                            throw TExEventTooLarge();
                        }
                        queue.SerializeStage = ESerializeStage::kXdcDeclare;
                    }
                    break;

                case ESerializeStage::kXdcDeclare: {
                    const auto& sections = queue.EvSerInfo->Sections;
                    while (queue.XdcDeclareIndex < sections.size()) {
                        if (maxMainBytes < sizeof(TChunkHeader) + sizeof(TXdcSection)
                                || maxBytesToProduce < sizeof(TChunkHeader) + sizeof(TXdcSection)
                                || main.Buffer.size() < sizeof(TChunkHeader) + sizeof(TXdcSection)) {
                            break;
                        }
                        const size_t remain = (sections.size() - queue.XdcDeclareIndex) * sizeof(TXdcSection);
                        size_t n = Min(remain, remainingAfter(maxMainBytes, sizeof(TChunkHeader)),
                            remainingAfter(maxBytesToProduce, sizeof(TChunkHeader)),
                            main.Buffer.size() - sizeof(TChunkHeader), size_t(Max<ui16>()));
                        n = n / sizeof(TXdcSection) * sizeof(TXdcSection);
                        if (!n) {
                            break;
                        }
                        *static_cast<TChunkHeader*>(takeInBuffer(sizeof(TChunkHeader))) = {
                            .Length = static_cast<ui16>(n),
                            .TypeChannel = static_cast<ui16>(channel | TChunkHeader::kXdcDeclare),
                        };
                        char *p = static_cast<char*>(takeInBuffer(n));
                        const size_t count = n / sizeof(TXdcSection);
                        for (size_t i = 0; i < count; ++i) {
                            const auto& s = sections[queue.XdcDeclareIndex + i];
                            TXdcSection rec{
                                .Headroom = static_cast<ui32>(s.Headroom),
                                .Size = static_cast<ui32>(s.Size),
                                .Tailroom = static_cast<ui32>(s.Tailroom),
                                .Alignment = static_cast<ui32>(s.Alignment),
                                .Flags = static_cast<ui8>(s.IsInline ? TXdcSection::FlagInline : 0),
                            };
                            memcpy(p + i * sizeof(TXdcSection), &rec, sizeof(rec));
                        }
                        queue.XdcDeclareIndex += count;
                    }
                    if (queue.XdcDeclareIndex == sections.size()) {
                        queue.SectionIndex = 0;
                        queue.SectionBytesRemain = 0;
                        if (queue.Buffer) {
                            queue.SerializeStage = ESerializeStage::kBufferSerializer;
                        } else if (queue.CoroutineChunkSerializer.GetCurrentEvent()) {
                            queue.SerializeStage = ESerializeStage::kChunkSerializer;
                        } else {
                            queue.SerializeStage = ESerializeStage::kHeader;
                        }
                    }
                    break;
                }

                case ESerializeStage::kBufferSerializer: {
                    EnsureSection(queue);
                    if (bodyFinished()) {
                        queue.SerializeStage = ESerializeStage::kHeader;
                        Y_ABORT_UNLESS(queue.SerializedBytesPending == 0);
                        break;
                    }
                    while (queue.Iter.Valid() && queue.SectionBytesRemain) {
                        const bool toXdc = !queue.CurrentIsInline;
                        const size_t headerCost = header ? 0 : sizeof(TChunkHeader);
                        if (maxMainBytes < headerCost || maxBytesToProduce < headerCost) {
                            break;
                        }
                        const size_t payloadBudget = toXdc
                            ? Min(maxXdcBytes, remainingAfter(maxBytesToProduce, headerCost))
                            : Min(remainingAfter(maxMainBytes, headerCost), remainingAfter(maxBytesToProduce, headerCost));
                        const size_t numBytes = Min(
                            payloadBudget,
                            queue.Iter.ContiguousSize(),
                            queue.SectionBytesRemain,
                            static_cast<size_t>(Max<ui16>() - (header ? header->Length : 0))
                        );
                        if (!numBytes) {
                            break;
                        }
                        addEventChunkBytes(queue.Iter.ContiguousData(), numBytes);
                        queue.Iter += numBytes;
                    }
                    if (!queue.Iter.Valid()) {
                        queue.SerializeStage = ESerializeStage::kHeader;
                        Y_ABORT_UNLESS(queue.SerializedBytesPending == 0);
                    }
                    break;
                }

                case ESerializeStage::kChunkSerializer: {
                    UpdateTimestamp();
                    EnsureSection(queue);
                    // Live events must always FeedBuf until IsComplete(): that is what clears the
                    // coroutine's Event pointer. Skipping FeedBuf when the section table/pending
                    // count look empty (0-byte protobufs, 0-size tail sections) left Event set, and
                    // the next event on this channel hit SetSerializingEvent()'s Event == nullptr
                    // VERIFY on a real cluster.
                    if (queue.UseXdcForEvent
                            && queue.SectionIndex == queue.EvSerInfo->Sections.size()
                            && !queue.SectionBytesRemain
                            && !queue.CoroutineChunkSerializer.IsComplete()) {
                        queue.CurrentIsInline = true;
                        queue.SectionBytesRemain = Max<size_t>();
                    }

                    TMutableContiguousSpan span = queue.CurrentIsInline
                        ? (main.Buffer.size() > sizeof(TChunkHeader)
                            ? main.Buffer.SubSpan(sizeof(TChunkHeader), Max<size_t>())
                            : TMutableContiguousSpan())
                        : (xdc ? xdc->Buffer : TMutableContiguousSpan());

                    const bool toXdc = !queue.CurrentIsInline;
                    const size_t headerCost = sizeof(TChunkHeader);
                    size_t payloadBudget = 0;
                    if (maxMainBytes >= headerCost && maxBytesToProduce >= headerCost) {
                        payloadBudget = toXdc
                            ? Min(maxXdcBytes, remainingAfter(maxBytesToProduce, headerCost))
                            : Min(remainingAfter(maxMainBytes, headerCost), remainingAfter(maxBytesToProduce, headerCost));
                    }
                    if (const size_t payloadLimit = Min(payloadBudget, queue.SectionBytesRemain, span.size())) {
                        auto chunks = queue.CoroutineChunkSerializer.FeedBuf(&span, payloadLimit);
                        if (queue.CurrentIsInline) {
                            Y_DEBUG_ABORT_UNLESS(main.Buffer.data() + main.Buffer.size() == span.data() + span.size());
                            Y_DEBUG_ABORT_UNLESS(span.size() <= main.Buffer.size());
                            if (!chunks.empty()) {
                                ensureHeader(false);
                                main.Buffer = main.Buffer.SubSpan(main.Buffer.size() - span.size(), Max<size_t>());
                            }
                        } else {
                            xdc->Buffer = span;
                        }
                        for (const auto& chunk : chunks) {
                            addEventChunkBytes(chunk.Buf, chunk.Size);
                        }
                    }

                    if (auto& cords = queue.CoroutineChunkSerializer.GetCords(); !cords.empty()) {
                        RefcountItems.push_back({
                            .MainEndOffset = queue.EventMainEnd,
                            .XdcEndOffset = queue.EventXdcEnd,
                            .Cords = std::exchange(cords, {}),
                        });
                    }

                    if (queue.CoroutineChunkSerializer.IsComplete()) {
                        queue.SerializeStage = ESerializeStage::kHeader;
                        Y_ABORT_UNLESS(queue.SerializedBytesPending == 0, "Type# 0x%08" PRIx32 " SerializedBytesPending# %zu"
                            " CalculateSerializedSize# %zu CalculateSerializedSizeCached# %zu", ev.Type,
                            queue.SerializedBytesPending, ev.GetBase()->CalculateSerializedSize(),
                            ev.GetBase()->CalculateSerializedSizeCached());
                    }

                    SerializeEventTime += UpdateTimestamp();
                    break;
                }

                case ESerializeStage::kHeader: {
                    if (Checksumming && !queue.EventHeaderOffset) {
                        XXH3_64bits_update(&queue.ChecksumState, &queue.EventHeader, sizeof(queue.EventHeader));
                        queue.EventHeader.Checksum = XXH3_64bits_digest(&queue.ChecksumState);
                    }

                    const size_t numDataBytes = Min(
                        remainingAfter(main.Buffer.size(), sizeof(TChunkHeader)),
                        remainingAfter(maxMainBytes, sizeof(TChunkHeader)),
                        remainingAfter(maxBytesToProduce, sizeof(TChunkHeader)),
                        sizeof(TEventHeader) - queue.EventHeaderOffset
                    );
                    if (!numDataBytes) {
                        break;
                    }
                    *static_cast<TChunkHeader*>(takeInBuffer(sizeof(TChunkHeader))) = {
                        .Length = static_cast<ui16>(numDataBytes),
                        .TypeChannel = static_cast<ui16>(channel | TChunkHeader::kEventHeader),
                    };

                    void *ptr = takeInBuffer(numDataBytes);
                    memcpy(ptr, reinterpret_cast<const char*>(&queue.EventHeader) + queue.EventHeaderOffset, numDataBytes);
                    queue.EventHeaderOffset += numDataBytes;

                    if (queue.EventHeaderOffset == sizeof(TEventHeader)) {
                        RefcountItems.push_back({
                            .MainEndOffset = queue.EventMainEnd,
                            .XdcEndOffset = queue.EventXdcEnd,
                            .Buffer = std::exchange(queue.Buffer, nullptr),
                            .Event{ev.ReleaseBase().Release()},
                            .EventReceivedTimestamp = reinterpret_cast<const ui64&>(ev.OriginScopeId),
                        });
                        queue.Events.Pop();
                        ResetEventState(queue);
                    }
                    break;
                }
            }

            if (TrackXdcSendCredit && header && header->GetType() == TChunkHeader::kXdcPush) {
                Y_ABORT_UNLESS(CumulativeProducedMain);
                Y_ABORT_UNLESS(CumulativeProducedXdc);
                Y_ABORT_UNLESS(MainXdcCheckpoints.empty()
                    || MainXdcCheckpoints.back().MainEndOffset < CumulativeProducedMain);
                MainXdcCheckpoints.emplace_back(CumulativeProducedMain, CumulativeProducedXdc);
            }

            if (numBytesProduced == producedOnEntry && queue.SerializeStage == stageOnEntry) {
                break;
            }
        }

        return numBytesProduced;
    }

    ui64 TEventSerializer::UpdateTimestamp() {
        const ui64 prev = std::exchange(Timestamp, GetCycleCountFast());
        return Timestamp - prev;
    }

    TEventDeserializer::TEventDeserializer(TScopeId peerScopeId)
        : PeerScopeId(peerScopeId)
    {}

    TEventDeserializer::TPerChannelQueue& TEventDeserializer::GetExistingQueue(ui16 channel) {
        if (channel < NumDefaultChannels) {
            return PerChannelQueue[channel];
        }
        const auto it = PerChannelQueueMap.find(channel);
        if (it == PerChannelQueueMap.end()) {
            throw TExEventFormatError();
        }
        return it->second;
    }

    TEventDeserializer::TPendingEvent& TEventDeserializer::CurrentEvent(TPerChannelQueue& queue) {
        if (queue.Pending.empty() || queue.Pending.back().HeaderComplete) {
            queue.Pending.emplace_back();
        }
        return queue.Pending.back();
    }

    void TEventDeserializer::ApplyXdcDeclare(ui16 channel, TRope& source, size_t length) {
        if (!length || length % sizeof(TXdcSection)) {
            throw TExEventFormatError();
        }
        auto& ev = CurrentEvent(GetQueue(channel));
        if (ev.InternalPayload || ev.EventHeaderOffset) {
            throw TExEventFormatError();
        }

        // Copy out of the wire buffer first: records are packed and may be unaligned.
        // Validate the whole chunk before allocating so a later record cannot leave a
        // half-applied event, and tests can cover the limit without allocating EventMaxByteSize.
        std::vector<TXdcSection> recs(length / sizeof(TXdcSection));
        const bool ok = source.ExtractFrontPlain(recs.data(), length);
        Y_ABORT_UNLESS(ok);
        size_t declared = ev.DeclaredSize;
        for (const auto& rec : recs) {
            if (!CanAddXdcSection(rec.Size, rec.Headroom, rec.Tailroom, rec.Alignment,
                    declared, EventMaxByteSize)) {
                throw TExEventFormatError();
            }
            declared += rec.Size;
        }
        for (const auto& rec : recs) {
            const bool isInline = rec.Flags & TXdcSection::FlagInline;
            ev.DeclaredSize += rec.Size;
            ev.EvSerInfo.Sections.push_back(TEventSectionInfo{
                rec.Headroom, rec.Size, rec.Tailroom, rec.Alignment, isInline, false});
            if (!isInline && rec.Size) {
                TRcBuf buffer = AllocateXdcSectionBuffer(rec.Size, rec.Headroom, rec.Tailroom, rec.Alignment);
                ev.XdcBuffers.push_back(buffer.UnsafeGetContiguousSpanMut());
                ev.ExternalPayload.Insert(ev.ExternalPayload.End(), TRope(std::move(buffer)));
                ev.XdcSizeLeft += rec.Size;
            }
        }
        ev.Declared = true;
        ev.EvSerInfo.IsExtendedFormat = true;
    }

    bool TEventDeserializer::ApplyXdcPush(ui16 channel, ui16 nbytes) {
        auto& pending = GetExistingQueue(channel).Pending;
        if (!nbytes || pending.empty() || pending.back().EventHeaderOffset || !pending.back().Declared) {
            throw TExEventFormatError();
        }
        auto& buffers = pending.back().XdcBuffers;
        // While a compressed block is open, its PUSH commands supply the destinations the block expands into
        // instead of direct readv targets.
        TCompressedXdcInput *block = IsXdcBlockOpen() ? XdcInputQ.back().Block.get() : nullptr;
        if (block && nbytes > block->CoverageLeft) {
            throw TExEventFormatError();
        }
        size_t remain = nbytes;
        while (remain) {
            if (buffers.empty()) {
                throw TExEventFormatError();
            }
            auto& front = buffers.front();
            auto span = front.SubSpan(0, remain);
            if (block) {
                block->Destinations.push_back(TXdcDestination{.Channel = channel, .Span = span});
            } else {
                XdcInputQ.push_back(TXdcInputItem{.Channel = channel, .Span = span});
            }
            if (span.size() == front.size()) {
                buffers.pop_front();
            } else {
                front = front.SubSpan(span.size(), front.size() - span.size());
            }
            remain -= span.size();
        }
        if (block) {
            block->CoverageLeft -= nbytes;
            return !block->CoverageLeft;
        }
        return false;
    }

    TRope TEventDeserializer::Unshuffle(TPendingEvent& ev) {
        if (ev.EvSerInfo.Sections.empty()) {
            return std::exchange(ev.InternalPayload, {});
        }

        TRope payload;
        auto flushAccumulated = [&](TRope*& prev, size_t& accumSize) {
            if (accumSize) {
                prev->ExtractFront(accumSize, &payload);
                accumSize = 0;
            }
        };

        TRope *prev = nullptr;
        size_t accumSize = 0;
        for (const auto& s : ev.EvSerInfo.Sections) {
            TRope *rope = s.IsInline ? &ev.InternalPayload : &ev.ExternalPayload;
            if (s.IsInline && s.Alignment > 1 && s.Size) {
                flushAccumulated(prev, accumSize);
                auto it = rope->Begin();
                const bool alreadyAligned = it.Valid()
                    && it.ContiguousSize() >= s.Size
                    && reinterpret_cast<uintptr_t>(it.ContiguousData()) % s.Alignment == 0;
                if (alreadyAligned) {
                    rope->ExtractFront(s.Size, &payload);
                } else {
                    TRcBuf buffer = AllocateXdcSectionBuffer(s.Size, s.Headroom, s.Tailroom, s.Alignment);
                    if (!rope->ExtractFrontPlain(buffer.GetDataMut(), s.Size)) {
                        throw TExEventFormatError();
                    }
                    payload.Insert(payload.End(), TRope(std::move(buffer)));
                }
            } else {
                if (rope != prev) {
                    flushAccumulated(prev, accumSize);
                    prev = rope;
                }
                accumSize += s.Size;
            }
        }
        flushAccumulated(prev, accumSize);
        if (ev.InternalPayload || ev.ExternalPayload) {
            throw TExEventFormatError();
        }
        return payload;
    }

    void TEventDeserializer::TryDeliver(TPerChannelQueue& queue, IEventProcessor *eventProcessor, TActorId sessionId) {
        while (!queue.Pending.empty()) {
            auto& ev = queue.Pending.front();
            if (!ev.HeaderComplete || ev.XdcSizeLeft) {
                break;
            }

            TRope payload = Unshuffle(ev);

            if (ev.EventHeader.Checksum) {
                XXH3_state_t state;
                XXH3_64bits_reset(&state);
                // Mirror of the sender: an event flagged FlagDisablePayloadChecksums keeps its external
                // (XDC) sections out of the digest. Sections are only ever populated when the peer used
                // XDC, so events from peers that digest everything take the plain path below.
                if ((ev.EventHeader.Flags & IEventHandle::FlagDisablePayloadChecksums)
                        && !ev.EvSerInfo.Sections.empty()) {
                    auto iter = payload.begin();
                    for (const auto& s : ev.EvSerInfo.Sections) {
                        for (size_t remain = s.Size; remain; ) {
                            if (!iter.Valid()) {
                                throw TExEventFormatError();
                            }
                            const size_t n = Min(remain, iter.ContiguousSize());
                            if (s.IsInline) {
                                XXH3_64bits_update(&state, iter.ContiguousData(), n);
                            }
                            iter += n;
                            remain -= n;
                        }
                    }
                } else {
                    for (auto iter = payload.begin(); iter.Valid(); iter.AdvanceToNextContiguousBlock()) {
                        XXH3_64bits_update(&state, iter.ContiguousData(), iter.ContiguousSize());
                    }
                }
                const ui64 expected = std::exchange(ev.EventHeader.Checksum, 0);
                XXH3_64bits_update(&state, &ev.EventHeader, sizeof(ev.EventHeader));
                const ui64 calculated = XXH3_64bits_digest(&state);
                if (calculated != expected) {
                    throw TExEventFormatError();
                }
            }

            ev.EvSerInfo.IsExtendedFormat = ev.EventHeader.Flags & IEventHandle::FlagExtendedFormat;
            eventProcessor->PushEvent(std::make_unique<IEventHandle>(
                sessionId,
                ev.EventHeader.Type,
                ev.EventHeader.Flags & ~IEventHandle::FlagExtendedFormat,
                ev.EventHeader.Recipient,
                ev.EventHeader.Sender,
                MakeIntrusive<TEventSerializedData>(
                    std::move(payload),
                    std::move(ev.EvSerInfo)),
                ev.EventHeader.Cookie,
                PeerScopeId,
                NWilson::TTraceId(ev.EventHeader.TraceId)));
            queue.Pending.pop_front();
        }
    }

    void TEventDeserializer::Push(TRcBuf buffer, IEventProcessor *eventProcessor, TActorId sessionId,
            TV2Codec *codec) {
        WireBytesMain += buffer.size();
        Accum.Insert(Accum.End(), std::move(buffer));

        while (Accum.size() >= sizeof(TChunkHeader)) {
            TChunkHeader header;
            Accum.begin().ExtractPlainDataAndAdvance(&header, sizeof(header));
            const size_t chunkSize = header.GetMainChannelLength();
            if (Accum.size() < chunkSize) {
                break;
            }
            if (header.GetType() == TChunkHeader::kCompressedChunk) {
                ExpandCompressedChunk(header, eventProcessor, sessionId, codec);
            } else {
                ProcessChunk(header, Accum, eventProcessor, sessionId, codec);
            }
        }
    }

    void TEventDeserializer::ProcessChunk(const TChunkHeader& header, TRope& source, IEventProcessor *eventProcessor,
            TActorId sessionId, TV2Codec *codec) {
        source.EraseFront(sizeof(header));
        const size_t length = header.Length;

        switch (header.GetType()) {
            case TChunkHeader::kEventChunk: {
                if (!length) {
                    throw TExEventFormatError();
                }
                auto& ev = CurrentEvent(GetQueue(header.GetChannel()));
                if (ev.EventHeaderOffset) {
                    throw TExEventFormatError();
                }
                source.ExtractFront(length, &ev.InternalPayload);
                break;
            }

            case TChunkHeader::kXdcDeclare:
                ApplyXdcDeclare(header.GetChannel(), source, length);
                break;

            case TChunkHeader::kXdcPush: {
                if (ApplyXdcPush(header.GetChannel(), length)) {
                    // The XDC frame may have arrived before the PUSH that closed its block.
                    const TCompressedXdcInput& block = *XdcInputQ.back().Block;
                    if (block.Filled == block.Descriptor.EncodedLength) {
                        ExpandXdcBlock(eventProcessor, sessionId, codec);
                    }
                }
                break;
            }

            case TChunkHeader::kEventHeader: {
                if (!length || length > sizeof(TEventHeader)) {
                    throw TExEventFormatError();
                }
                TPerChannelQueue& queue = GetQueue(header.GetChannel());
                auto& ev = CurrentEvent(queue);
                if (ev.EventHeaderOffset + length > sizeof(TEventHeader)) {
                    throw TExEventFormatError();
                }

                source.ExtractFrontPlain(reinterpret_cast<char*>(&ev.EventHeader) + ev.EventHeaderOffset, length);
                ev.EventHeaderOffset += length;
                if (ev.EventHeaderOffset == sizeof(TEventHeader)) {
                    // The header ends the body. Every external section must have a PUSH by now,
                    // even if its bytes are still in flight. Its rope already has the declared size.
                    if (ev.Declared && (!ev.XdcBuffers.empty()
                            || ev.InternalPayload.size() + ev.ExternalPayload.size() != ev.DeclaredSize)) {
                        throw TExEventFormatError();
                    }
                    ev.HeaderComplete = true;
                    TryDeliver(queue, eventProcessor, sessionId);
                }
                break;
            }

            case TChunkHeader::kSystem: {
                TRopeStream stream(source.begin(), length);
                NActorsInterconnect::TSystemPayloadV2 systemRequest;
                if (!systemRequest.ParseFromZeroCopyStream(&stream)) {
                    throw TExEventFormatError();
                }
                eventProcessor->Process(systemRequest);
                source.EraseFront(length);
                break;
            }

            case TChunkHeader::kCompressedXdcBlock:
                OpenXdcBlock(header, source);
                return; // the descriptor occupies no serializer bytes

            default:
                throw TExEventFormatError();
        }
        LogicalBytesMain += header.GetMainChannelLength();
    }

    void TEventDeserializer::ExpandCompressedChunk(const TChunkHeader& header, IEventProcessor *eventProcessor,
            TActorId sessionId, TV2Codec *codec) {
        if (!CompressionMode.Main || header.TypeChannel != TChunkHeader::kCompressedChunk || !header.Length) {
            throw TExEventFormatError();
        }
        Y_ABORT_UNLESS(codec);

        Accum.EraseFront(sizeof(header));
        const size_t encoded = header.Length;
        char *frame = codec->GetScratch(encoded);
        const bool ok = Accum.ExtractFrontPlain(frame, encoded);
        Y_ABORT_UNLESS(ok);

        const size_t content = codec->GetFrameContentSize(frame, encoded, TV2Compression::MaxBlockSize);
        if (!content) {
            throw TExEventFormatError();
        }
        TRcBuf expanded = TRcBuf::Uninitialized(content);
        if (!codec->Decompress(frame, encoded, expanded.UnsafeGetDataMut(), content)) {
            throw TExEventFormatError();
        }

        // The expanded bytes go through the same chunk processing as raw stream bytes; each chunk must be complete
        // within the block.
        TRope block(std::move(expanded));
        while (block.size()) {
            if (block.size() < sizeof(TChunkHeader)) {
                throw TExEventFormatError();
            }
            TChunkHeader inner;
            block.begin().ExtractPlainDataAndAdvance(&inner, sizeof(inner));
            if (inner.GetType() == TChunkHeader::kCompressedChunk || block.size() < inner.GetMainChannelLength()) {
                throw TExEventFormatError();
            }
            ProcessChunk(inner, block, eventProcessor, sessionId, codec);
        }
    }

    bool TEventDeserializer::IsXdcBlockOpen() const {
        return !XdcInputQ.empty() && XdcInputQ.back().Block && XdcInputQ.back().Block->CoverageLeft;
    }

    void TEventDeserializer::OpenXdcBlock(const TChunkHeader& header, TRope& source) {
        if (!CompressionMode.Xdc || header.TypeChannel != TChunkHeader::kCompressedXdcBlock
                || header.Length != sizeof(TCompressedXdcBlock)) {
            throw TExEventFormatError();
        }
        TCompressedXdcBlock descriptor;
        const bool ok = source.ExtractFrontPlain(&descriptor, sizeof(descriptor));
        Y_ABORT_UNLESS(ok);
        const size_t logical = descriptor.LogicalLength;
        const size_t encoded = descriptor.EncodedLength;
        if (!logical || logical > TV2Compression::MaxBlockSize || !encoded || encoded >= logical
                || IsXdcBlockOpen()) {
            throw TExEventFormatError();
        }
        auto block = std::make_unique<TCompressedXdcInput>();
        block->Descriptor = descriptor;
        block->Staging = TRcBuf::Uninitialized(encoded);
        block->CoverageLeft = logical;
        XdcInputQ.push_back(TXdcInputItem{.Block = std::move(block)});
    }

    void TEventDeserializer::ExpandXdcBlock(IEventProcessor *eventProcessor, TActorId sessionId, TV2Codec *codec) {
        Y_ABORT_UNLESS(codec);
        Y_ABORT_UNLESS(!XdcInputQ.empty() && XdcInputQ.front().Block);
        std::unique_ptr<TCompressedXdcInput> block = std::move(XdcInputQ.front().Block);
        XdcInputQ.pop_front();
        Y_DEBUG_ABORT_UNLESS(!block->CoverageLeft);

        const size_t logical = block->Descriptor.LogicalLength;
        const size_t encoded = block->Descriptor.EncodedLength;
        Y_DEBUG_ABORT_UNLESS(block->Filled == encoded && block->Staging.size() == encoded);
        const char *frame = block->Staging.data();
        if (codec->GetFrameContentSize(frame, encoded, TV2Compression::MaxBlockSize) != logical) {
            throw TExEventFormatError();
        }
        char *data = codec->GetScratch(logical);
        if (!codec->Decompress(frame, encoded, data, logical)) {
            throw TExEventFormatError();
        }
        for (TXdcDestination& dest : block->Destinations) {
            memcpy(dest.Span.data(), data, dest.Span.size());
            data += dest.Span.size();
            CreditXdc(dest.Channel, dest.Span.size(), eventProcessor, sessionId);
        }
        LogicalBytesXdc += logical;
    }

    void TEventDeserializer::CreditXdc(ui16 channel, size_t bytes, IEventProcessor *eventProcessor,
            TActorId sessionId) {
        TPerChannelQueue& queue = GetExistingQueue(channel);
        TPendingEvent *ev = nullptr;
        for (auto& p : queue.Pending) {
            if (p.XdcSizeLeft) {
                ev = &p;
                break;
            }
        }
        if (!ev || bytes > ev->XdcSizeLeft) {
            throw TExEventFormatError();
        }
        ev->XdcSizeLeft -= bytes;
        TryDeliver(queue, eventProcessor, sessionId);
    }

    bool TEventDeserializer::HasXdcReadPending() const {
        if (XdcInputQ.empty()) {
            return false;
        }
        // A complete block still in the queue is waiting for its closing PUSH, and nothing can follow an open block.
        const TXdcInputItem& front = XdcInputQ.front();
        return !front.Block || front.Block->Filled < front.Block->Descriptor.EncodedLength;
    }

    size_t TEventDeserializer::PrepareXdcReadv(TIoVec *iov, size_t maxIov, size_t maxBytes) {
        size_t n = 0;
        size_t bytes = 0;
        for (auto& item : XdcInputQ) {
            if (n >= maxIov || bytes >= maxBytes) {
                break;
            }
            if (item.Block) {
                TCompressedXdcInput& block = *item.Block;
                const size_t remain = block.Descriptor.EncodedLength - block.Filled;
                if (remain) {
                    const size_t take = Min(remain, maxBytes - bytes);
                    iov[n++] = TIoVec{.Data = block.Staging.UnsafeGetDataMut() + block.Filled, .Size = take};
                    bytes += take;
                }
                if (block.CoverageLeft) {
                    // Destinations of later XDC bytes are not known until the block is closed.
                    break;
                }
                continue;
            }
            const size_t take = Min(item.Span.size(), maxBytes - bytes);
            if (!take) {
                break;
            }
            iov[n++] = TIoVec{.Data = item.Span.data(), .Size = take};
            bytes += take;
        }
        return n;
    }

    void TEventDeserializer::CommitXdcBytes(size_t n, IEventProcessor *eventProcessor, TActorId sessionId,
            TV2Codec *codec) {
        WireBytesXdc += n;
        while (n) {
            if (XdcInputQ.empty()) {
                throw TExEventFormatError();
            }
            auto& front = XdcInputQ.front();
            if (front.Block) {
                // The bytes were read straight into the staging buffer.
                TCompressedXdcInput& block = *front.Block;
                const size_t take = Min<size_t>(n, block.Descriptor.EncodedLength - block.Filled);
                if (!take) {
                    throw TExEventFormatError();
                }
                block.Filled += take;
                n -= take;
                if (block.Filled == block.Descriptor.EncodedLength) {
                    if (block.CoverageLeft) {
                        // Expands when the closing PUSH arrives; nothing was offered past an open block.
                        if (n) {
                            throw TExEventFormatError();
                        }
                    } else {
                        ExpandXdcBlock(eventProcessor, sessionId, codec);
                    }
                }
                continue;
            }
            const ui16 channel = front.Channel;
            const size_t take = Min(n, front.Span.size());
            front.Span = TMutableContiguousSpan(front.Span.data() + take, front.Span.size() - take);
            if (!front.Span.size()) {
                XdcInputQ.pop_front();
            }
            n -= take;
            LogicalBytesXdc += take;
            CreditXdc(channel, take, eventProcessor, sessionId);
        }
    }

} // NActors
