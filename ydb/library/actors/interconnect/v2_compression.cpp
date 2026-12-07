#include "v2_compression.h"
#include "v2_event_serializer.h"

#include <contrib/libs/zstd/include/zstd.h>

#include <util/generic/utility.h>
#include <util/generic/ylimits.h>
#include <util/system/yassert.h>

#include <algorithm>
#include <cstring>
#include <optional>

namespace NActors {

    using TChunkHeader = TEventSerializer::TChunkHeader;

    static_assert(sizeof(TChunkHeader) == 4);
    static_assert(TV2Compression::XdcDescriptorSize == sizeof(TChunkHeader) + sizeof(TCompressedXdcBlock));
    // A wrapper frame and a descriptor length must fit TChunkHeader::Length.
    static_assert(TV2Compression::MaxBlockSize <= Max<ui16>());

    size_t TV2Compression::MaxAcceptableWireBytes(size_t logicalBytes, ui32 minSavingsPerMille) {
        if (!logicalBytes) {
            return 0;
        }
        const ui64 perMille = Min<ui32>(minSavingsPerMille, 1000);
        // Smallest saving S with S * 1000 >= perMille * L; at least one byte, so that a tie goes raw.
        const ui64 required = Max<ui64>((perMille * logicalBytes + 999) / 1000, 1);
        return required < logicalBytes ? logicalBytes - required : 0;
    }

    TV2Codec::TV2Codec()
        : CCtx(ZSTD_createCCtx())
        , DCtx(ZSTD_createDCtx())
    {
        Y_ABORT_UNLESS(CCtx && DCtx);
    }

    TV2Codec::~TV2Codec() {
        ZSTD_freeCCtx(CCtx);
        ZSTD_freeDCtx(DCtx);
    }

    char *TV2Codec::GetScratch(size_t size) {
        if (Scratch.size() < size) {
            Scratch.resize(size);
        }
        return Scratch.data();
    }

    size_t TV2Codec::Compress(const char *src, size_t size, char *dst, size_t dstCapacity, int level) {
        if (!size || !dstCapacity) {
            return 0;
        }
        level = std::clamp(level, ZSTD_minCLevel(), ZSTD_maxCLevel());
        size_t res = ZSTD_CCtx_reset(CCtx, ZSTD_reset_session_and_parameters);
        Y_DEBUG_ABORT_UNLESS(!ZSTD_isError(res));
        res = ZSTD_CCtx_setParameter(CCtx, ZSTD_c_compressionLevel, level);
        Y_DEBUG_ABORT_UNLESS(!ZSTD_isError(res));
        // The receiver sizes its output from the declared content size, so it must always be present.
        res = ZSTD_CCtx_setParameter(CCtx, ZSTD_c_contentSizeFlag, 1);
        Y_DEBUG_ABORT_UNLESS(!ZSTD_isError(res));
        res = ZSTD_CCtx_setParameter(CCtx, ZSTD_c_checksumFlag, 0);
        Y_DEBUG_ABORT_UNLESS(!ZSTD_isError(res));
        res = ZSTD_compress2(CCtx, dst, dstCapacity, src, size);
        // dstSize_tooSmall is the expected outcome for data that does not compress well enough.
        return ZSTD_isError(res) ? 0 : res;
    }

    size_t TV2Codec::GetFrameContentSize(const char *src, size_t size, size_t maxContentSize) {
        if (size < 4) {
            return 0;
        }
        // Only a regular frame is acceptable: this also rules out skippable and legacy frames.
        const ui32 magic = ui32(ui8(src[0])) | ui32(ui8(src[1])) << 8 | ui32(ui8(src[2])) << 16
            | ui32(ui8(src[3])) << 24;
        if (magic != ZSTD_MAGICNUMBER) {
            return 0;
        }
        const size_t frameSize = ZSTD_findFrameCompressedSize(src, size);
        if (ZSTD_isError(frameSize) || frameSize != size) {
            return 0;
        }
        const unsigned long long contentSize = ZSTD_getFrameContentSize(src, size);
        if (contentSize == ZSTD_CONTENTSIZE_UNKNOWN || contentSize == ZSTD_CONTENTSIZE_ERROR || !contentSize
                || contentSize > maxContentSize) {
            return 0;
        }
        if (ZSTD_getDictID_fromFrame(src, size)) {
            return 0;
        }
        return contentSize;
    }

    bool TV2Codec::Decompress(const char *src, size_t size, char *dst, size_t expected) {
        const size_t res = ZSTD_decompressDCtx(DCtx, dst, expected, src, size);
        return !ZSTD_isError(res) && res == expected;
    }

    // Position inside a span vector. Copies are cheap and serve as look-ahead cursors; only the cursor that consumed
    // bytes calls Commit(), which erases them from the vector (so other copies become invalid).
    struct TV2CompressedOutput::TSpanCursor {
        std::vector<TContiguousSpan> *Spans;
        size_t Index = 0;
        size_t Offset = 0;

        explicit TSpanCursor(std::vector<TContiguousSpan>& spans)
            : Spans(&spans)
        {}

        bool Empty() const {
            for (size_t i = Index; i < Spans->size(); ++i) {
                if ((*Spans)[i].size() > (i == Index ? Offset : 0)) {
                    return false;
                }
            }
            return true;
        }

        // Number of bytes after the cursor, counted up to `limit`.
        size_t Available(size_t limit) const {
            size_t total = 0;
            for (size_t i = Index; i < Spans->size() && total < limit; ++i) {
                total += (*Spans)[i].size() - (i == Index ? Offset : 0);
            }
            return Min(total, limit);
        }

        // Copies n bytes at the cursor without advancing; false when fewer bytes are available.
        bool Peek(void *dst, size_t n) const {
            char *p = static_cast<char*>(dst);
            size_t index = Index;
            size_t offset = Offset;
            while (n) {
                if (index == Spans->size()) {
                    return false;
                }
                const TContiguousSpan& span = (*Spans)[index];
                const size_t take = Min(n, span.size() - offset);
                if (take) {
                    memcpy(p, span.data() + offset, take);
                }
                p += take;
                n -= take;
                offset += take;
                if (offset == span.size()) {
                    ++index;
                    offset = 0;
                }
            }
            return true;
        }

        // Moves n bytes forward; false (and no movement) when fewer bytes are available.
        bool Advance(size_t n) {
            size_t index = Index;
            size_t offset = Offset;
            while (n) {
                if (index == Spans->size()) {
                    return false;
                }
                const size_t avail = (*Spans)[index].size() - offset;
                if (n < avail) {
                    offset += n;
                    n = 0;
                } else {
                    n -= avail;
                    ++index;
                    offset = 0;
                }
            }
            Index = index;
            Offset = offset;
            return true;
        }

        // Passes the next n bytes to f as contiguous pieces and moves past them.
        template<typename F>
        void Take(size_t n, F&& f) {
            while (n) {
                Y_ABORT_UNLESS(Index < Spans->size());
                const TContiguousSpan& span = (*Spans)[Index];
                const size_t take = Min(n, span.size() - Offset);
                if (take) {
                    f(TContiguousSpan(span.data() + Offset, take));
                }
                n -= take;
                Offset += take;
                if (Offset == span.size()) {
                    ++Index;
                    Offset = 0;
                }
            }
        }

        void CopyTo(char *dst, size_t n) {
            Take(n, [&](TContiguousSpan span) {
                memcpy(dst, span.data(), span.size());
                dst += span.size();
            });
        }

        void Commit() {
            auto& spans = *Spans;
            if (Offset) {
                Y_DEBUG_ABORT_UNLESS(Index < spans.size() && Offset < spans[Index].size());
                spans[Index] = TContiguousSpan(spans[Index].data() + Offset, spans[Index].size() - Offset);
                Offset = 0;
            }
            spans.erase(spans.begin(), spans.begin() + Index);
            Index = 0;
        }
    };

    struct TV2CompressedOutput::TChunkInfo {
        size_t MainBytes = 0; // bytes of the chunk on the main stream, header included
        size_t XdcBytes = 0; // logical XDC bytes covered by a kXdcPush
        bool IsPush = false;
    };

    bool TV2CompressedOutput::NextChunk(TSpanCursor& cursor, TChunkInfo *chunk) {
        TChunkHeader header;
        if (!cursor.Peek(&header, sizeof(header))) {
            Y_DEBUG_ABORT_UNLESS(cursor.Empty(), "incomplete chunk header in the logical main stream");
            return false;
        }
        chunk->MainBytes = header.GetMainChannelLength();
        chunk->IsPush = header.GetType() == TChunkHeader::kXdcPush;
        chunk->XdcBytes = chunk->IsPush ? header.Length : 0;
        Y_DEBUG_ABORT_UNLESS(!chunk->IsPush || chunk->XdcBytes, "empty kXdcPush in the logical main stream");
        // An empty PUSH carries nothing, so it needs no XDC region; treat it as an ordinary chunk.
        chunk->IsPush = chunk->IsPush && chunk->XdcBytes;
        if (!cursor.Advance(chunk->MainBytes)) {
            Y_DEBUG_ABORT("incomplete chunk in the logical main stream");
            return false;
        }
        return true;
    }

    void TV2CompressedOutput::AppendRaw(TWireQueue& queue, TContiguousSpan span) {
        const size_t size = span.size();
        if (!size) {
            return;
        }
        // Segments cover every staged, not completely committed byte, so a raw back segment means the back span
        // holds raw bytes too and may be extended when memory is contiguous.
        const bool backRaw = !queue.Segments.empty() && queue.Segments.back().Raw;
        if (backRaw && !queue.Spans.empty() && queue.Spans.back().data() + queue.Spans.back().size() == span.data()) {
            queue.Spans.back() = TContiguousSpan(queue.Spans.back().data(), queue.Spans.back().size() + size);
        } else {
            queue.Spans.push_back(span);
        }
        queue.WireStaged += size;
        queue.LogicalStaged += size;
        if (backRaw) {
            Y_DEBUG_ABORT_UNLESS(queue.Segments.back().WireEnd + size == queue.WireStaged);
            queue.Segments.back().WireEnd = queue.WireStaged;
            queue.Segments.back().LogicalEnd = queue.LogicalStaged;
        } else {
            queue.Segments.push_back(TSegment{queue.WireStaged, queue.LogicalStaged, true});
        }
    }

    void TV2CompressedOutput::AppendOwned(TWireQueue& queue, TRcBuf buffer, ui64 logicalBytes) {
        const TContiguousSpan span = buffer.GetContiguousSpan();
        Y_DEBUG_ABORT_UNLESS(span.size());
        queue.Spans.push_back(span);
        queue.WireStaged += span.size();
        queue.LogicalStaged += logicalBytes;
        queue.Owned.emplace_back(queue.WireStaged, std::move(buffer));
        queue.Segments.push_back(TSegment{queue.WireStaged, queue.LogicalStaged, false});
    }

    size_t TV2CompressedOutput::Commit(TWireQueue& queue, size_t wireBytes) {
        Y_ABORT_UNLESS(wireBytes <= queue.WireStaged - queue.WireCommitted, "committing more wire bytes than staged");

        size_t index = 0;
        for (size_t remaining = wireBytes; remaining; ++index) {
            Y_DEBUG_ABORT_UNLESS(index < queue.Spans.size());
            if (TContiguousSpan& front = queue.Spans[index]; front.size() <= remaining) {
                remaining -= front.size();
            } else {
                front = TContiguousSpan(front.data() + remaining, front.size() - remaining);
                break;
            }
        }
        queue.Spans.erase(queue.Spans.begin(), queue.Spans.begin() + index);
        queue.WireCommitted += wireBytes;

        const ui64 prevLogical = queue.LogicalCommitted;
        while (!queue.Segments.empty() && queue.Segments.front().WireEnd <= queue.WireCommitted) {
            queue.LogicalCommitted = queue.Segments.front().LogicalEnd;
            queue.Segments.pop_front();
        }
        if (!queue.Segments.empty() && queue.Segments.front().Raw) {
            // The written part of a raw segment is complete logical data; its wire start is not above WireCommitted.
            const TSegment& front = queue.Segments.front();
            const ui64 unwritten = front.WireEnd - queue.WireCommitted;
            Y_DEBUG_ABORT_UNLESS(unwritten <= front.LogicalEnd - queue.LogicalCommitted);
            queue.LogicalCommitted = front.LogicalEnd - unwritten;
        }
        while (!queue.Owned.empty() && queue.Owned.front().first <= queue.WireCommitted) {
            queue.Owned.pop_front();
        }
        Y_DEBUG_ABORT_UNLESS(queue.LogicalCommitted >= prevLogical);
        Y_DEBUG_ABORT_UNLESS(queue.WireCommitted < queue.WireStaged || queue.Spans.empty());
        return queue.LogicalCommitted - prevLogical;
    }

    void TV2CompressedOutput::WriteDescriptorChunk(char *dst, const TCompressedXdcBlock& descriptor) {
        const TChunkHeader header{
            .Length = static_cast<ui16>(sizeof(TCompressedXdcBlock)),
            .TypeChannel = TChunkHeader::kCompressedXdcBlock,
        };
        memcpy(dst, &header, sizeof(header));
        memcpy(dst + sizeof(header), &descriptor, sizeof(descriptor));
    }

    TRcBuf TV2CompressedOutput::MakeDescriptorChunk(const TCompressedXdcBlock& descriptor) {
        TRcBuf buffer = TRcBuf::Uninitialized(TV2Compression::XdcDescriptorSize);
        WriteDescriptorChunk(buffer.UnsafeGetDataMut(), descriptor);
        return buffer;
    }

    bool TV2CompressedOutput::FrontNeedsDescriptor(ui64 xdcPos) const {
        if (XdcRegions.empty()) {
            return false;
        }
        const TXdcRegion& region = XdcRegions.front();
        return region.Compressed && region.LogicalStart == xdcPos && !region.DescriptorEmitted;
    }

    void TV2CompressedOutput::DecideXdcRaw(TSpanCursor& xdc, ui64 xdcPos, size_t length) {
        Y_DEBUG_ABORT_UNLESS(xdcPos == XdcDecidedEnd);
        Y_DEBUG_ABORT_UNLESS(length);
        const ui64 wireStart = Xdc.WireStaged;
        xdc.Take(length, [&](TContiguousSpan span) { AppendRaw(Xdc, span); });
        if (!XdcRegions.empty() && !XdcRegions.back().Compressed && XdcRegions.back().LogicalEnd == xdcPos
                && XdcRegions.back().WireEnd == wireStart) {
            XdcRegions.back().LogicalEnd += length;
            XdcRegions.back().WireEnd += length;
        } else {
            XdcRegions.push_back(TXdcRegion{
                .LogicalStart = xdcPos,
                .LogicalEnd = xdcPos + length,
                .WireStart = wireStart,
                .WireEnd = wireStart + length,
            });
        }
        XdcDecidedEnd += length;
        Y_DEBUG_ABORT_UNLESS(Xdc.WireStaged == wireStart + length);
    }

    void TV2CompressedOutput::CompressXdcBlock(const TSpanCursor& pushCursor, TSpanCursor& xdc, TV2Codec& codec) {
        const ui64 start = XdcDecidedEnd;

        // Collect whole PUSH commands, starting with the undecided one at pushCursor; every later PUSH is undecided as
        // well because decisions advance in PUSH order.
        const size_t limit = xdc.Available(TV2Compression::MaxBlockSize);
        size_t length = 0;
        for (TSpanCursor look = pushCursor;;) {
            TChunkInfo chunk;
            if (!NextChunk(look, &chunk)) {
                break;
            }
            if (chunk.IsPush) {
                if (length + chunk.XdcBytes > limit) {
                    break;
                }
                length += chunk.XdcBytes;
                if (length == limit) {
                    break;
                }
            }
        }
        // The serializer emits a PUSH and its XDC bytes in the same call, so the first PUSH is always available.
        Y_ABORT_UNLESS(length, "XDC bytes of an undecided PUSH are missing");

        const size_t maxWire = TV2Compression::MaxAcceptableWireBytes(length, Settings.MinSavingsPerMille);
        if (maxWire > TV2Compression::XdcDescriptorSize) {
            char *scratch = codec.GetScratch(length);
            TSpanCursor gather = xdc;
            gather.CopyTo(scratch, length);

            const size_t capacity = maxWire - TV2Compression::XdcDescriptorSize + TV2Compression::CodecSlack;
            TRcBuf frame = TRcBuf::Uninitialized(capacity);
            const size_t encoded = codec.Compress(scratch, length, frame.UnsafeGetDataMut(), capacity, Settings.Level);
            if (encoded && TV2Compression::Accept(length, encoded + TV2Compression::XdcDescriptorSize,
                    Settings.MinSavingsPerMille)) {
                Y_DEBUG_ABORT_UNLESS(encoded < length);
                frame.TrimBack(encoded);
                xdc = gather;
                const ui64 wireStart = Xdc.WireStaged;
                AppendOwned(Xdc, std::move(frame), length);
                XdcRegions.push_back(TXdcRegion{
                    .LogicalStart = start,
                    .LogicalEnd = start + length,
                    .WireStart = wireStart,
                    .WireEnd = Xdc.WireStaged,
                    .Compressed = true,
                    .DescriptorEmitted = false,
                    .Descriptor = TCompressedXdcBlock{
                        .LogicalLength = static_cast<ui32>(length),
                        .EncodedLength = static_cast<ui32>(encoded),
                    },
                });
                XdcDecidedEnd += length;
                ++Stats.XdcBlocksCompressed;
                Stats.XdcBlockLogicalBytes += length;
                Stats.XdcBlockWireBytes += encoded + TV2Compression::XdcDescriptorSize;
                return;
            }
        }

        DecideXdcRaw(xdc, start, length);
        ++Stats.XdcBlocksMissed;
    }

    void TV2CompressedOutput::OnPushStaged(ui64 xdcPos, size_t length, ui64 mainWireEnd, bool descriptorStaged) {
        Y_DEBUG_ABORT_UNLESS(xdcPos == MainFramerXdcPos);
        Y_DEBUG_ABORT_UNLESS(xdcPos + length <= XdcDecidedEnd);
        Y_ABORT_UNLESS(!XdcRegions.empty());
        TXdcRegion& region = XdcRegions.front();
        Y_DEBUG_ABORT_UNLESS(region.LogicalStart <= xdcPos && xdcPos + length <= region.LogicalEnd);
        const ui64 end = xdcPos + length;
        if (region.Compressed) {
            // The descriptor goes right before the first PUSH of the block and nowhere else.
            Y_DEBUG_ABORT_UNLESS(descriptorStaged == (xdcPos == region.LogicalStart));
            Y_DEBUG_ABORT_UNLESS(!descriptorStaged || !region.DescriptorEmitted);
            region.DescriptorEmitted = region.DescriptorEmitted || descriptorStaged;
            if (end == region.LogicalEnd) {
                AddCredit(region.WireEnd, mainWireEnd);
            }
        } else {
            Y_DEBUG_ABORT_UNLESS(!descriptorStaged);
            AddCredit(region.WireStart + (end - region.LogicalStart), mainWireEnd);
        }
        if (end == region.LogicalEnd) {
            XdcRegions.pop_front();
        }
        MainFramerXdcPos = end;
    }

    void TV2CompressedOutput::AddCredit(ui64 xdcWireEnd, ui64 mainWireEnd) {
        if (!XdcCredit.empty()) {
            auto& back = XdcCredit.back();
            Y_DEBUG_ABORT_UNLESS(back.first <= xdcWireEnd && back.second <= mainWireEnd);
            if (back.second == mainWireEnd) {
                back.first = Max(back.first, xdcWireEnd);
                return;
            }
        }
        XdcCredit.emplace_back(xdcWireEnd, mainWireEnd);
    }

    TV2CompressedOutput::TV2CompressedOutput(TV2CompressionMode mode, TV2CompressionSenderSettings settings)
        : Mode(mode)
        , Settings(settings)
    {}

    TV2CompressedOutput::~TV2CompressedOutput() = default;

    size_t TV2CompressedOutput::StageChunkRaw(TSpanCursor& mainIn, TSpanCursor& xdcIn, const TChunkInfo& chunk) {
        size_t framed = chunk.MainBytes;
        const ui64 xdcPos = MainFramerXdcPos;
        bool descriptor = false;
        if (chunk.IsPush) {
            if (xdcPos >= XdcDecidedEnd) {
                Y_DEBUG_ABORT_UNLESS(xdcPos == XdcDecidedEnd);
                DecideXdcRaw(xdcIn, xdcPos, chunk.XdcBytes);
            } else if (FrontNeedsDescriptor(xdcPos)) {
                AppendOwned(Main, MakeDescriptorChunk(XdcRegions.front().Descriptor), 0);
                framed += TV2Compression::XdcDescriptorSize;
                descriptor = true;
            }
        }
        mainIn.Take(chunk.MainBytes, [&](TContiguousSpan span) { AppendRaw(Main, span); });
        if (chunk.IsPush) {
            OnPushStaged(xdcPos, chunk.XdcBytes, Main.WireStaged, descriptor);
        }
        return framed;
    }

    bool TV2CompressedOutput::StageRaw(std::vector<TContiguousSpan>& mainLogical,
            std::vector<TContiguousSpan>& xdcLogical, size_t cap) {
        TSpanCursor mainIn(mainLogical);
        TSpanCursor xdcIn(xdcLogical);
        size_t mainBytes = 0;
        size_t xdcBytes = 0;
        bool staged = false;
        for (;;) {
            TSpanCursor next = mainIn;
            TChunkInfo chunk;
            if (!NextChunk(next, &chunk)) {
                break;
            }
            const ui64 xdcPos = MainFramerXdcPos;
            const bool undecided = chunk.IsPush && xdcPos >= XdcDecidedEnd;
            const size_t framed = chunk.MainBytes
                + (chunk.IsPush && !undecided && FrontNeedsDescriptor(xdcPos) ? TV2Compression::XdcDescriptorSize : 0);
            const size_t xdcNew = undecided ? chunk.XdcBytes : 0;
            if (staged && (mainBytes + framed > cap || xdcBytes + xdcNew > cap)) {
                break;
            }
            const size_t stagedFramed = StageChunkRaw(mainIn, xdcIn, chunk);
            Y_DEBUG_ABORT_UNLESS(stagedFramed == framed);
            mainBytes += stagedFramed;
            xdcBytes += xdcNew;
            staged = true;
        }
        mainIn.Commit();
        xdcIn.Commit();
        if (staged) {
            ++Stats.RawStages;
            Stats.RawStagedMainBytes += mainBytes;
        }
        return staged;
    }

    bool TV2CompressedOutput::CompressStep(std::vector<TContiguousSpan>& mainLogical,
            std::vector<TContiguousSpan>& xdcLogical, TV2Codec& codec) {
        TSpanCursor mainIn(mainLogical);
        TSpanCursor xdcIn(xdcLogical);
        if (mainIn.Empty()) {
            return false;
        }

        struct TPlanItem {
            TChunkInfo Chunk;
            ui64 XdcPos = 0;
            bool HasDescriptor = false;
            TCompressedXdcBlock Descriptor{};
        };
        std::vector<TPlanItem> plan;
        size_t framed = 0;
        size_t descriptorBytes = 0;
        ui64 xdcPos = MainFramerXdcPos;
        size_t regionIndex = 0;
        std::optional<TChunkInfo> oversized;

        for (TSpanCursor look = mainIn;;) {
            TSpanCursor next = look;
            TChunkInfo chunk;
            if (!NextChunk(next, &chunk)) {
                break;
            }
            TPlanItem item{.Chunk = chunk, .XdcPos = xdcPos};
            size_t cost = chunk.MainBytes;
            bool decideRaw = false;
            if (chunk.IsPush) {
                if (xdcPos >= XdcDecidedEnd) {
                    Y_DEBUG_ABORT_UNLESS(xdcPos == XdcDecidedEnd);
                    if (Mode.Xdc) {
                        if (!plan.empty() && framed + cost + TV2Compression::XdcDescriptorSize
                                > TV2Compression::MaxBlockSize) {
                            // This batch ends before the PUSH anyway.
                            break;
                        }
                        // The XDC block has to be decided before its first PUSH can be framed (the descriptor goes
                        // in front of it); the chunks planned so far go into the next batch.
                        CompressXdcBlock(look, xdcIn, codec);
                        xdcIn.Commit();
                        return true;
                    }
                    decideRaw = true;
                } else if (Mode.Xdc) {
                    for (;; ++regionIndex) {
                        Y_ABORT_UNLESS(regionIndex < XdcRegions.size());
                        if (xdcPos < XdcRegions[regionIndex].LogicalEnd) {
                            break;
                        }
                    }
                    const TXdcRegion& region = XdcRegions[regionIndex];
                    if (region.Compressed && region.LogicalStart == xdcPos && !region.DescriptorEmitted) {
                        item.HasDescriptor = true;
                        item.Descriptor = region.Descriptor;
                        cost += TV2Compression::XdcDescriptorSize;
                    }
                }
            }
            if (framed + cost > TV2Compression::MaxBlockSize) {
                if (plan.empty()) {
                    oversized = chunk;
                }
                break;
            }
            if (decideRaw) {
                DecideXdcRaw(xdcIn, xdcPos, chunk.XdcBytes);
            }
            plan.push_back(item);
            framed += cost;
            descriptorBytes += item.HasDescriptor ? TV2Compression::XdcDescriptorSize : 0;
            xdcPos += chunk.XdcBytes;
            look = next;
        }

        if (plan.empty()) {
            if (oversized) {
                // A chunk that does not fit a block alone (with its descriptor) can only go raw.
                StageChunkRaw(mainIn, xdcIn, *oversized);
            }
            mainIn.Commit();
            xdcIn.Commit();
            return oversized.has_value();
        }

        const size_t logical = framed - descriptorBytes;
        const size_t maxWire = TV2Compression::MaxAcceptableWireBytes(framed, Settings.MinSavingsPerMille);
        if (maxWire > sizeof(TChunkHeader)) {
            char *scratch = codec.GetScratch(framed);
            char *p = scratch;
            TSpanCursor gather = mainIn;
            for (const TPlanItem& item : plan) {
                if (item.HasDescriptor) {
                    WriteDescriptorChunk(p, item.Descriptor);
                    p += TV2Compression::XdcDescriptorSize;
                }
                gather.CopyTo(p, item.Chunk.MainBytes);
                p += item.Chunk.MainBytes;
            }
            Y_DEBUG_ABORT_UNLESS(p == scratch + framed);

            TRcBuf wrapper = TRcBuf::Uninitialized(maxWire + TV2Compression::CodecSlack);
            char *w = wrapper.UnsafeGetDataMut();
            const size_t encoded = codec.Compress(scratch, framed, w + sizeof(TChunkHeader),
                maxWire - sizeof(TChunkHeader) + TV2Compression::CodecSlack, Settings.Level);
            if (encoded && TV2Compression::Accept(framed, sizeof(TChunkHeader) + encoded,
                    Settings.MinSavingsPerMille)) {
                Y_DEBUG_ABORT_UNLESS(encoded <= Max<ui16>());
                const TChunkHeader header{
                    .Length = static_cast<ui16>(encoded),
                    .TypeChannel = TChunkHeader::kCompressedChunk,
                };
                memcpy(w, &header, sizeof(header));
                wrapper.TrimBack(sizeof(TChunkHeader) + encoded);
                mainIn = gather;
                AppendOwned(Main, std::move(wrapper), logical);
                // The receiver sees every PUSH of the batch only once the whole wrapper has arrived.
                const ui64 wireEnd = Main.WireStaged;
                for (const TPlanItem& item : plan) {
                    if (item.Chunk.IsPush) {
                        OnPushStaged(item.XdcPos, item.Chunk.XdcBytes, wireEnd, item.HasDescriptor);
                    }
                }
                mainIn.Commit();
                xdcIn.Commit();
                ++Stats.MainBatchesCompressed;
                Stats.MainBatchLogicalBytes += logical;
                Stats.MainBatchWireBytes += sizeof(TChunkHeader) + encoded;
                return true;
            }
        }

        for (const TPlanItem& item : plan) {
            const size_t staged = StageChunkRaw(mainIn, xdcIn, item.Chunk);
            Y_DEBUG_ABORT_UNLESS(staged == item.Chunk.MainBytes
                + (item.HasDescriptor ? TV2Compression::XdcDescriptorSize : 0));
            Y_UNUSED(staged);
        }
        mainIn.Commit();
        xdcIn.Commit();
        ++Stats.MainBatchesMissed;
        return true;
    }

    size_t TV2CompressedOutput::PrepareMainWrite(TContiguousSpan *out, size_t maxSpans, size_t *bytes) {
        const size_t n = Min(maxSpans, Main.Spans.size());
        size_t total = 0;
        for (size_t i = 0; i < n; ++i) {
            out[i] = Main.Spans[i];
            total += out[i].size();
        }
        *bytes = total;
        MainSubmittedEnd = Max<ui64>(MainSubmittedEnd, Main.WireCommitted + total);
        return n;
    }

    size_t TV2CompressedOutput::PrepareXdcWrite(TContiguousSpan *out, size_t maxSpans, size_t *bytes) {
        while (!XdcCredit.empty() && XdcCredit.front().second <= MainSubmittedEnd) {
            XdcAllowed = Max(XdcAllowed, XdcCredit.front().first);
            XdcCredit.pop_front();
        }
        Y_DEBUG_ABORT_UNLESS(XdcAllowed <= Xdc.WireStaged);
        Y_DEBUG_ABORT_UNLESS(Xdc.WireCommitted <= XdcAllowed);
        size_t limit = XdcAllowed > Xdc.WireCommitted ? XdcAllowed - Xdc.WireCommitted : 0;
        size_t n = 0;
        size_t total = 0;
        for (const TContiguousSpan& span : Xdc.Spans) {
            if (n == maxSpans || !limit) {
                break;
            }
            const size_t take = Min(span.size(), limit);
            out[n++] = TContiguousSpan(span.data(), take);
            total += take;
            limit -= take;
        }
        *bytes = total;
        return n;
    }

    size_t TV2CompressedOutput::CommitMain(size_t wireBytes) {
        const size_t logical = Commit(Main, wireBytes);
        Stats.MainWireCommitted = Main.WireCommitted;
        Stats.MainLogicalCommitted = Main.LogicalCommitted;
        return logical;
    }

    size_t TV2CompressedOutput::CommitXdc(size_t wireBytes) {
        Y_DEBUG_ABORT_UNLESS(Xdc.WireCommitted + wireBytes <= XdcAllowed);
        const size_t logical = Commit(Xdc, wireBytes);
        Stats.XdcWireCommitted = Xdc.WireCommitted;
        Stats.XdcLogicalCommitted = Xdc.LogicalCommitted;
        return logical;
    }

} // NActors
