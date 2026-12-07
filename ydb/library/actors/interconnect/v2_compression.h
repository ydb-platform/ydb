#pragma once

#include <ydb/library/actors/util/rc_buf.h>

#include <util/generic/noncopyable.h>
#include <util/system/types.h>

#include <deque>
#include <vector>

struct ZSTD_CCtx_s;
struct ZSTD_DCtx_s;

namespace NActors {

    // ICv2 stream compression.
    //
    // Wire model. The serializer produces a *logical* main stream (a sequence of complete TChunkHeader chunks) and,
    // with XDC, a logical XDC stream (the concatenation of the payloads of all kXdcPush commands, in main-stream
    // order). Compression is applied after serialization by TV2CompressedOutput, which turns the logical streams
    // into *wire* streams:
    //
    //   * Main. Runs of complete ordinary chunks may be replaced by one kCompressedChunk whose payload is a single
    //     independent ZSTD frame (with content size) that expands to at most MaxBlockSize bytes of complete chunks.
    //     The receiver parses the expanded bytes exactly like raw stream bytes.
    //
    //   * XDC. A run of consecutive (in main-stream order) kXdcPush commands covering logical XDC bytes [X, X + L)
    //     may be sent as one ZSTD frame of E bytes on the XDC socket. The main stream then carries a
    //     kCompressedXdcBlock chunk (payload: TCompressedXdcBlock{L, E}) right before the first PUSH of the run; the
    //     PUSH commands that follow cover exactly L bytes and give the destinations the frame expands into.
    //
    // The *framed* main stream is the logical stream with kCompressedXdcBlock descriptors inserted; it is what the
    // receiver's chunk parser sees after expanding kCompressedChunk wrappers. Descriptors have no logical bytes.
    //
    // Event checksums are computed over logical bytes and need no change.

#pragma pack(push, 1)
    struct TCompressedXdcBlock {
        ui32 LogicalLength; // L: bytes covered by the PUSH commands following this descriptor
        ui32 EncodedLength; // E: size of the ZSTD frame on the XDC stream
    };
#pragma pack(pop)

    static_assert(sizeof(TCompressedXdcBlock) == 8);

    struct TV2Compression {
        // Upper bound for the uncompressed content of one kCompressedChunk frame and of one XDC block.
        static constexpr size_t MaxBlockSize = 65535;

        // Size of the kCompressedXdcBlock chunk on the main stream (TChunkHeader + TCompressedXdcBlock).
        static constexpr size_t XdcDescriptorSize = 4 + sizeof(TCompressedXdcBlock);

        // Extra output capacity given to the codec beyond the largest acceptable frame. ZSTD reserves bit-stream
        // slack while encoding, so a frame that would just meet the threshold may fail to fit into exactly that
        // capacity; acceptance is decided on the real frame size instead.
        static constexpr size_t CodecSlack = 32;

        // Largest wire size that still meets the savings threshold for `logicalBytes` of input, or 0 when no wire
        // size qualifies. A wire size W is accepted iff W < logicalBytes and
        // (logicalBytes - W) * 1000 >= minSavingsPerMille * logicalBytes. Ties (W == logicalBytes) go raw.
        // minSavingsPerMille is clamped to 1000.
        static size_t MaxAcceptableWireBytes(size_t logicalBytes, ui32 minSavingsPerMille);

        static bool Accept(size_t logicalBytes, size_t wireBytes, ui32 minSavingsPerMille) {
            return wireBytes && wireBytes <= MaxAcceptableWireBytes(logicalBytes, minSavingsPerMille);
        }
    };

    // Negotiated compression mode of a session (both directions use the same mode; level and savings threshold
    // are local sender choices).
    struct TV2CompressionMode {
        bool Main = false; // kCompressedChunk may be sent and received
        bool Xdc = false; // kCompressedXdcBlock may be sent and received; implies Main and an active XDC socket

        explicit operator bool() const { return Main; }
    };

    struct TV2CompressionSenderSettings {
        int Level = 1; // signed ZSTD level, clamped to [ZSTD_minCLevel(), ZSTD_maxCLevel()]
        ui32 MinSavingsPerMille = 125; // see TV2Compression::MaxAcceptableWireBytes
    };

    // ZSTD contexts and scratch, reused by one worker thread for every session it serves. Not thread-safe.
    class TV2Codec : TNonCopyable {
        ZSTD_CCtx_s *CCtx = nullptr;
        ZSTD_DCtx_s *DCtx = nullptr;
        std::vector<char> Scratch;

    public:
        TV2Codec();
        ~TV2Codec();

        // Contiguous scratch of at least `size` bytes, valid until the next GetScratch call. Used to gather
        // scattered input before compressing and as a decompression target.
        char *GetScratch(size_t size);

        // Compresses `size` contiguous bytes as one independent ZSTD frame that records its content size. Returns
        // the frame size, or 0 when the frame does not fit into dstCapacity (a miss, not an error).
        size_t Compress(const char *src, size_t size, char *dst, size_t dstCapacity, int level);

        // Returns the content size of `src` if it is exactly one complete ZSTD frame (no trailing bytes, no
        // skippable frame, no dictionary) whose declared content size is in [1, maxContentSize]; 0 otherwise.
        size_t GetFrameContentSize(const char *src, size_t size, size_t maxContentSize);

        // Decompresses `src` into exactly `expected` bytes at dst. Returns false on any error or size mismatch.
        bool Decompress(const char *src, size_t size, char *dst, size_t expected);
    };

    // Sender-side staging for one compressed session. Owned by the engine's TSession and used only from the worker
    // thread that currently owns the session.
    //
    // Inputs are the session's *unstaged* logical span vectors filled by TEventSerializer::ProduceOutputStream
    // (mainLogical = TSession::OutgoingSpans, xdcLogical = TSession::XdcOutgoingSpans). Staging consumes bytes from
    // their front; the serializer keeps appending at the back. The logical main stream always consists of complete
    // chunks (every ProduceOutputStream call emits whole chunks), and staging always moves whole chunks.
    //
    // Raw-staged spans keep pointing into serializer-owned memory; that memory stays alive until the matching
    // logical bytes are reported through TEventSerializer::CommitProducedBytes, which the engine does with the
    // values returned by CommitMain / CommitXdc. Compressed wrappers and descriptors are owned here and released
    // once their wire bytes are committed.
    class TV2CompressedOutput : TNonCopyable {
    public:
        struct TStats {
            ui64 MainLogicalCommitted = 0; // logical main bytes whose wire bytes were completely written
            ui64 MainWireCommitted = 0;
            ui64 XdcLogicalCommitted = 0;
            ui64 XdcWireCommitted = 0;
            ui64 MainBatchesCompressed = 0; // kCompressedChunk wrappers staged
            ui64 MainBatchesMissed = 0; // batches that missed the savings threshold and went raw
            ui64 MainBatchLogicalBytes = 0; // logical bytes put into compressed wrappers
            ui64 MainBatchWireBytes = 0; // wire bytes of those wrappers (header + frame)
            ui64 XdcBlocksCompressed = 0;
            ui64 XdcBlocksMissed = 0;
            ui64 XdcBlockLogicalBytes = 0;
            ui64 XdcBlockWireBytes = 0; // frame bytes plus descriptor chunk bytes
            ui64 RawStages = 0; // StageRaw calls that staged something
            ui64 RawStagedMainBytes = 0; // framed main bytes staged by StageRaw (including descriptors)
        };

    private:
        struct TSegment {
            ui64 WireEnd = 0;
            ui64 LogicalEnd = 0;
            bool Raw = false; // wire bytes map 1:1 to logical bytes, so partial writes complete logical bytes
        };

        struct TWireQueue {
            std::vector<TContiguousSpan> Spans; // unsent wire bytes; the front is the next byte to write
            std::deque<std::pair<ui64, TRcBuf>> Owned; // (wire end offset, buffer) of owned wrapper/descriptor bytes
            std::deque<TSegment> Segments; // wire -> logical map of staged, not completely committed bytes
            ui64 WireStaged = 0;
            ui64 LogicalStaged = 0;
            ui64 WireCommitted = 0;
            ui64 LogicalCommitted = 0;
        };

        // A decided part of the logical XDC stream that the main framer has not passed completely yet.
        struct TXdcRegion {
            ui64 LogicalStart = 0;
            ui64 LogicalEnd = 0;
            ui64 WireStart = 0;
            ui64 WireEnd = 0;
            bool Compressed = false;
            bool DescriptorEmitted = false;
            TCompressedXdcBlock Descriptor{};
        };

        const TV2CompressionMode Mode;
        const TV2CompressionSenderSettings Settings;

        TWireQueue Main;
        TWireQueue Xdc;

        // Logical XDC offset of the next kXdcPush the main framer will stage (sum of staged PUSH lengths).
        ui64 MainFramerXdcPos = 0;
        // End of the decided part of the logical XDC stream; equals the logical XDC bytes consumed from xdcLogical.
        ui64 XdcDecidedEnd = 0;
        std::deque<TXdcRegion> XdcRegions;

        // XDC send credit: XDC wire bytes up to .first may be written once the submitted main wire range reaches
        // .second (the main wire end of the last PUSH covering them, or of the whole wrapper containing it).
        std::deque<std::pair<ui64, ui64>> XdcCredit;
        ui64 XdcAllowed = 0;
        ui64 MainSubmittedEnd = 0;

        TStats Stats;

        // Read position in a span vector (see v2_compression.cpp); consumed bytes are erased on Commit().
        struct TSpanCursor;
        // Geometry of one chunk of the logical main stream.
        struct TChunkInfo;

        static bool NextChunk(TSpanCursor& cursor, TChunkInfo *chunk);
        static void AppendRaw(TWireQueue& queue, TContiguousSpan span);
        static void AppendOwned(TWireQueue& queue, TRcBuf buffer, ui64 logicalBytes);
        static size_t Commit(TWireQueue& queue, size_t wireBytes);
        static TRcBuf MakeDescriptorChunk(const TCompressedXdcBlock& descriptor);
        static void WriteDescriptorChunk(char *dst, const TCompressedXdcBlock& descriptor);

        bool FrontNeedsDescriptor(ui64 xdcPos) const;
        void DecideXdcRaw(TSpanCursor& xdc, ui64 xdcPos, size_t length);
        void CompressXdcBlock(const TSpanCursor& pushCursor, TSpanCursor& xdc, TV2Codec& codec);
        size_t StageChunkRaw(TSpanCursor& mainIn, TSpanCursor& xdcIn, const TChunkInfo& chunk);
        void OnPushStaged(ui64 xdcPos, size_t length, ui64 mainWireEnd, bool descriptorStaged);
        void AddCredit(ui64 xdcWireEnd, ui64 mainWireEnd);

    public:
        TV2CompressedOutput(TV2CompressionMode mode, TV2CompressionSenderSettings settings);
        ~TV2CompressedOutput();

        const TV2CompressionMode& GetMode() const { return Mode; }

        // Latency path for an idle socket: moves whole chunks raw from mainLogical to the main wire queue. Stages
        // at least one chunk (when available) and stops before a chunk that would push the framed main bytes staged
        // by this call above `cap`, or the XDC bytes newly decided by this call above `cap`. PUSH commands whose XDC
        // bytes are still undecided are decided raw. A PUSH that opens an XDC block compressed earlier gets its
        // kCompressedXdcBlock descriptor staged right before it. Returns true if anything was staged.
        bool StageRaw(std::vector<TContiguousSpan>& mainLogical, std::vector<TContiguousSpan>& xdcLogical,
            size_t cap);

        // Overlap path, used only while a write is outstanding on either socket of the session. Performs one
        // bounded unit of work and returns true if it did anything (false only when mainLogical is empty):
        //   * if XDC compression is on and the next main batch would reach a PUSH whose XDC bytes are undecided,
        //     compresses the next XDC block (up to MaxBlockSize logical bytes over whole PUSH commands, starting at
        //     that PUSH) and decides it compressed or raw (savings counted with the descriptor chunk included);
        //   * otherwise compresses the next main batch (whole chunks, at most MaxBlockSize framed bytes) into one
        //     kCompressedChunk wrapper, or stages the batch raw when it misses the savings threshold.
        bool CompressStep(std::vector<TContiguousSpan>& mainLogical, std::vector<TContiguousSpan>& xdcLogical,
            TV2Codec& codec);

        bool HasMainWireData() const { return !Main.Spans.empty(); }
        bool HasXdcWireData() const { return !Xdc.Spans.empty(); }

        // Fills `out` with up to maxSpans spans from the head of the main wire queue (all of them, never splitting a
        // span) and returns the number of spans; *bytes receives their total size. Records the end of this range as
        // the submitted main frontier for XDC credit. Call only when no main write is outstanding.
        size_t PrepareMainWrite(TContiguousSpan *out, size_t maxSpans, size_t *bytes);

        // Same for the XDC wire queue, limited to the bytes covered by XDC send credit (may split a span). Call only
        // when no XDC write is outstanding.
        size_t PrepareXdcWrite(TContiguousSpan *out, size_t maxSpans, size_t *bytes);

        // Wire bytes written by a completed write (possibly short). Drops them from the wire queue, releases owned
        // buffers that are fully written, and returns the number of logical bytes that became complete: raw bytes
        // complete as written, a wrapper's logical bytes complete only with its last wire byte.
        size_t CommitMain(size_t wireBytes);
        size_t CommitXdc(size_t wireBytes);

        const TStats& GetStats() const { return Stats; }
    };

} // NActors
