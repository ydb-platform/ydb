#include <library/cpp/testing/unittest/registar.h>
#include <ydb/library/actors/core/events.h>
#include <ydb/library/actors/core/event_pb.h>
#include <ydb/library/actors/interconnect/v2_compression.h>
#include <ydb/library/actors/interconnect/v2_event_serializer.h>
#include <ydb/library/actors/interconnect/v2_serialize_window.h>
#include <ydb/library/actors/protos/interconnect.pb.h>
#include <ydb/library/actors/protos/unittests.pb.h>

#include <util/string/cast.h>

#include <array>
#include <cstring>
#include <memory>
#include <vector>

using namespace NActors;

namespace NActors {
    struct TEventDeserializerTestPeer {
        static bool ReserveXdc(TEventDeserializer& receiver, ui16 channel, ui16 bytes) {
            return receiver.ApplyXdcPush(channel, bytes);
        }
    };
}

namespace {

    using TChunkHeader = TEventSerializer::TChunkHeader;
    using TXdcSection = TEventSerializer::TXdcSection;

    struct TEvCompressionTest {
        enum {
            EvTest = EventSpaceBegin(TEvents::ES_PRIVATE) + 17,
        };

        struct TEvProto : TEventPB<TEvProto, TMessageWithPayload, EvTest> {};
    };

    enum class EData {
        Repetitive,
        Random,
    };

    TString MakeData(EData kind, ui64 seed, size_t len) {
        TString s = TString::Uninitialized(len);
        char *p = s.Detach();
        if (kind == EData::Repetitive) {
            for (size_t i = 0; i < len; ++i) {
                p[i] = static_cast<char>('a' + (i / 7 + seed) % 26);
            }
        } else {
            ui64 x = seed * 0x9E3779B97F4A7C15ull + 1;
            for (size_t i = 0; i < len; ++i) {
                x ^= x << 13;
                x ^= x >> 7;
                x ^= x << 17;
                p[i] = static_cast<char>(x >> 24);
            }
        }
        return s;
    }

    std::unique_ptr<IEventHandle> MakeEvent(ui16 channel, ui64 index, EData kind, size_t dataLen, size_t payloadLen) {
        auto ev = std::make_unique<TEvCompressionTest::TEvProto>();
        ev->Record.SetMeta(ToString(index));
        ev->Record.AddSomeData(MakeData(kind, index * 2, dataLen));
        if (payloadLen) {
            ev->AddPayload(TRope(MakeData(kind, index * 2 + 1, payloadLen)));
        }
        return std::make_unique<IEventHandle>(TActorId(2, 3, 4, 5), TActorId(1, 2, 3, static_cast<ui32>(index)),
            ev.release(), IEventHandle::MakeFlags(channel, 0), index /*cookie*/);
    }

    void CheckEvent(IEventHandle& h, EData kind, size_t dataLen, size_t payloadLen) {
        const ui64 index = h.Cookie;
        UNIT_ASSERT_VALUES_EQUAL(h.Type, static_cast<ui32>(TEvCompressionTest::EvTest));
        UNIT_ASSERT(h.Sender == TActorId(1, 2, 3, static_cast<ui32>(index)));
        UNIT_ASSERT(h.Recipient == TActorId(2, 3, 4, 5));
        auto& out = *h.Get<TEvCompressionTest::TEvProto>();
        UNIT_ASSERT_VALUES_EQUAL(out.Record.GetMeta(), ToString(index));
        UNIT_ASSERT_VALUES_EQUAL(out.Record.SomeDataSize(), 1);
        UNIT_ASSERT(out.Record.GetSomeData(0) == MakeData(kind, index * 2, dataLen));
        UNIT_ASSERT_VALUES_EQUAL(out.GetPayloadCount(), payloadLen ? 1u : 0u);
        if (payloadLen) {
            UNIT_ASSERT(out.GetPayload(0).ConvertToString() == MakeData(kind, index * 2 + 1, payloadLen));
        }
    }

    TString ConcatSpans(const std::vector<TContiguousSpan>& spans) {
        TString out;
        for (const TContiguousSpan& span : spans) {
            out.append(span.data(), span.size());
        }
        return out;
    }

    struct TChunk {
        size_t Offset = 0;
        TChunkHeader Header{};
    };

    // Splits a stream of complete chunks (logical, framed, or raw wire) into chunk headers.
    std::vector<TChunk> ParseChunks(TStringBuf stream) {
        std::vector<TChunk> res;
        for (size_t pos = 0; pos < stream.size();) {
            UNIT_ASSERT(stream.size() - pos >= sizeof(TChunkHeader));
            TChunk chunk{.Offset = pos};
            memcpy(&chunk.Header, stream.data() + pos, sizeof(TChunkHeader));
            const size_t size = chunk.Header.GetMainChannelLength();
            UNIT_ASSERT(pos + size <= stream.size());
            res.push_back(chunk);
            pos += size;
        }
        return res;
    }

    // Replaces every kCompressedChunk of a main wire stream with its expanded content.
    TString ExpandWire(TStringBuf wire) {
        TV2Codec codec;
        TString framed;
        for (const TChunk& chunk : ParseChunks(wire)) {
            const char *p = wire.data() + chunk.Offset;
            const size_t size = chunk.Header.GetMainChannelLength();
            if (chunk.Header.TypeChannel == TChunkHeader::kCompressedChunk) {
                const char *frame = p + sizeof(TChunkHeader);
                const size_t content = codec.GetFrameContentSize(frame, chunk.Header.Length,
                    TV2Compression::MaxBlockSize);
                UNIT_ASSERT(content);
                TString expanded = TString::Uninitialized(content);
                UNIT_ASSERT(codec.Decompress(frame, chunk.Header.Length, expanded.Detach(), content));
                framed += expanded;
            } else {
                framed.append(p, size);
            }
        }
        return framed;
    }

    TString CompressFrame(TStringBuf data, int level = 1) {
        TV2Codec codec;
        TString out = TString::Uninitialized(data.size() * 2 + 1024);
        const size_t n = codec.Compress(data.data(), data.size(), out.Detach(), out.size(), level);
        UNIT_ASSERT(n);
        out.resize(n);
        return out;
    }

    TString MakeChunk(ui16 typeChannel, TStringBuf payload) {
        const TChunkHeader header{
            .Length = static_cast<ui16>(payload.size()),
            .TypeChannel = typeChannel,
        };
        TString s(reinterpret_cast<const char*>(&header), sizeof(header));
        s.append(payload.data(), payload.size());
        return s;
    }

    TString MakeWrapper(TStringBuf frame) {
        return MakeChunk(TChunkHeader::kCompressedChunk, frame);
    }

    TString MakeDescriptor(ui32 logical, ui32 encoded) {
        const TCompressedXdcBlock block{.LogicalLength = logical, .EncodedLength = encoded};
        return MakeChunk(TChunkHeader::kCompressedXdcBlock,
            TStringBuf(reinterpret_cast<const char*>(&block), sizeof(block)));
    }

    TString MakeDeclare(ui16 channel, ui32 size) {
        const TXdcSection section{.Headroom = 0, .Size = size, .Tailroom = 0, .Alignment = 0, .Flags = 0};
        return MakeChunk(TChunkHeader::kXdcDeclare | channel,
            TStringBuf(reinterpret_cast<const char*>(&section), sizeof(section)));
    }

    TString MakePush(ui16 channel, ui16 length) {
        const TChunkHeader header{
            .Length = length,
            .TypeChannel = static_cast<ui16>(TChunkHeader::kXdcPush | channel),
        };
        return TString(reinterpret_cast<const char*>(&header), sizeof(header));
    }

    // Sender side of one session: serializer -> TV2CompressedOutput -> "sockets" (strings).
    struct TSender {
        const bool UseXdc;
        TEventSerializer Serializer;
        TV2CompressedOutput Output;
        TV2Codec Codec;
        std::vector<TRcBuf> Buffers;
        std::vector<TContiguousSpan> MainLogical;
        std::vector<TContiguousSpan> XdcLogical;
        TString MainWire;
        TString XdcWire;

        TSender(TV2CompressionMode mode, bool useXdc, TV2CompressionSenderSettings settings = {})
            : UseXdc(useXdc)
            , Serializer(/*checksumming=*/true, useXdc)
            , Output(mode, settings)
        {}

        void Push(std::unique_ptr<IEventHandle> ev) {
            Serializer.Push(std::move(ev));
        }

        void Produce() {
            for (;;) {
                TRcBuf mainBuffer = TRcBuf::Uninitialized(65536);
                TRcBuf xdcBuffer = TRcBuf::Uninitialized(65536);
                const size_t produced = UseXdc
                    ? Serializer.ProduceOutputStream(mainBuffer, &MainLogical, &xdcBuffer, &XdcLogical)
                    : Serializer.ProduceOutputStream(mainBuffer, &MainLogical);
                Buffers.push_back(std::move(mainBuffer));
                Buffers.push_back(std::move(xdcBuffer));
                if (!produced) {
                    break;
                }
            }
            Serializer.IssueMainBytes(Serializer.GetCumulativeProducedMain());
        }

        size_t Write(const std::vector<TContiguousSpan>& spans, size_t limit, bool xdc) {
            TString& wire = xdc ? XdcWire : MainWire;
            size_t written = 0;
            for (size_t i = 0; i < Min<size_t>(64, spans.size()) && written < limit; ++i) {
                const size_t take = Min(spans[i].size(), limit - written);
                wire.append(spans[i].data(), take);
                written += take;
            }
            if (written) {
                const size_t logical = xdc ? Output.CommitXdc(written) : Output.CommitMain(written);
                Serializer.CommitProducedBytes(xdc ? 0 : logical, xdc ? logical : 0);
            }
            return written;
        }

        size_t IssueMainWrite() {
            const auto& spans = Output.GetMainWireSpans();
            size_t bytes = 0;
            for (size_t i = 0; i < Min<size_t>(64, spans.size()); ++i) {
                bytes += spans[i].size();
            }
            Output.IssueMainBytes(MainWire.size() + bytes);
            return bytes;
        }

        size_t WriteMain(size_t limit = Max<size_t>()) {
            return Write(Output.GetMainWireSpans(), Min(limit, IssueMainWrite()), false);
        }

        size_t WriteXdc(size_t limit = Max<size_t>()) {
            const size_t credit = Output.GetXdcAllowedToSend() - XdcWire.size();
            return Write(Output.GetXdcWireSpans(), Min(limit, credit), true);
        }

        bool CompressStep(size_t mainWireRoom = Max<size_t>()) {
            return Output.CompressStep(MainLogical, XdcLogical, Codec, mainWireRoom).LogicalBytes != 0;
        }

        // Engine-like loop: one compression step, then whatever both sockets accept (in `piece`-sized writes).
        void Drain(size_t piece = Max<size_t>()) {
            for (;;) {
                bool progress = CompressStep();
                progress |= WriteMain(piece) != 0;
                progress |= WriteXdc(piece) != 0;
                if (!progress) {
                    break;
                }
            }
            CheckFlushed();
        }

        void CheckFlushed() {
            UNIT_ASSERT(ConcatSpans(MainLogical).empty());
            UNIT_ASSERT(ConcatSpans(XdcLogical).empty());
            UNIT_ASSERT(Output.GetMainWireSpans().empty());
            UNIT_ASSERT(Output.GetXdcWireSpans().empty());
            UNIT_ASSERT_VALUES_EQUAL(Serializer.GetCumulativeCommittedMain(), Serializer.GetCumulativeProducedMain());
            UNIT_ASSERT_VALUES_EQUAL(Serializer.GetCumulativeCommittedXdc(), Serializer.GetCumulativeProducedXdc());
            UNIT_ASSERT_VALUES_EQUAL(Output.GetPendingMainWireBytes(Serializer.GetCumulativeProducedMain()), 0u);
        }
    };

    struct TReceiver : TEventDeserializer::IEventProcessor {
        TEventDeserializer Deserializer{TScopeId{}};
        TV2Codec Codec;
        std::vector<std::unique_ptr<IEventHandle>> Events;
        size_t XdcPos = 0;

        explicit TReceiver(TV2CompressionMode mode) {
            Deserializer.EnableCompression(mode);
        }

        void PushEvent(std::unique_ptr<IEventHandle> ev) override {
            Events.push_back(std::move(ev));
        }

        void Process(NActorsInterconnect::TSystemPayloadV2&) override {}

        void PushMain(TStringBuf data) {
            Deserializer.Push(TRcBuf::Copy(data.data(), data.size()), this, {}, &Codec);
        }

        // Reads xdc[XdcPos..] the way the engine does (readv into the offered destinations), at most `piece` bytes
        // per read and at most `maxReads` reads.
        void FeedXdc(TStringBuf xdc, size_t piece = Max<size_t>(), size_t maxReads = Max<size_t>()) {
            for (size_t reads = 0; reads < maxReads && XdcPos < xdc.size() && Deserializer.HasXdcReadPending();
                    ++reads) {
                std::array<TIoVec, 64> iov;
                const size_t n = Deserializer.PrepareXdcReadv(iov.data(), iov.size(), Min(piece, xdc.size() - XdcPos));
                if (!n) {
                    break;
                }
                size_t total = 0;
                for (size_t i = 0; i < n; ++i) {
                    UNIT_ASSERT(XdcPos + iov[i].Size <= xdc.size());
                    memcpy(iov[i].Data, xdc.data() + XdcPos, iov[i].Size);
                    XdcPos += iov[i].Size;
                    total += iov[i].Size;
                }
                Deserializer.CommitXdcBytes(total, this, {}, &Codec);
            }
        }

        void Receive(TStringBuf mainWire, TStringBuf xdc, size_t mainPiece, size_t xdcPiece) {
            for (size_t pos = 0; pos < mainWire.size();) {
                const size_t n = Min(mainPiece, mainWire.size() - pos);
                PushMain(TStringBuf(mainWire.data() + pos, n));
                pos += n;
                FeedXdc(xdc, xdcPiece, 1);
            }
            FeedXdc(xdc, xdcPiece);
            UNIT_ASSERT_VALUES_EQUAL(XdcPos, xdc.size());
            UNIT_ASSERT(!Deserializer.HasXdcReadPending());
        }
    };

    struct TRoundTripParams {
        TV2CompressionMode Mode;
        bool UseXdc = false;
        EData Kind = EData::Repetitive;
        TV2CompressionSenderSettings Settings{};
        size_t NumEvents = 24;
        size_t DataLen = 3000;
        size_t PayloadLen = 9000;
        size_t WritePiece = Max<size_t>();
        size_t MainReadPiece = 1000;
        size_t XdcReadPiece = 1500;
    };

    void CheckDelivery(TReceiver& receiver, const TRoundTripParams& p) {
        UNIT_ASSERT_VALUES_EQUAL(receiver.Events.size(), p.NumEvents);
        std::array<ui64, 3> next{};
        for (auto& ev : receiver.Events) {
            const ui16 channel = ev->GetChannel();
            UNIT_ASSERT(channel < next.size());
            UNIT_ASSERT_VALUES_EQUAL(ev->Cookie, next[channel] * next.size() + channel);
            ++next[channel];
            CheckEvent(*ev, p.Kind, p.DataLen, p.PayloadLen);
        }
    }

    void CheckReceiverCounters(TReceiver& receiver, TSender& sender) {
        UNIT_ASSERT_VALUES_EQUAL(receiver.Deserializer.GetWireBytesMain(), sender.MainWire.size());
        UNIT_ASSERT_VALUES_EQUAL(receiver.Deserializer.GetWireBytesXdc(), sender.XdcWire.size());
        UNIT_ASSERT_VALUES_EQUAL(receiver.Deserializer.GetLogicalBytesMain(),
            sender.Serializer.GetCumulativeCommittedMain());
        UNIT_ASSERT_VALUES_EQUAL(receiver.Deserializer.GetLogicalBytesXdc(),
            sender.Serializer.GetCumulativeCommittedXdc());
    }

    struct TRoundTripStats : TV2CompressedOutput::TStats {
        ui64 MainLogicalCommitted;
        ui64 MainWireCommitted;
        ui64 XdcLogicalCommitted;
        ui64 XdcWireCommitted;
    };

    // Sends p.NumEvents events through the compressed output and the deserializer, checks delivery and counters.
    TRoundTripStats CheckRoundTrip(const TRoundTripParams& p) {
        TSender sender(p.Mode, p.UseXdc, p.Settings);
        for (ui64 i = 0; i < p.NumEvents; ++i) {
            sender.Push(MakeEvent(i % 3, i, p.Kind, p.DataLen, p.PayloadLen));
        }
        sender.Produce();
        const TString logicalMain = ConcatSpans(sender.MainLogical);
        const TString logicalXdc = ConcatSpans(sender.XdcLogical);
        UNIT_ASSERT_VALUES_EQUAL(logicalXdc.empty(), !p.UseXdc);
        sender.Drain(p.WritePiece);

        const auto stats = sender.Output.GetStats();
        // The framed main stream is the logical one with a descriptor in front of the first PUSH of every
        // compressed XDC block.
        const TString framed = ExpandWire(sender.MainWire);
        UNIT_ASSERT_VALUES_EQUAL(framed.size(),
            logicalMain.size() + stats.XdcBlocksCompressed * TV2Compression::XdcDescriptorSize);
        if (!stats.XdcBlocksCompressed) {
            UNIT_ASSERT(framed == logicalMain);
        }
        if (!stats.MainBatchesCompressed) {
            UNIT_ASSERT(framed == sender.MainWire);
        }
        if (!stats.XdcBlocksCompressed) {
            UNIT_ASSERT(sender.XdcWire == logicalXdc);
        }

        TReceiver receiver(p.Mode);
        receiver.Receive(sender.MainWire, sender.XdcWire, p.MainReadPiece, p.XdcReadPiece);
        CheckDelivery(receiver, p);
        CheckReceiverCounters(receiver, sender);
        return {stats, sender.Serializer.GetCumulativeCommittedMain(), sender.MainWire.size(),
            sender.Serializer.GetCumulativeCommittedXdc(), sender.XdcWire.size()};
    }

    constexpr TV2CompressionMode ModeMain{.Main = true, .Xdc = false};
    constexpr TV2CompressionMode ModeMainXdc{.Main = true, .Xdc = true};

} // namespace

Y_UNIT_TEST_SUITE(InterconnectV2Compression) {

    Y_UNIT_TEST(CodecRoundTrip) {
        TV2Codec codec;
        for (int level : {1, 3, -5, 1000, -1000000}) {
            const TString data = MakeData(EData::Repetitive, 1, 10000);
            const TString frame = CompressFrame(data, level);
            if (level > 0) {
                UNIT_ASSERT_LT(frame.size(), data.size());
            }
            UNIT_ASSERT_VALUES_EQUAL(codec.GetFrameContentSize(frame.data(), frame.size(), 65535), data.size());
            TString out = TString::Uninitialized(data.size());
            UNIT_ASSERT(codec.Decompress(frame.data(), frame.size(), out.Detach(), out.size()));
            UNIT_ASSERT(out == data);

            // A wrong expected size is a failure, not a partial result.
            UNIT_ASSERT(!codec.Decompress(frame.data(), frame.size(), out.Detach(), out.size() - 1));
        }
    }

    Y_UNIT_TEST(CodecMissOnTinyDestination) {
        TV2Codec codec;
        const TString data = MakeData(EData::Repetitive, 1, 10000);
        std::array<char, 4> tiny;
        UNIT_ASSERT_VALUES_EQUAL(codec.Compress(data.data(), data.size(), tiny.data(), tiny.size(), 1), 0u);

        // Incompressible data does not fit into a buffer of its own size (frame overhead).
        const TString random = MakeData(EData::Random, 1, 1000);
        TString dst = TString::Uninitialized(random.size());
        UNIT_ASSERT_VALUES_EQUAL(codec.Compress(random.data(), random.size(), dst.Detach(), dst.size(), 1), 0u);

        // The context stays usable after a miss.
        const TString frame = CompressFrame(data);
        TString out = TString::Uninitialized(data.size());
        UNIT_ASSERT_VALUES_EQUAL(codec.Compress(data.data(), data.size(), out.Detach(), out.size(), 1), frame.size());
    }

    Y_UNIT_TEST(CodecRejectsMalformedFrames) {
        TV2Codec codec;
        const TString data = MakeData(EData::Repetitive, 2, 5000);
        const TString frame = CompressFrame(data);
        UNIT_ASSERT_VALUES_EQUAL(codec.GetFrameContentSize(frame.data(), frame.size(), 65535), data.size());
        // Content size above the limit.
        UNIT_ASSERT_VALUES_EQUAL(codec.GetFrameContentSize(frame.data(), frame.size(), data.size() - 1), 0u);
        // Truncated frame.
        UNIT_ASSERT_VALUES_EQUAL(codec.GetFrameContentSize(frame.data(), frame.size() - 1, 65535), 0u);
        // Trailing bytes and a second frame.
        const TString junk = frame + "junk";
        UNIT_ASSERT_VALUES_EQUAL(codec.GetFrameContentSize(junk.data(), junk.size(), 65535), 0u);
        const TString twice = frame + frame;
        UNIT_ASSERT_VALUES_EQUAL(codec.GetFrameContentSize(twice.data(), twice.size(), 65535), 0u);
        // Skippable frame.
        const char skippable[] = {'\x50', '\x2A', '\x4D', '\x18', '\x04', '\x00', '\x00', '\x00', 'a', 'b', 'c', 'd'};
        UNIT_ASSERT_VALUES_EQUAL(codec.GetFrameContentSize(skippable, sizeof(skippable), 65535), 0u);
        // Garbage and short input.
        const TString garbage = "this is not a zstd frame";
        UNIT_ASSERT_VALUES_EQUAL(codec.GetFrameContentSize(garbage.data(), garbage.size(), 65535), 0u);
        UNIT_ASSERT_VALUES_EQUAL(codec.GetFrameContentSize(frame.data(), 3, 65535), 0u);
        // Single-segment frame with an empty raw block: content size 0.
        const char empty[] = {'\x28', '\xB5', '\x2F', '\xFD', '\x20', '\x00', '\x01', '\x00', '\x00'};
        UNIT_ASSERT_VALUES_EQUAL(codec.GetFrameContentSize(empty, sizeof(empty), 65535), 0u);
    }

    Y_UNIT_TEST(SavingsBoundaries) {
        using T = TV2Compression;
        UNIT_ASSERT_VALUES_EQUAL(T::MaxAcceptableWireBytes(0, 0), 0u);
        UNIT_ASSERT_VALUES_EQUAL(T::MaxAcceptableWireBytes(1, 0), 0u);
        UNIT_ASSERT_VALUES_EQUAL(T::MaxAcceptableWireBytes(1000, 0), 999u);
        UNIT_ASSERT_VALUES_EQUAL(T::MaxAcceptableWireBytes(1000, 125), 875u);
        UNIT_ASSERT_VALUES_EQUAL(T::MaxAcceptableWireBytes(1000, 1000), 0u);
        UNIT_ASSERT_VALUES_EQUAL(T::MaxAcceptableWireBytes(1000, 5000), 0u);
        UNIT_ASSERT_VALUES_EQUAL(T::MaxAcceptableWireBytes(8, 125), 7u);
        UNIT_ASSERT_VALUES_EQUAL(T::MaxAcceptableWireBytes(9, 125), 7u);
        UNIT_ASSERT_VALUES_EQUAL(T::MaxAcceptableWireBytes(65535, 125), 57343u);

        // Ties go raw; per-mille 0 accepts any strictly positive saving.
        UNIT_ASSERT(!T::Accept(1000, 1000, 0));
        UNIT_ASSERT(T::Accept(1000, 999, 0));
        UNIT_ASSERT(!T::Accept(1000, 0, 0));
        UNIT_ASSERT(T::Accept(1000, 875, 125));
        UNIT_ASSERT(!T::Accept(1000, 876, 125));
        UNIT_ASSERT(!T::Accept(1000, 1, 1000));

        // Exhaustive check against the defining inequality.
        for (size_t logical : {1u, 2u, 7u, 8u, 100u, 999u, 4096u, 65535u}) {
            for (ui32 perMille : {0u, 1u, 125u, 500u, 999u, 1000u}) {
                const size_t max = T::MaxAcceptableWireBytes(logical, perMille);
                auto ok = [&](size_t w) {
                    return w && w < logical && (logical - w) * 1000 >= perMille * logical;
                };
                if (max) {
                    UNIT_ASSERT(ok(max));
                }
                UNIT_ASSERT(!ok(max + 1));
            }
        }
    }

    Y_UNIT_TEST(RoundTripMainRepetitive) {
        const auto stats = CheckRoundTrip({.Mode = ModeMain, .UseXdc = false, .Kind = EData::Repetitive});
        UNIT_ASSERT_GT(stats.MainBatchesCompressed, 0u);
        UNIT_ASSERT_LT(stats.MainWireCommitted, stats.MainLogicalCommitted);
        UNIT_ASSERT_VALUES_EQUAL(stats.XdcBlocksCompressed + stats.XdcBlocksMissed, 0u);
    }

    Y_UNIT_TEST(RoundTripMainIncompressible) {
        const auto stats = CheckRoundTrip({.Mode = ModeMain, .UseXdc = false, .Kind = EData::Random});
        // A short tail batch of mostly event headers may still compress; the bulk goes raw.
        UNIT_ASSERT_GT(stats.MainBatchesMissed, 0u);
        UNIT_ASSERT_GT(stats.MainWireCommitted * 10, stats.MainLogicalCommitted * 9);
        UNIT_ASSERT_LE(stats.MainWireCommitted, stats.MainLogicalCommitted);
    }

    Y_UNIT_TEST(RoundTripMainWithRawXdc) {
        // XDC socket in use, but only the main stream is compressed: PUSH payloads go raw.
        const auto stats = CheckRoundTrip({.Mode = ModeMain, .UseXdc = true, .Kind = EData::Repetitive});
        UNIT_ASSERT_GT(stats.MainBatchesCompressed, 0u);
        UNIT_ASSERT_VALUES_EQUAL(stats.XdcBlocksCompressed + stats.XdcBlocksMissed, 0u);
        UNIT_ASSERT_VALUES_EQUAL(stats.XdcWireCommitted, stats.XdcLogicalCommitted);
        UNIT_ASSERT_GT(stats.XdcLogicalCommitted, 0u);
    }

    Y_UNIT_TEST(RoundTripMainXdcRepetitive) {
        const auto stats = CheckRoundTrip({.Mode = ModeMainXdc, .UseXdc = true, .Kind = EData::Repetitive});
        UNIT_ASSERT_GT(stats.MainBatchesCompressed, 0u);
        UNIT_ASSERT_GT(stats.XdcBlocksCompressed, 0u);
        UNIT_ASSERT_LT(stats.MainWireCommitted, stats.MainLogicalCommitted);
        UNIT_ASSERT_LT(stats.XdcWireCommitted, stats.XdcLogicalCommitted);
        UNIT_ASSERT_VALUES_EQUAL(stats.XdcBlockLogicalBytes, stats.XdcLogicalCommitted);
    }

    Y_UNIT_TEST(RoundTripMainXdcIncompressible) {
        const auto stats = CheckRoundTrip({.Mode = ModeMainXdc, .UseXdc = true, .Kind = EData::Random});
        UNIT_ASSERT_VALUES_EQUAL(stats.XdcBlocksCompressed, 0u);
        UNIT_ASSERT_GT(stats.XdcBlocksMissed, 0u);
        UNIT_ASSERT_VALUES_EQUAL(stats.XdcWireCommitted, stats.XdcLogicalCommitted);
        UNIT_ASSERT_GT(stats.MainBatchesMissed, 0u);
        UNIT_ASSERT_LE(stats.MainWireCommitted, stats.MainLogicalCommitted);
    }

    Y_UNIT_TEST(RoundTripShortWrites) {
        for (TV2CompressionMode mode : {ModeMain, ModeMainXdc}) {
            for (size_t piece : {1u, 7u, 777u}) {
                const auto stats = CheckRoundTrip({
                    .Mode = mode,
                    .UseXdc = true,
                    .Kind = EData::Repetitive,
                    .NumEvents = piece == 1 ? 6u : 24u,
                    .WritePiece = piece,
                });
                UNIT_ASSERT_GT(stats.MainBatchesCompressed, 0u);
            }
        }
    }

    Y_UNIT_TEST(RoundTripFragmentedReads) {
        for (TV2CompressionMode mode : {ModeMain, ModeMainXdc}) {
            for (EData kind : {EData::Repetitive, EData::Random}) {
                for (size_t piece : {1u, 3u}) {
                    CheckRoundTrip({
                        .Mode = mode,
                        .UseXdc = true,
                        .Kind = kind,
                        .NumEvents = 6,
                        .DataLen = 500,
                        .PayloadLen = 5000,
                        .MainReadPiece = piece,
                        .XdcReadPiece = piece + 1,
                    });
                }
            }
        }
    }

    Y_UNIT_TEST(SavingsThresholdMakesBatchesRaw) {
        // Nothing can save 100%, so every batch and block goes raw, still decodable.
        const auto stats = CheckRoundTrip({
            .Mode = ModeMainXdc,
            .UseXdc = true,
            .Kind = EData::Repetitive,
            .Settings = {.Level = 1, .MinSavingsPerMille = 1000},
        });
        UNIT_ASSERT_VALUES_EQUAL(stats.MainBatchesCompressed, 0u);
        UNIT_ASSERT_VALUES_EQUAL(stats.XdcBlocksCompressed, 0u);
        UNIT_ASSERT_GT(stats.MainBatchesMissed, 0u);
        UNIT_ASSERT_GT(stats.XdcBlocksMissed, 0u);
        UNIT_ASSERT_VALUES_EQUAL(stats.MainWireCommitted, stats.MainLogicalCommitted);
        UNIT_ASSERT_VALUES_EQUAL(stats.XdcWireCommitted, stats.XdcLogicalCommitted);
    }

    Y_UNIT_TEST(SavingsThresholdAroundFrameSize) {
        // A single small event fits one batch without descriptors, so the batch is exactly the logical stream and
        // its frame can be computed here.
        auto makeSender = [](ui32 perMille) {
            auto sender = std::make_unique<TSender>(ModeMain, false,
                TV2CompressionSenderSettings{.Level = 1, .MinSavingsPerMille = perMille});
            sender->Push(MakeEvent(1, 0, EData::Repetitive, 2000, 0));
            sender->Produce();
            return sender;
        };
        const TString logical = ConcatSpans(makeSender(0)->MainLogical);
        const size_t frame = CompressFrame(logical).size();
        const size_t wire = sizeof(TChunkHeader) + frame;
        UNIT_ASSERT_LT(wire + 32, logical.size());

        // A threshold that the frame meets with room to spare, and the smallest one it misses. In the latter case
        // the frame is only a few bytes over the limit, so it usually fits the codec's CodecSlack extra capacity and
        // is rejected on its real size.
        const ui32 accepted = static_cast<ui32>((logical.size() - wire - 32) * 1000 / logical.size());
        const ui32 missed = static_cast<ui32>((logical.size() - wire) * 1000 / logical.size() + 1);

        auto accept = makeSender(accepted);
        UNIT_ASSERT(ConcatSpans(accept->MainLogical) == logical);
        UNIT_ASSERT(accept->CompressStep());
        UNIT_ASSERT_VALUES_EQUAL(accept->Output.GetStats().MainBatchesCompressed, 1u);
        UNIT_ASSERT_VALUES_EQUAL(accept->Output.GetStats().MainBatchWireBytes, wire);
        UNIT_ASSERT_VALUES_EQUAL(accept->Output.GetStats().MainBatchLogicalBytes, logical.size());
        accept->Drain();
        UNIT_ASSERT_VALUES_EQUAL(accept->MainWire.size(), wire);

        auto miss = makeSender(missed);
        UNIT_ASSERT(ConcatSpans(miss->MainLogical) == logical);
        UNIT_ASSERT(miss->CompressStep());
        UNIT_ASSERT_VALUES_EQUAL(miss->Output.GetStats().MainBatchesCompressed, 0u);
        UNIT_ASSERT_VALUES_EQUAL(miss->Output.GetStats().MainBatchesMissed, 1u);
        miss->Drain();
        UNIT_ASSERT(miss->MainWire == logical);

        for (TSender *sender : {accept.get(), miss.get()}) {
            TReceiver receiver(ModeMain);
            receiver.Receive(sender->MainWire, {}, Max<size_t>(), Max<size_t>());
            UNIT_ASSERT_VALUES_EQUAL(receiver.Events.size(), 1u);
            CheckEvent(*receiver.Events.front(), EData::Repetitive, 2000, 0);
            CheckReceiverCounters(receiver, *sender);
        }
    }

    // A frame whose wire size is exactly MaxAcceptableWireBytes is accepted: the codec gets CodecSlack bytes of
    // capacity beyond the limit, so ZSTD's bit-stream slack does not turn a frame that just meets the threshold into
    // a miss.
    Y_UNIT_TEST(SavingsThresholdExactlyAtFrameSize) {
        auto makeSender = [](size_t dataLen, ui32 perMille) {
            auto sender = std::make_unique<TSender>(ModeMain, false,
                TV2CompressionSenderSettings{.Level = 1, .MinSavingsPerMille = perMille});
            sender->Push(MakeEvent(1, 0, EData::Repetitive, dataLen, 0));
            sender->Produce();
            return sender;
        };

        // A single event is one batch without descriptors, so its frame can be computed here. Look for an event
        // size whose saving S = logical - wire is exactly the required saving of some per-mille threshold, i.e.
        // MaxAcceptableWireBytes(logical, perMille) == wire; any logical size up to 1000 bytes has one.
        bool found = false;
        size_t dataLen = 0;
        ui32 perMille = 0;
        TString logical;
        size_t wire = 0;
        for (size_t len = 400; len <= 4000 && !found; len += 37) {
            logical = ConcatSpans(makeSender(len, 0)->MainLogical);
            wire = sizeof(TChunkHeader) + CompressFrame(logical).size();
            if (wire >= logical.size()) {
                continue;
            }
            perMille = static_cast<ui32>((logical.size() - wire) * 1000 / logical.size());
            if (TV2Compression::MaxAcceptableWireBytes(logical.size(), perMille) == wire) {
                found = true;
                dataLen = len;
            }
        }
        UNIT_ASSERT_C(found, "no event size gives a threshold with the limit at the frame size");
        UNIT_ASSERT_LT(perMille, 1000u);
        // perMille is the strictest threshold the frame meets.
        UNIT_ASSERT_LT(TV2Compression::MaxAcceptableWireBytes(logical.size(), perMille + 1), wire);

        auto sender = makeSender(dataLen, perMille);
        UNIT_ASSERT(ConcatSpans(sender->MainLogical) == logical);
        UNIT_ASSERT(sender->CompressStep());
        UNIT_ASSERT_VALUES_EQUAL(sender->Output.GetStats().MainBatchesCompressed, 1u);
        UNIT_ASSERT_VALUES_EQUAL(sender->Output.GetStats().MainBatchesMissed, 0u);
        UNIT_ASSERT_VALUES_EQUAL(sender->Output.GetStats().MainBatchWireBytes, wire);
        UNIT_ASSERT_VALUES_EQUAL(sender->Output.GetStats().MainBatchLogicalBytes, logical.size());
        sender->Drain();
        UNIT_ASSERT_VALUES_EQUAL(sender->MainWire.size(), wire);

        TReceiver receiver(ModeMain);
        receiver.Receive(sender->MainWire, {}, Max<size_t>(), Max<size_t>());
        UNIT_ASSERT_VALUES_EQUAL(receiver.Events.size(), 1u);
        CheckEvent(*receiver.Events.front(), EData::Repetitive, dataLen, 0);
        CheckReceiverCounters(receiver, *sender);
    }

    Y_UNIT_TEST(StageRawCap) {
        for (bool xdc : {false, true}) {
            const TV2CompressionMode mode{.Main = true, .Xdc = xdc};
            TSender sender(mode, true);
            for (ui64 i = 0; i < 30; ++i) {
                sender.Push(MakeEvent(i % 3, i, EData::Repetitive, 1000, 6000));
            }
            sender.Produce();
            const TString logical = ConcatSpans(sender.MainLogical);
            const std::vector<TChunk> chunks = ParseChunks(logical);
            UNIT_ASSERT_GT(chunks.size(), 10u);

            // Expected outcome of StageRaw(cap) from chunk `first`: no XDC block is decided yet, so every PUSH is
            // decided raw and there are no descriptors.
            auto expect = [&](size_t first, size_t cap, size_t *mainBytes, size_t *xdcBytes) {
                *mainBytes = 0;
                *xdcBytes = 0;
                size_t i = first;
                for (; i < chunks.size(); ++i) {
                    const TChunkHeader& h = chunks[i].Header;
                    const size_t m = h.GetMainChannelLength();
                    const size_t x = h.GetType() == TChunkHeader::kXdcPush ? h.Length : 0;
                    if (i != first && (*mainBytes + m > cap || *xdcBytes + x > cap)) {
                        break;
                    }
                    *mainBytes += m;
                    *xdcBytes += x;
                }
                return i;
            };

            // A cap below the first chunk still stages that whole chunk.
            size_t expectedMain = 0;
            size_t expectedXdc = 0;
            size_t next = expect(0, 1, &expectedMain, &expectedXdc);
            UNIT_ASSERT_VALUES_EQUAL(next, 1u);
            UNIT_ASSERT(sender.Output.StageRaw(sender.MainLogical, sender.XdcLogical, 1));
            UNIT_ASSERT_VALUES_EQUAL(sender.WriteMain(), expectedMain);
            UNIT_ASSERT_VALUES_EQUAL(sender.WriteXdc(), expectedXdc);
            UNIT_ASSERT_VALUES_EQUAL(sender.Output.GetStats().RawStages, 1u);
            UNIT_ASSERT_VALUES_EQUAL(sender.Output.GetStats().RawStagedMainBytes, expectedMain);
            size_t stagedMain = expectedMain;

            // The minimum write buffer size as the cap: several chunks, none beyond the cap on either stream.
            for (size_t cap : {4096u, 10000u}) {
                const size_t prev = next;
                next = expect(next, cap, &expectedMain, &expectedXdc);
                UNIT_ASSERT_GT(next, prev);
                UNIT_ASSERT(sender.Output.StageRaw(sender.MainLogical, sender.XdcLogical, cap));
                UNIT_ASSERT_VALUES_EQUAL(sender.WriteMain(), expectedMain);
                UNIT_ASSERT_VALUES_EQUAL(sender.WriteXdc(), expectedXdc);
                stagedMain += expectedMain;
                UNIT_ASSERT_VALUES_EQUAL(sender.Output.GetStats().RawStagedMainBytes, stagedMain);
                UNIT_ASSERT_VALUES_EQUAL(sender.MainWire, logical.substr(0, stagedMain));
            }

            // The rest is compressed and everything is delivered.
            sender.Drain();
            UNIT_ASSERT_GT(sender.Output.GetStats().MainBatchesCompressed, 0u);
            TReceiver receiver(mode);
            receiver.Receive(sender.MainWire, sender.XdcWire, 4096, 4096);
            CheckDelivery(receiver, {.NumEvents = 30, .DataLen = 1000, .PayloadLen = 6000});
            CheckReceiverCounters(receiver, sender);
        }
    }

    Y_UNIT_TEST(XdcSavingsIncludeTheDescriptorAtTheBoundary) {
        const TString payload(1000, 'x');
        const TString push = MakePush(1, payload.size());
        const size_t wire = CompressFrame(payload).size() + TV2Compression::XdcDescriptorSize;
        UNIT_ASSERT_LT(wire, payload.size());
        const ui32 savings = payload.size() - wire; // exactly per mille for this 1000-byte block
        TV2Codec codec;
        for (ui32 threshold : {savings, savings + 1}) {
            std::vector<TContiguousSpan> main{push}, xdc{payload};
            TV2CompressedOutput output(ModeMainXdc, {.MinSavingsPerMille = threshold});
            const auto step = output.CompressStep(main, xdc, codec, Max<size_t>());
            UNIT_ASSERT(step.Xdc);
            UNIT_ASSERT_VALUES_EQUAL(step.LogicalBytes, payload.size());
            UNIT_ASSERT_VALUES_EQUAL(output.GetStats().XdcBlocksCompressed, threshold == savings);
            UNIT_ASSERT_VALUES_EQUAL(output.GetStats().XdcBlocksMissed, threshold > savings);
        }
    }

    Y_UNIT_TEST(CompressStepDecidesXdcBlockBeforeMainBatch) {
        TSender sender(ModeMainXdc, true);
        for (ui64 i = 0; i < 4; ++i) {
            sender.Push(MakeEvent(i % 3, i, EData::Repetitive, 2000, 8000));
        }
        sender.Produce();
        const size_t logicalXdc = ConcatSpans(sender.XdcLogical).size();
        UNIT_ASSERT_LE(logicalXdc, TV2Compression::MaxBlockSize);

        // The first main batch would reach an undecided PUSH, so the step decides the XDC block instead.
        UNIT_ASSERT(sender.CompressStep());
        {
            const auto& stats = sender.Output.GetStats();
            UNIT_ASSERT_VALUES_EQUAL(stats.XdcBlocksCompressed, 1u);
            UNIT_ASSERT_VALUES_EQUAL(stats.XdcBlockLogicalBytes, logicalXdc);
            UNIT_ASSERT_VALUES_EQUAL(stats.MainBatchesCompressed + stats.MainBatchesMissed, 0u);
        }
        UNIT_ASSERT(sender.Output.GetMainWireSpans().empty());
        UNIT_ASSERT(!sender.Output.GetXdcWireSpans().empty());
        // No XDC credit before the PUSH commands are submitted on main.
        UNIT_ASSERT_VALUES_EQUAL(sender.WriteXdc(), 0u);

        UNIT_ASSERT(sender.CompressStep());
        UNIT_ASSERT_VALUES_EQUAL(sender.Output.GetStats().MainBatchesCompressed, 1u);
        UNIT_ASSERT(!sender.CompressStep());
        UNIT_ASSERT_VALUES_EQUAL(sender.WriteXdc(), 0u);

        UNIT_ASSERT_GT(sender.WriteMain(), 0u);
        UNIT_ASSERT_GT(sender.WriteXdc(), 0u);
        sender.CheckFlushed();

        const auto& stats = sender.Output.GetStats();
        UNIT_ASSERT_VALUES_EQUAL(stats.MainBatchWireBytes + stats.XdcBlockWireBytes,
            sender.MainWire.size() + sender.XdcWire.size());

        // In the framed stream the descriptor immediately precedes the first PUSH, and the PUSH commands that follow
        // cover exactly the block.
        const TString framed = ExpandWire(sender.MainWire);
        const std::vector<TChunk> chunks = ParseChunks(framed);
        size_t descriptors = 0;
        size_t covered = 0;
        bool seenPush = false;
        for (size_t i = 0; i < chunks.size(); ++i) {
            const TChunkHeader& h = chunks[i].Header;
            if (h.TypeChannel == TChunkHeader::kCompressedXdcBlock) {
                ++descriptors;
                UNIT_ASSERT(!seenPush);
                UNIT_ASSERT(i + 1 < chunks.size());
                UNIT_ASSERT(chunks[i + 1].Header.GetType() == TChunkHeader::kXdcPush);
                TCompressedXdcBlock block;
                memcpy(&block, framed.data() + chunks[i].Offset + sizeof(TChunkHeader), sizeof(block));
                const size_t blockLogical = block.LogicalLength;
                const size_t blockEncoded = block.EncodedLength;
                UNIT_ASSERT_VALUES_EQUAL(blockLogical, logicalXdc);
                UNIT_ASSERT_VALUES_EQUAL(blockEncoded, sender.XdcWire.size());
            } else if (h.GetType() == TChunkHeader::kXdcPush) {
                seenPush = true;
                covered += h.Length;
            }
        }
        UNIT_ASSERT_VALUES_EQUAL(descriptors, 1u);
        UNIT_ASSERT_VALUES_EQUAL(covered, logicalXdc);

        TReceiver receiver(ModeMainXdc);
        receiver.Receive(sender.MainWire, sender.XdcWire, 512, 512);
        CheckDelivery(receiver, {.NumEvents = 4, .DataLen = 2000, .PayloadLen = 8000});
    }

    Y_UNIT_TEST(MixedBatchLeavesMainCreditForXdc) {
        constexpr size_t window = 4096;
        TSender sender(ModeMainXdc, true);
        sender.Push(MakeEvent(1, 0, EData::Repetitive, 4 * window, window));
        TRcBuf main = TRcBuf::Uninitialized(2 * window), xdc = TRcBuf::Uninitialized(window);
        auto produce = [&](size_t mainBudget, size_t xdcBudget) {
            UNIT_ASSERT(sender.Serializer.ProduceOutputStream(main, &sender.MainLogical, &xdc, &sender.XdcLogical,
                mainBudget, xdcBudget));
        };
        // The idle write takes half of the rope. Its completion is still pending when the inline data fills main.
        produce(window / 2, window / 2);
        UNIT_ASSERT(sender.Output.StageRaw(sender.MainLogical, sender.XdcLogical, window));
        UNIT_ASSERT(sender.IssueMainWrite());
        UNIT_ASSERT_VALUES_EQUAL(sender.Serializer.GetCumulativeProducedXdc(), window / 2);
        produce(window - sender.Output.GetMainWindowUsage(sender.Serializer.GetCumulativeProducedMain()), window / 2);

        const ui64 produced = sender.Serializer.GetCumulativeProducedMain();
        const size_t room = window - sender.Output.GetPendingMainWireBytes(produced);
        UNIT_ASSERT_VALUES_EQUAL(room, TV2Compression::XdcDescriptorSize);
        UNIT_ASSERT_VALUES_EQUAL(sender.Output.GetMainWindowUsage(produced), window);
        UNIT_ASSERT(sender.CompressStep(room));
        UNIT_ASSERT_VALUES_EQUAL(sender.Output.GetStats().XdcBlocksCompressed, 1u);
        UNIT_ASSERT_VALUES_EQUAL(sender.Output.GetStats().XdcBlocksMissed, 0u);
        UNIT_ASSERT_VALUES_EQUAL(sender.Output.GetPendingMainWireBytes(produced), window);
        UNIT_ASSERT_VALUES_EQUAL(sender.Output.GetMainWindowUsage(produced), window);
        sender.Produce();
        sender.Drain();
    }

    Y_UNIT_TEST(InlineCompressionRecoversMainWindowWithXdc) {
        constexpr size_t minWindow = 4096;
        TSerializeWindow window(minWindow, 2 * minWindow, /*hasXdc=*/true);
        window.CompleteWrite(minWindow, 2 * minWindow, /*xdc=*/false);
        UNIT_ASSERT_VALUES_EQUAL(window.GetMainSize(), minWindow);

        TSender sender(ModeMainXdc, true);
        sender.Push(MakeEvent(1, 0, EData::Repetitive, 5 * minWindow / 4, 0));
        TRcBuf main = TRcBuf::Uninitialized(2 * minWindow), xdc = TRcBuf::Uninitialized(minWindow);
        auto usage = [&] { return sender.Output.GetMainWindowUsage(sender.Serializer.GetCumulativeProducedMain()); };
        auto produce = [&](size_t budget) {
            UNIT_ASSERT(sender.Serializer.ProduceOutputStream(main, &sender.MainLogical, &xdc, &sender.XdcLogical,
                budget, minWindow));
        };
        produce(minWindow / 2);
        sender.Output.StageRaw(sender.MainLogical, sender.XdcLogical, minWindow);
        const size_t requested = sender.IssueMainWrite();
        UNIT_ASSERT_VALUES_EQUAL(requested, minWindow / 2);

        produce(window.RemainingMain(usage()));
        UNIT_ASSERT(sender.CompressStep());
        UNIT_ASSERT_VALUES_EQUAL(sender.Output.GetStats().MainBatchesCompressed, 1u);
        const size_t beforeCompletion = usage();
        const size_t written = sender.WriteMain(requested);
        window.CompleteWrite(written, requested, /*xdc=*/false, beforeCompletion);
        UNIT_ASSERT_VALUES_EQUAL(window.GetMainSize(), 2 * minWindow);
        sender.Produce();
        sender.Drain();
    }

    Y_UNIT_TEST(ReserveMainWireSpaceForXdcDescriptor) {
        for (size_t room : {TV2Compression::XdcDescriptorSize - 1, TV2Compression::XdcDescriptorSize}) {
            TSender sender(ModeMainXdc, true);
            sender.Push(MakeEvent(1, 0, EData::Repetitive, 500, 30000));
            sender.Produce();
            const ui64 produced = sender.Serializer.GetCumulativeProducedMain();
            const ui64 window = produced + room;
            UNIT_ASSERT_VALUES_EQUAL(sender.Output.GetPendingMainWireBytes(produced), produced);
            UNIT_ASSERT(sender.CompressStep(room));
            const bool compressed = room == TV2Compression::XdcDescriptorSize;
            UNIT_ASSERT_VALUES_EQUAL(sender.Output.GetStats().XdcBlocksCompressed, compressed);
            const ui64 pending = sender.Output.GetPendingMainWireBytes(produced);
            UNIT_ASSERT_VALUES_EQUAL(pending, produced + (compressed ? TV2Compression::XdcDescriptorSize : 0));
            UNIT_ASSERT(sender.Output.StageRaw(sender.MainLogical, sender.XdcLogical, Max<size_t>()));
            UNIT_ASSERT_VALUES_EQUAL(sender.Output.GetPendingMainWireBytes(produced), pending);
            sender.Drain(37);
            UNIT_ASSERT_VALUES_EQUAL(sender.MainWire.size(), pending);
            UNIT_ASSERT_LE(sender.MainWire.size(), window);
            TReceiver receiver(ModeMainXdc);
            receiver.Receive(sender.MainWire, sender.XdcWire, 100, 100);
            UNIT_ASSERT_VALUES_EQUAL(receiver.Events.size(), 1u);
            CheckEvent(*receiver.Events.front(), EData::Repetitive, 500, 30000);
            CheckReceiverCounters(receiver, sender);
        }
    }

    Y_UNIT_TEST(StageMainPrefixBeforePlanningNextXdcBlock) {
        TSender sender(ModeMainXdc, true);
        constexpr size_t payloadLen = 1 << 20;
        sender.Push(MakeEvent(1, 0, EData::Repetitive, 500, payloadLen));
        sender.Produce();
        UNIT_ASSERT(sender.CompressStep());
        UNIT_ASSERT_VALUES_EQUAL(sender.Output.GetStats().XdcBlocksCompressed, 1u);
        UNIT_ASSERT(sender.Output.GetMainWireSpans().empty());
        UNIT_ASSERT(sender.CompressStep());
        UNIT_ASSERT(!sender.Output.GetMainWireSpans().empty());
        UNIT_ASSERT_VALUES_EQUAL(sender.Output.GetStats().XdcBlocksCompressed, 1u);
        sender.Drain();
        UNIT_ASSERT_GT(sender.Output.GetStats().XdcBlocksCompressed, 1u);
        TReceiver receiver(ModeMainXdc);
        receiver.Receive(sender.MainWire, sender.XdcWire, 511, 1024);
        UNIT_ASSERT_VALUES_EQUAL(receiver.Events.size(), 1u);
        CheckEvent(*receiver.Events.front(), EData::Repetitive, 500, payloadLen);
        CheckReceiverCounters(receiver, sender);
    }

    Y_UNIT_TEST(ShortWritesCompleteLogicalBytes) {
        TSender sender(ModeMain, false);
        for (ui64 i = 0; i < 8; ++i) {
            sender.Push(MakeEvent(i % 3, i, EData::Repetitive, 3000, 0));
        }
        sender.Produce();
        const std::vector<TChunk> chunks = ParseChunks(ConcatSpans(sender.MainLogical));
        const size_t raw = chunks.front().Header.GetMainChannelLength();

        // A raw chunk followed by a wrapper.
        UNIT_ASSERT(sender.Output.StageRaw(sender.MainLogical, sender.XdcLogical, 1));
        UNIT_ASSERT(sender.CompressStep());
        const auto& stats = sender.Output.GetStats();
        UNIT_ASSERT_VALUES_EQUAL(stats.MainBatchesCompressed, 1u);
        const size_t wrapper = stats.MainBatchWireBytes;
        const size_t wrapped = stats.MainBatchLogicalBytes;

        // Raw bytes complete one by one.
        for (size_t i = 1; i <= raw; ++i) {
            UNIT_ASSERT_VALUES_EQUAL(sender.WriteMain(1), 1u);
            UNIT_ASSERT_VALUES_EQUAL(sender.Serializer.GetCumulativeCommittedMain(), i);
        }
        // Wrapper bytes complete nothing until the last one.
        for (size_t i = 1; i < wrapper; i += 3) {
            UNIT_ASSERT_VALUES_EQUAL(sender.WriteMain(Min<size_t>(3, wrapper - i)), Min<size_t>(3, wrapper - i));
            UNIT_ASSERT_VALUES_EQUAL(sender.Serializer.GetCumulativeCommittedMain(), raw);
        }
        UNIT_ASSERT_VALUES_EQUAL(sender.WriteMain(1), 1u);
        UNIT_ASSERT_VALUES_EQUAL(sender.Serializer.GetCumulativeCommittedMain(), raw + wrapped);
        UNIT_ASSERT_VALUES_EQUAL(sender.MainWire.size(), raw + wrapper);

        sender.Drain(5);
        TReceiver receiver(ModeMain);
        receiver.Receive(sender.MainWire, {}, 100, 100);
        CheckDelivery(receiver, {.NumEvents = 8, .DataLen = 3000, .PayloadLen = 0});
        CheckReceiverCounters(receiver, sender);
    }

    Y_UNIT_TEST(XdcCommittedBeforeMain) {
        TSender sender(ModeMainXdc, true);
        for (ui64 i = 0; i < 3; ++i) {
            sender.Push(MakeEvent(i, i, EData::Repetitive, 1000, 15000));
        }
        sender.Produce();
        while (sender.CompressStep()) {
        }
        UNIT_ASSERT_GT(sender.Output.GetStats().XdcBlocksCompressed, 0u);

        // The main write is submitted but completes after the XDC write.
        const size_t mainBytes = sender.IssueMainWrite();
        UNIT_ASSERT_GT(mainBytes, 0u);
        UNIT_ASSERT_GT(sender.WriteXdc(), 0u);
        UNIT_ASSERT(sender.Output.GetXdcWireSpans().empty());
        UNIT_ASSERT_VALUES_EQUAL(sender.Serializer.GetCumulativeCommittedXdc(), sender.Serializer.GetCumulativeProducedXdc());
        UNIT_ASSERT_VALUES_EQUAL(sender.Serializer.GetCumulativeCommittedMain(), 0u);
        UNIT_ASSERT_VALUES_EQUAL(sender.Write(sender.Output.GetMainWireSpans(), mainBytes, false), mainBytes);
        sender.CheckFlushed();

        TReceiver receiver(ModeMainXdc);
        receiver.Receive(sender.MainWire, sender.XdcWire, 64, 64);
        CheckDelivery(receiver, {.NumEvents = 3, .DataLen = 1000, .PayloadLen = 15000});
        CheckReceiverCounters(receiver, sender);
    }

    Y_UNIT_TEST(XdcFrameArrivesBeforeClosingPush) {
        TSender sender(ModeMainXdc, true);
        sender.Push(MakeEvent(1, 0, EData::Repetitive, 500, 30000));
        sender.Produce();
        // Decide the XDC block compressed, then stage main raw so that its PUSH commands are visible on the wire.
        UNIT_ASSERT(sender.CompressStep());
        UNIT_ASSERT_VALUES_EQUAL(sender.Output.GetStats().XdcBlocksCompressed, 1u);
        UNIT_ASSERT(sender.Output.StageRaw(sender.MainLogical, sender.XdcLogical, Max<size_t>()));
        sender.WriteMain();
        sender.WriteXdc();
        sender.CheckFlushed();

        const TString& mainWire = sender.MainWire;
        const TString& xdc = sender.XdcWire;
        size_t cut = 0;
        size_t coverage = 0;
        size_t encoded = 0;
        bool open = false;
        for (const TChunk& chunk : ParseChunks(mainWire)) {
            if (chunk.Header.TypeChannel == TChunkHeader::kCompressedXdcBlock) {
                TCompressedXdcBlock block;
                memcpy(&block, mainWire.data() + chunk.Offset + sizeof(TChunkHeader), sizeof(block));
                coverage = block.LogicalLength;
                encoded = block.EncodedLength;
                open = true;
            } else if (open && chunk.Header.GetType() == TChunkHeader::kXdcPush) {
                UNIT_ASSERT(chunk.Header.Length <= coverage);
                coverage -= chunk.Header.Length;
                if (!coverage) {
                    cut = chunk.Offset;
                    break;
                }
            }
        }
        UNIT_ASSERT(cut);
        UNIT_ASSERT_VALUES_EQUAL(encoded, xdc.size());
        UNIT_ASSERT_VALUES_EQUAL(sender.Output.GetStats().XdcBlockWireBytes, encoded + TV2Compression::XdcDescriptorSize);

        TReceiver receiver(ModeMainXdc);
        receiver.PushMain(TStringBuf(mainWire.data(), cut));
        receiver.FeedXdc(xdc);
        // The whole frame is staged, but the block cannot expand before its closing PUSH.
        UNIT_ASSERT_VALUES_EQUAL(receiver.XdcPos, xdc.size());
        UNIT_ASSERT(!receiver.Deserializer.HasXdcReadPending());
        UNIT_ASSERT_VALUES_EQUAL(receiver.Deserializer.GetLogicalBytesXdc(), 0u);
        UNIT_ASSERT(receiver.Events.empty());

        receiver.PushMain(TStringBuf(mainWire.data() + cut, mainWire.size() - cut));
        UNIT_ASSERT_VALUES_EQUAL(receiver.Events.size(), 1u);
        CheckEvent(*receiver.Events.front(), EData::Repetitive, 500, 30000);
        CheckReceiverCounters(receiver, sender);
    }

    Y_UNIT_TEST(MalformedCompressedChunk) {
        const TString inner = MakeChunk(TChunkHeader::kEventChunk | 1, "hello");
        const TString valid = MakeWrapper(CompressFrame(inner));

        auto expectError = [](TV2CompressionMode mode, const TString& stream) {
            TReceiver receiver(mode);
            UNIT_ASSERT_EXCEPTION(receiver.PushMain(stream), TExEventFormatError);
        };

        {
            TReceiver receiver(ModeMain);
            receiver.PushMain(valid);
            UNIT_ASSERT_VALUES_EQUAL(receiver.Deserializer.GetLogicalBytesMain(), inner.size());
            UNIT_ASSERT_VALUES_EQUAL(receiver.Deserializer.GetWireBytesMain(), valid.size());
        }

        // Compression not negotiated.
        expectError({}, valid);
        // Channel bits set.
        expectError(ModeMain, MakeChunk(TChunkHeader::kCompressedChunk | 1, CompressFrame(inner)));
        // Empty and garbage frames.
        expectError(ModeMain, MakeWrapper(""));
        expectError(ModeMain, MakeWrapper("this is not a zstd frame"));
        // Content size above MaxBlockSize.
        expectError(ModeMain, MakeWrapper(CompressFrame(TString(70000, 'x'))));
        // Trailing junk and two frames.
        expectError(ModeMain, MakeWrapper(CompressFrame(inner) + "junk"));
        expectError(ModeMain, MakeWrapper(CompressFrame(inner) + CompressFrame(inner)));
        // Nested wrapper.
        expectError(ModeMain, MakeWrapper(CompressFrame(valid)));
        // An inner chunk straddling the end of the block, and a partial inner header.
        expectError(ModeMain, MakeWrapper(CompressFrame(MakeChunk(TChunkHeader::kEventChunk | 1,
            TString(100, 'a')).substr(0, 50))));
        expectError(ModeMain, MakeWrapper(CompressFrame(inner + "ab")));
        // Unknown chunk types, raw and inside a block, also without compression.
        expectError({}, MakeChunk(7 << TChunkHeader::ChannelBits, "abc"));
        expectError(ModeMain, MakeWrapper(CompressFrame(MakeChunk(15 << TChunkHeader::ChannelBits, "abc"))));
    }

    Y_UNIT_TEST(XdcPushRequiresDeclaredDestinations) {
        TReceiver receiver(ModeMainXdc);
        receiver.PushMain(MakeDeclare(1, 64) + MakeDescriptor(128, 32));
        auto reserve = [&](ui16 bytes) {
            return TEventDeserializerTestPeer::ReserveXdc(receiver.Deserializer, 1, bytes);
        };
        UNIT_ASSERT(!reserve(32));
        UNIT_ASSERT_EXCEPTION(reserve(64), TExEventFormatError);
    }

    Y_UNIT_TEST(MalformedXdcDescriptor) {
        auto expectError = [](TV2CompressionMode mode, const TString& stream) {
            TReceiver receiver(mode);
            UNIT_ASSERT_EXCEPTION(receiver.PushMain(stream), TExEventFormatError);
        };

        {
            TReceiver receiver(ModeMainXdc);
            receiver.PushMain(MakeDescriptor(100, 10));
            UNIT_ASSERT(receiver.Deserializer.HasXdcReadPending());
        }

        // XDC compression not negotiated.
        expectError({}, MakeDescriptor(100, 10));
        expectError(ModeMain, MakeDescriptor(100, 10));
        // Wrong length, channel bits.
        expectError(ModeMainXdc, MakeChunk(TChunkHeader::kCompressedXdcBlock, TString(7, '\0')));
        expectError(ModeMainXdc, MakeChunk(TChunkHeader::kCompressedXdcBlock, TString(9, '\0')));
        expectError(ModeMainXdc, MakeChunk(TChunkHeader::kCompressedXdcBlock | 2,
            MakeDescriptor(100, 10).substr(sizeof(TChunkHeader))));
        // Bad L/E.
        expectError(ModeMainXdc, MakeDescriptor(0, 0));
        expectError(ModeMainXdc, MakeDescriptor(100, 0));
        expectError(ModeMainXdc, MakeDescriptor(100, 100));
        expectError(ModeMainXdc, MakeDescriptor(100, 200));
        expectError(ModeMainXdc, MakeDescriptor(70000, 10));
        // A descriptor inside a wrapper is checked the same way.
        expectError(ModeMainXdc, MakeWrapper(CompressFrame(MakeDescriptor(0, 0) + TString(64, '\0'))));
        // A second descriptor while the first block is still open.
        expectError(ModeMainXdc, MakeDescriptor(100, 10) + MakeDescriptor(100, 10));
        expectError(ModeMainXdc, MakeDeclare(1, 100) + MakeDescriptor(100, 10) + MakePush(1, 60)
            + MakeDescriptor(100, 10));
        // A PUSH exceeding the remaining coverage.
        expectError(ModeMainXdc, MakeDeclare(1, 100) + MakeDescriptor(50, 10) + MakePush(1, 100));
        expectError(ModeMainXdc, MakeDeclare(1, 100) + MakeDescriptor(80, 10) + MakePush(1, 60) + MakePush(1, 40));

        {
            // Exact coverage closes the block; a new descriptor may follow.
            TReceiver receiver(ModeMainXdc);
            receiver.PushMain(MakeDeclare(1, 100) + MakeDescriptor(100, 10) + MakePush(1, 60) + MakePush(1, 40)
                + MakeDeclare(2, 100) + MakeDescriptor(100, 10));
        }
    }

    Y_UNIT_TEST(MalformedXdcFrame) {
        const TString content = TString(100, 'z');
        const TString stream = MakeDeclare(1, 100);
        auto descriptor = [](const TString& frame) {
            return MakeDescriptor(100, static_cast<ui32>(frame.size()));
        };

        {
            // Valid frame: expands into the declared section.
            const TString frame = CompressFrame(content);
            TReceiver receiver(ModeMainXdc);
            receiver.PushMain(stream + descriptor(frame) + MakePush(1, 100));
            receiver.FeedXdc(frame);
            UNIT_ASSERT_VALUES_EQUAL(receiver.XdcPos, frame.size());
            UNIT_ASSERT_VALUES_EQUAL(receiver.Deserializer.GetLogicalBytesXdc(), 100u);
            UNIT_ASSERT_VALUES_EQUAL(receiver.Deserializer.GetWireBytesXdc(), frame.size());
        }
        {
            // Frame expanding to fewer bytes than declared, detected when the frame completes.
            const TString frame = CompressFrame(TString(90, 'z'));
            TReceiver receiver(ModeMainXdc);
            receiver.PushMain(stream + descriptor(frame) + MakePush(1, 100));
            UNIT_ASSERT_EXCEPTION(receiver.FeedXdc(frame), TExEventFormatError);
        }
        {
            // Same, detected by the closing PUSH.
            const TString frame = CompressFrame(TString(90, 'z'));
            TReceiver receiver(ModeMainXdc);
            receiver.PushMain(stream + descriptor(frame) + MakePush(1, 50));
            receiver.FeedXdc(frame);
            UNIT_ASSERT_VALUES_EQUAL(receiver.XdcPos, frame.size());
            UNIT_ASSERT_EXCEPTION(receiver.PushMain(MakePush(1, 50)), TExEventFormatError);
        }
        {
            // Frame expanding to more bytes than declared.
            const TString frame = CompressFrame(TString(200, 'z'));
            UNIT_ASSERT_LT(frame.size(), 100u);
            TReceiver receiver(ModeMainXdc);
            receiver.PushMain(stream + descriptor(frame) + MakePush(1, 100));
            UNIT_ASSERT_EXCEPTION(receiver.FeedXdc(frame), TExEventFormatError);
        }
        {
            // Garbage instead of a frame.
            const TString frame = "garbage!";
            TReceiver receiver(ModeMainXdc);
            receiver.PushMain(stream + descriptor(frame) + MakePush(1, 100));
            UNIT_ASSERT_EXCEPTION(receiver.FeedXdc(frame), TExEventFormatError);
        }
    }

}
