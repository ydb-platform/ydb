#include "v2_session_test_helpers.h"

#include <ydb/library/actors/interconnect/ut/lib/ic_test_cluster.h>
#include <ydb/library/actors/interconnect/ut/lib/session_debug.h>
#include <ydb/library/actors/interconnect/ut/lib/test_events.h>
#include <ydb/library/actors/interconnect/uring_context.h>
#include <ydb/library/actors/interconnect/events/events.h>

#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/core/hfunc.h>
#include <ydb/library/actors/core/interconnect.h>
#include <ydb/library/actors/protos/interconnect.pb.h>

#include <library/cpp/testing/common/scope.h>
#include <library/cpp/testing/unittest/registar.h>
#include <library/cpp/threading/future/future.h>

#include <util/datetime/cputimer.h>
#include <util/generic/algorithm.h>
#include <util/generic/hash.h>
#include <util/string/builder.h>
#include <util/string/cast.h>
#include <util/system/datetime.h>

#include <array>
#include <atomic>
#include <cstring>
#include <optional>

#include <poll.h>

// Session-level coverage of ICv2 stream compression: negotiation as seen in the session diagnostics, compressed
// round trips through the real engine, and the latency-first send scheduling observed through LWTrace IO probes.

using namespace NActors;
using namespace NActors::NV2SessionTest;

namespace {

    constexpr TStringBuf CompressionSuite = "InterconnectSessionV2Compression";

    enum class EPayloadKind {
        Repetitive,
        Incompressible,
    };

    enum class EMode {
        None,
        Main,
        MainXdc,
    };

    TString SessionModeText(EMode mode) {
        switch (mode) {
            case EMode::None: return "none";
            case EMode::Main: return "zstd main";
            case EMode::MainXdc: return "zstd main+xdc";
        }
        Y_ABORT("unexpected mode");
    }

    // Deterministic content, so the receiver can check every byte after decompression. Repetitive payloads are
    // text-like records (compressible, but not a single repeated byte); incompressible ones come from splitmix64.
    // A shorter payload with the same seed is a prefix of a longer one, so sizes are checked separately.
    TString MakePayload(ui64 seed, size_t size, EPayloadKind kind) {
        TString result = TString::Uninitialized(size);
        char *p = result.Detach();
        if (kind == EPayloadKind::Repetitive) {
            const TString line = TStringBuilder() << "seed=" << seed << " key=value status=OK quick brown fox\n";
            for (size_t i = 0; i < size; ++i) {
                p[i] = line[i % line.size()];
            }
        } else {
            auto mix = [](ui64 z) {
                z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9ull;
                z = (z ^ (z >> 27)) * 0x94D049BB133111EBull;
                return z ^ (z >> 31);
            };
            // The start state is scrambled: with a linear one, the stream of seed s shifted by one word would
            // be the stream of seed s + 1, and neighbouring payloads would compress against each other.
            ui64 state = mix(seed + 0x632BE59BD9B4E019ull);
            for (size_t i = 0; i < size; i += sizeof(ui64)) {
                const ui64 z = mix(state += 0x9E3779B97F4A7C15ull);
                memcpy(p + i, &z, Min(sizeof(z), size - i));
            }
        }
        return result;
    }

    // Inline payloads travel inside the protobuf on the main stream; rope payloads are external sections, which
    // go over XDC whenever the session has it.
    struct TRequestShape {
        ui32 InlineSize = 0;
        ui32 RopeSize = 0;
        EPayloadKind Kind = EPayloadKind::Repetitive;
    };

    THolder<TEvTest> MakeRequest(ui64 seq, const TRequestShape& shape) {
        auto ev = MakeHolder<TEvTest>(seq);
        if (shape.InlineSize) {
            ev->Record.SetPayload(MakePayload(seq * 2, shape.InlineSize, shape.Kind));
        }
        if (shape.RopeSize) {
            ev->AddPayload(TRope(MakePayload(seq * 2 + 1, shape.RopeSize, shape.Kind)));
        }
        return ev;
    }

    // Replies to every TEvTest on its channel after checking every payload byte; mismatches are counted rather
    // than aborting, so the test reports them as an assertion failure.
    class TValidatingEchoActor : public TActor<TValidatingEchoActor> {
    public:
        explicit TValidatingEchoActor(const TRequestShape& shape)
            : TActor(&TThis::StateFunc)
            , Shape(shape)
        {}

        size_t GetMismatches() const {
            return Mismatches.load(std::memory_order_acquire);
        }

    private:
        STRICT_STFUNC(StateFunc,
            hFunc(TEvTest, Handle)
        )

        void Handle(TEvTest::TPtr& ev) {
            auto *msg = ev->Get();
            const ui64 seq = msg->Record.GetSequenceNumber();
            bool ok = seq == ev->Cookie;
            if (Shape.InlineSize) {
                ok = ok && msg->Record.HasPayload()
                    && msg->Record.GetPayload() == MakePayload(seq * 2, Shape.InlineSize, Shape.Kind);
            } else {
                ok = ok && !msg->Record.HasPayload();
            }
            if (Shape.RopeSize) {
                ok = ok && msg->GetPayloadCount() == 1
                    && msg->GetPayload(0).ConvertToString() == MakePayload(seq * 2 + 1, Shape.RopeSize, Shape.Kind);
            } else {
                ok = ok && msg->GetPayloadCount() == 0;
            }
            if (!ok) {
                Mismatches.fetch_add(1, std::memory_order_release);
            }
            Send(ev->Sender, new TEvTestResponse(seq), IEventHandle::MakeFlags(ev->GetChannel(), 0), ev->Cookie);
        }

        const TRequestShape Shape;
        std::atomic<size_t> Mismatches = 0;
    };

    // Keeps up to InFlyMax requests in flight until Total replies arrive. InFlyMax == Total sends everything at
    // once from Bootstrap, which is how the tests produce a burst. Definitely undelivered requests (an initial
    // handshake race) are sent again with the same content.
    class TDriverActor : public TActorBootstrapped<TDriverActor> {
    public:
        TDriverActor(const TActorId& responder, ui32 total, ui32 inFlyMax, const TRequestShape& shape, ui16 channel,
                NThreading::TPromise<ui32> done)
            : Responder(responder)
            , Total(total)
            , InFlyMax(inFlyMax)
            , Shape(shape)
            , Channel(channel)
            , Done(std::move(done))
        {}

        void Bootstrap() {
            Become(&TThis::StateFunc);
            Generate();
        }

    private:
        STRICT_STFUNC(StateFunc,
            hFunc(TEvTestResponse, Handle)
            hFunc(TEvents::TEvUndelivered, HandleUndelivered)
        )

        void SendOne(ui64 seq) {
            Send(Responder, MakeRequest(seq, Shape).Release(),
                IEventHandle::MakeFlags(Channel, 0) | IEventHandle::FlagTrackDelivery, seq);
            ++InFly;
        }

        void Generate() {
            while (InFly < InFlyMax && Sent < Total) {
                SendOne(Sent++);
            }
        }

        void HandleUndelivered(TEvents::TEvUndelivered::TPtr& ev) {
            --InFly;
            SendOne(ev->Cookie);
        }

        void Handle(TEvTestResponse::TPtr& ev) {
            const ui64 seq = ev->Get()->Record.GetConfirmedSequenceNumber();
            Y_ABORT_UNLESS(seq < Total && seq == ev->Cookie, "corrupted response seq# %" PRIu64, seq);
            --InFly;
            if (++Received == Total) {
                Done.SetValue(Received);
            } else {
                Generate();
            }
        }

        const TActorId Responder;
        const ui32 Total;
        const ui32 InFlyMax;
        const TRequestShape Shape;
        const ui16 Channel;
        NThreading::TPromise<ui32> Done;
        ui32 Sent = 0;
        ui32 Received = 0;
        ui32 InFly = 0;
    };

    // One small request at a time, the next one Interval after the previous reply: the latency-sensitive traffic
    // that has to keep flowing while a bulk transfer saturates the session.
    class TProbeActor : public TActorBootstrapped<TProbeActor> {
    public:
        TProbeActor(const TActorId& responder, const TRequestShape& shape, ui16 channel, TDuration interval)
            : Responder(responder)
            , Shape(shape)
            , Channel(channel)
            , Interval(interval)
        {}

        void Bootstrap() {
            Become(&TThis::StateFunc);
            SendNext();
        }

        void Stop() {
            Stopped.store(true, std::memory_order_release);
        }

        ui64 GetSent() const { return Sent.load(std::memory_order_acquire); }
        ui64 GetReceived() const { return Received.load(std::memory_order_acquire); }
        TDuration GetMaxRtt() const { return TDuration::MicroSeconds(MaxRttUs.load(std::memory_order_acquire)); }

    private:
        STRICT_STFUNC(StateFunc,
            hFunc(TEvTestResponse, Handle)
            cFunc(TEvents::TEvUndelivered::EventType, HandleUndelivered)
            cFunc(TEvents::TEvWakeup::EventType, SendNext)
        )

        void SendNext() {
            if (Stopped.load(std::memory_order_acquire)) {
                return;
            }
            const ui64 seq = Seq++;
            SentAt = TInstant::Now();
            Send(Responder, MakeRequest(seq, Shape).Release(),
                IEventHandle::MakeFlags(Channel, 0) | IEventHandle::FlagTrackDelivery, seq);
            Sent.fetch_add(1, std::memory_order_release);
        }

        void HandleUndelivered() {
            Sent.fetch_sub(1, std::memory_order_release);
            Schedule(Interval, NActors::NewEvent<TEvents::TEvWakeup>());
        }

        void Handle(TEvTestResponse::TPtr& ev) {
            if (ev->Cookie + 1 != Seq) {
                return; // a request reported as undelivered, but delivered after all
            }
            const ui64 rttUs = (TInstant::Now() - SentAt).MicroSeconds();
            if (rttUs > MaxRttUs.load(std::memory_order_relaxed)) {
                MaxRttUs.store(rttUs, std::memory_order_release);
            }
            Received.fetch_add(1, std::memory_order_release);
            Schedule(Interval, NActors::NewEvent<TEvents::TEvWakeup>());
        }

        const TActorId Responder;
        const TRequestShape Shape;
        const ui16 Channel;
        const TDuration Interval;
        ui64 Seq = 0;
        TInstant SentAt;
        std::atomic<bool> Stopped = false;
        std::atomic<ui64> Sent = 0;
        std::atomic<ui64> Received = 0;
        std::atomic<ui64> MaxRttUs = 0;
    };

    ////////////////////////////////////////////////////////////////////////////////////////////////////////////////
    // cluster

    struct TNodeCompression {
        bool Zstd = true;
        bool CompressXdc = false;
        i32 Level = 1;
        bool CrossDataCenterOnly = false;
        bool EnableXdc = true;
    };

    struct TClusterOptions {
        TNodeCompression Node1;
        TNodeCompression Node2;
        ui32 TcpSocketBufferSize = 0;
        ui32 MinWriteBufferSize = 0;
        ui32 MaxSerializeWindowSize = 0;
        TDuration DeadPeer = TDuration::Seconds(2);
        TTestICCluster::TLocationProvider Locations;
        TTestICCluster::TTrafficInterrupterSettings *TrafficInterrupter = nullptr;
        bool UseTls = false;
    };

    std::unique_ptr<TTestICCluster> MakeCluster(const TClusterOptions& opts, ui32 numNodes = 2) {
        auto customizer = [opts](ui32 nodeId, TInterconnectSettings& settings) {
            const TNodeCompression& c = nodeId == 1 ? opts.Node1 : opts.Node2;
            settings.V2.Enable = true;
            settings.V2.Threads = 4; // non-zero Threads is what starts the v2 engine
            settings.V2.ChecksumEvents = true;
            settings.EnableExternalDataChannel = c.EnableXdc;
            settings.V2.CompressionCodec = c.Zstd
                ? TInterconnectSettings::TV2::ECompressionCodec::ZSTD
                : TInterconnectSettings::TV2::ECompressionCodec::NONE;
            settings.V2.CompressionLevel = c.Level;
            settings.V2.CompressExternalDataChannel = c.CompressXdc;
            settings.V2.CompressionCrossDataCenterOnly = c.CrossDataCenterOnly;
            // The engine pings every Min(DeadPeer / 4, PingPeriod); lift the PingPeriod cap so that a long DeadPeer
            // really makes pings rare. With the default DeadPeer the cap is above DeadPeer / 4 and nothing changes.
            settings.PingPeriod = Max(settings.PingPeriod, opts.DeadPeer / 4);
            if (opts.TcpSocketBufferSize) {
                settings.TCPSocketBufferSize = opts.TcpSocketBufferSize;
            }
            if (opts.MinWriteBufferSize) {
                settings.V2.MinWriteBufferSize = opts.MinWriteBufferSize;
            }
            if (opts.MaxSerializeWindowSize) {
                settings.V2.MinSerializeWindowSize = Min<ui32>(settings.V2.MinSerializeWindowSize,
                    opts.MaxSerializeWindowSize);
                settings.V2.MaxSerializeWindowSize = opts.MaxSerializeWindowSize;
            }
        };
        const auto flags = opts.UseTls
            ? TTestICCluster::Flags(TTestICCluster::USE_TLS | TTestICCluster::DISABLE_RDMA)
            : TTestICCluster::EMPTY;
        return std::make_unique<TTestICCluster>(numNodes, TChannelsConfig(), opts.TrafficInterrupter,
            /*loggerSettings=*/nullptr, flags, TTestICCluster::TCheckerFactory{}, opts.DeadPeer,
            TNode::DefaultInflight(), customizer, TNode::TLogBackendFactory{}, /*numThreads=*/1, TVector<ui32>{0},
            opts.Locations);
    }

    TNodeLocation MakeLocation(std::optional<TString> pile, std::optional<TString> dataCenter) {
        NActorsInterconnect::TNodeLocation proto;
        if (pile) {
            proto.SetBridgePileName(*pile);
        }
        if (dataCenter) {
            proto.SetDataCenter(*dataCenter);
        }
        return TNodeLocation(proto);
    }

    TTestICCluster::TLocationProvider MakeLocations(TNodeLocation node1, TNodeLocation node2) {
        return [node1, node2](ui32 nodeId) {
            return nodeId == 1 ? node1 : node2;
        };
    }

    struct TRunningLoad {
        NThreading::TFuture<ui32> Future;
        TValidatingEchoActor *Echo = nullptr;
        ui32 Total = 0;
    };

    TRunningLoad StartLoad(TTestICCluster& cluster, ui32 from, ui32 to, const TRequestShape& shape, ui32 total,
            ui32 inFly, ui16 channel) {
        auto *echo = new TValidatingEchoActor(shape);
        const TActorId echoId = cluster.RegisterActor(echo, to);
        auto promise = NThreading::NewPromise<ui32>();
        TRunningLoad load{promise.GetFuture(), echo, total};
        cluster.RegisterActor(new TDriverActor(echoId, total, inFly, shape, channel, promise), from);
        return load;
    }

    void FinishLoad(const TRunningLoad& load, TDuration timeout, TStringBuf what) {
        UNIT_ASSERT_C(load.Future.Wait(timeout), TStringBuilder() << what << ": stalled");
        UNIT_ASSERT_VALUES_EQUAL_C(load.Future.GetValueSync(), load.Total, what);
        UNIT_ASSERT_VALUES_EQUAL_C(load.Echo->GetMismatches(), 0u, TStringBuilder() << what << ": corrupted payloads");
    }

    void RunLoad(TTestICCluster& cluster, ui32 from, ui32 to, const TRequestShape& shape, ui32 total, ui32 inFly,
            ui16 channel, TStringBuf what) {
        FinishLoad(StartLoad(cluster, from, to, shape, total, inFly, channel), TDuration::Seconds(60), what);
    }

    ////////////////////////////////////////////////////////////////////////////////////////////////////////////////
    // session diagnostics

    ui64 GetRowCounter(const TString& page, TStringBuf name) {
        const auto value = GetSessionRow(page, name);
        if (!value) {
            ythrow TPatternNotFound() << "expected one numeric row " << name;
        }
        return *value;
    }

    struct TSessionStats {
        TString Compression;
        ui64 UseCompressionZstd = 0;
        ui64 UseXdcCompression = 0;
        ui64 UseExternalDataChannel = 0;
        ui64 MainLogicalSent = 0;
        ui64 MainWireSent = 0;
        ui64 XdcLogicalSent = 0;
        ui64 XdcWireSent = 0;
        ui64 MainLogicalReceived = 0;
        ui64 MainWireReceived = 0;
        ui64 XdcLogicalReceived = 0;
        ui64 XdcWireReceived = 0;
        // Rendered only for compressed sessions.
        bool HasCompressorStats = false;
        ui64 MainBatchesCompressed = 0;
        ui64 MainBatchesMissed = 0;
        ui64 XdcBlocksCompressed = 0;
        ui64 XdcBlocksMissed = 0;
        ui64 RawStages = 0;

        TString Describe() const {
            TStringBuilder s;
            s << "Compression# " << Compression << " UseCompressionZstd# " << UseCompressionZstd
                << " UseXdcCompression# " << UseXdcCompression
                << " UseExternalDataChannel# " << UseExternalDataChannel
                << " Main sent logical/wire# " << MainLogicalSent << '/' << MainWireSent
                << " Xdc sent logical/wire# " << XdcLogicalSent << '/' << XdcWireSent
                << " Main received logical/wire# " << MainLogicalReceived << '/' << MainWireReceived
                << " Xdc received logical/wire# " << XdcLogicalReceived << '/' << XdcWireReceived;
            if (HasCompressorStats) {
                s << " MainBatchesCompressed# " << MainBatchesCompressed
                    << " MainBatchesMissed# " << MainBatchesMissed
                    << " XdcBlocksCompressed# " << XdcBlocksCompressed
                    << " XdcBlocksMissed# " << XdcBlocksMissed
                    << " RawStages# " << RawStages;
            }
            return s;
        }
    };

    TSessionStats ReadSessionStats(TTestICCluster& cluster, ui32 me, ui32 peer) {
        const TString page = GetSessionPage(cluster, me, peer);
        if (!page.Contains("Session (v2)")) {
            ythrow TPatternNotFound() << "no v2 session";
        }
        TSessionStats s;
        s.Compression = GetSessionRowValue(page, "Compression").value_or(TString{});
        s.UseCompressionZstd = GetRowCounter(page, "Params.UseCompressionZstd");
        s.UseXdcCompression = GetRowCounter(page, "Params.UseXdcCompression");
        s.UseExternalDataChannel = GetRowCounter(page, "Params.UseExternalDataChannel");
        s.MainLogicalSent = GetRowCounter(page, "MainLogicalSent");
        s.MainWireSent = GetRowCounter(page, "MainWireSent");
        s.XdcLogicalSent = GetRowCounter(page, "XdcLogicalSent");
        s.XdcWireSent = GetRowCounter(page, "XdcWireSent");
        s.MainLogicalReceived = GetRowCounter(page, "MainLogicalReceived");
        s.MainWireReceived = GetRowCounter(page, "MainWireReceived");
        s.XdcLogicalReceived = GetRowCounter(page, "XdcLogicalReceived");
        s.XdcWireReceived = GetRowCounter(page, "XdcWireReceived");
        if (const auto batches = GetSessionRow(page, "MainBatchesCompressed")) {
            s.HasCompressorStats = true;
            s.MainBatchesCompressed = *batches;
            s.MainBatchesMissed = GetRowCounter(page, "MainBatchesMissed");
            s.XdcBlocksCompressed = GetRowCounter(page, "XdcBlocksCompressed");
            s.XdcBlocksMissed = GetRowCounter(page, "XdcBlocksMissed");
            s.RawStages = GetRowCounter(page, "RawStages");
        }
        return s;
    }

    // Polls the diagnostics until `pred` holds; counters are updated on write completion, slightly after the
    // traffic that caused them is observed by the application.
    template <typename TPred>
    TSessionStats WaitStats(TTestICCluster& cluster, ui32 me, ui32 peer, TPred&& pred, TStringBuf what,
            TDuration timeout = TDuration::Seconds(20)) {
        std::optional<TSessionStats> last;
        TString lastError;
        const TInstant deadline = TInstant::Now() + timeout;
        while (TInstant::Now() < deadline) {
            try {
                TSessionStats s = ReadSessionStats(cluster, me, peer);
                if (pred(s)) {
                    return s;
                }
                last = std::move(s);
            } catch (const TPatternNotFound& error) {
                lastError = error.what();
            }
            Sleep(TDuration::MilliSeconds(20));
        }
        UNIT_FAIL(TStringBuilder() << "session " << me << " -> " << peer << ": condition not met: " << what
            << "; last# " << (last ? last->Describe() : TString("n/a")) << " error# " << lastError);
        return {};
    }

    void AssertMode(TTestICCluster& cluster, ui32 me, ui32 peer, EMode mode) {
        WaitStats(cluster, me, peer, [&](const TSessionStats& s) {
            return s.UseCompressionZstd == ui64(mode != EMode::None)
                && s.UseXdcCompression == ui64(mode == EMode::MainXdc)
                && s.Compression == SessionModeText(mode)
                && s.HasCompressorStats == (mode != EMode::None);
        }, TStringBuilder() << "negotiated mode is " << SessionModeText(mode));
    }

    // An idle session that was already used for the given round trip, so the next traffic starts from it.
    void Establish(TTestICCluster& cluster, ui32 from, ui32 to) {
        RunLoad(cluster, from, to, TRequestShape{.InlineSize = 64}, /*total=*/1, /*inFly=*/1, /*channel=*/0,
            "session establishment");
    }

    ////////////////////////////////////////////////////////////////////////////////////////////////////////////////
    // round trips

    void RunCompressedRoundTrip(EMode mode, EPayloadKind kind, const TString& name, bool useTls = false) {
        TClusterOptions opts;
        opts.UseTls = useTls;
        opts.Node1.CompressXdc = opts.Node2.CompressXdc = mode == EMode::MainXdc;
        TLoadTrace trace;
        auto cluster = MakeCluster(opts);
        TTraceOnFailure traceOnFailure(&trace, name, CompressionSuite);

        // The main stream carries the inline payloads; the ropes go over XDC, raw unless XDC compression is on.
        const TRunningLoad inlineLoad = StartLoad(*cluster, 1, 2, TRequestShape{.InlineSize = 16384, .Kind = kind},
            /*total=*/1000, /*inFly=*/16, /*channel=*/1);
        const TRunningLoad ropeLoad = StartLoad(*cluster, 1, 2, TRequestShape{.RopeSize = 65536, .Kind = kind},
            /*total=*/200, /*inFly=*/8, /*channel=*/2);
        FinishLoad(inlineLoad, TDuration::Seconds(90), "inline payload load");
        FinishLoad(ropeLoad, TDuration::Seconds(90), "rope payload load");

        AssertMode(*cluster, 1, 2, mode);
        AssertMode(*cluster, 2, 1, mode);

        if (kind == EPayloadKind::Repetitive) {
            WaitStats(*cluster, 1, 2, [](const TSessionStats& s) {
                return s.MainBatchesCompressed > 0 && s.MainWireSent < s.MainLogicalSent;
            }, "main stream compressed by the sender");
            WaitStats(*cluster, 2, 1, [](const TSessionStats& s) {
                return s.MainWireReceived < s.MainLogicalReceived;
            }, "main stream expanded by the receiver");
        } else {
            WaitStats(*cluster, 1, 2, [](const TSessionStats& s) {
                // Event headers may still compress in a small batch; the payload bytes go raw.
                return s.MainBatchesMissed > 0 && s.MainWireSent * 10 >= s.MainLogicalSent * 9;
            }, "incompressible main stream goes raw");
        }

        if (mode == EMode::MainXdc && kind == EPayloadKind::Repetitive) {
            WaitStats(*cluster, 1, 2, [](const TSessionStats& s) {
                return s.XdcBlocksCompressed > 0 && s.XdcWireSent < s.XdcLogicalSent;
            }, "XDC compressed by the sender");
            WaitStats(*cluster, 2, 1, [](const TSessionStats& s) {
                return s.XdcWireReceived < s.XdcLogicalReceived;
            }, "XDC expanded by the receiver");
        } else {
            WaitStats(*cluster, 1, 2, [&](const TSessionStats& s) {
                const bool attempted = mode == EMode::MainXdc;
                return s.XdcBlocksCompressed == 0 && (s.XdcBlocksMissed > 0) == attempted
                    && s.XdcWireSent > 0 && s.XdcWireSent == s.XdcLogicalSent;
            }, "XDC goes raw");
            WaitStats(*cluster, 2, 1, [](const TSessionStats& s) {
                return s.XdcWireReceived > 0 && s.XdcWireReceived == s.XdcLogicalReceived;
            }, "XDC received raw");
        }
    }

    ////////////////////////////////////////////////////////////////////////////////////////////////////////////////
    // handshake

    struct THandshakeCase {
        TNodeCompression Node1;
        TNodeCompression Node2;
        TTestICCluster::TLocationProvider Locations;
        ui32 Initiator = 1;
        EMode Expected = EMode::None;
    };

    // Only the initiator has traffic when the session is established, so it runs the outgoing handshake and its
    // peer the incoming one. Bursts then go both ways over that session: a compressed session must compress in
    // both directions (each sender with its own level), a plain one must still carry everything.
    void RunHandshakeCase(const THandshakeCase& c, const TString& name) {
        TClusterOptions opts;
        opts.Node1 = c.Node1;
        opts.Node2 = c.Node2;
        opts.Locations = c.Locations;
        TLoadTrace trace;
        auto cluster = MakeCluster(opts);
        TTraceOnFailure traceOnFailure(&trace, name, CompressionSuite);

        const ui32 a = c.Initiator;
        const ui32 b = 3 - a;
        const TRequestShape shape{.InlineSize = 16384, .RopeSize = 65536, .Kind = EPayloadKind::Repetitive};

        RunLoad(*cluster, a, b, shape, /*total=*/64, /*inFly=*/64, /*channel=*/1, "initiator burst");
        AssertMode(*cluster, a, b, c.Expected);
        AssertMode(*cluster, b, a, c.Expected);

        RunLoad(*cluster, b, a, shape, /*total=*/64, /*inFly=*/64, /*channel=*/1, "acceptor burst");
        AssertMode(*cluster, a, b, c.Expected);
        AssertMode(*cluster, b, a, c.Expected);

        for (const auto& [me, peer] : {std::make_pair(a, b), std::make_pair(b, a)}) {
            switch (c.Expected) {
                case EMode::None:
                    // Plain v2: no compressor, so logical and wire bytes are the same counters.
                    WaitStats(*cluster, me, peer, [](const TSessionStats& s) {
                        return s.MainLogicalSent > 0 && s.MainWireSent == s.MainLogicalSent
                            && s.XdcWireSent == s.XdcLogicalSent
                            && s.MainWireReceived == s.MainLogicalReceived
                            && s.XdcWireReceived == s.XdcLogicalReceived;
                    }, "plain session");
                    break;
                case EMode::Main:
                    WaitStats(*cluster, me, peer, [](const TSessionStats& s) {
                        return s.MainBatchesCompressed > 0 && s.XdcBlocksCompressed == 0 && s.XdcBlocksMissed == 0;
                    }, "main stream compressed, XDC raw");
                    break;
                case EMode::MainXdc:
                    WaitStats(*cluster, me, peer, [](const TSessionStats& s) {
                        return s.MainBatchesCompressed > 0 && s.XdcBlocksCompressed > 0;
                    }, "both streams compressed");
                    break;
            }
        }
    }

    TNodeCompression PlainNode() {
        return TNodeCompression{.Zstd = false};
    }

    TNodeCompression ZstdNode(bool compressXdc = false) {
        return TNodeCompression{.Zstd = true, .CompressXdc = compressXdc};
    }

    TNodeCompression CrossDcNode(bool crossDataCenterOnly = true) {
        return TNodeCompression{.Zstd = true, .CrossDataCenterOnly = crossDataCenterOnly};
    }

#define SKIP_WITHOUT_URING() \
    if (!TUringContext::IsAvailable()) { \
        Cerr << "io_uring not available; skipping" << Endl; \
        return; \
    }

} // namespace

Y_UNIT_TEST_SUITE(InterconnectSessionV2Compression) {

    Y_UNIT_TEST(WireMeasurementRequiresTheSameSession) {
        const TString rows = "<tr><td>MainLogicalSent</td><td>32</td></tr>"
            "<tr><td>MainWireSent</td><td>16</td></tr><tr><td>XdcLogicalSent</td><td>8</td></tr>"
            "<tr><td>XdcWireSent</td><td>4</td></tr>";
        UNIT_ASSERT(!ParseWireSnapshot(rows));
        const auto begin = ParseWireSnapshot("<tr><td>SessionID</td><td>first</td></tr>" + rows);
        UNIT_ASSERT(begin);
        UNIT_ASSERT(!ParseWireSnapshot("<tr><td>SessionID</td><td>first</td></tr>" + rows + rows));
        TWireSnapshot end{"first", 64, 32, 16, 8};
        const auto delta = WireDelta(end, begin);
        UNIT_ASSERT(delta);
        UNIT_ASSERT_VALUES_EQUAL(delta->MainLogical, 32);
        UNIT_ASSERT_VALUES_EQUAL(delta->MainWire, 16);
        UNIT_ASSERT_VALUES_EQUAL(delta->XdcLogical, 8);
        UNIT_ASSERT_VALUES_EQUAL(delta->XdcWire, 4);
        end.SessionId = "second";
        UNIT_ASSERT(!WireDelta(end, begin));
        UNIT_ASSERT(!WireDelta(begin, end));
    }

    Y_UNIT_TEST(RoundTripMainRepetitive) {
        SKIP_WITHOUT_URING();
        RunCompressedRoundTrip(EMode::Main, EPayloadKind::Repetitive, "RoundTripMainRepetitive");
    }

    Y_UNIT_TEST(RoundTripMainIncompressible) {
        SKIP_WITHOUT_URING();
        RunCompressedRoundTrip(EMode::Main, EPayloadKind::Incompressible, "RoundTripMainIncompressible");
    }

    Y_UNIT_TEST(RoundTripMainXdcRepetitive) {
        SKIP_WITHOUT_URING();
        RunCompressedRoundTrip(EMode::MainXdc, EPayloadKind::Repetitive, "RoundTripMainXdcRepetitive");
    }

    Y_UNIT_TEST(RoundTripMainXdcRepetitiveTls) {
        SKIP_WITHOUT_URING();
        RunCompressedRoundTrip(EMode::MainXdc, EPayloadKind::Repetitive, "RoundTripMainXdcRepetitiveTls", true);
    }

    Y_UNIT_TEST(RoundTripMainXdcIncompressible) {
        SKIP_WITHOUT_URING();
        RunCompressedRoundTrip(EMode::MainXdc, EPayloadKind::Incompressible, "RoundTripMainXdcIncompressible");
    }

    Y_UNIT_TEST(ReconnectStartsANewWireMeasurement) {
        SKIP_WITHOUT_URING();
        TClusterOptions opts;
        opts.Node1 = opts.Node2 = ZstdNode(true);
        auto cluster = MakeCluster(opts);
        auto *monitor = new TConnectionMonitorActor(2);
        cluster->RegisterActor(monitor, 1);
        auto sample = [&] {
            RunLoad(*cluster, 1, 2, {.InlineSize = 32768, .RopeSize = 32768}, 32, 8, 1, "compressed exchange");
            WaitStats(*cluster, 1, 2, [](const TSessionStats& s) {
                return s.MainBatchesCompressed && s.XdcBlocksCompressed;
            }, "both streams compressed");
            auto snapshot = ParseWireSnapshot(GetSessionPage(*cluster, 1, 2));
            UNIT_ASSERT(snapshot);
            return snapshot;
        };
        const auto before = sample();
        WaitFor(TDuration::Seconds(20), [&] { return monitor->Connects() > 0; }, "connected");
        const size_t disconnects = monitor->Disconnects();
        cluster->GetNode(1)->Send(cluster->InterconnectProxy(2, 1), NActors::NewEvent<TEvInterconnect::TEvClosePeerSocket>());
        WaitFor(TDuration::Seconds(20), [&] { return monitor->Disconnects() > disconnects; }, "disconnected");
        UNIT_ASSERT(!WireDelta(sample(), before));
    }

#ifndef LWTRACE_DISABLE
    Y_UNIT_TEST(CompressedSessionMigratesDuringTransfer) {
        SKIP_WITHOUT_URING();
        NTesting::TScopedEnvironment shards("YDB_IC_V2_SHARDS", "2");
        TClusterOptions opts;
        opts.Node1 = opts.Node2 = ZstdNode(true);
        opts.MaxSerializeWindowSize = 16 * 1024;
        opts.DeadPeer = TDuration::Seconds(60);
        auto cluster = MakeCluster(opts, 4);

        // Three connections guarantee two on one shard. Load every connection on that shard so any
        // session picked by the balancer carries traffic, and leave the other shard idle.
        struct TPeer {
            ui32 Node;
            TString SessionId;
            ui64 Handle;
            TRunningLoad Load;
        };
        std::array<TVector<TPeer>, 2> peers;
        for (ui32 peer : {2u, 3u, 4u}) {
            Establish(*cluster, 1, peer);
            AssertMode(*cluster, 1, peer, EMode::MainXdc);
            const TString page = GetSessionPage(*cluster, 1, peer);
            peers.at(GetRowCounter(page, "OwnerShard")).push_back({
                peer, GetSessionRowValue(page, "SessionID").value(), GetRowCounter(page, "EngineHandle"), {}});
        }
        const ui32 source = peers[0].size() >= 2 ? 0 : 1;

        // Keep the worker busy on compressed XDC blocks until the balancer runs.
        NLWTrace::TManager trace(*Singleton<NLWTrace::TProbeRegistry>(), true);
        NLWTrace::TQuery query;
        query.SetPerThreadLogSize(4096);
        auto *block = query.AddBlocks();
        block->MutableProbeDesc()->SetProvider("INTERCONNECT_V2_PROVIDER");
        block->MutableProbeDesc()->SetName("IO");
        auto *op = block->MutablePredicate()->AddOperators();
        op->SetType(NLWTrace::OT_EQ);
        op->AddArgument()->SetParam("operation");
        op->AddArgument()->SetValue("compress-xdc");
        block->AddAction()->MutableLogAction()->SetLogTimestamp(true);
        block->AddAction()->MutableSleepAction()->SetNanoSeconds(2'000'000);
        trace.New("compression-load", query);

        // A single rope spans many XDC windows, so both workers must compress parts of the same event.
        const TRequestShape shape{.RopeSize = 16 * 1024 * 1024};
        for (auto& peer : peers[source]) {
            peer.Load = StartLoad(*cluster, 1, peer.Node, shape, 1, 1, 1);
        }
        const TPeer *moved = nullptr;
        WaitFor(TDuration::Seconds(30), [&] {
            const auto records = TLoadTrace::ReadIo(trace, "compression-load");
            for (const auto& peer : peers[source]) {
                std::optional<TThread::TId> worker;
                for (const auto& r : records) {
                    if (r.Session != peer.Handle) {
                        continue;
                    }
                    if (worker && *worker != r.Tid) {
                        moved = &peer;
                        return true;
                    }
                    worker = r.Tid;
                }
            }
            return false;
        }, "two workers compressed the same XDC payload across a shard handoff");
        trace.Stop("compression-load");
        const TString page = GetSessionPage(*cluster, 1, moved->Node);
        UNIT_ASSERT_VALUES_EQUAL(GetSessionRowValue(page, "SessionID").value(), moved->SessionId);
        for (const auto& peer : peers[source]) {
            FinishLoad(peer.Load, TDuration::Seconds(60), "compressed load across shard handoff");
        }
    }

    // A successful main write can follow a blocked XDC write. Only a completion on the same socket ends its poll.
    static bool HasBlockedTlsWrite(const std::vector<TIoRecord>& records, ui64 session, ui64 cutoff) {
        std::array<bool, 2> blocked{};
        for (const auto& r : records) {
            if (r.Session != session) {
                continue;
            }
            if (r.Operation == "tls-poll-submit" && r.Size == POLLOUT) {
                blocked[r.Xdc] = r.Cycles <= cutoff;
            } else if (r.Operation == "tls-write-complete") {
                blocked[r.Xdc] = false;
            }
        }
        return blocked[0] || blocked[1];
    }

    Y_UNIT_TEST(TlsWritePollIsTrackedPerSocket) {
        for (bool xdc : {false, true}) {
            std::vector<TIoRecord> records{
                {.Cycles = 1, .Session = 1, .Operation = "tls-poll-submit", .Xdc = xdc, .Size = POLLOUT},
                {.Cycles = 2, .Session = 1, .Operation = "tls-write-complete", .Xdc = !xdc},
            };
            UNIT_ASSERT(HasBlockedTlsWrite(records, 1, 2));
            records.push_back({.Cycles = 3, .Session = 1, .Operation = "tls-write-complete", .Xdc = xdc, .Size = POLLOUT});
            UNIT_ASSERT(!HasBlockedTlsWrite(records, 1, 2));
            records.push_back({.Cycles = 4, .Session = 1, .Operation = "tls-poll-submit", .Xdc = xdc, .Size = POLLOUT});
            UNIT_ASSERT(!HasBlockedTlsWrite(records, 1, 2));
        }
    }

    Y_UNIT_TEST(TlsSessionWithBlockedWriteMigratesAndTimesOut) {
        SKIP_WITHOUT_URING();
        NTesting::TScopedEnvironment shards("YDB_IC_V2_SHARDS", "2");
        TTestICCluster::TTrafficInterrupterSettings interrupter{
            .RejectingTrafficTimeout = TDuration::Zero(),
            .BandWidth = 0.0,
            .Disconnect = false,
        };
        TClusterOptions opts;
        opts.UseTls = true;
        opts.Node1 = opts.Node2 = ZstdNode(true);
        opts.TcpSocketBufferSize = 8192;
        opts.DeadPeer = TDuration::Seconds(5);
        opts.TrafficInterrupter = &interrupter;
        auto cluster = MakeCluster(opts, 4);
        constexpr ui32 me = 4; // outgoing sessions from the highest node id do not send ping requests

        struct TPeer {
            ui32 Node;
            ui64 Handle;
            TRunningLoad Load;
            TConnectionMonitorActor *Monitor;
            size_t DisconnectsBefore = 0;
        };
        // Three connections guarantee two on one shard; load both so either balancer candidate is backpressured.
        std::array<TVector<TPeer>, 2> peers;
        for (ui32 peer : {1u, 2u, 3u}) {
            Establish(*cluster, me, peer);
            AssertMode(*cluster, me, peer, EMode::MainXdc);
            const TString page = GetSessionPage(*cluster, me, peer);
            auto *monitor = new TConnectionMonitorActor(peer);
            cluster->RegisterActor(monitor, me);
            peers.at(GetRowCounter(page, "OwnerShard")).push_back({
                .Node = peer, .Handle = GetRowCounter(page, "EngineHandle"), .Monitor = monitor});
        }
        const ui32 source = peers[0].size() >= 2 ? 0 : 1;

        NLWTrace::TManager trace(*Singleton<NLWTrace::TProbeRegistry>(), true);
        NLWTrace::TQuery query;
        query.SetPerThreadLogSize(8192);
        for (const char *operation : {"tls-poll-submit", "tls-write-complete", "migrate-start", "migrate-complete"}) {
            auto *block = query.AddBlocks();
            block->MutableProbeDesc()->SetProvider("INTERCONNECT_V2_PROVIDER");
            block->MutableProbeDesc()->SetName("IO");
            auto *op = block->MutablePredicate()->AddOperators();
            op->SetType(NLWTrace::OT_EQ);
            op->AddArgument()->SetParam("operation");
            op->AddArgument()->SetValue(operation);
            block->AddAction()->MutableLogAction()->SetLogTimestamp(true);
            if (TStringBuf(operation) == "tls-poll-submit") {
                auto *events = block->MutablePredicate()->AddOperators();
                events->SetType(NLWTrace::OT_EQ);
                events->AddArgument()->SetParam("resultOrSize");
                events->AddArgument()->SetValue(ToString(POLLOUT));
            }
        }
        trace.New("tls-migration", query);

        const TRequestShape shape{
            .InlineSize = 16 * 1024 * 1024,
            .RopeSize = 16 * 1024 * 1024,
            .Kind = EPayloadKind::Incompressible,
        };
        for (ui32 node = 1; node <= 4; ++node) {
            cluster->StartBlackhole(node);
        }
        for (auto& peer : peers[source]) {
            peer.DisconnectsBefore = peer.Monitor->Disconnects();
            peer.Load = StartLoad(*cluster, me, peer.Node, shape, 1, 1, 1);
        }

        WaitFor(TDuration::Seconds(30), [&] {
            const ui64 cutoff = GetCycleCount() - DurationToCycles(TDuration::MilliSeconds(100));
            const auto records = TLoadTrace::ReadIo(trace, "tls-migration");
            return AllOf(peers[source], [&](const TPeer& peer) {
                return HasBlockedTlsWrite(records, peer.Handle, cutoff);
            });
        }, "TLS readiness polls remain pending");

        // Delayed monitoring commands keep only the source shard busy until the balancer selects a session.
        NLWTrace::TQuery sourceLoad;
        sourceLoad.SetPerThreadLogSize(1024);
        auto *command = sourceLoad.AddBlocks();
        command->MutableProbeDesc()->SetProvider("INTERCONNECT_V2_PROVIDER");
        command->MutableProbeDesc()->SetName("Command");
        auto *type = command->MutablePredicate()->AddOperators();
        type->SetType(NLWTrace::OT_EQ);
        type->AddArgument()->SetParam("type");
        type->AddArgument()->SetValue(ToString(static_cast<ui32>(ENetwork::EvUringMonRequest)));
        command->AddAction()->MutableLogAction()->SetLogTimestamp(true);
        command->AddAction()->MutableSleepAction()->SetNanoSeconds(50'000'000);
        trace.New("source-load", sourceLoad);

        const TPeer *moved = nullptr;
        i64 pendingWrites = 0;
        WaitFor(TDuration::Seconds(30), [&] {
            for (const auto& peer : peers[source]) {
                GetSessionPage(*cluster, me, peer.Node);
            }
            const auto records = TLoadTrace::ReadIo(trace, "tls-migration");
            for (const auto& peer : peers[source]) {
                const auto it = std::ranges::find_if(records, [&](const TIoRecord& r) {
                    return r.Session == peer.Handle && r.Operation == "migrate-start";
                });
                if (it != records.end()) {
                    moved = &peer;
                    pendingWrites = it->Size;
                    return true;
                }
            }
            return false;
        }, "balancer selected a TLS session");
        UNIT_ASSERT_GT(pendingWrites, 0);
        WaitFor(TDuration::Seconds(30), [&] {
            const auto records = TLoadTrace::ReadIo(trace, "tls-migration");
            return AnyOf(records, [&](const TIoRecord& r) {
                return r.Session == moved->Handle && r.Operation == "migrate-complete";
            });
        }, "TLS session with a blocked write completed its shard handoff");
        trace.Stop("tls-migration");
        trace.Stop("source-load");

        WaitFor(opts.DeadPeer + TDuration::Seconds(20), [&] {
            return moved->Monitor->Disconnects() > moved->DisconnectsBefore;
        }, "dead peer detected after migrating a blocked TLS write");
        for (ui32 node = 1; node <= 4; ++node) {
            cluster->StopBlackhole(node);
        }
    }
#endif

    // A request that fits into one minimum-size write on an idle session is sent raw even though it compresses
    // well: the idle socket never waits for compression. The same data as a burst does get compressed.
    Y_UNIT_TEST(IsolatedSmallRequestGoesRaw) {
        SKIP_WITHOUT_URING();
        TClusterOptions opts;
        opts.Node1.EnableXdc = opts.Node2.EnableXdc = false;
        // Pings are system traffic through the same path; keep them rare so that none overlaps a request.
        opts.DeadPeer = TDuration::Seconds(60);
        TLoadTrace trace;
        auto cluster = MakeCluster(opts);
        TTraceOnFailure traceOnFailure(&trace, "IsolatedSmallRequestGoesRaw", CompressionSuite);

        Establish(*cluster, 1, 2);
        AssertMode(*cluster, 1, 2, EMode::Main);
        AssertMode(*cluster, 2, 1, EMode::Main);
        // Everything sent so far is completely written once the counters stop moving.
        auto settled = [&](ui32 me, ui32 peer) {
            std::optional<TSessionStats> prev;
            return WaitStats(*cluster, me, peer, [&](const TSessionStats& s) {
                const bool same = prev && prev->MainLogicalSent == s.MainLogicalSent
                    && prev->MainWireSent == s.MainWireSent;
                prev = s;
                return same;
            }, "counters settled");
        };
        const TSessionStats before12 = settled(1, 2);
        const TSessionStats before21 = settled(2, 1);

        const TRequestShape small{.InlineSize = 2048, .Kind = EPayloadKind::Repetitive};
        constexpr ui32 numRequests = 8;
        for (ui32 i = 0; i < numRequests; ++i) {
            RunLoad(*cluster, 1, 2, small, /*total=*/1, /*inFly=*/1, /*channel=*/1, "isolated request");
        }

        const TSessionStats after12 = WaitStats(*cluster, 1, 2, [&](const TSessionStats& s) {
            return s.MainLogicalSent >= before12.MainLogicalSent + numRequests * small.InlineSize
                && s.RawStages >= before12.RawStages + numRequests;
        }, "isolated requests written");
        UNIT_ASSERT_VALUES_EQUAL_C(after12.MainBatchesCompressed, before12.MainBatchesCompressed, after12.Describe());
        UNIT_ASSERT_VALUES_EQUAL_C(after12.MainWireSent - before12.MainWireSent,
            after12.MainLogicalSent - before12.MainLogicalSent, after12.Describe());

        const TSessionStats after21 = WaitStats(*cluster, 2, 1, [&](const TSessionStats& s) {
            return s.RawStages >= before21.RawStages + numRequests;
        }, "isolated replies written");
        UNIT_ASSERT_VALUES_EQUAL_C(after21.MainBatchesCompressed, before21.MainBatchesCompressed, after21.Describe());
        UNIT_ASSERT_VALUES_EQUAL_C(after21.MainWireSent - before21.MainWireSent,
            after21.MainLogicalSent - before21.MainLogicalSent, after21.Describe());

        // the same requests, all at once
        RunLoad(*cluster, 1, 2, small, /*total=*/64, /*inFly=*/64, /*channel=*/1, "burst");
        WaitStats(*cluster, 1, 2, [&](const TSessionStats& s) {
            return s.MainBatchesCompressed > after12.MainBatchesCompressed
                && s.MainWireSent - after12.MainWireSent < s.MainLogicalSent - after12.MainLogicalSent;
        }, "burst compressed");
    }

    // A burst on an idle session: its first write is a raw batch capped at MinWriteBufferSize and is submitted
    // before any compression starts; the rest is compressed while a write is outstanding.
    Y_UNIT_TEST(BulkBurstWritesBeforeCompressing) {
        SKIP_WITHOUT_URING();
#ifndef LWTRACE_DISABLE
        // Event chunks are bounded by the serializer's 4 KiB channel quota (plus a little slack after a
        // refill); a larger cap makes "at most one chunk over" impossible to confuse with a cap overrun.
        constexpr ui32 minWriteBufferSize = 8192;
        TClusterOptions opts;
        opts.Node1.EnableXdc = opts.Node2.EnableXdc = false;
        opts.MinWriteBufferSize = minWriteBufferSize;
        opts.DeadPeer = TDuration::Seconds(60); // rare pings: the burst starts on an idle session
        auto cluster = MakeCluster(opts);

        Establish(*cluster, 1, 2);
        AssertMode(*cluster, 1, 2, EMode::Main);
        Sleep(TDuration::MilliSeconds(100));

        TLoadTrace trace(/*ioLogSize=*/16384);
        TTraceOnFailure traceOnFailure(&trace, "BulkBurstWritesBeforeCompressing", CompressionSuite);

        RunLoad(*cluster, 1, 2, TRequestShape{.InlineSize = 32768, .Kind = EPayloadKind::Repetitive},
            /*total=*/64, /*inFly=*/64, /*channel=*/1, "burst");
        trace.Stop();
        const std::vector<TIoRecord> records = trace.ReadIo();

        THashMap<ui64, std::vector<const TIoRecord*>> bySession;
        THashMap<ui64, ui64> submittedBytes;
        for (const TIoRecord& r : records) {
            bySession[r.Session].push_back(&r);
            if (r.Operation == "write-submit") {
                submittedBytes[r.Session] += r.Size;
            }
        }
        ui64 sender = 0;
        ui64 senderBytes = 0;
        for (const auto& [session, bytes] : submittedBytes) {
            if (bytes > senderBytes) {
                sender = session;
                senderBytes = bytes;
            }
        }
        UNIT_ASSERT_C(sender, "no write-submit traced");

        // Every compression step, of any session, runs while that session has a write outstanding. A socket whose
        // first traced write record is a completion had its write submitted before tracing started.
        size_t senderCompressSteps = 0;
        for (const auto& [session, list] : bySession) {
            int outstanding[2] = {0, 0};
            for (int xdc : {0, 1}) {
                for (const TIoRecord *r : list) {
                    if (r->Xdc == bool(xdc) && (r->Operation == "write-submit" || r->Operation == "write-complete")) {
                        outstanding[xdc] = r->Operation == "write-complete" ? 1 : 0;
                        break;
                    }
                }
            }
            for (const TIoRecord *r : list) {
                const int xdc = r->Xdc ? 1 : 0;
                if (r->Operation == "write-submit") {
                    ++outstanding[xdc];
                    UNIT_ASSERT_VALUES_EQUAL_C(outstanding[xdc], 1, "two writes outstanding on one socket");
                } else if (r->Operation == "write-complete") {
                    --outstanding[xdc];
                    UNIT_ASSERT_VALUES_EQUAL_C(outstanding[xdc], 0, "write completed twice");
                } else if (r->IsCompress()) {
                    UNIT_ASSERT_C(outstanding[0] + outstanding[1] > 0, TStringBuilder()
                        << r->Operation << " without an outstanding write, session# " << session);
                    if (session == sender) {
                        ++senderCompressSteps;
                    }
                }
            }
        }
        UNIT_ASSERT_C(senderCompressSteps > 0, "the burst was not compressed while a write was outstanding");

        // The burst's first write is raw, capped, and precedes the first compression step.
        const auto& list = bySession[sender];
        std::optional<size_t> firstSubmit;
        std::optional<size_t> firstCompress;
        bool stagedRawBeforeFirstSubmit = false;
        size_t serializedBeforeFirstSubmit = 0;
        for (size_t i = 0; i < list.size(); ++i) {
            const TIoRecord& r = *list[i];
            if (r.Operation == "serialize" && !firstSubmit) {
                serializedBeforeFirstSubmit += r.Size;
            } else if (r.Operation == "stage-raw" && !firstSubmit) {
                stagedRawBeforeFirstSubmit = true;
            } else if (r.Operation == "write-submit" && !r.Xdc && !firstSubmit) {
                firstSubmit = i;
            } else if (r.IsCompress() && !firstCompress) {
                firstCompress = i;
            }
        }
        UNIT_ASSERT(firstSubmit && firstCompress);
        UNIT_ASSERT_C(*firstSubmit < *firstCompress, "compression started before the first write was prepared");
        // "write-submit" fires when the SQE is prepared; the write reaches the kernel with the next io_uring_submit
        // of the session's worker thread ("ring-submit"), which has to happen before the first compression step.
        {
            const TIoRecord& submit = *list[*firstSubmit];
            const size_t from = static_cast<size_t>(list[*firstSubmit] - records.data());
            const size_t to = static_cast<size_t>(list[*firstCompress] - records.data());
            bool ringSubmitted = false;
            for (size_t i = from + 1; i < to && !ringSubmitted; ++i) {
                const TIoRecord& r = records[i];
                ringSubmitted = r.Operation == "ring-submit" && r.Tid == submit.Tid && r.Size > 0;
            }
            UNIT_ASSERT_C(ringSubmitted, "compression started before the first write was submitted to the ring");
        }
        UNIT_ASSERT_GT(serializedBeforeFirstSubmit, 0u);
        UNIT_ASSERT_LE(serializedBeforeFirstSubmit, minWriteBufferSize);
        UNIT_ASSERT_C(stagedRawBeforeFirstSubmit, "the first write was not staged raw");
        UNIT_ASSERT_C(list[*firstSubmit]->Size <= minWriteBufferSize, TStringBuilder()
            << "first write of the burst# " << list[*firstSubmit]->Size << " bytes");

        // Every raw stage, and the write that carries it, stays within the cap.
        for (size_t i = 0; i < list.size(); ++i) {
            if (list[i]->Operation != "stage-raw") {
                continue;
            }
            UNIT_ASSERT_C(list[i]->Size <= minWriteBufferSize, TStringBuilder() << "raw stage# " << list[i]->Size);
            for (size_t j = i + 1; j < list.size(); ++j) {
                if (list[j]->Operation == "write-submit" && !list[j]->Xdc) {
                    UNIT_ASSERT_C(list[j]->Size <= minWriteBufferSize, TStringBuilder()
                        << "write after a raw stage# " << list[j]->Size);
                    break;
                }
            }
        }

        WaitStats(*cluster, 1, 2, [](const TSessionStats& s) {
            return s.MainBatchesCompressed > 0 && s.MainWireSent < s.MainLogicalSent;
        }, "burst compressed");
#endif
    }

    // Pings and a small request/reply keep flowing while bulk traffic saturates both compressed streams.
    Y_UNIT_TEST(ControlTrafficDuringBulk) {
        SKIP_WITHOUT_URING();
        TClusterOptions opts;
        opts.Node1.CompressXdc = opts.Node2.CompressXdc = true;
        opts.DeadPeer = TDuration::Seconds(2); // starved pings would show up as a dead peer
        TLoadTrace trace;
        auto cluster = MakeCluster(opts);
        TTraceOnFailure traceOnFailure(&trace, "ControlTrafficDuringBulk", CompressionSuite);

        auto *monitor = new TConnectionMonitorActor(2);
        cluster->RegisterActor(monitor, 1);
        Establish(*cluster, 1, 2);
        AssertMode(*cluster, 1, 2, EMode::MainXdc);
        WaitFor(TDuration::Seconds(10), [&] { return monitor->Connects() >= 1; }, "connection observed");
        const size_t disconnectsBefore = monitor->Disconnects();

        const TRequestShape probeShape{.InlineSize = 64, .Kind = EPayloadKind::Repetitive};
        auto *probeEcho = new TValidatingEchoActor(probeShape);
        auto *probe = new TProbeActor(cluster->RegisterActor(probeEcho, 2), probeShape, /*channel=*/3,
            TDuration::MilliSeconds(5));
        cluster->RegisterActor(probe, 1);
        WaitFor(TDuration::Seconds(10), [&] { return probe->GetReceived() >= 1; }, "first probe reply");

        const ui64 probesBeforeBulk = probe->GetReceived();
        const TRunningLoad ropeLoad = StartLoad(*cluster, 1, 2,
            TRequestShape{.RopeSize = 262144, .Kind = EPayloadKind::Repetitive}, /*total=*/200, /*inFly=*/32,
            /*channel=*/1);
        const TRunningLoad inlineLoad = StartLoad(*cluster, 1, 2,
            TRequestShape{.InlineSize = 16384, .Kind = EPayloadKind::Incompressible}, /*total=*/1000, /*inFly=*/32,
            /*channel=*/2);
        FinishLoad(ropeLoad, TDuration::Seconds(120), "rope bulk");
        FinishLoad(inlineLoad, TDuration::Seconds(120), "inline bulk");
        const ui64 probesDuringBulk = probe->GetReceived() - probesBeforeBulk;

        probe->Stop();
        WaitFor(TDuration::Seconds(10), [&] { return probe->GetReceived() == probe->GetSent(); },
            "every probe answered");
        Cerr << "probes during bulk# " << probesDuringBulk << " max probe RTT# " << probe->GetMaxRtt() << Endl;
        UNIT_ASSERT_C(probesDuringBulk > 0, "no small request completed during the bulk transfer");
        UNIT_ASSERT_VALUES_EQUAL(probeEcho->GetMismatches(), 0u);
        UNIT_ASSERT_VALUES_EQUAL_C(monitor->Disconnects(), disconnectsBefore, "session lost during bulk");
        AssertMode(*cluster, 1, 2, EMode::MainXdc);
    }

    // Tiny socket buffers: frequent short writes on both sockets, including writes ending inside a compressed
    // wrapper or XDC frame.
    Y_UNIT_TEST(BackpressureSmallSocketBuffer) {
        SKIP_WITHOUT_URING();
        // One connection per node; extra SQPOLL threads only compete for the test's CPUs.
        NTesting::TScopedEnvironment shards("YDB_IC_V2_SHARDS", "1");
        TClusterOptions opts;
        opts.Node1.CompressXdc = opts.Node2.CompressXdc = true;
        opts.TcpSocketBufferSize = 8192;
        TLoadTrace trace;
        auto cluster = MakeCluster(opts);
        TTraceOnFailure traceOnFailure(&trace, "BackpressureSmallSocketBuffer", CompressionSuite);

        const TRunningLoad inlineLoad = StartLoad(*cluster, 1, 2,
            TRequestShape{.InlineSize = 16384, .Kind = EPayloadKind::Repetitive}, /*total=*/2000, /*inFly=*/16,
            /*channel=*/1);
        const TRunningLoad ropeLoad = StartLoad(*cluster, 1, 2,
            TRequestShape{.InlineSize = 1024, .RopeSize = 65536, .Kind = EPayloadKind::Repetitive}, /*total=*/300,
            /*inFly=*/8, /*channel=*/2);
        const TRunningLoad randomLoad = StartLoad(*cluster, 1, 2,
            TRequestShape{.RopeSize = 32768, .Kind = EPayloadKind::Incompressible}, /*total=*/300, /*inFly=*/8,
            /*channel=*/3);
        FinishLoad(inlineLoad, TDuration::Seconds(120), "inline load under backpressure");
        FinishLoad(ropeLoad, TDuration::Seconds(120), "rope load under backpressure");
        FinishLoad(randomLoad, TDuration::Seconds(120), "incompressible load under backpressure");
        AssertMode(*cluster, 1, 2, EMode::MainXdc);
        WaitStats(*cluster, 1, 2, [](const TSessionStats& s) {
            return s.MainBatchesCompressed > 0 && s.MainWireSent < s.MainLogicalSent;
        }, "main stream compressed under backpressure");
    }

    Y_UNIT_TEST(FixedWindowCompressesSingleLargeEvent) {
        SKIP_WITHOUT_URING();
        TClusterOptions opts;
        opts.Node1.EnableXdc = opts.Node2.EnableXdc = false;
        opts.MinWriteBufferSize = opts.MaxSerializeWindowSize = 4096;
        TLoadTrace trace;
        auto cluster = MakeCluster(opts);
        TTraceOnFailure traceOnFailure(&trace, "FixedWindowCompressesSingleLargeEvent", CompressionSuite);
        Establish(*cluster, 1, 2);
        RunLoad(*cluster, 1, 2, TRequestShape{.InlineSize = 256 << 10, .Kind = EPayloadKind::Repetitive},
            /*total=*/1, /*inFly=*/1, /*channel=*/1, "single large event");
        WaitStats(*cluster, 1, 2, [](const TSessionStats& s) {
            return s.MainBatchesCompressed > 0 && s.MainWireSent < s.MainLogicalSent;
        }, "compressed with the window fixed at the minimum write size");
    }

    Y_UNIT_TEST(CompressXdcWhenInlineTrafficFillsMainWindow) {
        SKIP_WITHOUT_URING();
        TClusterOptions opts;
        opts.Node1 = opts.Node2 = ZstdNode(true);
        opts.MinWriteBufferSize = opts.MaxSerializeWindowSize = 4096;
        opts.DeadPeer = TDuration::Seconds(60);
        auto cluster = MakeCluster(opts);
        Establish(*cluster, 1, 2);
        RunLoad(*cluster, 1, 2, {.InlineSize = 16384, .RopeSize = 4096}, 1, 1, 1, "mixed event");
        const auto stats = WaitStats(*cluster, 1, 2, [](const TSessionStats& s) {
            return s.XdcLogicalSent == 4096;
        }, "external payload sent");
        UNIT_ASSERT_VALUES_EQUAL_C(stats.XdcBlocksCompressed, 1u, stats.Describe());
        UNIT_ASSERT_VALUES_EQUAL_C(stats.XdcBlocksMissed, 0u, stats.Describe());
        UNIT_ASSERT_LT_C(stats.XdcWireSent, stats.XdcLogicalSent, stats.Describe());
    }

    // A small serialize window bounds how far staging and compression run ahead of the socket.
    Y_UNIT_TEST(BackpressureSmallSerializeWindow) {
        SKIP_WITHOUT_URING();
        NTesting::TScopedEnvironment shards("YDB_IC_V2_SHARDS", "1");
        TClusterOptions opts;
        opts.Node1.CompressXdc = opts.Node2.CompressXdc = true;
        opts.MaxSerializeWindowSize = 8192;
        TLoadTrace trace;
        auto cluster = MakeCluster(opts);
        TTraceOnFailure traceOnFailure(&trace, "BackpressureSmallSerializeWindow", CompressionSuite);

        const TRunningLoad inlineLoad = StartLoad(*cluster, 1, 2,
            TRequestShape{.InlineSize = 16384, .Kind = EPayloadKind::Repetitive}, /*total=*/2000, /*inFly=*/16,
            /*channel=*/1);
        const TRunningLoad ropeLoad = StartLoad(*cluster, 1, 2,
            TRequestShape{.RopeSize = 65536, .Kind = EPayloadKind::Repetitive}, /*total=*/300, /*inFly=*/8,
            /*channel=*/2);
        FinishLoad(inlineLoad, TDuration::Seconds(120), "inline load with a small window");
        FinishLoad(ropeLoad, TDuration::Seconds(120), "rope load with a small window");
        AssertMode(*cluster, 1, 2, EMode::MainXdc);
        WaitStats(*cluster, 1, 2, [](const TSessionStats& s) {
            return s.MainBatchesCompressed > 0 && s.MainWireSent < s.MainLogicalSent;
        }, "main stream compressed with a small window");
    }

    //
    // Negotiation. A node with CompressionCodec NONE sends neither an offer nor a selection, exactly like a peer
    // that predates compression, so these cases also cover the older-peer path.
    //

    Y_UNIT_TEST(HandshakeBothZstd) {
        SKIP_WITHOUT_URING();
        RunHandshakeCase({.Node1 = ZstdNode(), .Node2 = ZstdNode(), .Expected = EMode::Main}, "HandshakeBothZstd");
    }

    Y_UNIT_TEST(HandshakeBothZstdWithXdc) {
        SKIP_WITHOUT_URING();
        RunHandshakeCase({.Node1 = ZstdNode(true), .Node2 = ZstdNode(true), .Expected = EMode::MainXdc},
            "HandshakeBothZstdWithXdc");
    }

    Y_UNIT_TEST(HandshakeBothNone) {
        SKIP_WITHOUT_URING();
        RunHandshakeCase({.Node1 = PlainNode(), .Node2 = PlainNode(), .Expected = EMode::None}, "HandshakeBothNone");
    }

    Y_UNIT_TEST(HandshakeInitiatorNoneAcceptorZstd) {
        SKIP_WITHOUT_URING();
        RunHandshakeCase({.Node1 = PlainNode(), .Node2 = ZstdNode(true), .Initiator = 1, .Expected = EMode::None},
            "HandshakeInitiatorNoneAcceptorZstd");
    }

    Y_UNIT_TEST(HandshakeInitiatorZstdAcceptorNone) {
        SKIP_WITHOUT_URING();
        RunHandshakeCase({.Node1 = ZstdNode(true), .Node2 = PlainNode(), .Initiator = 1, .Expected = EMode::None},
            "HandshakeInitiatorZstdAcceptorNone");
    }

    Y_UNIT_TEST(HandshakeXdcOfferedNotAccepted) {
        SKIP_WITHOUT_URING();
        RunHandshakeCase({.Node1 = ZstdNode(true), .Node2 = ZstdNode(false), .Initiator = 1, .Expected = EMode::Main},
            "HandshakeXdcOfferedNotAccepted");
    }

    Y_UNIT_TEST(HandshakeXdcAcceptedNotOffered) {
        SKIP_WITHOUT_URING();
        RunHandshakeCase({.Node1 = ZstdNode(false), .Node2 = ZstdNode(true), .Initiator = 1, .Expected = EMode::Main},
            "HandshakeXdcAcceptedNotOffered");
    }

    Y_UNIT_TEST(HandshakeXdcCompressionWithoutXdcChannel) {
        SKIP_WITHOUT_URING();
        TNodeCompression noXdc = ZstdNode(true);
        noXdc.EnableXdc = false;
        RunHandshakeCase({.Node1 = ZstdNode(true), .Node2 = noXdc, .Initiator = 1, .Expected = EMode::Main},
            "HandshakeXdcCompressionWithoutXdcChannel");
    }

    // Levels are local sender choices; a fast negative level on one side and a slow high one on the other still
    // make one compressed session.
    Y_UNIT_TEST(HandshakeDifferentLevels) {
        SKIP_WITHOUT_URING();
        TNodeCompression fast = ZstdNode(true);
        fast.Level = -5;
        TNodeCompression strong = ZstdNode(true);
        strong.Level = 12;
        RunHandshakeCase({.Node1 = fast, .Node2 = strong, .Initiator = 2, .Expected = EMode::MainXdc},
            "HandshakeDifferentLevels");
    }

    Y_UNIT_TEST(HandshakeCrossDcDifferentLabels) {
        SKIP_WITHOUT_URING();
        RunHandshakeCase({.Node1 = CrossDcNode(), .Node2 = CrossDcNode(),
            .Locations = MakeLocations(MakeLocation({}, "dc-a"), MakeLocation({}, "dc-b")),
            .Expected = EMode::Main}, "HandshakeCrossDcDifferentLabels");
    }

    Y_UNIT_TEST(HandshakeCrossDcLegacyAndEmptyLabels) {
        SKIP_WITHOUT_URING();
        NActorsInterconnect::TNodeLocation legacy;
        ui32 dc = 0;
        memcpy(&dc, "old", 3);
        legacy.SetDataCenterNum(dc);
        RunHandshakeCase({.Node1 = CrossDcNode(), .Node2 = CrossDcNode(),
            .Locations = MakeLocations(TNodeLocation(legacy), MakeLocation({}, "new")),
            .Expected = EMode::Main}, "HandshakeCrossDcLegacyLabel");
        RunHandshakeCase({.Node1 = CrossDcNode(), .Node2 = CrossDcNode(false),
            .Locations = MakeLocations(MakeLocation({}, ""), TNodeLocation(legacy)),
            .Expected = EMode::None}, "HandshakeCrossDcEmptyLabel");
    }

    Y_UNIT_TEST(HandshakeCrossDcEqualLabels) {
        SKIP_WITHOUT_URING();
        RunHandshakeCase({.Node1 = CrossDcNode(), .Node2 = CrossDcNode(),
            .Locations = MakeLocations(MakeLocation({}, "dc-a"), MakeLocation({}, "dc-a")),
            .Expected = EMode::None}, "HandshakeCrossDcEqualLabels");
    }

    // Without the policy, labels do not matter.
    Y_UNIT_TEST(HandshakeEqualLabelsWithoutCrossDcPolicy) {
        SKIP_WITHOUT_URING();
        RunHandshakeCase({.Node1 = CrossDcNode(false), .Node2 = CrossDcNode(false),
            .Locations = MakeLocations(MakeLocation({}, "dc-a"), MakeLocation({}, "dc-a")),
            .Expected = EMode::Main}, "HandshakeEqualLabelsWithoutCrossDcPolicy");
    }

    // Each endpoint applies its own policy: the restrictive side alone keeps the session plain, whichever end of
    // the handshake it is on. The peer has the policy off and would compress, so a plain session proves that the
    // side under test made the decision.
    Y_UNIT_TEST(HandshakeCrossDcOnlyOnInitiatorEqualLabels) {
        SKIP_WITHOUT_URING();
        RunHandshakeCase({.Node1 = CrossDcNode(true), .Node2 = CrossDcNode(false),
            .Locations = MakeLocations(MakeLocation({}, "dc-a"), MakeLocation({}, "dc-a")),
            .Initiator = 1, .Expected = EMode::None}, "HandshakeCrossDcOnlyOnInitiatorEqualLabels");
    }

    Y_UNIT_TEST(HandshakeCrossDcOnlyOnAcceptorEqualLabels) {
        SKIP_WITHOUT_URING();
        RunHandshakeCase({.Node1 = CrossDcNode(false), .Node2 = CrossDcNode(true),
            .Locations = MakeLocations(MakeLocation({}, "dc-a"), MakeLocation({}, "dc-a")),
            .Initiator = 1, .Expected = EMode::None}, "HandshakeCrossDcOnlyOnAcceptorEqualLabels");
    }

    // A missing label (local or peer) under the policy means "not known to be remote": the outgoing side does not
    // offer compression.
    Y_UNIT_TEST(HandshakeCrossDcOnlyOnInitiatorPeerLabelMissing) {
        SKIP_WITHOUT_URING();
        RunHandshakeCase({.Node1 = CrossDcNode(true), .Node2 = CrossDcNode(false),
            .Locations = MakeLocations(MakeLocation({}, "dc-a"), TNodeLocation()),
            .Initiator = 1, .Expected = EMode::None}, "HandshakeCrossDcOnlyOnInitiatorPeerLabelMissing");
    }

    Y_UNIT_TEST(HandshakeCrossDcOnlyOnInitiatorLocalLabelMissing) {
        SKIP_WITHOUT_URING();
        RunHandshakeCase({.Node1 = CrossDcNode(true), .Node2 = CrossDcNode(false),
            .Locations = MakeLocations(TNodeLocation(), MakeLocation({}, "dc-a")),
            .Initiator = 1, .Expected = EMode::None}, "HandshakeCrossDcOnlyOnInitiatorLocalLabelMissing");
    }

    // ... and the incoming side does not select it.
    Y_UNIT_TEST(HandshakeCrossDcOnlyOnAcceptorPeerLabelMissing) {
        SKIP_WITHOUT_URING();
        RunHandshakeCase({.Node1 = CrossDcNode(false), .Node2 = CrossDcNode(true),
            .Locations = MakeLocations(TNodeLocation(), MakeLocation({}, "dc-a")),
            .Initiator = 1, .Expected = EMode::None}, "HandshakeCrossDcOnlyOnAcceptorPeerLabelMissing");
    }

    Y_UNIT_TEST(HandshakeCrossDcOnlyOnAcceptorLocalLabelMissing) {
        SKIP_WITHOUT_URING();
        RunHandshakeCase({.Node1 = CrossDcNode(false), .Node2 = CrossDcNode(true),
            .Locations = MakeLocations(MakeLocation({}, "dc-a"), TNodeLocation()),
            .Initiator = 1, .Expected = EMode::None}, "HandshakeCrossDcOnlyOnAcceptorLocalLabelMissing");
    }

    Y_UNIT_TEST(HandshakeCrossDcOnlyOnAcceptorDifferentLabels) {
        SKIP_WITHOUT_URING();
        RunHandshakeCase({.Node1 = CrossDcNode(false), .Node2 = CrossDcNode(true),
            .Locations = MakeLocations(MakeLocation({}, "dc-a"), MakeLocation({}, "dc-b")),
            .Initiator = 1, .Expected = EMode::Main}, "HandshakeCrossDcOnlyOnAcceptorDifferentLabels");
    }

    // Bridge piles do not make nodes remote: only the data_center labels are compared.
    Y_UNIT_TEST(HandshakeCrossDcBridgePilesSameDataCenter) {
        SKIP_WITHOUT_URING();
        RunHandshakeCase({.Node1 = CrossDcNode(), .Node2 = CrossDcNode(),
            .Locations = MakeLocations(MakeLocation("pile-1", "dc-a"), MakeLocation("pile-2", "dc-a")),
            .Expected = EMode::None}, "HandshakeCrossDcBridgePilesSameDataCenter");
    }

    Y_UNIT_TEST(HandshakeCrossDcBridgePilesDifferentDataCenters) {
        SKIP_WITHOUT_URING();
        RunHandshakeCase({.Node1 = CrossDcNode(), .Node2 = CrossDcNode(),
            .Locations = MakeLocations(MakeLocation("pile-1", "dc-a"), MakeLocation("pile-2", "dc-b")),
            .Expected = EMode::Main}, "HandshakeCrossDcBridgePilesDifferentDataCenters");
    }
}
