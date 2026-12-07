// Interconnect end-to-end benchmark: drives sustained request/response traffic between two in-process
// nodes over a real loopback TCP connection and reports throughput, round-trip latency, CPU cost and --
// for session v2 -- the io_uring engine's internal breakdown and, with compression, wire savings.
//
// Both endpoints live in this process and the traffic goes through the local kernel TCP stack, so the
// absolute MB/s figure can be limited by something entirely unrelated to the interconnect code. The CPU
// cost per byte/message and the v2 engine phase breakdown are the numbers that actually move when the
// data plane changes.
//
// The run has two phases. First a small request/reply probe runs alone (the latency an idle session gives
// a small request), then bulk load actors start and the probe keeps running next to them (the latency a
// small request gets behind a bulk transfer). Payloads are slices of a pre-generated pool, either
// repetitive text-like records or random bytes, so compression can be compared on both.

#include <ydb/library/actors/interconnect/uring_context.h>
#include <ydb/library/actors/interconnect/ut/lib/ic_test_cluster.h>

#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/core/event_pb.h>
#include <ydb/library/actors/core/events.h>
#include <ydb/library/actors/core/hfunc.h>
#include <ydb/library/actors/core/log.h>
#include <ydb/library/actors/interconnect/ut/lib/test_events.h>
#include <ydb/library/actors/util/affinity.h>
#include <ydb/library/actors/util/cpu_topology.h>
#include <ydb/library/actors/util/cpumask.h>
#include <ydb/library/actors/util/rc_buf.h>
#include <ydb/library/actors/util/rope.h>

#include <library/cpp/getopt/small/last_getopt.h>
#include <library/cpp/monlib/dynamic_counters/counters.h>

#include <util/datetime/base.h>
#include <util/generic/algorithm.h>
#include <util/generic/hash.h>
#include <util/generic/hash_set.h>
#include <util/generic/vector.h>
#include <util/random/random.h>
#include <util/stream/output.h>
#include <util/string/builder.h>
#include <util/string/cast.h>
#include <util/string/printf.h>
#include <util/system/rusage.h>

#include <atomic>
#include <chrono>
#include <cstring>
#include <inttypes.h>
#include <memory>
#include <mutex>
#include <optional>

using namespace NActors;

namespace {

    constexpr ui32 ClientNode = 1;
    constexpr ui32 ServerNode = 2;
    constexpr ui32 NumNodes = 2;

    // The probe has a channel of its own; bulk load uses channels 1..N.
    constexpr ui16 ProbeChannel = 0;

    // Round trips of a small request are tens of microseconds; the monotonic clock of the actor system is
    // far too coarse for them.
    using TClock = std::chrono::steady_clock;

    ui64 NanoSecondsBetween(TClock::time_point from, TClock::time_point to) {
        return static_cast<ui64>(std::chrono::duration_cast<std::chrono::nanoseconds>(to - from).count());
    }

    enum class ECompression {
        Off,
        Main,
        MainXdc,
    };

    enum class EPayloadKind {
        Repetitive,
        Incompressible,
    };

    const char *CompressionName(ECompression compression) {
        switch (compression) {
            case ECompression::Off: return "off";
            case ECompression::Main: return "main";
            case ECompression::MainXdc: return "main+xdc";
        }
        Y_ABORT("unexpected compression mode");
    }

    const char *PayloadKindName(EPayloadKind kind) {
        switch (kind) {
            case EPayloadKind::Repetitive: return "repetitive";
            case EPayloadKind::Incompressible: return "incompressible";
        }
        Y_ABORT("unexpected payload kind");
    }

    struct TConfig {
        bool UseV2 = true;
        TDuration Duration = TDuration::Seconds(30);
        TDuration Warmup = TDuration::Seconds(5);
        ui32 PayloadMin = 4096;
        ui32 PayloadMax = 4096;
        ui32 InFly = 16;
        ui32 NumChannels = 1;
        ui32 NumLoadActors = 4;
        ui32 NumThreads = 4;
        ui32 Inflight = TNode::DefaultInflight();
        ui32 TcpSocketBufferSize = 0; // 0 -> harness default
        bool ProtobufPayload = true;
        bool EnableRdma = false;
        bool Verbose = false;
        EPayloadKind PayloadKind = EPayloadKind::Repetitive;

        // Small request/reply probe: one request in flight, the next one ProbeInterval after the reply.
        ui32 ProbeSize = 64;
        TDuration ProbeInterval = TDuration::MilliSeconds(1);
        TDuration IdleDuration = TDuration::Seconds(5); // probe-only phase before the bulk load; zero skips it

        // CPU pinning. Applied to the whole process before any actor/uring threads are started so they
        // inherit the mask and first-touch allocations stay on the chosen NUMA node. Empty = no pinning.
        TString CpuMask;              // explicit list, e.g. "0-5,12-17"
        std::optional<ui32> NumaNode; // pick CPUs of this NUMA node (ignored when CpuMask is set)
        bool Pin = false;             // shorthand: pin to NUMA 0 (or the only node) preferring physical cores
        bool AllowSmt = false;        // when deriving a mask from --numa-node/--pin, keep hyperthread siblings

        // Filled in by ApplyCpuPinning once the effective mask is known, for the report header.
        TString EffectiveCpuMask;
        ui32 EffectiveCpuCount = 0;

        // v2-only knobs. One shard by default: a two-node run has a single connection per node, and every
        // extra shard adds an idle worker thread (plus, under SQPOLL, a spinning kernel thread) whose CPU
        // is charged to this process and would swamp the per-byte CPU figures.
        ui32 UringShards = 1;
        ui32 RingsPerShard = 1;
        bool SqPoll = true;
        bool Checksum = false;
        bool Preserialize = false;
        ECompression Compression = ECompression::Off;
        i32 CompressionLevel = 1;
        ui32 CompressionMinSavingsPerMille = 125;
    };

    TConfig ParseOptions(int argc, char** argv) {
        TConfig cfg;
        bool useV1 = false;

        NLastGetopt::TOpts opts = NLastGetopt::TOpts::Default();
        opts.SetTitle("Interconnect throughput/latency/CPU benchmark over a loopback two-node cluster.");
        opts.AddHelpOption('h');

        opts.AddLongOption("v1", "use interconnect session v1 instead of v2")
            .NoArgument().SetFlag(&useV1);
        opts.AddLongOption("duration", "bulk phase run time, including warm-up")
            .RequiredArgument("TIME").DefaultValue("30s")
            .Handler1T<TString>([&](const TString& s) { cfg.Duration = TDuration::Parse(s); });
        opts.AddLongOption("warmup", "initial period of the bulk phase excluded from the reported statistics")
            .RequiredArgument("TIME").DefaultValue("5s")
            .Handler1T<TString>([&](const TString& s) { cfg.Warmup = TDuration::Parse(s); });
        opts.AddLongOption("payload-min", "minimum message payload size, bytes")
            .RequiredArgument("NUM").StoreResult(&cfg.PayloadMin).DefaultValue(cfg.PayloadMin);
        opts.AddLongOption("payload-max", "maximum message payload size, bytes")
            .RequiredArgument("NUM").StoreResult(&cfg.PayloadMax).DefaultValue(cfg.PayloadMax);
        opts.AddLongOption("payload", "shorthand setting both payload-min and payload-max")
            .RequiredArgument("NUM")
            .Handler1T<ui32>([&](ui32 v) { cfg.PayloadMin = cfg.PayloadMax = v; });
        opts.AddLongOption("payload-kind", "payload content: repetitive (text-like records) or incompressible "
                "(random bytes)")
            .RequiredArgument("KIND").DefaultValue("repetitive")
            .Handler1T<TString>([&](const TString& s) {
                if (s == "repetitive") {
                    cfg.PayloadKind = EPayloadKind::Repetitive;
                } else if (s == "incompressible") {
                    cfg.PayloadKind = EPayloadKind::Incompressible;
                } else {
                    ythrow yexception() << "--payload-kind must be repetitive or incompressible";
                }
            });
        opts.AddLongOption("in-fly", "in-flight messages per load actor")
            .RequiredArgument("NUM").StoreResult(&cfg.InFly).DefaultValue(cfg.InFly);
        opts.AddLongOption("channels", "number of distinct interconnect channels to spread load over")
            .RequiredArgument("NUM").StoreResult(&cfg.NumChannels).DefaultValue(cfg.NumChannels);
        opts.AddLongOption("load-actors", "number of concurrent load actors on the client node (0: probe only)")
            .RequiredArgument("NUM").StoreResult(&cfg.NumLoadActors).DefaultValue(cfg.NumLoadActors);
        opts.AddLongOption("ic-threads", "executor pool threads per node")
            .RequiredArgument("NUM").StoreResult(&cfg.NumThreads).DefaultValue(cfg.NumThreads);
        opts.AddLongOption("inflight", "TotalInflightAmountOfData, bytes")
            .RequiredArgument("NUM").StoreResult(&cfg.Inflight).DefaultValue(cfg.Inflight);
        opts.AddLongOption("tcp-buffer", "TCPSocketBufferSize, bytes (0 keeps the harness default)")
            .RequiredArgument("NUM").StoreResult(&cfg.TcpSocketBufferSize).DefaultValue(cfg.TcpSocketBufferSize);
        opts.AddLongOption("inline-payload", "carry the payload inside the protobuf instead of a separate rope")
            .NoArgument().Handler0([&] { cfg.ProtobufPayload = false; });
        opts.AddLongOption("rdma", "leave RDMA enabled (off by default: it is probed on every run and is "
                "irrelevant to the v2 data plane)")
            .NoArgument().SetFlag(&cfg.EnableRdma);
        opts.AddLongOption("verbose", "let the actor system log to stderr")
            .NoArgument().SetFlag(&cfg.Verbose);

        opts.AddLongOption("probe-size", "small request/reply probe: inline payload size, bytes")
            .RequiredArgument("NUM").StoreResult(&cfg.ProbeSize).DefaultValue(cfg.ProbeSize);
        opts.AddLongOption("probe-interval", "small request/reply probe: pause between a reply and the next request")
            .RequiredArgument("TIME").DefaultValue("1ms")
            .Handler1T<TString>([&](const TString& s) { cfg.ProbeInterval = TDuration::Parse(s); });
        opts.AddLongOption("idle-duration", "probe-only phase before the bulk load (0 skips it)")
            .RequiredArgument("TIME").DefaultValue("5s")
            .Handler1T<TString>([&](const TString& s) { cfg.IdleDuration = TDuration::Parse(s); });

        opts.AddLongOption("uring-shards", "v2: io_uring engine worker threads")
            .RequiredArgument("NUM").StoreResult(&cfg.UringShards).DefaultValue(cfg.UringShards);
        opts.AddLongOption("rings-per-shard", "v2: io_uring rings per worker thread")
            .RequiredArgument("NUM").StoreResult(&cfg.RingsPerShard).DefaultValue(cfg.RingsPerShard);
        opts.AddLongOption("no-sqpoll", "v2: submit from the worker thread instead of an SQPOLL kernel thread")
            .NoArgument().Handler0([&] { cfg.SqPoll = false; });
        opts.AddLongOption("checksum", "v2: checksum every event (XXH3)")
            .NoArgument().SetFlag(&cfg.Checksum);
        opts.AddLongOption("preserialize", "v2: serialize events on the session mailbox before the engine sees them")
            .NoArgument().SetFlag(&cfg.Preserialize);
        opts.AddLongOption("compression", "v2: stream compression, off, main (main stream only) or main+xdc")
            .RequiredArgument("MODE").DefaultValue("off")
            .Handler1T<TString>([&](const TString& s) {
                if (s == "off") {
                    cfg.Compression = ECompression::Off;
                } else if (s == "main") {
                    cfg.Compression = ECompression::Main;
                } else if (s == "main+xdc") {
                    cfg.Compression = ECompression::MainXdc;
                } else {
                    ythrow yexception() << "--compression must be off, main or main+xdc";
                }
            });
        opts.AddLongOption("compression-level", "v2: ZSTD level of both senders (negative levels are faster)")
            .RequiredArgument("NUM").StoreResult(&cfg.CompressionLevel).DefaultValue(cfg.CompressionLevel);
        opts.AddLongOption("min-savings", "v2: minimum wire savings per mille for a block to go compressed")
            .RequiredArgument("NUM").StoreResult(&cfg.CompressionMinSavingsPerMille)
            .DefaultValue(cfg.CompressionMinSavingsPerMille);

        opts.AddLongOption("pin", "pin the process to NUMA node 0 (or the only node), preferring physical cores. "
                "Do this before comparing runs on a multi-socket machine.")
            .NoArgument().SetFlag(&cfg.Pin);
        opts.AddLongOption("numa-node", "pin the process to the CPUs of this NUMA node (preferring physical cores "
                "unless --smt is set). Overrides --pin's node selection.")
            .RequiredArgument("N")
            .Handler1T<ui32>([&](ui32 n) { cfg.NumaNode = n; });
        opts.AddLongOption("cpu-mask", "pin the process to an explicit CPU list (e.g. 0-5,12-17). Overrides "
                "--numa-node/--pin.")
            .RequiredArgument("LIST").StoreResult(&cfg.CpuMask);
        opts.AddLongOption("smt", "when deriving a mask from --pin/--numa-node, keep hyperthread siblings too "
                "(default: physical cores only)")
            .NoArgument().SetFlag(&cfg.AllowSmt);

        opts.SetFreeArgsNum(0);
        const NLastGetopt::TOptsParseResult parsed(&opts, argc, argv);
        Y_UNUSED(parsed);

        cfg.UseV2 = !useV1;
        cfg.PayloadMax = Max(cfg.PayloadMax, cfg.PayloadMin);
        cfg.NumChannels = Max<ui32>(1, cfg.NumChannels);
        if (cfg.Warmup >= cfg.Duration) {
            ythrow yexception() << "--warmup must be less than --duration";
        }
        if (!cfg.CpuMask.empty() && cfg.NumaNode) {
            ythrow yexception() << "--cpu-mask and --numa-node are mutually exclusive";
        }
        if (!cfg.UseV2 && cfg.Compression != ECompression::Off) {
            ythrow yexception() << "--compression needs session v2";
        }
        return cfg;
    }

    TString ToCpuListString(const TCpuMask& mask) {
        TStringStream out;
        bool firstRange = true;
        for (TCpuId cpu = 0; cpu < mask.Size();) {
            if (!mask.IsSet(cpu)) {
                ++cpu;
                continue;
            }
            const TCpuId begin = cpu;
            TCpuId end = cpu;
            while (end + 1 < mask.Size() && mask.IsSet(end + 1)) {
                ++end;
            }
            if (!firstRange) {
                out << ',';
            }
            firstRange = false;
            if (begin == end) {
                out << begin;
            } else {
                out << begin << '-' << end;
            }
            cpu = end + 1;
        }
        return out.Str();
    }

    // Keep one logical CPU per physical core: the lowest-numbered sibling of each ThreadSiblings group.
    // Sharing a core with an SMT sibling is a common source of run-to-run jitter on busy boxes.
    TCpuMask PreferPhysicalCores(const TCpuMask& mask, const TCpuTopology& topology) {
        TCpuMask result;
        THashSet<ui32> seenCores;
        for (TCpuId cpu = 0; cpu < mask.Size(); ++cpu) {
            if (!mask.IsSet(cpu)) {
                continue;
            }
            const TLogicalCpuInfo* info = topology.FindCpu(cpu);
            if (!info) {
                result.Set(cpu);
                continue;
            }
            // Pick the lowest sibling that is also in the requested mask; skip the rest of the group.
            TCpuId representative = Max<TCpuId>();
            for (TCpuId sibling = 0; sibling < info->ThreadSiblings.Size(); ++sibling) {
                if (info->ThreadSiblings.IsSet(sibling) && mask.IsSet(sibling)) {
                    representative = Min(representative, sibling);
                }
            }
            if (representative == Max<TCpuId>()) {
                representative = cpu;
            }
            if (info->CoreId != UnknownCpuTopologyId) {
                if (!seenCores.insert(info->CoreId).second) {
                    continue;
                }
            } else if (cpu != representative) {
                continue;
            }
            result.Set(representative);
        }
        return result;
    }

    TCpuMask ResolveCpuMask(const TConfig& cfg, const TCpuTopology& topology) {
        if (!cfg.CpuMask.empty()) {
            return TCpuMask(cfg.CpuMask);
        }

        std::optional<ui32> numaNode = cfg.NumaNode;
        if (!numaNode && cfg.Pin) {
            if (topology.NumaNodes.empty()) {
                ythrow yexception() << "CPU topology has no NUMA nodes; pass --cpu-mask explicitly";
            }
            numaNode = topology.NumaNodes.front().Id;
        }
        if (!numaNode) {
            return {};
        }

        const TCpuTopologyGroup* group = nullptr;
        for (const auto& node : topology.NumaNodes) {
            if (node.Id == *numaNode) {
                group = &node;
                break;
            }
        }
        if (!group) {
            TStringStream available;
            for (size_t i = 0; i < topology.NumaNodes.size(); ++i) {
                if (i) {
                    available << ',';
                }
                available << topology.NumaNodes[i].Id;
            }
            ythrow yexception() << "NUMA node " << *numaNode << " not found; available: " << available.Str();
        }

        return cfg.AllowSmt ? group->Cpus : PreferPhysicalCores(group->Cpus, topology);
    }

    // Must run before any actor-system / uring threads are created: sched_setaffinity on the process is
    // inherited by subsequent pthread_create calls, and first-touch mallocs land on the chosen node.
    // Kernel SQPOLL threads (IORING_SETUP_SQPOLL without IORING_SETUP_SQ_AFF) are NOT bound by this and
    // can still wander -- prefer --no-sqpoll when comparing runs.
    void ApplyCpuPinning(TConfig& cfg) {
        if (cfg.CpuMask.empty() && !cfg.NumaNode && !cfg.Pin) {
            return;
        }

        auto topology = ParseCpuTopology();
        if (!topology) {
            ythrow yexception() << "failed to parse CPU topology: " << topology.error();
        }

        const TCpuMask mask = ResolveCpuMask(cfg, *topology);
        if (mask.IsEmpty()) {
            ythrow yexception() << "resolved CPU mask is empty";
        }

        TAffinity affinity(mask);
        affinity.Set(/*pid=*/0);

        cfg.EffectiveCpuMask = ToCpuListString(mask);
        cfg.EffectiveCpuCount = mask.CpuCount();

        // Rough headroom check: 2 nodes x (ic threads + 1 IO) + 2 uring shards + main. Under-provisioning
        // does not break the run, but it forces time-sharing that swamps any data-plane signal.
        const ui32 threadsNeeded = 2 * (cfg.NumThreads + 1) + (cfg.UseV2 ? 2 * cfg.UringShards : 0) + 1;
        if (cfg.EffectiveCpuCount < threadsNeeded) {
            Cerr << "warning: pinned to " << cfg.EffectiveCpuCount << " CPU(s) but the default layout wants "
                 << "about " << threadsNeeded << "; consider raising --cpu-mask or lowering --ic-threads / "
                 << "--uring-shards" << Endl;
        }
        if (cfg.UseV2 && cfg.SqPoll) {
            Cerr << "warning: SQPOLL kernel threads ignore process affinity unless the engine pins them "
                 << "via IORING_SETUP_SQ_AFF; use --no-sqpoll for reproducible runs" << Endl;
        }
    }


    ////////////////////////////////////////////////////////////////////////////////////////////////////
    // traffic
    ////////////////////////////////////////////////////////////////////////////////////////////////////

    // Payloads are slices at random offsets of one pre-generated buffer: generating content per message
    // would cost more than sending it, and slices far apart in a large pool share nothing a compressor could
    // exploit across messages.
    TRcBuf MakePayloadPool(EPayloadKind kind, size_t size) {
        TString data = TString::Uninitialized(size);
        char *p = data.Detach();
        if (kind == EPayloadKind::Repetitive) {
            // Log-like records: a fixed vocabulary with varying numbers, which compresses well but not
            // trivially.
            size_t pos = 0;
            for (ui64 i = 0; pos < size; ++i) {
                const TString line = Sprintf("%010" PRIu64 " INFO request id=%" PRIu64 " user=user%03" PRIu64
                    " status=OK bytes=%" PRIu64 " path=/data/table%" PRIu64 "/shard\n",
                    i, i * 7919, i % 997, (i * 131) % 65536, i % 64);
                const size_t n = Min(line.size(), size - pos);
                memcpy(p + pos, line.data(), n);
                pos += n;
            }
        } else {
            ui64 state = 0x632BE59BD9B4E019ull;
            for (size_t i = 0; i < size; i += sizeof(ui64)) {
                ui64 z = (state += 0x9E3779B97F4A7C15ull);
                z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9ull;
                z = (z ^ (z >> 27)) * 0x94D049BB133111EBull;
                z ^= z >> 31;
                memcpy(p + i, &z, Min(sizeof(z), size - i));
            }
        }
        return TRcBuf(std::move(data));
    }

    // Round-trip samples tagged with their completion time, so each phase takes only its own window. Used by the
    // probe only: one actor at a low rate, so the lock is uncontended.
    class TLatencyLog {
    public:
        void Add(TClock::time_point sent, TClock::time_point completed) {
            std::lock_guard<std::mutex> guard(Mutex);
            Samples.emplace_back(completed, NanoSecondsBetween(sent, completed));
        }

        TVector<ui64> Collect(TClock::time_point begin, TClock::time_point end) {
            TVector<ui64> result;
            std::lock_guard<std::mutex> guard(Mutex);
            for (const auto& [completed, rttNs] : Samples) {
                if (begin <= completed && completed < end) {
                    result.push_back(rttNs);
                }
            }
            Sort(result);
            return result;
        }

    private:
        std::mutex Mutex;
        TVector<std::pair<TClock::time_point, ui64>> Samples;
    };

    // Round-trip samples of one bulk actor: no lock on the reply path. The actor appends only while Measuring is
    // set (a little wider than the bulk window, the exact window is applied on merge) and sets Stopped as its last
    // action, after which the main thread may read Samples.
    struct TBulkLatency {
        TVector<std::pair<TClock::time_point, ui64>> Samples; // (completed at, round trip ns)
        std::atomic<bool> Stopped = false;
    };

    TVector<ui64> CollectBulkLatency(const TVector<std::unique_ptr<TBulkLatency>>& logs, TClock::time_point begin,
            TClock::time_point end) {
        TVector<ui64> result;
        for (const auto& log : logs) {
            Y_ABORT_UNLESS(log->Stopped.load(std::memory_order_acquire));
            for (const auto& [completed, rttNs] : log->Samples) {
                if (begin <= completed && completed < end) {
                    result.push_back(rttNs);
                }
            }
        }
        Sort(result);
        return result;
    }

    struct TBulkCounters {
        std::atomic<ui64> Bytes = 0; // payload bytes of answered requests
        std::atomic<ui64> Messages = 0;
        std::atomic<ui64> Dropped = 0;
    };

    // Lives on the server node: answers every request with a small reply on the same channel.
    class TSinkActor : public TActor<TSinkActor> {
    public:
        TSinkActor()
            : TActor(&TThis::StateFunc)
        {}

    private:
        STRICT_STFUNC(StateFunc,
            hFunc(TEvTest, Handle)
            cFunc(TEvents::TSystem::PoisonPill, PassAway)
        )

        void Handle(TEvTest::TPtr& ev) {
            // materialize the event like a real consumer would
            const ui64 seq = ev->Get()->Record.GetSequenceNumber();
            Send(ev->Sender, new TEvTestResponse(seq), IEventHandle::MakeFlags(ev->GetChannel(), 0), ev->Cookie);
        }
    };

    // Keeps InFly requests with pool-slice payloads in flight towards its sink.
    class TBulkActor : public TActorBootstrapped<TBulkActor> {
    public:
        TBulkActor(const TActorId& sink, const TConfig& cfg, ui16 channel, TRcBuf pool, TBulkCounters *counters,
                TBulkLatency *latency, const std::atomic<bool> *measuring)
            : Sink(sink)
            , PayloadMin(cfg.PayloadMin)
            , PayloadMax(cfg.PayloadMax)
            , InFlyMax(Max<ui32>(1, cfg.InFly))
            , RopePayload(cfg.ProtobufPayload)
            , Channel(channel)
            , Pool(std::move(pool))
            , Counters(counters)
            , Latency(latency)
            , Measuring(measuring)
        {}

        void Bootstrap() {
            Become(&TThis::StateFunc);
            Generate();
        }

    private:
        STRICT_STFUNC(StateFunc,
            hFunc(TEvTestResponse, Handle)
            hFunc(TEvents::TEvUndelivered, Handle)
            cFunc(TEvents::TSystem::PoisonPill, HandlePoison)
        )

        void HandlePoison() {
            Latency->Stopped.store(true, std::memory_order_release); // no more samples from this actor
            PassAway();
        }

        void Generate() {
            while (InFly.size() < InFlyMax) {
                const ui32 size = PayloadMin + RandomNumber<ui32>(PayloadMax - PayloadMin + 1);
                const ui64 seq = NextSeq++;
                auto ev = MakeHolder<TEvTest>(seq);
                if (size) {
                    const size_t offset = RandomNumber<size_t>(Pool.size() - size + 1);
                    TRcBuf payload(TRcBuf::Piece, Pool.data() + offset, size, Pool);
                    if (RopePayload) {
                        ev->AddPayload(TRope(std::move(payload)));
                    } else {
                        ev->Record.SetPayload(TString(payload.data(), payload.size()));
                    }
                }
                InFly.emplace(seq, std::make_pair(TClock::now(), size));
                Send(Sink, ev.Release(), IEventHandle::MakeFlags(Channel, 0) | IEventHandle::FlagTrackDelivery, seq);
            }
        }

        void Handle(TEvTestResponse::TPtr& ev) {
            const auto it = InFly.find(ev->Cookie);
            if (it == InFly.end()) {
                return;
            }
            if (Measuring->load(std::memory_order_relaxed)) {
                const TClock::time_point now = TClock::now();
                Latency->Samples.emplace_back(now, NanoSecondsBetween(it->second.first, now));
            }
            Counters->Bytes.fetch_add(it->second.second, std::memory_order_relaxed);
            Counters->Messages.fetch_add(1, std::memory_order_relaxed);
            InFly.erase(it);
            Generate();
        }

        void Handle(TEvents::TEvUndelivered::TPtr& ev) {
            if (InFly.erase(ev->Cookie)) {
                Counters->Dropped.fetch_add(1, std::memory_order_relaxed);
            }
            Generate();
        }

        const TActorId Sink;
        const ui32 PayloadMin;
        const ui32 PayloadMax;
        const ui32 InFlyMax;
        const bool RopePayload;
        const ui16 Channel;
        const TRcBuf Pool;
        TBulkCounters *const Counters;
        TBulkLatency *const Latency;
        const std::atomic<bool> *const Measuring;
        THashMap<ui64, std::pair<TClock::time_point, ui32>> InFly; // seq -> (sent at, payload size)
        ui64 NextSeq = 0;
    };

    // One small request in flight at a time, the next one Interval after the reply.
    class TProbeActor : public TActorBootstrapped<TProbeActor> {
    public:
        TProbeActor(const TActorId& sink, ui32 size, TDuration interval, TRcBuf pool, TLatencyLog *latency,
                std::atomic<ui64> *replies)
            : Sink(sink)
            , Size(size)
            , Interval(interval)
            , Pool(std::move(pool))
            , Latency(latency)
            , Replies(replies)
        {}

        void Bootstrap() {
            Become(&TThis::StateFunc);
            SendNext();
        }

    private:
        STRICT_STFUNC(StateFunc,
            hFunc(TEvTestResponse, Handle)
            cFunc(TEvents::TEvUndelivered::EventType, Retry)
            cFunc(TEvents::TEvWakeup::EventType, SendNext)
            cFunc(TEvents::TSystem::PoisonPill, PassAway)
        )

        void SendNext() {
            auto ev = MakeHolder<TEvTest>(++Seq);
            if (Size) {
                const size_t offset = RandomNumber<size_t>(Pool.size() - Size + 1);
                ev->Record.SetPayload(TString(Pool.data() + offset, Size));
            }
            SentAt = TClock::now();
            Send(Sink, ev.Release(), IEventHandle::MakeFlags(ProbeChannel, 0) | IEventHandle::FlagTrackDelivery,
                Seq);
        }

        void Retry() {
            Schedule(Max(Interval, TDuration::MilliSeconds(10)), new TEvents::TEvWakeup);
        }

        void Handle(TEvTestResponse::TPtr& ev) {
            if (ev->Cookie != Seq) {
                return; // reported undelivered, but delivered after all
            }
            Latency->Add(SentAt, TClock::now());
            Replies->fetch_add(1, std::memory_order_release);
            if (Interval) {
                Schedule(Interval, new TEvents::TEvWakeup);
            } else {
                SendNext();
            }
        }

        const TActorId Sink;
        const ui32 Size;
        const TDuration Interval;
        const TRcBuf Pool;
        TLatencyLog *const Latency;
        std::atomic<ui64> *const Replies;
        ui64 Seq = 0;
        TClock::time_point SentAt;
    };

    ////////////////////////////////////////////////////////////////////////////////////////////////////
    // v2 io_uring engine counters
    ////////////////////////////////////////////////////////////////////////////////////////////////////

    // Plain counters, summed over every node. All shards publish into a single "shard" subgroup, so one
    // lookup per node already covers the whole engine.
    const char* const UringCounterNames[] = {
        "EventsSent",
        "EventsReceivedActorSystem",
        "EventsReceivedCallback",
        "BytesSent",
        "BytesReceived",
        "BytesCopied",
        "BytesAliased",
        "SQEAllocated",
        "SubmitCount",
        "CQEProcessed",
        "EventWakeups",
        "ReadUnavail",
        "WriteUnavail",
        "OutOfOrderCameIn",
        "CompressedBatches",
        "CompressionMisses",
        "CompressedXdcBlocks",
        "XdcCompressionMisses",
        "CompressedLogicalBytes",
        "CompressedWireBytes",
        "RawStages",
    };

    // Per-phase worker-thread time, in nanoseconds. Together these account for all of a shard worker's
    // wall time, so the shares are directly comparable.
    const char* const UringPhaseNames[] = {
        "SerializeEventTotalTime",
        "ApplyBytesWrittenTotalTime",
        "ApplyBytesReadTotalTime",
        "ReceiveCallbackTotalTime",
        "SubmitWaitTotalTime",
        "CompleteWaitTotalTime",
        "CompressTotalTime",
        "OtherTotalTime",
    };

    struct TUringSnapshot {
        THashMap<TString, ui64> Counters;
        TVector<std::pair<double, ui64>> EventToWire; // {bucket upper bound in ns, count}

        ui64 Get(TStringBuf name) const {
            const auto it = Counters.find(TString(name));
            return it != Counters.end() ? it->second : 0;
        }
    };

    NMonitoring::TDynamicCounterPtr FindShardCounters(const NMonitoring::TDynamicCounterPtr& root, ui32 nodeId) {
        auto node = root->FindSubgroup("nodeId", ToString(nodeId));
        if (!node) {
            return nullptr;
        }
        auto uring = node->FindSubgroup("subsystem", "uring");
        return uring ? uring->FindSubgroup("shard", "0") : nullptr;
    }

    TUringSnapshot TakeUringSnapshot(const NMonitoring::TDynamicCounterPtr& root) {
        TUringSnapshot snapshot;
        for (ui32 nodeId = 1; nodeId <= NumNodes; ++nodeId) {
            auto shard = FindShardCounters(root, nodeId);
            if (!shard) {
                continue;
            }
            for (const char* name : UringCounterNames) {
                if (auto counter = shard->FindCounter(name)) {
                    snapshot.Counters[name] += counter->Val();
                }
            }
            for (const char* name : UringPhaseNames) {
                if (auto counter = shard->FindCounter(TString("TotalTime/") + name)) {
                    snapshot.Counters[name] += counter->Val();
                }
            }
            if (auto histogram = shard->FindHistogram("EventToWireTime")) {
                auto values = histogram->Snapshot();
                snapshot.EventToWire.resize(Max<size_t>(snapshot.EventToWire.size(), values->Count()));
                for (ui32 i = 0; i < values->Count(); ++i) {
                    snapshot.EventToWire[i].first = values->UpperBound(i);
                    snapshot.EventToWire[i].second += values->Value(i);
                }
            }
        }
        return snapshot;
    }

    TUringSnapshot Subtract(const TUringSnapshot& end, const TUringSnapshot& begin) {
        TUringSnapshot delta = end;
        for (auto& [name, value] : delta.Counters) {
            value -= begin.Get(name);
        }
        for (size_t i = 0; i < delta.EventToWire.size() && i < begin.EventToWire.size(); ++i) {
            delta.EventToWire[i].second -= begin.EventToWire[i].second;
        }
        return delta;
    }

    // Bucket-granular quantile: returns the upper bound of the bucket the quantile falls into, so the
    // answer is an upper estimate rounded up to the next power-of-two bucket edge.
    double HistogramQuantile(const TVector<std::pair<double, ui64>>& buckets, double quantile) {
        ui64 total = 0;
        for (const auto& [bound, count] : buckets) {
            total += count;
        }
        if (!total) {
            return 0;
        }
        const ui64 target = Max<ui64>(1, quantile * total);
        ui64 acc = 0;
        for (const auto& [bound, count] : buckets) {
            acc += count;
            if (acc >= target) {
                return bound;
            }
        }
        return buckets.back().first;
    }

    ////////////////////////////////////////////////////////////////////////////////////////////////////
    // session diagnostics
    ////////////////////////////////////////////////////////////////////////////////////////////////////

    TString GetSessionPage(TTestICCluster& cluster, ui32 me, ui32 peer) {
        auto response = cluster.GetSessionDbg(me, peer);
        if (!response.Wait(TDuration::Seconds(5))) {
            ythrow yexception() << "timed out reading the session debug page of node " << me << " -> " << peer;
        }
        return response.GetValueSync();
    }

    // Value of the first "<tr><td>name</td><td>value</td>" row of the session page.
    std::optional<ui64> GetSessionRow(const TString& page, TStringBuf name) {
        const TString start = TStringBuilder() << "<tr><td>" << name << "</td><td>";
        const size_t pos = page.find(start);
        if (pos == TString::npos) {
            return std::nullopt;
        }
        const size_t begin = pos + start.size();
        const size_t end = page.find('<', begin);
        ui64 value = 0;
        if (end == TString::npos || !TryFromString<ui64>(page.substr(begin, end - begin), value)) {
            return std::nullopt;
        }
        return value;
    }

    // Logical (serializer output) versus wire bytes per socket of one direction of the session, as shown by
    // the engine; the two are equal for an uncompressed session.
    struct TWireSnapshot {
        ui64 MainLogical = 0;
        ui64 MainWire = 0;
        ui64 XdcLogical = 0;
        ui64 XdcWire = 0;
    };

    std::optional<TWireSnapshot> TakeWireSnapshot(TTestICCluster& cluster, ui32 me, ui32 peer) {
        const TString page = GetSessionPage(cluster, me, peer);
        const auto mainLogical = GetSessionRow(page, "MainLogicalSent");
        const auto mainWire = GetSessionRow(page, "MainWireSent");
        const auto xdcLogical = GetSessionRow(page, "XdcLogicalSent");
        const auto xdcWire = GetSessionRow(page, "XdcWireSent");
        if (!mainLogical || !mainWire || !xdcLogical || !xdcWire) {
            return std::nullopt;
        }
        return TWireSnapshot{*mainLogical, *mainWire, *xdcLogical, *xdcWire};
    }

    std::optional<TWireSnapshot> Subtract(const std::optional<TWireSnapshot>& end,
            const std::optional<TWireSnapshot>& begin) {
        if (!end || !begin) {
            return std::nullopt;
        }
        return TWireSnapshot{
            end->MainLogical - begin->MainLogical,
            end->MainWire - begin->MainWire,
            end->XdcLogical - begin->XdcLogical,
            end->XdcWire - begin->XdcWire,
        };
    }

    // The mode the client's session actually negotiated, from its Params rows.
    std::optional<ECompression> GetNegotiatedCompression(TTestICCluster& cluster) {
        const TString page = GetSessionPage(cluster, ClientNode, ServerNode);
        const auto main = GetSessionRow(page, "Params.UseCompressionZstd");
        const auto xdc = GetSessionRow(page, "Params.UseXdcCompression");
        if (!main || !xdc) {
            return std::nullopt;
        }
        return !*main ? ECompression::Off : *xdc ? ECompression::MainXdc : ECompression::Main;
    }

    ////////////////////////////////////////////////////////////////////////////////////////////////////
    // reporting
    ////////////////////////////////////////////////////////////////////////////////////////////////////

    void Line(TStringBuf key, const TString& value) {
        Cout << Sprintf("%-32s%s", TString(key).c_str(), value.c_str()) << Endl;
    }

    TString Percent(ui64 part, ui64 whole) {
        return whole ? Sprintf("%.1f%%", 100.0 * part / whole) : TString("n/a");
    }

    double Seconds(TDuration duration) {
        return duration.MicroSeconds() / 1e6;
    }

    void ReportConfig(const TConfig& cfg, bool v2Negotiated, std::optional<ECompression> compression) {
        Cout << "=== configuration ===" << Endl;
        Line("session:", Sprintf("%s requested, %s negotiated",
            cfg.UseV2 ? "v2" : "v1", v2Negotiated ? "v2" : "v1"));
        Line("duration:", Sprintf("%.3f s probe only, then %.3f s bulk (first %.3f s excluded as warm-up)",
            Seconds(cfg.IdleDuration), Seconds(cfg.Duration), Seconds(cfg.Warmup)));
        Line("payload:", Sprintf("%s, %s, %s",
            cfg.PayloadMin == cfg.PayloadMax
                ? Sprintf("%u bytes", cfg.PayloadMin).c_str()
                : Sprintf("%u..%u bytes", cfg.PayloadMin, cfg.PayloadMax).c_str(),
            PayloadKindName(cfg.PayloadKind),
            cfg.ProtobufPayload ? "separate rope" : "inline in protobuf"));
        Line("load actors:", Sprintf("%u over %u channel(s), %u in flight each",
            cfg.NumLoadActors, cfg.NumChannels, cfg.InFly));
        Line("probe:", Sprintf("%u bytes inline, one in flight, %.3f ms between a reply and the next request",
            cfg.ProbeSize, cfg.ProbeInterval.MicroSeconds() / 1e3));
        Line("executor threads:", Sprintf("%u per node", cfg.NumThreads));
        Line("ic inflight limit:", Sprintf("%u bytes", cfg.Inflight));
        Line("rdma:", cfg.EnableRdma ? "enabled" : "disabled");
        if (!cfg.EffectiveCpuMask.empty()) {
            Line("cpu affinity:", Sprintf("%s (%u CPU(s), process-wide)",
                cfg.EffectiveCpuMask.c_str(), cfg.EffectiveCpuCount));
        } else {
            Line("cpu affinity:", "unrestricted (pass --pin on multi-socket machines)");
        }
        if (cfg.UseV2) {
            Line("v2 engine:", Sprintf("%u shard(s) x %u ring(s), sqpoll %s, checksum %s, preserialize %s",
                cfg.UringShards, cfg.RingsPerShard, cfg.SqPoll ? "on" : "off",
                cfg.Checksum ? "on" : "off", cfg.Preserialize ? "on" : "off"));
            Line("compression:", Sprintf("%s requested, %s negotiated, level %d, min savings %u per mille",
                CompressionName(cfg.Compression), compression ? CompressionName(*compression) : "unknown",
                cfg.CompressionLevel, cfg.CompressionMinSavingsPerMille));
        }
    }

    void ReportTraffic(ui64 bytes, ui64 messages, ui64 dropped, TDuration window) {
        const double seconds = Seconds(window);

        Cout << Endl << "=== bulk traffic ===" << Endl;
        Line("measurement window:", Sprintf("%.3f s", seconds));
        Line("payload bytes:", Sprintf("%" PRIu64 " (requests answered within the window)", bytes));
        Line("throughput:", Sprintf("%.2f MB/s", bytes / seconds / 1e6));
        Line("messages:", Sprintf("%" PRIu64, messages));
        Line("message rate:", Sprintf("%.0f msg/s", messages / seconds));
        Line("dropped:", Sprintf("%" PRIu64, dropped));
    }

    // Exact quantiles over sorted samples (nanoseconds).
    void ReportRoundTrips(TStringBuf title, const TVector<ui64>& samples) {
        Line(title, samples.empty() ? TString("(no samples)") : Sprintf("%zu samples", samples.size()));
        if (samples.empty()) {
            return;
        }
        auto quantile = [&](double q) {
            const size_t index = Min(samples.size() - 1, static_cast<size_t>(q * samples.size()));
            return samples[index] / 1e3;
        };
        Line("  p50:", Sprintf("%.1f us", quantile(0.5)));
        Line("  p90:", Sprintf("%.1f us", quantile(0.9)));
        Line("  p99:", Sprintf("%.1f us", quantile(0.99)));
        Line("  p99.9:", Sprintf("%.1f us", quantile(0.999)));
        Line("  max:", Sprintf("%.1f us", samples.back() / 1e3));
    }

    void ReportEventToWire(const TUringSnapshot& delta) {
        if (delta.EventToWire.empty()) {
            return;
        }
        Line("  event-to-wire:", "(bucket upper bounds, both nodes)");
        for (const double quantile : {0.5, 0.99}) {
            const double ns = HistogramQuantile(delta.EventToWire, quantile);
            Line(Sprintf("    p%g:", quantile * 100),
                ns == Max<double>() ? TString("+inf") : Sprintf("%.1f us", ns / 1e3));
        }
    }

    void ReportLatency(const TConfig& cfg, const TVector<ui64>& probeIdle,
            const std::optional<TUringSnapshot>& idleUring, const TVector<ui64>& probeBulk, const TVector<ui64>& bulk) {
        Cout << Endl << "=== small request/reply round trip ===" << Endl;
        if (cfg.IdleDuration) {
            ReportRoundTrips("alone:", probeIdle);
            if (idleUring) {
                ReportEventToWire(*idleUring);
            }
        }
        ReportRoundTrips("during bulk:", probeBulk);

        Cout << Endl << "=== bulk request round trip ===" << Endl;
        ReportRoundTrips("bulk:", bulk);
    }

    void ReportWire(TStringBuf direction, const std::optional<TWireSnapshot>& delta) {
        Cout << Endl << "=== wire, " << direction << " (bulk window) ===" << Endl;
        if (!delta) {
            Line("(not available)", "");
            return;
        }
        auto stream = [](TStringBuf name, ui64 logical, ui64 wire) {
            Line(name, Sprintf("%" PRIu64 " logical, %" PRIu64 " wire, %s saved", logical, wire,
                logical >= wire ? Percent(logical - wire, logical).c_str() : "none"));
        };
        stream("main:", delta->MainLogical, delta->MainWire);
        stream("xdc:", delta->XdcLogical, delta->XdcWire);
        stream("total:", delta->MainLogical + delta->XdcLogical, delta->MainWire + delta->XdcWire);
    }

    void ReportCpu(const TConfig& cfg, TDuration user, TDuration sys, TDuration window, ui64 bytes, ui64 messages) {
        const double cpuSeconds = Seconds(user + sys);
        const double windowSeconds = Seconds(window);

        Cout << Endl << "=== cpu (whole process: both endpoints) ===" << Endl;
        Line("cpu time:", Sprintf("%.3f s user + %.3f s sys = %.3f s", Seconds(user), Seconds(sys), cpuSeconds));
        Line("cores busy:", Sprintf("%.2f", windowSeconds ? cpuSeconds / windowSeconds : 0.0));
        if (bytes) {
            Line("cpu per MB:", Sprintf("%.3f ms", cpuSeconds * 1e3 / (bytes / 1e6)));
        }
        if (messages) {
            Line("cpu per message:", Sprintf("%.3f us", cpuSeconds * 1e6 / messages));
        }
        if (cfg.UseV2 && cfg.SqPoll) {
            Line("note:", Sprintf("includes %u spinning SQPOLL kernel thread(s) per node; "
                "use --no-sqpoll to attribute that work to the worker instead",
                cfg.UringShards * cfg.RingsPerShard));
        }
    }

    void ReportUringEngine(const TUringSnapshot& delta) {
        Cout << Endl << "=== v2 io_uring engine (summed over both nodes) ===" << Endl;

        const ui64 bytesSent = delta.Get("BytesSent");
        const ui64 copied = delta.Get("BytesCopied");
        const ui64 aliased = delta.Get("BytesAliased");
        const ui64 serialized = copied + aliased;

        Line("bytes sent:", Sprintf("%" PRIu64 " (wire)", bytesSent));
        Line("bytes received:", Sprintf("%" PRIu64 " (wire)", delta.Get("BytesReceived")));
        Line("bytes copied:", Sprintf("%" PRIu64 " (%s of serialized)", copied, Percent(copied, serialized).c_str()));
        Line("bytes aliased:", Sprintf("%" PRIu64 " (%s of serialized)", aliased, Percent(aliased, serialized).c_str()));
        Line("events sent:", Sprintf("%" PRIu64, delta.Get("EventsSent")));
        Line("events received:", Sprintf("%" PRIu64 " via actor system, %" PRIu64 " via direct callback",
            delta.Get("EventsReceivedActorSystem"), delta.Get("EventsReceivedCallback")));
        Line("io_uring submits:", Sprintf("%" PRIu64 " submit(s) for %" PRIu64 " sqe(s), %" PRIu64 " completion(s)",
            delta.Get("SubmitCount"), delta.Get("SQEAllocated"), delta.Get("CQEProcessed")));
        Line("worker wakeups:", Sprintf("%" PRIu64 " via eventfd", delta.Get("EventWakeups")));
        Line("io unavailable:", Sprintf("%" PRIu64 " read, %" PRIu64 " write (out of sqe/buffer resources)",
            delta.Get("ReadUnavail"), delta.Get("WriteUnavail")));

        const ui64 compressedLogical = delta.Get("CompressedLogicalBytes");
        const ui64 compressedWire = delta.Get("CompressedWireBytes");
        if (compressedLogical || delta.Get("CompressionMisses") || delta.Get("RawStages")) {
            Line("compressed main batches:", Sprintf("%" PRIu64 " (%" PRIu64 " missed the savings threshold)",
                delta.Get("CompressedBatches"), delta.Get("CompressionMisses")));
            Line("compressed xdc blocks:", Sprintf("%" PRIu64 " (%" PRIu64 " missed the savings threshold)",
                delta.Get("CompressedXdcBlocks"), delta.Get("XdcCompressionMisses")));
            Line("compressed bytes:", Sprintf("%" PRIu64 " logical -> %" PRIu64 " wire (%s saved)",
                compressedLogical, compressedWire,
                compressedLogical >= compressedWire
                    ? Percent(compressedLogical - compressedWire, compressedLogical).c_str()
                    : "none"));
            Line("raw stages:", Sprintf("%" PRIu64 " (idle-socket writes that skipped compression)",
                delta.Get("RawStages")));
        }

        ui64 totalPhase = 0;
        for (const char* name : UringPhaseNames) {
            totalPhase += delta.Get(name);
        }
        Cout << Endl;
        Line("worker thread time:", Sprintf("%.3f s across all shards", totalPhase / 1e9));
        for (const char* name : UringPhaseNames) {
            const ui64 value = delta.Get(name);
            Line(Sprintf("  %s:", name), Sprintf("%.3f s (%s)", value / 1e9, Percent(value, totalPhase).c_str()));
        }

        if (!delta.EventToWire.empty()) {
            Cout << Endl;
            Line("event-to-wire latency:", "(bucket upper bounds)");
            for (const double quantile : {0.5, 0.9, 0.99, 0.999, 1.0}) {
                const double ns = HistogramQuantile(delta.EventToWire, quantile);
                Line(Sprintf("  p%g:", quantile * 100),
                    ns == Max<double>() ? TString("+inf") : Sprintf("%.1f us", ns / 1e3));
            }
        }
    }

    ////////////////////////////////////////////////////////////////////////////////////////////////////

    bool IsSessionV2(TTestICCluster& cluster, ui32 me, ui32 peer) {
        return GetSessionPage(cluster, me, peer).Contains("Session (v2)");
    }

    int Run(const TConfig& cfg) {
        if (cfg.UseV2 && !TUringContext::IsAvailable()) {
            Cerr << "io_uring is not available on this machine; session v2 cannot be used. "
                    "Re-run with --v1 to benchmark the v1 session." << Endl;
            return 1;
        }

        auto settingsCustomizer = [&cfg](ui32, TInterconnectSettings& settings) {
            settings.V2.Enable = cfg.UseV2;
            settings.V2.ChecksumEvents = cfg.Checksum;
            settings.V2.EnableSQPOLL = cfg.SqPoll;
            settings.V2.EnablePreserializeEvents = cfg.Preserialize;
            settings.V2.Threads = cfg.UseV2 ? cfg.UringShards : 0; // zero Threads keeps the v2 engine off
            settings.V2.RingsPerShard = cfg.RingsPerShard;
            settings.V2.CompressionCodec = cfg.Compression != ECompression::Off
                ? TInterconnectSettings::TV2::ECompressionCodec::ZSTD
                : TInterconnectSettings::TV2::ECompressionCodec::NONE;
            settings.V2.CompressExternalDataChannel = cfg.Compression == ECompression::MainXdc;
            settings.V2.CompressionLevel = cfg.CompressionLevel;
            settings.V2.CompressionMinSavingsPerMille = Min<ui32>(cfg.CompressionMinSavingsPerMille, 1000);
            if (cfg.TcpSocketBufferSize) {
                settings.TCPSocketBufferSize = cfg.TcpSocketBufferSize;
            }
        };
        TNode::TLogBackendFactory logBackendFactory;
        if (!cfg.Verbose) {
            logBackendFactory = [] { return CreateNullBackend(); };
        }

        // Declared before the cluster: the actors keep reporting until the actor systems are torn down.
        TLatencyLog probeLatency;
        TVector<std::unique_ptr<TBulkLatency>> bulkLatency; // one per bulk actor
        std::atomic<bool> bulkMeasuring = false;
        TBulkCounters bulkCounters;
        std::atomic<ui64> probeReplies = 0;

        const size_t poolSize = Max<size_t>(32 << 20, 4 * size_t(Max(cfg.PayloadMax, cfg.ProbeSize)));
        const TRcBuf pool = MakePayloadPool(cfg.PayloadKind, poolSize);

        TTestICCluster cluster(NumNodes, TChannelsConfig(), /*tiSettings=*/nullptr, /*loggerSettings=*/nullptr,
            cfg.EnableRdma ? TTestICCluster::EMPTY : TTestICCluster::DISABLE_RDMA,
            TTestICCluster::TCheckerFactory{}, /*deadPeerTimeout=*/TDuration::Seconds(5),
            cfg.Inflight, settingsCustomizer, logBackendFactory, cfg.NumThreads);

        // The probe brings the session up and keeps running through both phases.
        const TActorId probeSink = cluster.RegisterActor(new TSinkActor, ServerNode);
        const TActorId probe = cluster.RegisterActor(new TProbeActor(probeSink, cfg.ProbeSize, cfg.ProbeInterval,
            pool, &probeLatency, &probeReplies), ClientNode);
        for (TInstant deadline = TInstant::Now() + TDuration::Seconds(30); !probeReplies.load(); ) {
            if (TInstant::Now() >= deadline) {
                Cerr << "timed out waiting for the session to come up" << Endl;
                return 1;
            }
            Sleep(TDuration::MilliSeconds(10));
        }

        const bool v2Negotiated = IsSessionV2(cluster, ClientNode, ServerNode);
        if (cfg.UseV2 && !v2Negotiated) {
            Cerr << "session v2 was requested but v1 was negotiated; refusing to report misleading numbers" << Endl;
            return 1;
        }
        std::optional<ECompression> compression;
        if (v2Negotiated) {
            compression = GetNegotiatedCompression(cluster);
            if (compression != cfg.Compression) {
                Cerr << "compression " << CompressionName(cfg.Compression) << " was requested but "
                    << (compression ? CompressionName(*compression) : "unknown") << " was negotiated; "
                    "refusing to report misleading numbers" << Endl;
                return 1;
            }
        }

        // phase 1: the probe alone
        TClock::time_point idleBegin;
        TClock::time_point idleEnd;
        std::optional<TUringSnapshot> idleUring;
        if (cfg.IdleDuration) {
            Sleep(TDuration::MilliSeconds(200)); // let the session settle after the handshake
            const TUringSnapshot begin = TakeUringSnapshot(cluster.GetCounters());
            idleBegin = TClock::now();
            Sleep(cfg.IdleDuration);
            idleEnd = TClock::now();
            if (v2Negotiated) {
                idleUring = Subtract(TakeUringSnapshot(cluster.GetCounters()), begin);
            }
        }

        // phase 2: bulk load next to the probe
        TVector<TActorId> loadActors;
        for (ui32 i = 0; i < cfg.NumLoadActors; ++i) {
            const TActorId sink = cluster.RegisterActor(new TSinkActor, ServerNode);
            loadActors.push_back(sink);
            bulkLatency.push_back(std::make_unique<TBulkLatency>());
            loadActors.push_back(cluster.RegisterActor(new TBulkActor(sink, cfg, 1 + i % cfg.NumChannels, pool,
                &bulkCounters, bulkLatency.back().get(), &bulkMeasuring), ClientNode));
        }
        Sleep(cfg.Warmup);

        const TUringSnapshot uringBegin = TakeUringSnapshot(cluster.GetCounters());
        const std::optional<TWireSnapshot> wireBeginC2S = v2Negotiated
            ? TakeWireSnapshot(cluster, ClientNode, ServerNode) : std::nullopt;
        const std::optional<TWireSnapshot> wireBeginS2C = v2Negotiated
            ? TakeWireSnapshot(cluster, ServerNode, ClientNode) : std::nullopt;
        const ui64 bytesBegin = bulkCounters.Bytes.load();
        const ui64 messagesBegin = bulkCounters.Messages.load();
        const ui64 droppedBegin = bulkCounters.Dropped.load();
        const TRusage rusageBegin = TRusage::Get();
        const TInstant begin = TInstant::Now();
        bulkMeasuring.store(true, std::memory_order_relaxed);
        const TClock::time_point bulkBegin = TClock::now();

        Sleep(cfg.Duration - cfg.Warmup);

        const TClock::time_point bulkEnd = TClock::now();
        bulkMeasuring.store(false, std::memory_order_relaxed);
        const TDuration window = TInstant::Now() - begin;
        const TRusage rusageEnd = TRusage::Get();
        const ui64 bytes = bulkCounters.Bytes.load() - bytesBegin;
        const ui64 messages = bulkCounters.Messages.load() - messagesBegin;
        const ui64 dropped = bulkCounters.Dropped.load() - droppedBegin;
        const TUringSnapshot uringDelta = Subtract(TakeUringSnapshot(cluster.GetCounters()), uringBegin);
        const std::optional<TWireSnapshot> wireC2S = v2Negotiated
            ? Subtract(TakeWireSnapshot(cluster, ClientNode, ServerNode), wireBeginC2S) : std::nullopt;
        const std::optional<TWireSnapshot> wireS2C = v2Negotiated
            ? Subtract(TakeWireSnapshot(cluster, ServerNode, ClientNode), wireBeginS2C) : std::nullopt;

        for (const TActorId& actorId : loadActors) {
            cluster.GetNode(actorId.NodeId())->Send(actorId, new TEvents::TEvPoisonPill);
        }
        cluster.GetNode(ClientNode)->Send(probe, new TEvents::TEvPoisonPill);
        // The bulk actors own their samples until they have stopped.
        for (const auto& log : bulkLatency) {
            for (TInstant deadline = TInstant::Now() + TDuration::Seconds(30);
                    !log->Stopped.load(std::memory_order_acquire); ) {
                if (TInstant::Now() >= deadline) {
                    Cerr << "timed out waiting for the bulk actors to stop" << Endl;
                    return 1;
                }
                Sleep(TDuration::MilliSeconds(1));
            }
        }

        ReportConfig(cfg, v2Negotiated, compression);
        ReportLatency(cfg, probeLatency.Collect(idleBegin, idleEnd), idleUring,
            probeLatency.Collect(bulkBegin, bulkEnd), CollectBulkLatency(bulkLatency, bulkBegin, bulkEnd));
        ReportTraffic(bytes, messages, dropped, window);
        ReportCpu(cfg, rusageEnd.Utime - rusageBegin.Utime, rusageEnd.Stime - rusageBegin.Stime, window, bytes,
            messages);
        if (v2Negotiated) {
            ReportWire("client -> server", wireC2S);
            ReportWire("server -> client", wireS2C);
            ReportUringEngine(uringDelta);
        }

        return 0;
    }

} // namespace

int main(int argc, char** argv) {
    try {
        TConfig cfg = ParseOptions(argc, argv);
        // Pin before Run allocates anything and starts threads, so affinity and first-touch NUMA
        // placement are deterministic for the whole process.
        ApplyCpuPinning(cfg);
        return Run(cfg);
    } catch (const std::exception& ex) {
        Cerr << "failed: " << ex.what() << Endl;
        return 1;
    }
}
