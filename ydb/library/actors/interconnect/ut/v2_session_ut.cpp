#include "v2_session_test_helpers.h"

#include <ydb/library/actors/interconnect/ut/lib/ic_test_cluster.h>
#include <ydb/library/actors/interconnect/ut/lib/test_events.h>
#include <ydb/library/actors/interconnect/interconnect_direct_session.h>
#include <ydb/library/actors/interconnect/uring_context.h>
#include <ydb/library/actors/interconnect/v2_probes.h>
#include <library/cpp/testing/common/env.h>
#include <library/cpp/testing/common/scope.h>
#include <util/stream/file.h>
#include <util/stream/str.h>
#include <util/generic/map.h>

#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/core/interconnect.h>

#include <library/cpp/testing/unittest/registar.h>
#include <library/cpp/threading/future/future.h>

#include <util/generic/algorithm.h>
#include <util/generic/scope.h>
#include <util/string/builder.h>
#include <util/string/cast.h>
#include <util/system/env.h>
#include <util/system/mutex.h>

#include <atomic>
#include <thread>

using namespace NActors;
using namespace NActors::NV2SessionTest;
LWTRACE_USING(INTERCONNECT_V2_PROVIDER);

namespace {

    // Echo actor on the peer node: replies to every TEvTest with a TEvTestResponse addressed back to
    // the sender, echoing the sequence number.
    class TEchoActor: public TActor<TEchoActor> {
    public:
        TEchoActor()
            : TActor(&TThis::StateFunc)
        {}

    private:
        STRICT_STFUNC(StateFunc,
            hFunc(TEvTest, Handle)
        )

        void Handle(TEvTest::TPtr& ev) {
            Send(ev->Sender, new TEvTestResponse(ev->Get()->Record.GetSequenceNumber()), 0, ev->Cookie);
        }
    };

    // Collects replies and retries definitely undelivered requests with their original payload.
    class TResponseCollectorActor: public TActor<TResponseCollectorActor> {
    public:
        explicit TResponseCollectorActor(const TString& retryPayload = {})
            : TActor(&TThis::StateFunc)
            , RetryPayload(retryPayload)
        {}

        size_t GetCount() const {
            return Count.load(std::memory_order_acquire);
        }

        TVector<ui64> GetReceived() const {
            TGuard<TMutex> guard(Lock);
            return Received;
        }

    private:
        STRICT_STFUNC(StateFunc,
            hFunc(TEvTestResponse, Handle)
            hFunc(TEvents::TEvUndelivered, HandleUndelivered)
        )

        void HandleUndelivered(const TEvents::TEvUndelivered::TPtr& ev) {
            const auto* msg = ev->Get();
            Y_ABORT_UNLESS(msg->SourceType == TEvTest::EventType);
            Y_ABORT_UNLESS(msg->Reason == TEvents::TEvUndelivered::Disconnected && !msg->Unsure);
            // Initial handshake failure is definite nondelivery. Back off while the proxy
            // leaves its error state, then retry the same request through the actor system.
            auto request = MakeHolder<TEvTest>(ev->Cookie);
            if (!RetryPayload.empty()) {
                request->Record.SetPayload(RetryPayload);
            }
            TActivationContext::Schedule(TDuration::MilliSeconds(100), IEventHandle::Create(
                ev->Sender, SelfId(), request.Release(), IEventHandle::FlagTrackDelivery, ev->Cookie));
        }

        void Handle(TEvTestResponse::TPtr& ev) {
            {
                TGuard<TMutex> guard(Lock);
                Received.push_back(ev->Get()->Record.GetConfirmedSequenceNumber());
            }
            Count.fetch_add(1, std::memory_order_release);
        }

        const TString RetryPayload;
        mutable TMutex Lock;
        TVector<ui64> Received;
        std::atomic<size_t> Count = 0;
    };

    // Collects incoming TEvTest payloads (used to verify large/multi-chunk transfers end to end).
    class TPayloadCollectorActor: public TActor<TPayloadCollectorActor> {
    public:
        TPayloadCollectorActor()
            : TActor(&TThis::StateFunc)
        {}

        size_t GetCount() const {
            return Count.load(std::memory_order_acquire);
        }

        TString GetLastPayload() const {
            TGuard<TMutex> guard(Lock);
            return LastPayload;
        }

        TString GetLastRopePayload() const {
            TGuard<TMutex> guard(Lock);
            return LastRopePayload;
        }

    private:
        STRICT_STFUNC(StateFunc,
            hFunc(TEvTest, Handle)
        )

        void Handle(TEvTest::TPtr& ev) {
            {
                TGuard<TMutex> guard(Lock);
                LastPayload = ev->Get()->Record.GetPayload();
                if (ev->Get()->GetPayloadCount()) {
                    LastRopePayload = ev->Get()->GetPayload(0).ConvertToString();
                } else {
                    LastRopePayload.clear();
                }
            }
            Count.fetch_add(1, std::memory_order_release);
        }

        mutable TMutex Lock;
        TString LastPayload;
        TString LastRopePayload;
        std::atomic<size_t> Count = 0;
    };

    // Direct-session receive callback recording the sequence numbers of the replies it receives.
    class TCollectingReceiveCallback: public IReceiveCallback {
    public:
        void Receive(TAutoPtr<IEventHandle> ev) override {
            ui64 seq = Max<ui64>();
            if (ev->GetTypeRewrite() == TEvTestResponse::EventType) {
                seq = ev->Get<TEvTestResponse>()->Record.GetConfirmedSequenceNumber();
            }
            {
                TGuard<TMutex> guard(Lock);
                Received.push_back(seq);
            }
            Count.fetch_add(1, std::memory_order_release);
        }

        size_t GetCount() const {
            return Count.load(std::memory_order_acquire);
        }

        TVector<ui64> GetReceived() const {
            TGuard<TMutex> guard(Lock);
            return Received;
        }

    private:
        mutable TMutex Lock;
        TVector<ui64> Received;
        std::atomic<size_t> Count = 0;
    };

    class TLifetimeReceiveCallback final : public IReceiveCallback {
    public:
        explicit TLifetimeReceiveCallback(std::shared_ptr<int> token)
            : Token(std::move(token))
        {}

        void Receive(TAutoPtr<IEventHandle>) override {}

    private:
        std::shared_ptr<int> Token;
    };

    // Deterministic payload content derived from the sequence number so the receiver can validate
    // that the bytes survived the v2 wire format intact (unlike a fill of '*', which hides corruption
    // that preserves size).
    TString MakeLoadPayload(ui64 seq, size_t size) {
        TString result = TString::Uninitialized(size);
        char* p = result.Detach();
        for (size_t i = 0; i < size; ++i) {
            p[i] = static_cast<char>((seq * 131u + i * 17u + 0x5Au) & 0xff);
        }
        return result;
    }

    // Short inline protobuf payload (Record.Payload) used when UseInlinePayload is set.
    TString MakeLoadInlinePayload(ui64 seq) {
        return TStringBuilder() << "inl-" << seq;
    }

    // Echoes each TEvTest back to its sender as a TEvTestResponse, preserving channel and cookie.
    // Validates sequence number, rope payload, and optional inline protobuf payload before replying
    // so sustained load exercises content correctness, not just delivery.
    class TLoadEchoActor: public TActor<TLoadEchoActor> {
    public:
        TLoadEchoActor()
            : TActor(&TThis::StateFunc)
        {}

    private:
        STRICT_STFUNC(StateFunc,
            hFunc(TEvTest, Handle)
        )

        void Handle(TEvTest::TPtr& ev) {
            auto* msg = ev->Get();
            const ui64 seq = msg->Record.GetSequenceNumber();
            Y_ABORT_UNLESS(seq == ev->Cookie,
                "corrupted request: seq# %" PRIu64 " cookie# %" PRIu64, seq, ev->Cookie);

            if (msg->GetPayloadCount() > 0) {
                Y_ABORT_UNLESS(msg->GetPayloadCount() == 1,
                    "unexpected payload count# %" PRIu32 " seq# %" PRIu64, msg->GetPayloadCount(), seq);
                const TString got = msg->GetPayload(0).ConvertToString();
                const TString expected = MakeLoadPayload(seq, got.size());
                Y_ABORT_UNLESS(got == expected,
                    "rope payload mismatch seq# %" PRIu64 " size# %zu", seq, got.size());
            }
            if (msg->Record.HasPayload()) {
                const TString& got = msg->Record.GetPayload();
                const TString expected = MakeLoadInlinePayload(seq);
                Y_ABORT_UNLESS(got == expected,
                    "inline payload mismatch seq# %" PRIu64, seq);
            }

            LWPROBE(LoadEvent, "echo-received", ev->Sender.ToString(), seq, ev->Cookie);
            LWPROBE(LoadEvent, "reply-send", ev->Sender.ToString(), seq, ev->Cookie);
            Send(ev->Sender, new TEvTestResponse(seq),
                IEventHandle::MakeFlags(ev->GetChannel(), 0), ev->Cookie);
        }
    };

    // Mimics the interconnect load test: keeps up to InFlyMax messages (each carrying a deterministic
    // rope and/or inline protobuf payload on a given channel) in flight and only generates more as
    // responses return; fulfils the promise once Total responses have been received.
    class TLoadDriverActor: public TActorBootstrapped<TLoadDriverActor> {
    public:
        TLoadDriverActor(const TActorId& responder, ui32 total, ui32 inFlyMax, ui32 payloadSize, ui16 channel,
                NThreading::TPromise<ui32> done, bool useInlinePayload = false)
            : Responder(responder)
            , Total(total)
            , InFlyMax(inFlyMax)
            , PayloadSize(payloadSize)
            , Channel(channel)
            , UseInlinePayload(useInlinePayload)
            , Done(std::move(done))
        {}

        void Bootstrap() {
            Become(&TThis::StateFunc);
            Generate();
            LogProgress();
        }

    private:
        STRICT_STFUNC(StateFunc,
            hFunc(TEvTestResponse, Handle)
            hFunc(TEvents::TEvUndelivered, HandleUndelivered)
            cFunc(TEvents::TEvWakeup::EventType, LogProgress)
        )

        void SendOne(ui64 seq) {
            auto ev = MakeHolder<TEvTest>(seq);
            if (UseInlinePayload) {
                ev->Record.SetPayload(MakeLoadInlinePayload(seq));
            }
            if (PayloadSize) {
                ev->AddPayload(TRope(MakeLoadPayload(seq, PayloadSize)));
            }
            ++Pending[seq];
            LWPROBE(LoadEvent, "request-send", SelfId().ToString(), seq, seq);
            Send(Responder, ev.Release(), IEventHandle::MakeFlags(Channel, 0) | IEventHandle::FlagTrackDelivery, seq);
            ++InFly;
        }

        // A tracked event may bounce back as undelivered while the interconnect connection is still being
        // (re)established (e.g. handshake races at startup); just retry it -- this is how a real client uses
        // FlagTrackDelivery.
        void HandleUndelivered(TEvents::TEvUndelivered::TPtr& ev) {
            LWPROBE(LoadUndelivered, SelfId().ToString(), ev->Cookie, ev->Get()->SourceType,
                ui32(ev->Get()->Reason), ev->Get()->Unsure);
            --InFly;
            SendOne(ev->Cookie);
        }

        void Generate() {
            while (InFly < InFlyMax && Sent < Total) {
                SendOne(Sent);
                ++Sent;
            }
        }

        void Handle(TEvTestResponse::TPtr& ev) {
            // Get() parses the response -> detects receive-side corruption on the driver's connection.
            const ui64 seq = ev->Get()->Record.GetConfirmedSequenceNumber();
            Y_ABORT_UNLESS(seq < Total, "corrupted response: seq# %" PRIu64 " total# %" PRIu32, seq, Total);
            LWPROBE(LoadEvent, "reply-received", SelfId().ToString(), seq, ev->Cookie);
            Pending.erase(seq);
            --InFly;
            ++Received;
            if (Received >= Total) {
                if (!Finished) {
                    Finished = true;
                    Done.SetValue(Received);
                }
            } else {
                Generate();
            }
        }

        void LogProgress() {
            LWPROBE(LoadProgress, SelfId().ToString(), Sent, Received, InFly);
            for (const auto& [seq, attempts] : Pending) {
                LWPROBE(LoadPending, SelfId().ToString(), seq, attempts);
            }
            if (!Finished) {
                Schedule(TDuration::Seconds(1), NActors::NewEvent<TEvents::TEvWakeup>());
            }
        }

        const TActorId Responder;
        const ui32 Total;
        const ui32 InFlyMax;
        const ui32 PayloadSize;
        const ui16 Channel;
        const bool UseInlinePayload;
        NThreading::TPromise<ui32> Done;
        TMap<ui64, ui32> Pending;
        ui32 Sent = 0;
        ui32 Received = 0;
        ui32 InFly = 0;
        bool Finished = false;
    };

    class TDirectSessionGrabber: public TActorBootstrapped<TDirectSessionGrabber> {
    public:
        TDirectSessionGrabber(ui32 peerNodeId, NThreading::TPromise<std::shared_ptr<IDirectSession>> promise)
            : PeerNodeId(peerNodeId)
            , Promise(std::move(promise))
        {}

        void Bootstrap() {
            Become(&TThis::StateFunc);
            Connect();
        }

    private:
        void Connect() {
            if (!Resolved) {
                Send(TActivationContext::ActorSystem()->InterconnectProxy(PeerNodeId), NActors::NewEvent<TEvInterconnect::TEvConnectNode>());
            }
        }

        STRICT_STFUNC(StateFunc,
            cFunc(TEvents::TEvWakeup::EventType, Connect)
            hFunc(TEvInterconnect::TEvNodeConnected, Handle)
            cFunc(TEvInterconnect::TEvNodeDisconnected::EventType, HandleDisconnected)
        )

        void Handle(TEvInterconnect::TEvNodeConnected::TPtr& ev) {
            if (!Resolved) {
                Resolved = true;
                Promise.SetValue(ev->Get()->DirectSession);
            }
        }

        void HandleDisconnected() {
            if (!Resolved) {
                // The failed handshake consumed our request; retry within the original deadline.
                Schedule(TDuration::MilliSeconds(100), NActors::NewEvent<TEvents::TEvWakeup>());
            }
        }

        const ui32 PeerNodeId;
        NThreading::TPromise<std::shared_ptr<IDirectSession>> Promise;
        bool Resolved = false;
    };

    std::unique_ptr<TTestICCluster> MakeV2Cluster(ui32 tcpSocketBufferSize = 0,
            TTestICCluster::TTrafficInterrupterSettings *tiSettings = nullptr,
            TDuration deadPeerTimeout = TDuration::Seconds(2), bool useTls = false) {
        auto customizer = [tcpSocketBufferSize](ui32, TInterconnectSettings& settings) {
            settings.V2.Enable = true;
            settings.V2.Threads = 4; // non-zero Threads is what starts the v2 engine
            settings.V2.ChecksumEvents = true;
            if (tcpSocketBufferSize) {
                settings.TCPSocketBufferSize = tcpSocketBufferSize;
            }
        };
        const auto flags = useTls
            ? TTestICCluster::Flags(TTestICCluster::USE_TLS | TTestICCluster::DISABLE_RDMA)
            : TTestICCluster::EMPTY;
        return std::make_unique<TTestICCluster>(
            /*numNodes=*/2, TChannelsConfig(), tiSettings, /*loggerSettings=*/nullptr,
            flags, /*checkerFactory=*/TTestICCluster::TCheckerFactory{},
            deadPeerTimeout, /*inflight=*/TNode::DefaultInflight(), customizer);
    }

    std::shared_ptr<IDirectSession> GrabDirectSession(TTestICCluster& cluster, ui32 fromNode, ui32 peerNode) {
        auto promise = NThreading::NewPromise<std::shared_ptr<IDirectSession>>();
        auto future = promise.GetFuture();
        cluster.RegisterActor(new TDirectSessionGrabber(peerNode, promise), fromNode);
        UNIT_ASSERT_C(future.Wait(TDuration::Seconds(10)), "timed out waiting for TEvNodeConnected");
        return future.GetValueSync();
    }

    // Both session flavours render a "Session" panel heading; only v2 qualifies it with "(v2)". Waits
    // for a session to exist and to be of the expected flavour, so it can be used to observe a switch.
    void AssertSessionVersion(TTestICCluster& cluster, ui32 me, ui32 peer, bool expectV2) {
        WaitFor(TDuration::Seconds(20), [&] {
            auto httpResp = cluster.GetSessionDbg(me, peer);
            if (!httpResp.Wait(TDuration::Seconds(2))) {
                return false;
            }
            const TString& page = httpResp.GetValueSync();
            if (!page.Contains("panel-heading\">Session")) {
                return false; // no session at all yet
            }
            return page.Contains("Session (v2)") == expectV2;
        }, TStringBuilder() << "session " << me << " -> " << peer << " is "
            << (expectV2 ? "v2" : "v1"));
    }

    void AssertV2InUse(TTestICCluster& cluster, ui32 me, ui32 peer) {
        WaitFor(TDuration::Seconds(10), [&] {
            auto httpResp = cluster.GetSessionDbg(me, peer);
            if (!httpResp.Wait(TDuration::Seconds(2))) {
                return false;
            }
            return httpResp.GetValueSync().Contains("Session (v2)");
        }, "v2 session is in use");
    }

    ui64 SessionHtmlCounter(TTestICCluster& cluster, ui32 me, ui32 peer, TStringBuf name) {
        const TString start = TStringBuilder() << "<tr><td>" << name << "</td><td>";
        return FromString<ui64>(ExtractPattern(cluster, me, peer, TString(start), "<"));
    }

    void RunActorSystemRoundTrip(bool useTls, const TString& name) {
        TLoadTrace trace;
        auto cluster = MakeV2Cluster(0, nullptr, TDuration::Seconds(2), useTls);
        TTraceOnFailure traceOnFailure(&trace, name);
        const TActorId echoId = cluster->RegisterActor(new TEchoActor, 2);
        auto* collector = new TResponseCollectorActor;
        const TActorId collectorId = cluster->RegisterActor(collector, 1);

        constexpr ui64 N = 32;
        for (ui64 i = 0; i < N; ++i) {
            cluster->GetNode(1)->GetActorSystem()->Send(IEventHandle::Create(
                echoId, collectorId, new TEvTest(i), IEventHandle::FlagTrackDelivery, i));
        }

        WaitFor(TDuration::Seconds(20), [&] { return collector->GetCount() >= N; },
            TStringBuilder() << "actor-system replies received for " << name);
        auto received = collector->GetReceived();
        Sort(received);
        UNIT_ASSERT_VALUES_EQUAL(received.size(), N);
        for (ui64 i = 0; i < N; ++i) {
            UNIT_ASSERT_VALUES_EQUAL(received[i], i);
        }
        AssertV2InUse(*cluster, 1, 2);
        AssertV2InUse(*cluster, 2, 1);

        if (useTls) {
            UNIT_ASSERT_VALUES_EQUAL(SessionHtmlCounter(*cluster, 1, 2, "Params.Encryption"), 1);
            UNIT_ASSERT_VALUES_EQUAL(SessionHtmlCounter(*cluster, 2, 1, "Params.Encryption"), 1);

            auto* payloadCollector = new TPayloadCollectorActor;
            const TActorId payloadCollectorId = cluster->RegisterActor(payloadCollector, 2);
            const TString payload = MakeLoadPayload(1, 200000);
            cluster->GetNode(1)->GetActorSystem()->Send(IEventHandle::Create(
                payloadCollectorId, collectorId, new TEvTest(1, payload)));
            WaitFor(TDuration::Seconds(20), [&] { return payloadCollector->GetCount() == 1; },
                "large inline payload received over encrypted v2");
            UNIT_ASSERT_VALUES_EQUAL(payloadCollector->GetLastPayload(), payload);
        }
    }

    void RunBackpressureRoundTrip(bool useTls, ui32 total, const TString& name) {
        // One connection per node does not need extra SQPOLL threads competing for the test CPUs.
        NTesting::TScopedEnvironment shards("YDB_IC_V2_SHARDS", "1");
        TLoadTrace trace;
        auto cluster = MakeV2Cluster(/*tcpSocketBufferSize=*/8192, nullptr,
            useTls ? TDuration::Seconds(10) : TDuration::Seconds(2), useTls);
        TTraceOnFailure traceOnFailure(&trace, name);
        const TActorId responder = cluster->RegisterActor(new TLoadEchoActor, 2);

        auto promise = NThreading::NewPromise<ui32>();
        auto future = promise.GetFuture();
        cluster->RegisterActor(new TLoadDriverActor(responder, total, /*inFlyMax=*/16, /*payloadSize=*/16384,
            /*channel=*/1, promise), 1);

        UNIT_ASSERT_C(future.Wait(TDuration::Seconds(60)), TStringBuilder() << name << " stalled under backpressure");
        UNIT_ASSERT_VALUES_EQUAL(future.GetValueSync(), total);
        if (useTls) {
            AssertV2InUse(*cluster, 1, 2);
        }
    }

    void RunXdcPayloadRoundTrip(bool useTls, const TString& name) {
        TLoadTrace trace;
        auto cluster = MakeV2Cluster(0, nullptr, TDuration::Seconds(2), useTls);
        TTraceOnFailure traceOnFailure(&trace, name);
        // Establish the session before sending untracked payload events.
        UNIT_ASSERT(GrabDirectSession(*cluster, 1, 2));
        auto* collector = new TPayloadCollectorActor;
        const TActorId collectorId = cluster->RegisterActor(collector, 2);

        constexpr ui64 total = 16;
        const TActorId sender(1, 0, 0xBEEF, 0);
        for (ui64 seq = 1; seq <= total; ++seq) {
            const TString payload = MakeLoadPayload(seq, 200000);
            auto ev = MakeHolder<TEvTest>(seq, payload);
            ev->AddPayload(TRope(payload));
            cluster->GetNode(1)->GetActorSystem()->Send(IEventHandle::Create(collectorId, sender, ev.Release()));

            WaitFor(TDuration::Seconds(20), [&] { return collector->GetCount() >= seq; },
                TStringBuilder() << "main/XDC payload event " << seq << " received for " << name);
            UNIT_ASSERT_VALUES_EQUAL(collector->GetLastPayload(), payload);
            UNIT_ASSERT_VALUES_EQUAL(collector->GetLastRopePayload(), payload);
        }
        WaitFor(TDuration::Seconds(10), [&] {
            try {
                return SessionHtmlCounter(*cluster, 1, 2, "BytesSentXdc") > 0
                    && SessionHtmlCounter(*cluster, 2, 1, "BytesReceivedXdc") > 0;
            } catch (const TPatternNotFound&) {
                return false;
            }
        }, "XDC bytes observed on both sides");
        UNIT_ASSERT_VALUES_EQUAL(SessionHtmlCounter(*cluster, 1, 2, "Params.UseExternalDataChannel"), 1);
        // Sustained traffic must not make ordinary TLS record completion look like a short socket write.
        UNIT_ASSERT_GT(SessionHtmlCounter(*cluster, 1, 2, "SerializeWindowSizeMain"), 20 * 1024);
        UNIT_ASSERT_GT(SessionHtmlCounter(*cluster, 1, 2, "SerializeWindowSizeXdc"), 20 * 1024);
        UNIT_ASSERT_VALUES_EQUAL(SessionHtmlCounter(*cluster, 1, 2, "Params.Encryption"), ui64(useTls));
        UNIT_ASSERT_VALUES_EQUAL(SessionHtmlCounter(*cluster, 2, 1, "Params.Encryption"), ui64(useTls));
    }

} // namespace

Y_UNIT_TEST_SUITE(InterconnectSessionV2) {
    Y_UNIT_TEST(LoadTraceDump) {
#ifndef LWTRACE_DISABLE
        TLoadTrace trace;
        LWPROBE(LoadEvent, "request-send", TString("test-driver"), 42, 42);
        std::thread worker([] {
            LWPROBE(IO, 7, "write-complete", false, 128, 0);
        });
        worker.join();
        TStringStream output;
        trace.Dump(&output);
        UNIT_ASSERT_STRING_CONTAINS(output.Str(), "LoadEvent stage=request-send driver=test-driver seq=42 cookie=42");
        UNIT_ASSERT_STRING_CONTAINS(output.Str(), "IO session=7 operation=write-complete");
        LWPROBE(LoadEvent, "after-stop", TString("test-driver"), 43, 43);
        TStringStream stopped;
        trace.Dump(&stopped);
        UNIT_ASSERT_STRING_CONTAINS(stopped.Str(), "seq=42");
        UNIT_ASSERT(stopped.Str().find("after-stop") == TString::npos);
#endif
    }


    Y_UNIT_TEST(TraceFailureGuard) {
#ifndef LWTRACE_DISABLE
        const auto path = GetOutputPath() / "InterconnectSessionV2.TraceFailureGuard.lwtrace.log";
        path.DeleteIfExists();
        {
            TLoadTrace trace;
            TTraceOnFailure guard(&trace, "TraceFailureGuard");
            LWPROBE(LoadEvent, "successful", TString("driver"), 1, 1);
        }
        UNIT_ASSERT(!path.Exists());
        try {
            TLoadTrace trace;
            Y_DEFER {
                LWPROBE(LoadEvent, "teardown", TString("driver"), 3, 3);
            };
            TTraceOnFailure guard(&trace, "TraceFailureGuard");
            LWPROBE(LoadEvent, "before-failure", TString("driver"), 2, 2);
            ythrow yexception() << "synthetic failure";
        } catch (const yexception&) {
        }
        UNIT_ASSERT(path.Exists());
        TFileInput input(path.GetPath());
        const TString dump = input.ReadAll();
        UNIT_ASSERT_STRING_CONTAINS(dump, "stage=before-failure");
        UNIT_ASSERT(!dump.Contains("stage=teardown"));
        path.DeleteIfExists();
#endif
    }

    Y_UNIT_TEST(EngineStartsAndStopsClientOnce) {
        if (!TUringContext::IsAvailable()) {
            Cerr << "io_uring not available; skipping" << Endl;
            return;
        }

        class TClient final : public IUringEngineClient {
            ui32& StopCalls;

        public:
            explicit TClient(ui32& stopCalls)
                : StopCalls(stopCalls)
            {}

            void Start(const TUringEnginePtr& engine) override {
                ++StartCalls;
                StartedEngine = engine.Get();
            }

            void Stop() override {
                ++StopCalls;
            }

            ui64 GetAndResetDestroyEventsCycles() override {
                return 0;
            }

            void Send(std::unique_ptr<IEventHandle>) override {
                UNIT_FAIL("an engine without sessions must not send events");
            }

            void DestroyEvent(std::unique_ptr<IEventBase>, TIntrusivePtr<TEventSerializedData>) override {
                UNIT_FAIL("an engine without sessions must not release objects");
            }

            ui32 StartCalls = 0;
            IUringEngine* StartedEngine = nullptr;
        };

        ui32 stopCalls = 0;
        auto common = MakeIntrusive<TInterconnectProxyCommon>();
        common->MonCounters = MakeIntrusive<NMonitoring::TDynamicCounters>();
        common->Settings.V2.Threads = 1;
        auto engine = CreateUringEngine(common);
        UNIT_ASSERT(engine);
        auto client = std::make_shared<TClient>(stopCalls);
        engine->SetClient(client);
        UNIT_ASSERT_VALUES_EQUAL(client->StartCalls, 1u);
        UNIT_ASSERT_VALUES_EQUAL(client->StartedEngine, engine.Get());
        UNIT_ASSERT_VALUES_EQUAL(stopCalls, 0u);
        engine->Stop();
        UNIT_ASSERT_VALUES_EQUAL(stopCalls, 1u);
        engine->Stop();
        engine.Reset();
        UNIT_ASSERT_VALUES_EQUAL(stopCalls, 1u);
    }

    // Normal actor-system traffic must round-trip over a v2 session.
    Y_UNIT_TEST(ActorSystemRoundTrip) {
        if (!TUringContext::IsAvailable()) {
            Cerr << "io_uring not available; skipping" << Endl;
            return;
        }
        RunActorSystemRoundTrip(false, "ActorSystemRoundTrip");
    }

    Y_UNIT_TEST(TlsActorSystemRoundTrip) {
        if (!TUringContext::IsAvailable()) {
            Cerr << "io_uring not available; skipping" << Endl;
            return;
        }
        RunActorSystemRoundTrip(true, "TlsActorSystemRoundTrip");
    }

    // IDirectSession Send + registered receive callback must round-trip over a v2 session.
    Y_UNIT_TEST(DirectSessionRoundTrip) {
        if (!TUringContext::IsAvailable()) {
            Cerr << "io_uring not available; skipping" << Endl;
            return;
        }
        TLoadTrace trace;
        auto cluster = MakeV2Cluster();
        TTraceOnFailure traceOnFailure(&trace, "DirectSessionRoundTrip");
        const TActorId echoId = cluster->RegisterActor(new TEchoActor, 2);
        auto directSession = GrabDirectSession(*cluster, 1, 2);
        UNIT_ASSERT_C(directSession, "v2 session did not provide a direct session handle");

        const TActorId localId(1, 0, 0xD1EC7A, 0);
        auto callback = MakeIntrusive<TCollectingReceiveCallback>();
        directSession->RegisterReceiveCallback(localId, callback);

        constexpr ui64 N = 32;
        for (ui64 i = 0; i < N; ++i) {
            UNIT_ASSERT(directSession->Send(IEventHandle::Create(echoId, localId, new TEvTest(i))));
        }

        WaitFor(TDuration::Seconds(20), [&] { return callback->GetCount() >= N; },
            "all direct-session replies received over v2");

        auto received = callback->GetReceived();
        Sort(received);
        UNIT_ASSERT_VALUES_EQUAL(received.size(), N);
        for (ui64 i = 0; i < N; ++i) {
            UNIT_ASSERT_VALUES_EQUAL(received[i], i);
        }
    }

    Y_UNIT_TEST(TlsClusterShutdownReleasesReceiveCallbacks) {
        if (!TUringContext::IsAvailable()) {
            Cerr << "io_uring not available; skipping" << Endl;
            return;
        }
        std::weak_ptr<int> token;
        {
            auto cluster = MakeV2Cluster(0, nullptr, TDuration::Seconds(2), true);
            auto directSession = GrabDirectSession(*cluster, 1, 2);
            auto strongToken = std::make_shared<int>();
            token = strongToken;
            auto callback = MakeIntrusive<TLifetimeReceiveCallback>(strongToken);
            const TActorId localId(1, 0, 0xD1EC7A, 0);
            directSession->RegisterReceiveCallback(localId, callback);
            WaitFor(TDuration::Seconds(10), [&] {
                return SessionHtmlCounter(*cluster, 1, 2, "ReceiveCallbacks size") == 1;
            }, "direct receive callback registered");
            callback.Reset();
            strongToken.reset();
            directSession.reset();
        }
        UNIT_ASSERT(token.expired());
    }

    // A large payload must survive chunk splitting/reassembly across the v2 wire format.
    Y_UNIT_TEST(LargePayloadRoundTrip) {
        if (!TUringContext::IsAvailable()) {
            Cerr << "io_uring not available; skipping" << Endl;
            return;
        }
        TLoadTrace trace;
        auto cluster = MakeV2Cluster();
        TTraceOnFailure traceOnFailure(&trace, "LargePayloadRoundTrip");
        auto* collector = new TPayloadCollectorActor;
        const TActorId collectorId = cluster->RegisterActor(collector, 2);

        // well over the 16383-byte per-chunk limit to force multi-chunk splitting
        TString payload = TString::Uninitialized(200000);
        for (size_t i = 0; i < payload.size(); ++i) {
            payload[i] = static_cast<char>('a' + (i % 26));
        }

        const TActorId sender = cluster->RegisterActor(new TResponseCollectorActor(payload), 1);
        cluster->GetNode(1)->GetActorSystem()->Send(IEventHandle::Create(
            collectorId, sender, new TEvTest(1, payload), IEventHandle::FlagTrackDelivery, 1));

        WaitFor(TDuration::Seconds(20), [&] { return collector->GetCount() >= 1; },
            "large payload event received over v2");

        UNIT_ASSERT_VALUES_EQUAL(collector->GetLastPayload().size(), payload.size());
        UNIT_ASSERT_EQUAL(collector->GetLastPayload(), payload);
    }

    // Reproduces the interconnect load test pattern: bounded in-flight window, rope payloads on a
    // non-default channel, sustained bidirectional traffic. A stall here manifests as a timeout.
    Y_UNIT_TEST(LoadLikeRoundTripWithPayload) {
        if (!TUringContext::IsAvailable()) {
            Cerr << "io_uring not available; skipping" << Endl;
            return;
        }
        TLoadTrace trace;
        auto cluster = MakeV2Cluster();
        TTraceOnFailure traceOnFailure(&trace, "LoadLikeRoundTripWithPayload");
        const TActorId responder = cluster->RegisterActor(new TLoadEchoActor, 2);

        auto promise = NThreading::NewPromise<ui32>();
        auto future = promise.GetFuture();
        constexpr ui32 kTotal = 20000;
        cluster->RegisterActor(new TLoadDriverActor(responder, kTotal, /*inFlyMax=*/16, /*payloadSize=*/4096,
            /*channel=*/1, promise), 1);

        UNIT_ASSERT_C(future.Wait(TDuration::Seconds(60)), "load-like round trip stalled");
        UNIT_ASSERT_VALUES_EQUAL(future.GetValueSync(), kTotal);
        AssertV2InUse(*cluster, 1, 2);
    }

    // Sustained multi-channel load with mixed rope sizes and inline protobuf payloads; the echo actor
    // byte-validates every message so framing/serialization corruption fails the test (unlike ic_bench,
    // which only measures throughput).
    Y_UNIT_TEST(ValidatingLoadVariedPayloads) {
        if (!TUringContext::IsAvailable()) {
            Cerr << "io_uring not available; skipping" << Endl;
            return;
        }
        TLoadTrace trace;
        auto cluster = MakeV2Cluster();
        TTraceOnFailure traceOnFailure(&trace, "ValidatingLoadVariedPayloads");
        const TActorId responder = cluster->RegisterActor(new TLoadEchoActor, 2);

        constexpr ui32 kChannels = 6;
        constexpr ui32 kPerChannel = 5000;
        std::vector<NThreading::TFuture<ui32>> futures;
        for (ui16 ch = 0; ch < kChannels; ++ch) {
            auto promise = NThreading::NewPromise<ui32>();
            futures.push_back(promise.GetFuture());
            const ui32 payload = (ch % 3 == 0) ? 40 : (ch % 3 == 1 ? 4096 : 20000);
            const bool useInline = (ch % 2 == 0);
            cluster->RegisterActor(new TLoadDriverActor(responder, kPerChannel, /*inFlyMax=*/8, payload,
                /*channel=*/ch, promise, useInline), 1);
        }
        for (ui16 ch = 0; ch < kChannels; ++ch) {
            UNIT_ASSERT_C(futures[ch].Wait(TDuration::Seconds(90)), "validating load stalled");
            UNIT_ASSERT_VALUES_EQUAL(futures[ch].GetValueSync(), kPerChannel);
        }
        AssertV2InUse(*cluster, 1, 2);
    }

    // Several channels active at once (a small-inline "system" channel alongside large rope-payload
    // channels), mimicking real traffic where a distconf event shares the v2 session with the load. The
    // echo actor parses every event via Get(), so any framing/interleaving corruption throws.
    Y_UNIT_TEST(LoadLikeRoundTripMultiChannel) {
        if (!TUringContext::IsAvailable()) {
            Cerr << "io_uring not available; skipping" << Endl;
            return;
        }
        TLoadTrace trace;
        auto cluster = MakeV2Cluster();
        TTraceOnFailure traceOnFailure(&trace, "LoadLikeRoundTripMultiChannel");
        const TActorId responder = cluster->RegisterActor(new TLoadEchoActor, 2);

        constexpr ui32 kChannels = 6;
        constexpr ui32 kPerChannel = 5000;
        std::vector<NThreading::TFuture<ui32>> futures;
        for (ui16 ch = 0; ch < kChannels; ++ch) {
            auto promise = NThreading::NewPromise<ui32>();
            futures.push_back(promise.GetFuture());
            const ui32 payload = (ch % 3 == 0) ? 40 : (ch % 3 == 1 ? 4096 : 20000);
            cluster->RegisterActor(new TLoadDriverActor(responder, kPerChannel, /*inFlyMax=*/8, payload,
                /*channel=*/ch, promise), 1);
        }
        for (ui16 ch = 0; ch < kChannels; ++ch) {
            UNIT_ASSERT_C(futures[ch].Wait(TDuration::Seconds(90)), "multi-channel load stalled");
            UNIT_ASSERT_VALUES_EQUAL(futures[ch].GetValueSync(), kPerChannel);
        }
    }

    // Many connections forced into a single engine shard (one shared buffer ring / reaper), which is how
    // a real multi-node cluster looks but a 2-node test never does. Each node drives payload load to every
    // other node; corruption on any connection surfaces as a parse failure in Get().
    Y_UNIT_TEST(LoadLikeRoundTripSharedShardManyPeers) {
        if (!TUringContext::IsAvailable()) {
            Cerr << "io_uring not available; skipping" << Endl;
            return;
        }
        SetEnv("YDB_IC_V2_SHARDS", "1"); // force all connections onto one shard/buffer-ring/reaper
        Y_DEFER {
            UnsetEnv("YDB_IC_V2_SHARDS");
        };

        constexpr ui32 kNodes = 5;
        auto customizer = [](ui32, TInterconnectSettings& settings) {
            settings.V2.Enable = true;
            settings.V2.Threads = 4; // non-zero Threads is what starts the v2 engine
        };
        TLoadTrace trace;
        auto cluster = std::make_unique<TTestICCluster>(
            kNodes, TChannelsConfig(), nullptr, nullptr, TTestICCluster::EMPTY,
            TTestICCluster::TCheckerFactory{}, TDuration::Seconds(2), TNode::DefaultInflight(), customizer);
        TTraceOnFailure traceOnFailure(&trace, "LoadLikeRoundTripSharedShardManyPeers");

        // an echo responder on every node
        std::vector<TActorId> responders(kNodes + 1);
        for (ui32 n = 1; n <= kNodes; ++n) {
            responders[n] = cluster->RegisterActor(new TLoadEchoActor, n);
        }

        // every node drives payload load to every other node concurrently
        constexpr ui32 kPerPair = 500;
        std::vector<NThreading::TFuture<ui32>> futures;
        for (ui32 from = 1; from <= kNodes; ++from) {
            for (ui32 to = 1; to <= kNodes; ++to) {
                if (from == to) {
                    continue;
                }
                auto promise = NThreading::NewPromise<ui32>();
                futures.push_back(promise.GetFuture());
                const ui32 payload = ((from + to) % 2) ? 8192 : 100;
                cluster->RegisterActor(new TLoadDriverActor(responders[to], kPerPair, /*inFlyMax=*/8, payload,
                    /*channel=*/static_cast<ui16>(from % 4), promise), from);
            }
        }
        for (auto& f : futures) {
            UNIT_ASSERT_C(f.Wait(TDuration::Seconds(30)), "shared-shard multi-peer load stalled");
            UNIT_ASSERT_VALUES_EQUAL(f.GetValueSync(), kPerPair);
        }
    }

    // Same as above but over the ordinary-buffer fallback recv path (no buffer ring) -- exactly what a
    // kernel-5.15 dev cluster uses. Reproduces multi-connection + fallback + heavy load together.
    Y_UNIT_TEST(LoadLikeRoundTripSharedShardFallbackManyPeers) {
        if (!TUringContext::IsAvailable()) {
            Cerr << "io_uring not available; skipping" << Endl;
            return;
        }
        SetEnv("YDB_IC_V2_SHARDS", "1");
        SetEnv("YDB_IC_V2_DISABLE_BUF_RING", "1");
        Y_DEFER {
            UnsetEnv("YDB_IC_V2_SHARDS");
            UnsetEnv("YDB_IC_V2_DISABLE_BUF_RING");
        };

        constexpr ui32 kNodes = 5;
        auto customizer = [](ui32, TInterconnectSettings& settings) {
            settings.V2.Enable = true;
            settings.V2.Threads = 4; // non-zero Threads is what starts the v2 engine
        };
        TLoadTrace trace;
        auto cluster = std::make_unique<TTestICCluster>(
            kNodes, TChannelsConfig(), nullptr, nullptr, TTestICCluster::EMPTY,
            TTestICCluster::TCheckerFactory{}, TDuration::Seconds(2), TNode::DefaultInflight(), customizer);
        TTraceOnFailure traceOnFailure(&trace, "LoadLikeRoundTripSharedShardFallbackManyPeers");

        std::vector<TActorId> responders(kNodes + 1);
        for (ui32 n = 1; n <= kNodes; ++n) {
            responders[n] = cluster->RegisterActor(new TLoadEchoActor, n);
        }

        constexpr ui32 kPerPair = 500;
        std::vector<NThreading::TFuture<ui32>> futures;
        for (ui32 from = 1; from <= kNodes; ++from) {
            for (ui32 to = 1; to <= kNodes; ++to) {
                if (from == to) {
                    continue;
                }
                auto promise = NThreading::NewPromise<ui32>();
                futures.push_back(promise.GetFuture());
                const ui32 payload = ((from + to) % 2) ? 8192 : 100;
                cluster->RegisterActor(new TLoadDriverActor(responders[to], kPerPair, /*inFlyMax=*/8, payload,
                    /*channel=*/static_cast<ui16>(from % 4), promise), from);
            }
        }
        for (auto& f : futures) {
            UNIT_ASSERT_C(f.Wait(TDuration::Seconds(60)), "shared-shard fallback multi-peer load stalled");
            UNIT_ASSERT_VALUES_EQUAL(f.GetValueSync(), kPerPair);
        }
    }

    // Load-like pattern over the ordinary-buffer fallback path (kernels without buffer rings, e.g. 5.15),
    // which is what a real dev cluster is likely using.
    Y_UNIT_TEST(LoadLikeRoundTripFallback) {
        if (!TUringContext::IsAvailable()) {
            Cerr << "io_uring not available; skipping" << Endl;
            return;
        }
        SetEnv("YDB_IC_V2_DISABLE_BUF_RING", "1");
        Y_DEFER {
            UnsetEnv("YDB_IC_V2_DISABLE_BUF_RING");
        };
        TLoadTrace trace;
        auto cluster = MakeV2Cluster();
        TTraceOnFailure traceOnFailure(&trace, "LoadLikeRoundTripFallback");
        const TActorId responder = cluster->RegisterActor(new TLoadEchoActor, 2);

        auto promise = NThreading::NewPromise<ui32>();
        auto future = promise.GetFuture();
        constexpr ui32 kTotal = 20000;
        cluster->RegisterActor(new TLoadDriverActor(responder, kTotal, /*inFlyMax=*/16, /*payloadSize=*/4096,
            /*channel=*/1, promise), 1);

        UNIT_ASSERT_C(future.Wait(TDuration::Seconds(60)), "load-like round trip stalled on fallback path");
        UNIT_ASSERT_VALUES_EQUAL(future.GetValueSync(), kTotal);
    }

    // Same load-like pattern but with a tiny TCP socket buffer to force backpressure -- frequent partial
    // writes and short reads, which loopback with default buffers never triggers.
    Y_UNIT_TEST(LoadLikeRoundTripWithBackpressure) {
        if (!TUringContext::IsAvailable()) {
            Cerr << "io_uring not available; skipping" << Endl;
            return;
        }
        RunBackpressureRoundTrip(false, 20000, "LoadLikeRoundTripWithBackpressure");
    }

    Y_UNIT_TEST(TlsBackpressure) {
        if (!TUringContext::IsAvailable()) {
            Cerr << "io_uring not available; skipping" << Endl;
            return;
        }
        RunBackpressureRoundTrip(true, 2000, "TlsBackpressure");
    }

    // Force the ordinary-buffer fallback (kernels without the provided-buffer-ring API) and make sure
    // both the actor-system path and a large multi-recv payload still round-trip over v2.
    Y_UNIT_TEST(FallbackWithoutBufRing) {
        if (!TUringContext::IsAvailable()) {
            Cerr << "io_uring not available; skipping" << Endl;
            return;
        }
        SetEnv("YDB_IC_V2_DISABLE_BUF_RING", "1");
        Y_DEFER {
            UnsetEnv("YDB_IC_V2_DISABLE_BUF_RING");
        };

        TLoadTrace trace;
        auto cluster = MakeV2Cluster();
        TTraceOnFailure traceOnFailure(&trace, "FallbackWithoutBufRing");
        const TActorId echoId = cluster->RegisterActor(new TEchoActor, 2);

        auto* collector = new TResponseCollectorActor;
        const TActorId collectorId = cluster->RegisterActor(collector, 1);

        constexpr ui64 N = 16;
        for (ui64 i = 0; i < N; ++i) {
            cluster->GetNode(1)->GetActorSystem()->Send(IEventHandle::Create(
                echoId, collectorId, new TEvTest(i), IEventHandle::FlagTrackDelivery, i));
        }
        WaitFor(TDuration::Seconds(20), [&] { return collector->GetCount() >= N; },
            "actor-system replies received over v2 fallback path");

        auto received = collector->GetReceived();
        Sort(received);
        UNIT_ASSERT_VALUES_EQUAL(received.size(), N);
        for (ui64 i = 0; i < N; ++i) {
            UNIT_ASSERT_VALUES_EQUAL(received[i], i);
        }

        AssertV2InUse(*cluster, 1, 2);

        // payload well above the 64 KB fallback recv buffer, so reassembly must span several recvs
        auto* payloadCollector = new TPayloadCollectorActor;
        const TActorId pcId = cluster->RegisterActor(payloadCollector, 2);
        TString payload = TString::Uninitialized(300000);
        for (size_t i = 0; i < payload.size(); ++i) {
            payload[i] = static_cast<char>('a' + (i % 26));
        }
        const TActorId sender(1, 0, 0xBEEF, 0);
        cluster->GetNode(1)->GetActorSystem()->Send(IEventHandle::Create(pcId, sender, new TEvTest(1, payload)));

        WaitFor(TDuration::Seconds(20), [&] { return payloadCollector->GetCount() >= 1; },
            "large payload received over v2 fallback path");
        UNIT_ASSERT_VALUES_EQUAL(payloadCollector->GetLastPayload().size(), payload.size());
        UNIT_ASSERT_EQUAL(payloadCollector->GetLastPayload(), payload);
    }

    //
    // Teardown / disconnection coverage.
    //
    // These exercise the paths that run when a v2 session goes away: the engine must drain its in-flight
    // io_uring read/write before freeing the per-connection state (otherwise a completion dereferences
    // freed memory on the shard worker thread), the session actor must tear down cleanly, and a fresh
    // session must be establishable afterwards.
    //

    // A destroyed cluster (actor-system teardown) with idle-but-established v2 sessions in both directions
    // must shut down cleanly: engine reaper threads joined, sessions freed, no crash or hang.
    Y_UNIT_TEST(ActorSystemTeardownIdleSessions) {
        if (!TUringContext::IsAvailable()) {
            Cerr << "io_uring not available; skipping" << Endl;
            return;
        }
        TLoadTrace trace;
        auto cluster = MakeV2Cluster();
        TTraceOnFailure traceOnFailure(&trace, "ActorSystemTeardownIdleSessions");
        const TActorId echo1 = cluster->RegisterActor(new TEchoActor, 1);
        const TActorId echo2 = cluster->RegisterActor(new TEchoActor, 2);

        // Retry definite nondelivery if an initial handshake fails.
        auto* c1 = new TResponseCollectorActor;
        auto* c2 = new TResponseCollectorActor;
        const TActorId c1Id = cluster->RegisterActor(c1, 1);
        const TActorId c2Id = cluster->RegisterActor(c2, 2);
        cluster->GetNode(1)->GetActorSystem()->Send(IEventHandle::Create(echo2, c1Id, new TEvTest(0), IEventHandle::FlagTrackDelivery, 0));
        cluster->GetNode(2)->GetActorSystem()->Send(IEventHandle::Create(echo1, c2Id, new TEvTest(0), IEventHandle::FlagTrackDelivery, 0));
        WaitFor(TDuration::Seconds(20), [&] { return c1->GetCount() >= 1 && c2->GetCount() >= 1; },
            "v2 sessions established both ways");
        AssertV2InUse(*cluster, 1, 2);
        AssertV2InUse(*cluster, 2, 1);

        // teardown: the engine must be stopped (reaper threads joined) with the still-armed recv in flight
        cluster.reset();
    }

    // Destroying the cluster while a load is actively flowing means the engine is torn down with reads and
    // writes in flight and connections still registered. Must not crash or hang.
    Y_UNIT_TEST(ActorSystemTeardownUnderLoad) {
        if (!TUringContext::IsAvailable()) {
            Cerr << "io_uring not available; skipping" << Endl;
            return;
        }
        TLoadTrace trace;
        auto cluster = MakeV2Cluster();
        TTraceOnFailure traceOnFailure(&trace, "ActorSystemTeardownUnderLoad");
        const TActorId responder = cluster->RegisterActor(new TLoadEchoActor, 2);

        // a large, essentially unbounded load so it is guaranteed still running at teardown
        auto promise = NThreading::NewPromise<ui32>();
        cluster->RegisterActor(new TLoadDriverActor(responder, /*total=*/1'000'000, /*inFlyMax=*/32,
            /*payloadSize=*/4096, /*channel=*/1, promise), 1);

        // let traffic actually start flowing (session up, io_uring ops in flight)
        Sleep(TDuration::MilliSeconds(300));

        // teardown mid-flight
        cluster.reset();
    }

    // Stopping the peer node must make the local side observe a disconnect (EOF on the socket propagates
    // through the engine to the session, which notifies subscribers).
    Y_UNIT_TEST(PeerStopTriggersDisconnect) {
        if (!TUringContext::IsAvailable()) {
            Cerr << "io_uring not available; skipping" << Endl;
            return;
        }
        TLoadTrace trace;
        auto cluster = MakeV2Cluster();
        TTraceOnFailure traceOnFailure(&trace, "PeerStopTriggersDisconnect");
        const TActorId echoId = cluster->RegisterActor(new TEchoActor, 2);

        auto* monitor = new TConnectionMonitorActor(2);
        cluster->RegisterActor(monitor, 1);

        // trigger the connection and wait until it is up
        auto* collector = new TResponseCollectorActor;
        const TActorId collectorId = cluster->RegisterActor(collector, 1);
        cluster->GetNode(1)->GetActorSystem()->Send(IEventHandle::Create(
            echoId, collectorId, new TEvTest(0), IEventHandle::FlagTrackDelivery, 0));
        WaitFor(TDuration::Seconds(20), [&] { return collector->GetCount() >= 1 && monitor->Connects() >= 1; },
            "v2 session established and observed by monitor");

        const size_t disconnectsBeforeStop = monitor->Disconnects();
        cluster->StopNode(2);

        WaitFor(TDuration::Seconds(20), [&] { return monitor->Disconnects() > disconnectsBeforeStop; },
            "local side observes disconnect after peer stop");
    }

    // Forcibly terminating the session (TEvPoisonSession -> IInterconnectSession::Terminate, i.e. the
    // synchronous Unregister-while-recv-armed path) must not crash, and a brand new session must round-trip
    // afterwards.
    Y_UNIT_TEST(ForcedSessionTeardownAndReconnect) {
        if (!TUringContext::IsAvailable()) {
            Cerr << "io_uring not available; skipping" << Endl;
            return;
        }
        TLoadTrace trace;
        auto cluster = MakeV2Cluster();
        TTraceOnFailure traceOnFailure(&trace, "ForcedSessionTeardownAndReconnect");
        const TActorId responder = cluster->RegisterActor(new TLoadEchoActor, 2);

        auto runLoad = [&](ui32 total, TStringBuf what) {
            auto promise = NThreading::NewPromise<ui32>();
            auto future = promise.GetFuture();
            cluster->RegisterActor(new TLoadDriverActor(responder, total, /*inFlyMax=*/16, /*payloadSize=*/4096,
                /*channel=*/1, promise), 1);
            UNIT_ASSERT_C(future.Wait(TDuration::Seconds(60)), what);
            UNIT_ASSERT_VALUES_EQUAL(future.GetValueSync(), total);
        };

        // phase 1: a session is created and used
        runLoad(2000, "initial load stalled");
        AssertV2InUse(*cluster, 1, 2);

        // forcibly tear the session down
        cluster->GetNode(1)->Send(cluster->InterconnectProxy(2, 1), NActors::NewEvent<TEvInterconnect::TEvPoisonSession>());

        // phase 2: a fresh session must be established transparently and carry the load
        runLoad(2000, "load after forced teardown stalled -- reconnect broken");
        AssertV2InUse(*cluster, 1, 2);
    }

    // Shutting the peer socket (TEvClosePeerSocket -> the engine sees EOF -> session self-terminates) must
    // also recover with a new session.
    Y_UNIT_TEST(ClosePeerSocketAndReconnect) {
        if (!TUringContext::IsAvailable()) {
            Cerr << "io_uring not available; skipping" << Endl;
            return;
        }
        TLoadTrace trace;
        auto cluster = MakeV2Cluster();
        TTraceOnFailure traceOnFailure(&trace, "ClosePeerSocketAndReconnect");
        const TActorId responder = cluster->RegisterActor(new TLoadEchoActor, 2);

        auto* monitor = new TConnectionMonitorActor(2);
        cluster->RegisterActor(monitor, 1);

        auto runLoad = [&](ui32 total, TStringBuf what) {
            auto promise = NThreading::NewPromise<ui32>();
            auto future = promise.GetFuture();
            cluster->RegisterActor(new TLoadDriverActor(responder, total, /*inFlyMax=*/16, /*payloadSize=*/4096,
                /*channel=*/1, promise), 1);
            UNIT_ASSERT_C(future.Wait(TDuration::Seconds(60)), what);
            UNIT_ASSERT_VALUES_EQUAL(future.GetValueSync(), total);
        };

        runLoad(2000, "initial load stalled");
        WaitFor(TDuration::Seconds(20), [&] { return monitor->Connects() >= 1; }, "connection observed");

        // Initial connection attempts may already have produced disconnect notifications.
        const size_t disconnectsBeforeClose = monitor->Disconnects();
        cluster->GetNode(1)->Send(cluster->InterconnectProxy(2, 1), NActors::NewEvent<TEvInterconnect::TEvClosePeerSocket>());
        WaitFor(TDuration::Seconds(20), [&] { return monitor->Disconnects() > disconnectsBeforeClose; },
            "disconnect observed after ClosePeerSocket");

        runLoad(2000, "load after ClosePeerSocket stalled -- reconnect broken");
    }

    // Repeatedly forcing the session down while traffic is actively flowing is the strongest reproducer of
    // the "free the connection while a read/write is in flight" teardown bug. After the churn the connection
    // must still be fully usable.
    Y_UNIT_TEST(RepeatedDisconnectChurnUnderLoad) {
        if (!TUringContext::IsAvailable()) {
            Cerr << "io_uring not available; skipping" << Endl;
            return;
        }
        TLoadTrace trace;
        auto cluster = MakeV2Cluster();
        TTraceOnFailure traceOnFailure(&trace, "RepeatedDisconnectChurnUnderLoad");
        const TActorId echoId = cluster->RegisterActor(new TEchoActor, 2);
        auto* collector = new TResponseCollectorActor;
        const TActorId collectorId = cluster->RegisterActor(collector, 1);

        // churn: keep some best-effort traffic in flight and repeatedly tear the session down mid-transfer
        for (int round = 0; round < 15; ++round) {
            for (ui64 i = 0; i < 200; ++i) {
                cluster->GetNode(1)->GetActorSystem()->Send(
                    IEventHandle::Create(echoId, collectorId, new TEvTest(i)));
            }
            Sleep(TDuration::MilliSeconds(15));
            cluster->GetNode(1)->Send(cluster->InterconnectProxy(2, 1), NActors::NewEvent<TEvInterconnect::TEvPoisonSession>());
        }

        // recovery: after all the churn a clean load must complete fully over a freshly established session
        const TActorId responder = cluster->RegisterActor(new TLoadEchoActor, 2);
        auto promise = NThreading::NewPromise<ui32>();
        auto future = promise.GetFuture();
        constexpr ui32 kTotal = 3000;
        cluster->RegisterActor(new TLoadDriverActor(responder, kTotal, /*inFlyMax=*/16, /*payloadSize=*/4096,
            /*channel=*/1, promise), 1);
        UNIT_ASSERT_C(future.Wait(TDuration::Seconds(60)), "connection did not recover after disconnect churn");
        UNIT_ASSERT_VALUES_EQUAL(future.GetValueSync(), kTotal);
    }

    // A link that stops delivering anything while both sockets stay open (blackholed traffic) gives the
    // engine no error to react to: only the dead-peer watchdog can notice that the peer went silent. The
    // session must be torn down shortly after the timeout expires -- and not before -- and the connection
    // must come back once traffic flows again.
    Y_UNIT_TEST(DeadPeerTimeout) {
        if (!TUringContext::IsAvailable()) {
            Cerr << "io_uring not available; skipping" << Endl;
            return;
        }

        constexpr TDuration deadPeerTimeout = TDuration::Seconds(2);
        TTestICCluster::TTrafficInterrupterSettings tiSettings{
            .RejectingTrafficTimeout = TDuration::Zero(), // no random rejects; the test drives the blackhole
            .BandWidth = 0.0,
            .Disconnect = false,
        };
        TLoadTrace trace;
        auto cluster = MakeV2Cluster(/*tcpSocketBufferSize=*/0, &tiSettings, deadPeerTimeout);
        TTraceOnFailure traceOnFailure(&trace, "DeadPeerTimeout");

        const TActorId responder = cluster->RegisterActor(new TLoadEchoActor, 2);
        auto* monitor = new TConnectionMonitorActor(2);
        cluster->RegisterActor(monitor, 1);

        auto runLoad = [&](ui32 total, TStringBuf what) {
            auto promise = NThreading::NewPromise<ui32>();
            auto future = promise.GetFuture();
            cluster->RegisterActor(new TLoadDriverActor(responder, total, /*inFlyMax=*/16, /*payloadSize=*/4096,
                /*channel=*/1, promise), 1);
            UNIT_ASSERT_C(future.Wait(TDuration::Seconds(60)), what);
            UNIT_ASSERT_VALUES_EQUAL(future.GetValueSync(), total);
        };

        runLoad(500, "initial load stalled");
        AssertV2InUse(*cluster, 1, 2);
        WaitFor(TDuration::Seconds(20), [&] { return monitor->Connects() >= 1; }, "connection observed");

        // Connecting may take a couple of attempts (handshake races at startup), so count from where we are
        // rather than from zero.
        const size_t disconnectsBefore = monitor->Disconnects();

        // From now on nothing gets through in either direction, but the sockets remain open.
        cluster->StartBlackhole(1);
        cluster->StartBlackhole(2);
        const TInstant blackholeStart = TInstant::Now();

        WaitFor(deadPeerTimeout + TDuration::Seconds(20),
            [&] { return monitor->Disconnects() > disconnectsBefore; },
            "dead peer detected while traffic is blackholed");

        // Pings keep the stream alive right up to the blackhole, so a disconnect noticeably earlier than the
        // timeout would mean something other than the dead-peer watchdog tore the session down.
        const TDuration elapsed = TInstant::Now() - blackholeStart;
        UNIT_ASSERT_C(elapsed >= deadPeerTimeout / 2, TStringBuilder()
            << "session died after " << elapsed << ", too early for a dead-peer timeout of " << deadPeerTimeout);

        cluster->StopBlackhole(1);
        cluster->StopBlackhole(2);

        runLoad(500, "load after dead peer stalled -- reconnect broken");
        AssertV2InUse(*cluster, 1, 2);
    }

    Y_UNIT_TEST(ReadBufferShrinksAfterBulkTraffic) {
        if (!TUringContext::IsAvailable()) {
            Cerr << "io_uring not available; skipping" << Endl;
            return;
        }
        auto customizer = [](ui32, TInterconnectSettings& settings) {
            settings.V2.Enable = true;
            settings.V2.Threads = 4; // non-zero Threads is what starts the v2 engine
            settings.V2.ChecksumEvents = true;
            settings.EnableExternalDataChannel = false;
            settings.V2.EnableProvidedBuffers = false;
            settings.V2.MaxReadBufferSize = 64 * 1024;
        };
        TLoadTrace trace;
        TTestICCluster cluster(2, TChannelsConfig(), nullptr, nullptr, TTestICCluster::EMPTY,
            {}, TDuration::Seconds(10), TNode::DefaultInflight(), customizer);
        TTraceOnFailure traceOnFailure(&trace, "ReadBufferShrinksAfterBulkTraffic");
        UNIT_ASSERT(GrabDirectSession(cluster, 1, 2));
        auto* collector = new TPayloadCollectorActor;
        const TActorId recipient = cluster.RegisterActor(collector, 2);
        const TActorId sender(1, 0, 0xBEEF, 0);
        const TString payload = MakeLoadPayload(1, 1024 * 1024);
        cluster.GetNode(1)->GetActorSystem()->Send(
            IEventHandle::Create(recipient, sender, new TEvTest(0, payload)));
        WaitFor(TDuration::Seconds(10), [&] { return collector->GetCount() == 1; }, "bulk event received");
        UNIT_ASSERT_VALUES_EQUAL(collector->GetLastPayload(), payload);
        UNIT_ASSERT_GT(SessionHtmlCounter(cluster, 2, 1, "ReadBufferSize"), 4096);

        // Wait for each event to arrive before sending the next one so these are
        // separate short reads, irrespective of TCP's packet coalescing.
        for (size_t i = 1; i <= 32; ++i) {
            cluster.GetNode(1)->GetActorSystem()->Send(
                IEventHandle::Create(recipient, sender, new TEvTest(i, "small")));
            WaitFor(TDuration::Seconds(10), [&] { return collector->GetCount() == i + 1; },
                "small event received");
        }
        UNIT_ASSERT_VALUES_EQUAL(SessionHtmlCounter(cluster, 2, 1, "ReadBufferSize"), 4096);
        UNIT_ASSERT_LE(SessionHtmlCounter(cluster, 2, 1, "ReadBuffer size"), 4096);
        UNIT_ASSERT_VALUES_EQUAL(collector->GetLastPayload(), "small");
    }

    Y_UNIT_TEST(XdcPayloadRoundTrip) {
        if (!TUringContext::IsAvailable()) {
            Cerr << "io_uring not available; skipping" << Endl;
            return;
        }
        RunXdcPayloadRoundTrip(false, "XdcPayloadRoundTrip");
    }

    Y_UNIT_TEST(TlsXdcPayloadRoundTrip) {
        if (!TUringContext::IsAvailable()) {
            Cerr << "io_uring not available; skipping" << Endl;
            return;
        }
        RunXdcPayloadRoundTrip(true, "TlsXdcPayloadRoundTrip");
    }

    Y_UNIT_TEST(XdcDisabledStaysOnMain) {
        if (!TUringContext::IsAvailable()) {
            Cerr << "io_uring not available; skipping" << Endl;
            return;
        }
        auto customizer = [](ui32, TInterconnectSettings& settings) {
            settings.V2.Enable = true;
            settings.V2.Threads = 4; // non-zero Threads is what starts the v2 engine
            settings.V2.ChecksumEvents = true;
            settings.EnableExternalDataChannel = false;
        };
        TLoadTrace trace;
        auto cluster = std::make_unique<TTestICCluster>(
            /*numNodes=*/2, TChannelsConfig(), nullptr, /*loggerSettings=*/nullptr,
            TTestICCluster::EMPTY, /*checkerFactory=*/TTestICCluster::TCheckerFactory{},
            TDuration::Seconds(2), /*inflight=*/TNode::DefaultInflight(), customizer);
        TTraceOnFailure traceOnFailure(&trace, "XdcDisabledStaysOnMain");

        UNIT_ASSERT(GrabDirectSession(*cluster, 1, 2));
        auto* collector = new TPayloadCollectorActor;
        const TActorId collectorId = cluster->RegisterActor(collector, 2);

        TString payload = MakeLoadPayload(1, 200000);
        auto ev = MakeHolder<TEvTest>(1);
        ev->AddPayload(TRope(payload));
        const TActorId sender(1, 0, 0xBEEF, 0);
        cluster->GetNode(1)->GetActorSystem()->Send(IEventHandle::Create(collectorId, sender, ev.Release()));

        WaitFor(TDuration::Seconds(20), [&] { return collector->GetCount() >= 1; },
            "payload event received over v2 without XDC");
        UNIT_ASSERT_VALUES_EQUAL(collector->GetLastRopePayload(), payload);

        WaitFor(TDuration::Seconds(10), [&] {
            try {
                return SessionHtmlCounter(*cluster, 1, 2, "BytesSent") > 0;
            } catch (const TPatternNotFound&) {
                return false;
            }
        }, "main-channel bytes observed");
        UNIT_ASSERT_VALUES_EQUAL(SessionHtmlCounter(*cluster, 1, 2, "Params.UseExternalDataChannel"), 0);
        UNIT_ASSERT_VALUES_EQUAL(SessionHtmlCounter(*cluster, 1, 2, "BytesSentXdc"), 0);
        UNIT_ASSERT_VALUES_EQUAL(SessionHtmlCounter(*cluster, 2, 1, "BytesReceivedXdc"), 0);
    }

    Y_UNIT_TEST(TlsAuthOnlyUsesV1) {
        if (!TUringContext::IsAvailable()) {
            Cerr << "io_uring not available; skipping" << Endl;
            return;
        }
        auto customizer = [](ui32, TInterconnectSettings& settings) {
            settings.V2.Enable = true;
            settings.V2.Threads = 4;
            settings.TlsAuthOnly = true;
        };
        TLoadTrace trace;
        TTestICCluster cluster(2, TChannelsConfig(), nullptr, nullptr,
            TTestICCluster::Flags(TTestICCluster::USE_TLS | TTestICCluster::DISABLE_RDMA), {},
            TDuration::Seconds(2), TNode::DefaultInflight(), customizer);
        TTraceOnFailure traceOnFailure(&trace, "TlsAuthOnlyUsesV1");
        const TActorId echoId = cluster.RegisterActor(new TEchoActor, 2);
        auto* collector = new TResponseCollectorActor;
        const TActorId collectorId = cluster.RegisterActor(collector, 1);
        cluster.GetNode(1)->GetActorSystem()->Send(IEventHandle::Create(
            echoId, collectorId, new TEvTest(1), IEventHandle::FlagTrackDelivery, 1));
        WaitFor(TDuration::Seconds(20), [&] { return collector->GetCount() >= 1; },
            "auth-only echo received over v1");
        AssertSessionVersion(cluster, 1, 2, /*expectV2=*/false);
        AssertSessionVersion(cluster, 2, 1, /*expectV2=*/false);
    }

    // Settings.V2.Enable is the one v2 setting applied online: a cluster config update flips it on the
    // live TInterconnectProxyCommon (see TInterconnectConfigurator in ydb/core/cms/console). The engine
    // is started from Settings.V2.Threads at node startup regardless of it, so toggling Enable must
    // change what the next handshake negotiates -- in both directions -- and must leave the session that
    // is already established alone.
    Y_UNIT_TEST(EnableFlagAppliesToNewHandshakesOnly) {
        if (!TUringContext::IsAvailable()) {
            Cerr << "io_uring not available; skipping" << Endl;
            return;
        }

        auto customizer = [](ui32, TInterconnectSettings& settings) {
            settings.V2.Threads = 4;    // the engine runs from the start...
            settings.V2.Enable = false; // ...but v2 is not negotiated yet
        };
        TTestICCluster cluster(/*numNodes=*/2, TChannelsConfig(), nullptr, /*loggerSettings=*/nullptr,
            TTestICCluster::EMPTY, /*checkerFactory=*/TTestICCluster::TCheckerFactory{},
            TDuration::Seconds(10), /*inflight=*/TNode::DefaultInflight(), customizer);

        const TActorId echoId = cluster.RegisterActor(new TEchoActor, 2);

        // Round-trips one event 1 -> 2 -> 1, which both establishes the session and proves it works.
        auto roundTrip = [&](ui64 seqNo) {
            auto* collector = new TResponseCollectorActor;
            const TActorId collectorId = cluster.RegisterActor(collector, 1);
            cluster.GetNode(1)->GetActorSystem()->Send(IEventHandle::Create(
                echoId, collectorId, new TEvTest(seqNo), IEventHandle::FlagTrackDelivery, seqNo));
            WaitFor(TDuration::Seconds(20), [&] { return collector->GetCount() >= 1; },
                TStringBuilder() << "echo reply " << seqNo << " received");
        };

        // What TInterconnectConfigurator does when the cluster config changes.
        auto setEnable = [&](bool enable) {
            for (ui32 nodeId : {1, 2}) {
                cluster.GetNode(nodeId)->MutableInterconnectSettings().V2.Enable = enable;
            }
        };

        // Drop the session so the peers have to handshake again, then wait until traffic flows.
        auto reconnect = [&](ui64 seqNo) {
            cluster.GetNode(1)->Send(cluster.InterconnectProxy(2, 1), NActors::NewEvent<TEvInterconnect::TEvPoisonSession>());
            roundTrip(seqNo);
        };

        roundTrip(0);
        AssertSessionVersion(cluster, 1, 2, /*expectV2=*/false);

        // Enabling v2 must not disturb the session that is already up.
        setEnable(true);
        roundTrip(1);
        AssertSessionVersion(cluster, 1, 2, /*expectV2=*/false);
        AssertSessionVersion(cluster, 2, 1, /*expectV2=*/false);

        // ...but the next handshake must negotiate v2, on both sides.
        reconnect(2);
        AssertSessionVersion(cluster, 1, 2, /*expectV2=*/true);
        AssertSessionVersion(cluster, 2, 1, /*expectV2=*/true);

        // And turning it back off must put the next handshake back on v1.
        setEnable(false);
        reconnect(3);
        AssertSessionVersion(cluster, 1, 2, /*expectV2=*/false);
        AssertSessionVersion(cluster, 2, 1, /*expectV2=*/false);
    }
}
