#include "interconnect_uring_engine.h"

#include "uring_context.h" // for TUringContext::IsAvailable() / SqThreadIdleMs

#include "v2_compression.h"
#include "v2_event_serializer.h"
#include "v2_probes.h"

#include "v2_io_buffers.h"
#include "v2_serialize_window.h"
#include "interconnect_common.h"
#include "interconnect_direct_session.h"
#include "interconnect_uring_event_queue.h"

#include <ydb/library/actors/protos/interconnect.pb.h>

// Must be included AFTER YDB headers because linux/uapi headers pulled by
// liburing may define macros that clash with project headers.
#include <ydb/library/uring/liburing_linux.h>

#include <library/cpp/monlib/service/pages/templates.h>

#include <util/datetime/cputimer.h>
#include <util/system/env.h>
#include <util/system/hp_timer.h>

#include <sys/socket.h>
#include <sys/uio.h>
#include <sys/timerfd.h>
#include <poll.h>
#include <sys/eventfd.h>

#include <cerrno>
#include <deque>
#include <memory>
#include <thread>
#include <unordered_map>
#include <vector>

namespace NActors {
    LWTRACE_USING(INTERCONNECT_V2_PROVIDER);

    namespace {
        constexpr ui32 RingQueueDepth = 4096;
        constexpr unsigned CqeBatchSize = 64;
        constexpr size_t MaxSpansPerWrite = 64;
        // SSL_MODE_ENABLE_PARTIAL_WRITE completes after one plaintext record.
        constexpr size_t MaxTlsPlaintextRecordSize = 16 * 1024;

        // Bytes per XDC readv into the already-allocated section destinations.
        constexpr size_t MaxXdcReadBytes = 1 << 20;
        constexpr TDuration RebalancePeriod = TDuration::MilliSeconds(500); // how often MaybeOffload runs
        constexpr ui32 OffloadBusyThreshold = 700000; // ppm
        constexpr ui32 StealBusyThreshold = 300000; // ppm
        constexpr int ProvidedBufGroupId = 0;
        // Linux 5.4 io_uring implements READV/WRITEV, not READ/WRITE, and rejects
        // offset -1 on sockets, eventfd and timerfd. Offset 0 is accepted on later
        // kernels too for these non-seekable descriptors.
        constexpr ui64 NonSeekableOffset = 0;

        void PrepNonSeekableRead(io_uring_sqe* sqe, int fd, void* buf, unsigned len, iovec* iov)
        {
            iov->iov_base = buf;
            iov->iov_len = len;
            io_uring_prep_readv(sqe, fd, iov, 1, NonSeekableOffset);
        }

        // The shard timer is the only timing source for pings and dead-peer detection, so its period caps
        // how late either of them can be. Keep it at or below this bound to limit the jitter.
        constexpr TDuration MaxTickPeriod = TDuration::Seconds(1);
        constexpr TDuration MinTickPeriod = TDuration::MilliSeconds(100);
        // Number of ping opportunities that must fit into the dead-peer window, so that a single lost or
        // late ping cannot bring a healthy link down.
        constexpr ui32 PingsPerDeadPeerTimeout = 4;

        ui32 NextPowerOfTwo(ui32 n) {
            if (n <= 1) {
                return 1;
            }
            --n;
            n |= n >> 1;
            n |= n >> 2;
            n |= n >> 4;
            n |= n >> 8;
            n |= n >> 16;
            return n + 1;
        }

        ui32 ClampIoSize(ui32 minSize, ui32 maxSize, ui32 tcpSocketBufferSize) {
            return tcpSocketBufferSize
                ? Max(minSize, Min(maxSize, tcpSocketBufferSize))
                : maxSize;
        }

        TDuration CalculateDeadPeerTimeout(const TInterconnectSettings& settings) {
            return settings.DeadPeer ? settings.DeadPeer : DEFAULT_DEADPEER_TIMEOUT;
        }

        TDuration CalculatePingPeriod(const TInterconnectSettings& settings, TDuration deadPeerTimeout) {
            TDuration period = deadPeerTimeout / PingsPerDeadPeerTimeout;
            if (settings.PingPeriod) {
                period = Min(period, settings.PingPeriod);
            }
            return Max(period, MinTickPeriod);
        }

        TDuration CalculateTickPeriod(TDuration pingPeriod) {
            return Max(Min(pingPeriod, MaxTickPeriod), MinTickPeriod);
        }

        TV2CompressionSenderSettings MakeCompressionSenderSettings(const TInterconnectSettings::TV2& v2) {
            return {
                .Level = v2.CompressionLevel,
                .MinSavingsPerMille = v2.CompressionMinSavingsPerMille,
            };
        }
    }

    struct TEvUringMonRequest : TEventLocal<TEvUringMonRequest, static_cast<ui32>(ENetwork::EvUringMonRequest)> {
        NMon::TEvHttpInfoRes::TPtr Ev;

        TEvUringMonRequest(NMon::TEvHttpInfoRes::TPtr ev)
            : Ev(std::move(ev))
        {}
    };

    class TUringEngine final : public IUringEngine {
        IUringEngineClientPtr Client;
        std::atomic_bool Stopping{false};

        // Shared interconnect parameters this engine was created with. Common owns the engine as well, so
        // the reference cycle is broken in Stop(); everything the data plane needs from Settings is derived
        // into the const members below at construction time and Common is not dereferenced afterwards.
        TIntrusivePtr<TInterconnectProxyCommon> Common;

        const bool ChecksumEvents;

        // Liveness timing. TickPeriod is the shard timer period and thus the granularity (and worst-case
        // lateness) of both ping issuance and the dead-peer verdict.
        const TDuration DeadPeerTimeout;
        const TDuration PingPeriod;
        const TDuration TickPeriod;
        const ui64 DeadPeerTimeoutCycles;
        const ui64 PingPeriodCycles;

        // Local sender choices for compressed sessions (the mode itself is negotiated per session).
        const TV2CompressionSenderSettings CompressionSettings;

        // Tag of the per-shard list of compressed sessions that have unstaged data while a write is outstanding.
        struct TCompressionListTag {};

        // Low 4 bits of the session pointer are used as an io_uring user_data op tag. Heap allocation
        // of this type is already 64-byte aligned (atomic/iovec members), which is more than enough.
        struct TSession
            : TEventDeserializer::IEventProcessor
            , TIntrusiveListItem<TSession>
            , TIntrusiveListItem<TSession, TCompressionListTag>
        {
            using TCompressionListItem = TIntrusiveListItem<TSession, TCompressionListTag>;

            std::atomic_uint32_t OwnerShard;
            const TIntrusivePtr<NInterconnect::TStreamSocket> Socket;
            const TIntrusivePtr<NInterconnect::TStreamSocket> XdcSocket;
            NInterconnect::TSecureSocket* const SecureSocket;
            NInterconnect::TSecureSocket* const XdcSecureSocket;
            const TActorId SessionId;
            const std::function<void(TDisconnectReason)> OnDisconnectCallback;
            IUringEngineClient& Client;
            TEventSerializer Serializer;
            TEventDeserializer Deserializer;
            TRcBuf ReadBuffer;
            iovec ReadIov{};
            TReadTarget ReadTarget;
            bool Terminated = false;
            bool ReadPending = false;
            bool WritePending = false;
            bool XdcReadPending = false;
            bool XdcWritePending = false;
            bool UnregisterRequested = false;
            const bool SendPings;
            TRcBuf WriteBuffer;
            TRcBuf XdcWriteBuffer;
            TScratchTarget MainScratch;
            TScratchTarget XdcScratch;
            std::vector<TContiguousSpan> OutgoingSpans;
            std::vector<TContiguousSpan> XdcOutgoingSpans;
            iovec Iov[MaxSpansPerWrite];
            iovec XdcIov[MaxSpansPerWrite];
            iovec XdcReadIov[MaxSpansPerWrite];
            size_t IovLen = 0;
            size_t XdcIovLen = 0;
            size_t UnsentBytes = 0;
            size_t XdcUnsentBytes = 0;
            size_t BytesToWriteLastTime = 0;
            size_t XdcBytesToWriteLastTime = 0;
            int ReadPendingRingIdx = -1;
            int XdcReadPendingRingIdx = -1;
            ui32 PreferredRingIdx = 0;
            // Index into the preferred ring's fixed-file table, or -1 when using the raw socket fd.
            int FixedFileIndex = -1;
            int XdcFixedFileIndex = -1;
            std::atomic_uint64_t IncomingSeqNo{1};
            ui64 ExpectedSeqNo = 1;

            // Set only for sessions that negotiated compression; plain sessions keep the original write path.
            // Its wire queues sit between the unstaged logical spans above and the socket.
            std::unique_ptr<TV2CompressedOutput> Compressor;

            ui32 MigrateTargetShard = 0;

            const std::shared_ptr<std::atomic<int64_t>> ClockSkew;
            const std::shared_ptr<std::atomic<uint64_t>> PingRTT;

            THashMap<TActorId, TIntrusivePtr<IReceiveCallback>> ReceiveCallbacks;

            std::vector<TIncomingEventQueue::TRecord> PendingRecordsHeap;

            TSerializeWindow SerializeWindow;

            ui64 BytesSent = 0;
            ui64 BytesSentXdc = 0;

            ui64 ReceiveCycles = 0;
            ui64 EventsReceivedCallback = 0;
            ui64 EventsReceivedActorSystem = 0;

            std::atomic_uint64_t TotalOutputQueueSize{0};

            TSession(ui32 shardIdx, TIntrusivePtr<NInterconnect::TStreamSocket> socket,
                    TActorId sessionId, bool checksumming, TScopeId peerScopeId,
                    std::function<void(TDisconnectReason)> onDisconnectCallback, IUringEngineClient& client,
                    bool sendPings, std::shared_ptr<std::atomic<int64_t>> clockSkew,
                    std::shared_ptr<std::atomic<uint64_t>> pingRTT,
                    TIntrusivePtr<NInterconnect::TStreamSocket> xdcSocket, bool useCompression)
                : OwnerShard(shardIdx)
                , Socket(std::move(socket))
                , XdcSocket(std::move(xdcSocket))
                , SecureSocket(dynamic_cast<NInterconnect::TSecureSocket*>(Socket.Get()))
                , XdcSecureSocket(dynamic_cast<NInterconnect::TSecureSocket*>(XdcSocket.Get()))
                , SessionId(sessionId)
                , OnDisconnectCallback(std::move(onDisconnectCallback))
                , Client(client)
                , Serializer(checksumming, /*useExternalDataChannel=*/ bool(XdcSocket),
                    /*trackXdcSendCredit=*/ !useCompression)
                , Deserializer(peerScopeId)
                , SendPings(sendPings)
                , MigrateTargetShard(shardIdx)
                , ClockSkew(std::move(clockSkew))
                , PingRTT(std::move(pingRTT))
            {}

            void Disconnect(TDisconnectReason reason) {
                OnDisconnectCallback(reason);
                Terminated = true;
                UnlinkFromCompression();
            }

            bool IsLinkedForCompression() const {
                return !static_cast<const TCompressionListItem&>(*this).Empty();
            }

            void UnlinkFromCompression() {
                static_cast<TCompressionListItem&>(*this).Unlink();
            }

            template <typename TFn>
            bool TryProtocol(TFn&& fn) {
                try {
                    fn();
                    return true;
                } catch (const TExEventFormatError&) {
                    if (!Terminated) {
                        Disconnect(TDisconnectReason::FormatError());
                    }
                    return false;
                } catch (const TExEventTooLarge&) {
                    if (!Terminated) {
                        Disconnect(TDisconnectReason::EventTooLarge());
                    }
                    return false;
                }
            }

            void PushIncoming(TRcBuf buffer, TV2Codec *codec) {
                TryProtocol([&] {
                    Deserializer.Push(std::move(buffer), this, SessionId, codec);
                });
            }

            ////////////////////////////////////////////////////////////////////////////////////////////////////////////
            // deserialization/receiving

            TMutableContiguousSpan GetReadSpan() {
                if (ReadBuffer.size() < ReadTarget.GetMinSize()) {
                    ReadBuffer = TRcBuf::Uninitialized(ReadTarget.GetSize());
                    NSan::Poison(ReadBuffer.data(), ReadBuffer.size());
                }
                return ReadBuffer.UnsafeGetContiguousSpanMut();
            }

            void ApplyBytesRead(size_t num, TV2Codec *codec) {
                const size_t size = ReadBuffer.size();
                Y_DEBUG_ABORT_UNLESS(num <= size);
                NSan::Unpoison(ReadBuffer.data(), num);
                if (num == size) {
                    PushIncoming(std::move(ReadBuffer), codec);
                    ReadBuffer = {};
                } else {
                    PushIncoming(TRcBuf(TRcBuf::Piece, ReadBuffer.data(), num, ReadBuffer), codec);
                    const size_t remain = size - num;
                    ReadBuffer.TrimFront(remain - remain % 64); // keep the tail cache-line aligned
                }
                if (ReadTarget.OnCompletion(num, size)) {
                    ReadBuffer = {};
                }
            }

            // Copy-out path for shared-pool completions: pool memory cannot be moved into the deserializer.
            void ApplyBytesReadCopy(const char *data, size_t num, size_t poolBufSize, TV2Codec *codec) {
                NSan::Unpoison(data, num);
                PushIncoming(TRcBuf::Copy({data, num}), codec);

                Y_DEBUG_ABORT_UNLESS(num <= poolBufSize);
                ReadTarget.OnPoolCompletion(num, poolBufSize);
            }

            void PushEvent(std::unique_ptr<IEventHandle> ev) override {
                ReceiveCycles -= GetCycleCountFast();
                if (const auto it = ReceiveCallbacks.find(ev->Recipient); it != ReceiveCallbacks.end()) {
                    it->second->Receive(ev.release());
                    ++EventsReceivedCallback;
                } else {
                    Client.Send(std::move(ev));
                    ++EventsReceivedActorSystem;
                }
                ReceiveCycles += GetCycleCountFast();
            }

            ////////////////////////////////////////////////////////////////////////////////////////////////////////////
            // serialization/sending

            // The produced spans stay alive through the serializer's refcount items, which hold the
            // trimmed tail of every slab they copied into. Releasing our own reference therefore only
            // gives up the reuse -- and gives the slab back once it outgrows its target.
            void DropOversizedScratch() {
                if (WriteBuffer.size() > MainScratch.GetSize()) {
                    WriteBuffer = {};
                }
                if (XdcWriteBuffer.size() > XdcScratch.GetSize()) {
                    XdcWriteBuffer = {};
                }
            }

            size_t MainWireRoom() const {
                return SerializeWindow.RemainingMain(Compressor->GetPendingMainWireBytes(
                    Serializer.GetCumulativeProducedMain()));
            }

            size_t MainWindowUsage() const {
                return Compressor ? Compressor->GetMainWindowUsage(Serializer.GetCumulativeProducedMain()) : UnsentBytes;
            }

            bool CanSerialize() const {
                return Serializer.IsTrafficPending() &&
                    (SerializeWindow.RemainingMain(MainWindowUsage()) || Serializer.HasOutOfBandTraffic());
            }

            void Serialize(size_t minWriteBufferSize, size_t maxWriteBufferSize, size_t mainLimit, size_t xdcLimit) {
                Serializer.ResetCounters();
                MainScratch.SetMaxSize(Min(maxWriteBufferSize, SerializeWindow.GetMainSize()));
                XdcScratch.SetMaxSize(Min(maxWriteBufferSize, SerializeWindow.GetXdcSize()));
                // A produce cut short by the window says nothing about how much scratch the stream
                // needs, so only a call that was free to copy a whole target may shrink it. A short
                // leftover tail is not such a limit: the loop below allocates again when it runs out.
                size_t mainBudget = Min(SerializeWindow.RemainingMain(MainWindowUsage()), mainLimit);
                size_t xdcBudget = Min(SerializeWindow.RemainingXdc(XdcUnsentBytes), xdcLimit);
                const bool mainUnthrottled = mainBudget >= MainScratch.GetSize();
                const bool xdcUnthrottled = xdcBudget >= XdcScratch.GetSize();
                DropOversizedScratch();

                size_t mainCopied = 0;
                size_t xdcCopied = 0;
                size_t totalProduced = 0;

                for (;;) {
                    if (OutgoingSpans.size() >= MaxSpansPerWrite) {
                        break;
                    }
                    if (XdcSocket && XdcOutgoingSpans.size() >= MaxSpansPerWrite) {
                        break;
                    }
                    if (!mainBudget && !Serializer.HasOutOfBandTraffic()) {
                        break;
                    }
                    if (WriteBuffer.size() < minWriteBufferSize) {
                        WriteBuffer = TRcBuf::Uninitialized(MainScratch.AllocSize(mainBudget));
                    }
                    if (xdcBudget && XdcWriteBuffer.size() < minWriteBufferSize) {
                        XdcWriteBuffer = TRcBuf::Uninitialized(XdcScratch.AllocSize(xdcBudget));
                    }
                    const size_t mainScratchBefore = WriteBuffer.size();
                    const size_t xdcScratchBefore = XdcWriteBuffer.size();
                    const ui64 mainBefore = Serializer.GetCumulativeProducedMain();
                    const ui64 xdcBefore = Serializer.GetCumulativeProducedXdc();
                    size_t numBytesProduced = 0;
                    if (!TryProtocol([&] {
                            numBytesProduced = Serializer.ProduceOutputStream(WriteBuffer, &OutgoingSpans,
                                XdcSocket ? &XdcWriteBuffer : nullptr, XdcSocket ? &XdcOutgoingSpans : nullptr,
                                mainBudget, xdcBudget);
                        })) {
                        return;
                    }

                    if (!numBytesProduced) {
                        break;
                    }
                    totalProduced += numBytesProduced;
                    if (mainScratchBefore > WriteBuffer.size()) {
                        mainCopied += mainScratchBefore - WriteBuffer.size();
                    }
                    if (xdcScratchBefore > XdcWriteBuffer.size()) {
                        xdcCopied += xdcScratchBefore - XdcWriteBuffer.size();
                    }
                    const size_t mainProduced = Serializer.GetCumulativeProducedMain() - mainBefore;
                    const size_t xdcProduced = Serializer.GetCumulativeProducedXdc() - xdcBefore;
                    UnsentBytes += mainProduced;
                    XdcUnsentBytes += xdcProduced;
                    if (mainProduced > mainBudget) {
                        break; // one out-of-band system chunk used the rest of this pass
                    }
                    mainBudget -= mainProduced;
                    xdcBudget -= xdcProduced;
                }

                // A call that produced nothing at all (the span vectors are full, or the stream is
                // blocked mid-event) carries no demand signal, so it must not move the targets.
                LWPROBE(IO, reinterpret_cast<ui64>(this), "serialize", false, totalProduced, UnsentBytes);
                if (totalProduced) {
                    MainScratch.OnProduce(mainCopied, mainUnthrottled);
                    XdcScratch.OnProduce(xdcCopied, xdcUnthrottled);
                    DropOversizedScratch();
                }
            }

            static bool PrepareIovecFromSpans(const std::vector<TContiguousSpan>& spans, iovec *iov, size_t *iovLen,
                    size_t *bytesToWrite, size_t maxSpans, size_t maxBytes = Max<size_t>()) {
                *iovLen = 0;
                *bytesToWrite = 0;
                for (const TContiguousSpan& span : spans) {
                    if (*iovLen >= maxSpans || *bytesToWrite >= maxBytes) {
                        break;
                    }
                    const size_t size = Min(span.size(), maxBytes - *bytesToWrite);
                    if (!size) {
                        break;
                    }
                    NSan::CheckMemIsInitialized(span.data(), size);
                    iov[(*iovLen)++] = {
                        .iov_base = const_cast<char*>(span.data()),
                        .iov_len = size,
                    };
                    *bytesToWrite += size;
                }
                return *iovLen != 0;
            }

            bool PrepareIovec() {
                const auto& spans = Compressor ? Compressor->GetMainWireSpans() : OutgoingSpans;
                size_t maxBytes = Max<size_t>();
                if (SecureSocket) {
                    maxBytes = MaxTlsPlaintextRecordSize;
                    if (const size_t expected = SecureSocket->ExpectedWriteLength()) {
                        maxBytes = Min(maxBytes, expected);
                    }
                }
                if (!PrepareIovecFromSpans(spans, Iov, &IovLen, &BytesToWriteLastTime,
                        SecureSocket ? 1 : MaxSpansPerWrite, maxBytes)) {
                    return false;
                }
                const ui64 mainEnd = BytesSent + BytesToWriteLastTime;
                if (Compressor) {
                    Compressor->IssueMainBytes(mainEnd);
                } else {
                    Serializer.IssueMainBytes(mainEnd);
                }
                return true;
            }

            bool PrepareXdcIovec() {
                const auto& spans = Compressor ? Compressor->GetXdcWireSpans() : XdcOutgoingSpans;
                const ui64 limit = Compressor ? Compressor->GetXdcAllowedToSend() : Serializer.GetXdcAllowedToSend();
                size_t maxBytes = limit > BytesSentXdc ? limit - BytesSentXdc : 0;
                if (XdcSecureSocket) {
                    maxBytes = Min(maxBytes, MaxTlsPlaintextRecordSize);
                    if (const size_t expected = XdcSecureSocket->ExpectedWriteLength()) {
                        maxBytes = Min(maxBytes, expected);
                    }
                }
                return PrepareIovecFromSpans(spans, XdcIov, &XdcIovLen, &XdcBytesToWriteLastTime,
                    XdcSecureSocket ? 1 : MaxSpansPerWrite, maxBytes);
            }

            static void DropFrontSpans(std::vector<TContiguousSpan>& spans, size_t num) {
                size_t index = 0;
                for (size_t remaining = num; remaining; ++index) {
                    Y_DEBUG_ABORT_UNLESS(index < spans.size());
                    if (TContiguousSpan& front = spans[index]; front.size() <= remaining) {
                        remaining -= front.size();
                    } else {
                        front = TContiguousSpan(front.data() + remaining, front.size() - remaining);
                        break;
                    }
                }
                spans.erase(spans.begin(), spans.begin() + index);
            }

            void ApplyBytesWritten(size_t num, bool xdc, std::vector<ui64> *eventToWireTime) {
                (xdc ? BytesSentXdc : BytesSent) += num;

                size_t& unsent = xdc ? XdcUnsentBytes : UnsentBytes;
                const size_t bytesToWrite = xdc ? XdcBytesToWriteLastTime : BytesToWriteLastTime;
                const size_t windowUsage = Compressor ? (xdc ? unsent : MainWindowUsage()) : 0;

                size_t logical = num;
                if (Compressor) {
                    logical = xdc ? Compressor->CommitXdc(num) : Compressor->CommitMain(num);
                } else {
                    DropFrontSpans(xdc ? XdcOutgoingSpans : OutgoingSpans, num);
                }
                Y_ABORT_UNLESS(logical <= unsent, "logical# %zu unsent# %zu xdc# %d", logical, unsent, int(xdc));
                unsent -= logical;
                size_t bytes = 0;
                if (logical) {
                    bytes = Serializer.CommitProducedBytes(xdc ? 0 : logical, xdc ? logical : 0, eventToWireTime,
                        &Client);
                }
                SerializeWindow.CompleteWrite(num, bytesToWrite, xdc, windowUsage);
                TotalOutputQueueSize.fetch_sub(bytes, std::memory_order_relaxed);
            }

            ////////////////////////////////////////////////////////////////////////////////////////////////////////////
            // ping/clock skew management

            NHPTimer::STime PingRequestSentTimestamp = 0;
            NHPTimer::STime PingResponseSentTimestamp = 0;

            // When the last ping request was issued. Unlike PingRequestSentTimestamp (which is reset as soon
            // as the reply arrives) this one keeps the ping cadence independent of the round-trip time.
            ui64 LastPingSentTimestamp = 0;

            // When we last got anything at all from the peer; drives dead-peer detection.
            ui64 LastInputActivityTimestamp = GetCycleCountFast();

            void SendPingRequest(ui64 timestamp) {
                NActorsInterconnect::TSystemPayloadV2 systemRequest;
                auto *r = systemRequest.AddRequests();
                r->MutablePingRequest();
                Serializer.Push(systemRequest);
                PingRequestSentTimestamp = timestamp;
                LastPingSentTimestamp = timestamp;
            }

            void Process(NActorsInterconnect::TSystemPayloadV2& systemRequest) override {
                std::optional<NActorsInterconnect::TSystemPayloadV2> response;

                auto addRequest = [&] {
                    if (!response) {
                        response.emplace();
                    }
                    return response->AddRequests();
                };

                const NHPTimer::STime timestamp = GetCycleCountFast();
                const TInstant now = Now();

                auto calculateRoundTripTimeAndSkew = [&](auto& item, NHPTimer::STime sent) {
                    const ui64 rtt = NHPTimer::GetSeconds(timestamp - sent) * 1e6;
                    const i64 skew = item.GetWallClock() + rtt / 2 - now.MicroSeconds();
                    RegisterPingAndSkew(rtt, skew);
                };

                for (const auto& item : systemRequest.GetRequests()) {
                    switch (item.GetRequestCase()) {
                        case NActorsInterconnect::TSystemPayloadV2::TRequest::kPingRequest: {
                            // we have received PingRequest from the peer -- we have to remember when we got it, send
                            // the reply and wait for PingConfirm to make up our ClockSkew value
                            auto *pr = addRequest()->MutablePingResponse();
                            pr->SetWallClock(now.MicroSeconds());
                            PingResponseSentTimestamp = timestamp;
                            break;
                        }

                        case NActorsInterconnect::TSystemPayloadV2::TRequest::kPingResponse: {
                            calculateRoundTripTimeAndSkew(item.GetPingResponse(), PingRequestSentTimestamp);
                            PingRequestSentTimestamp = 0;

                            auto *pc = addRequest()->MutablePingConfirm();
                            pc->SetWallClock(now.MicroSeconds());
                            break;
                        }

                        case NActorsInterconnect::TSystemPayloadV2::TRequest::kPingConfirm:
                            calculateRoundTripTimeAndSkew(item.GetPingConfirm(), PingResponseSentTimestamp);
                            PingResponseSentTimestamp = 0;
                            break;

                        case NActorsInterconnect::TSystemPayloadV2::TRequest::REQUEST_NOT_SET:
                            break;
                    }
                }

                if (response) {
                    Serializer.Push(*response);
                }
            }

            ui64 PingValues[3] = {0, 0, 0};

            void RegisterPingAndSkew(ui64 pingUs, i64 skew) {
                ClockSkew->store(skew);

                // calculate worst ping over three last times
                PingValues[0] = PingValues[1];
                PingValues[1] = PingValues[2];
                PingValues[2] = pingUs;
                PingRTT->store(Max(PingValues[0], PingValues[1], PingValues[2]));
            }

            bool IsMigratable(ui32 shardIdx) const {
                return !Terminated && MigrateTargetShard == shardIdx;
            }

            ////////////////////////////////////////////////////////////////////////////////////////////////////////////

            void RenderHtml(IOutputStream& str, TDuration deadPeerTimeout, TDuration pingPeriod) const {
                HTML(str) {
                    DIV_CLASS("panel panel-info") {
                        DIV_CLASS("panel-heading") {
                            str << "Uring engine details";
                        }
                        DIV_CLASS("panel-body") {
                            TABLE_CLASS("table") {
                                TABLEHEAD() {
                                    TABLER() {
                                        TABLEH() { str << "Parameter"; }
                                        TABLEH() { str << "Value"; }
                                    }
                                }
                                TABLEBODY() {
#define PARAM2(K, V) TABLER() { TABLED() { str << (K); } TABLED() { str << (V); } }
#define PARAM(P) PARAM2(#P, P)
                                    PARAM2("OwnerShard", OwnerShard.load())
                                    PARAM2("Socket", (int)*Socket)
                                    PARAM2("XdcSocket", XdcSocket ? (int)*XdcSocket : -1)
                                    PARAM(Terminated)
                                    PARAM(ReadPending)
                                    PARAM(WritePending)
                                    PARAM(XdcReadPending)
                                    PARAM(XdcWritePending)
                                    PARAM(UnregisterRequested)
                                    PARAM(SendPings)
                                    PARAM2("WriteBuffer size", WriteBuffer.size())
                                    PARAM2("WriteBufferSize", MainScratch.GetSize())
                                    PARAM2("XdcWriteBuffer size", XdcWriteBuffer.size())
                                    PARAM2("XdcWriteBufferSize", XdcScratch.GetSize())
                                    PARAM2("OutgoingSpans size", OutgoingSpans.size())
                                    PARAM2("XdcOutgoingSpans size", XdcOutgoingSpans.size())
                                    PARAM(UnsentBytes)
                                    PARAM(XdcUnsentBytes)
                                    PARAM(ReadPendingRingIdx)
                                    PARAM(PreferredRingIdx)
                                    PARAM(FixedFileIndex)
                                    PARAM(XdcFixedFileIndex)
                                    PARAM2("ReadBuffer size", ReadBuffer.size())
                                    PARAM2("ReadBufferSize", ReadTarget.GetSize())
                                    PARAM2("IncomingSeqNo", IncomingSeqNo.load())
                                    PARAM(ExpectedSeqNo)
                                    PARAM(MigrateTargetShard)
                                    PARAM2("ClockSkew", ClockSkew->load())
                                    PARAM2("PingRTT", PingRTT->load())
                                    PARAM2("SinceLastInputActivity",
                                        CyclesToDuration(GetCycleCountFast() - LastInputActivityTimestamp))
                                    PARAM2("DeadPeerTimeout", deadPeerTimeout)
                                    PARAM2("PingPeriod", pingPeriod)
                                    PARAM2("ReceiveCallbacks size", ReceiveCallbacks.size())
                                    PARAM2("PendingRecordsHeap size", PendingRecordsHeap.size())
                                    PARAM2("SerializeWindowSize", SerializeWindow.GetSize())
                                    PARAM2("SerializeWindowSizeMain", SerializeWindow.GetMainSize())
                                    PARAM2("SerializeWindowSizeXdc", SerializeWindow.GetXdcSize())
                                    PARAM2("NumBytesInScratchBuffers", Serializer.GetNumBytesInScratchBuffers())
                                    PARAM(BytesSent)
                                    PARAM2("BytesReceived", Deserializer.GetWireBytesMain())
                                    PARAM(BytesSentXdc)
                                    PARAM2("BytesReceivedXdc", Deserializer.GetWireBytesXdc())
                                    {
                                        // Logical equals wire for plain sessions.
                                        const TV2CompressedOutput::TStats *stats = Compressor ? &Compressor->GetStats() : nullptr;
                                        PARAM2("MainLogicalSent", Serializer.GetCumulativeCommittedMain())
                                        PARAM2("MainWireSent", BytesSent)
                                        PARAM2("XdcLogicalSent", Serializer.GetCumulativeCommittedXdc())
                                        PARAM2("XdcWireSent", BytesSentXdc)
                                        PARAM2("MainLogicalReceived", Deserializer.GetLogicalBytesMain())
                                        PARAM2("MainWireReceived", Deserializer.GetWireBytesMain())
                                        PARAM2("XdcLogicalReceived", Deserializer.GetLogicalBytesXdc())
                                        PARAM2("XdcWireReceived", Deserializer.GetWireBytesXdc())
                                        if (stats) {
                                            PARAM2("CompressionLinked", IsLinkedForCompression())
                                            PARAM2("MainBatchesCompressed", stats->MainBatchesCompressed)
                                            PARAM2("MainBatchesMissed", stats->MainBatchesMissed)
                                            PARAM2("MainBatchLogicalBytes", stats->MainBatchLogicalBytes)
                                            PARAM2("MainBatchWireBytes", stats->MainBatchWireBytes)
                                            PARAM2("XdcBlocksCompressed", stats->XdcBlocksCompressed)
                                            PARAM2("XdcBlocksMissed", stats->XdcBlocksMissed)
                                            PARAM2("XdcBlockLogicalBytes", stats->XdcBlockLogicalBytes)
                                            PARAM2("XdcBlockWireBytes", stats->XdcBlockWireBytes)
                                            PARAM2("RawStages", stats->RawStages)
                                            PARAM2("RawStagedMainBytes", stats->RawStagedMainBytes)
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            }
        };
        static_assert(alignof(TSession) >= 16);

        // In-process load signal consumed by rebalancing (not the 15s monitoring scrape path).
        struct TShardLoad {
            std::atomic_uint64_t Busy{0};
            std::atomic_uint64_t Total{0};

            ui32 BusyFraction() const {
                const ui64 total = Total.load(std::memory_order_relaxed);
                if (!total) {
                    return 0;
                }
                return Busy.load(std::memory_order_relaxed) * 1'000'000 / total;
            }
        };

        class TShard {
            enum EOperationType {
                kOpEvent = 1,
                kOpRead,
                kOpWrite,
                kOpTimer,
                kOpCancel,
                kOpProvideBuffers,
                kOpXdcRead,
                kOpXdcWrite,
            };
            static const ui64 kOpMask = (1 << 4) - 1;

            struct TRingSlot {
                io_uring Ring{};
                i64 ItemsToSubmit = 0;
                bool FixedFilesEnabled = false;
                std::vector<int> FreeIndices;

                // Shared provided-buffer pool (buf_ring and/or legacy provide_buffers).
                bool ProvidedBuffersEnabled = false;
                bool BufRingEnabled = false;
                io_uring_buf_ring *BufRing = nullptr;
                unsigned BufRingEntries = 0;
                int BufGroupId = ProvidedBufGroupId;
                ui32 PoolBufCount = 0;
                char *PoolMemory = nullptr; // PoolBufCount * MinReadBufferSize contiguous slab

                ~TRingSlot() {
                    free(PoolMemory);
                }
            };

            TUringEngine& Engine;
            const ui32 ShardIdx;
            TIncomingEventQueue IncomingEventQueue;
            std::thread Worker;

            std::vector<TRingSlot> Rings;
            int EventFd = -1;
            ui64 EventFdReadBuffer = 0;
            iovec EventFdIov{};
            int TimerFd = -1;
            ui64 ReadTimerBuffer;
            iovec TimerFdIov{};
            std::atomic_bool WaitingForCQ{false};
            ui64 TicksPerRebalance = 1;
            ui64 TicksSinceRebalance = 0;

            size_t OpShift = 0;

            struct TSessionHash {
                size_t operator()(const std::unique_ptr<TSession>& p) const { return THash<void*>{}(p.get()); }
                size_t operator()(const TSession *p) const { return THash<void*>{}(p); }
                using is_transparent = void;
            };

            struct TSessionEqual {
                using T = std::unique_ptr<TSession>;
                bool operator()(const T& x, const T& y) const { return x == y; }
                bool operator()(const TSession *x, const T& y) const { return x == y.get(); }
                bool operator()(const T& x, const TSession *y) const { return x.get() == y; }
                using is_transparent = void;
            };

            std::unordered_set<std::unique_ptr<TSession>, TSessionHash, TSessionEqual> Sessions;
            TIntrusiveList<TSession> TouchedSessions;
            // Compressed sessions with unstaged data while a write is outstanding; served after submission.
            TIntrusiveList<TSession, TCompressionListTag> CompressionSessions;

            // Shared by every compressed session this worker serves, in both directions.
            TV2Codec Codec;

            NMonitoring::TDynamicCounters::TCounterPtr SessionsRegistered;
            NMonitoring::TDynamicCounters::TCounterPtr SessionsUnregistered;
            NMonitoring::TDynamicCounters::TCounterPtr EventsSent;
            NMonitoring::TDynamicCounters::TCounterPtr EventsReceivedCallback;
            NMonitoring::TDynamicCounters::TCounterPtr EventsReceivedActorSystem;
            NMonitoring::TDynamicCounters::TCounterPtr DirectReceiveCallbacksRegistered;
            NMonitoring::TDynamicCounters::TCounterPtr DirectReceiveCallbacksUnregistered;
            NMonitoring::TDynamicCounters::TCounterPtr BytesSent;
            NMonitoring::TDynamicCounters::TCounterPtr BytesCopied;
            NMonitoring::TDynamicCounters::TCounterPtr BytesAliased;
            NMonitoring::TDynamicCounters::TCounterPtr BytesReceived;
            NMonitoring::TDynamicCounters::TCounterPtr SQEAllocated;
            NMonitoring::TDynamicCounters::TCounterPtr SubmitCount;
            NMonitoring::TDynamicCounters::TCounterPtr CQEProcessed;
            NMonitoring::TDynamicCounters::TCounterPtr EventWakeups;
            NMonitoring::TDynamicCounters::TCounterPtr PushedAsFirst;
            NMonitoring::TDynamicCounters::TCounterPtr PushedTotal;
            NMonitoring::TDynamicCounters::TCounterPtr ReadUnavail;
            NMonitoring::TDynamicCounters::TCounterPtr WriteUnavail;
            NMonitoring::TDynamicCounters::TCounterPtr ReadsToPool;
            NMonitoring::TDynamicCounters::TCounterPtr ReadsToBuffer;
            NMonitoring::TDynamicCounters::TCounterPtr ReadsNoBufs;
            NMonitoring::TDynamicCounters::TCounterPtr SessionsMigratedOut;
            NMonitoring::TDynamicCounters::TCounterPtr SessionsMigratedIn;
            NMonitoring::TDynamicCounters::TCounterPtr OutOfOrderCameIn;
            NMonitoring::TDynamicCounters::TCounterPtr OutOfOrderProcessed;
            NMonitoring::TDynamicCounters::TCounterPtr DeadPeersDetected;
            NMonitoring::TDynamicCounters::TCounterPtr CompressedBatches;
            NMonitoring::TDynamicCounters::TCounterPtr CompressionMisses;
            NMonitoring::TDynamicCounters::TCounterPtr CompressedXdcBlocks;
            NMonitoring::TDynamicCounters::TCounterPtr XdcCompressionMisses;
            NMonitoring::TDynamicCounters::TCounterPtr CompressedLogicalBytes;
            NMonitoring::TDynamicCounters::TCounterPtr CompressedWireBytes;
            NMonitoring::TDynamicCounters::TCounterPtr RawStages;

            NMonitoring::TDynamicCounters::TCounterPtr CompleteWaitTotalTime;
            NMonitoring::TDynamicCounters::TCounterPtr SubmitTotalTime;
            NMonitoring::TDynamicCounters::TCounterPtr ApplyBytesReadTotalTime;
            NMonitoring::TDynamicCounters::TCounterPtr ApplyBytesWrittenTotalTime;
            NMonitoring::TDynamicCounters::TCounterPtr SerializeEventTotalTime;
            NMonitoring::TDynamicCounters::TCounterPtr ReceiveCallbackTotalTime;
            NMonitoring::TDynamicCounters::TCounterPtr ProcessCompletionsTotalTime;
            NMonitoring::TDynamicCounters::TCounterPtr ProcessPendingCommandsTotalTime;
            NMonitoring::TDynamicCounters::TCounterPtr ProcessTouchedSessionsTotalTime;
            NMonitoring::TDynamicCounters::TCounterPtr SerializeTotalTime;
            NMonitoring::TDynamicCounters::TCounterPtr DestroyEventsTotalTime;
            NMonitoring::TDynamicCounters::TCounterPtr CompressTotalTime;

            NMonitoring::THistogramPtr CommandDeliveryTime;
            NMonitoring::THistogramPtr EventToWireTime;
            NMonitoring::THistogramPtr CommandExecTime;
            NMonitoring::THistogramPtr SubmitExecTime;
            NMonitoring::THistogramPtr SerializeTime;
            NMonitoring::THistogramPtr CompletionsProcessedAtOnce;
            NMonitoring::THistogramPtr SubmissionsProcessedAtOnce;

            ui64 LastActivitySwitchTimestamp = 0;
            NMonitoring::TDynamicCounters::TCounterPtr *CurrentActivityTime = nullptr;

            const double Freq = 1e9 * NHPTimer::GetSeconds(1); // nanoseconds per cycle

            std::vector<ui64> EventToWireTimeVec;

            TShardLoad& Load;

            const ui32 MinReadBufferSize;
            const ui32 MinWriteBufferSize;
            const ui32 MaxWriteBufferSize;

        private:
            NMonitoring::TDynamicCounters::TCounterPtr *SwitchActivity(
                    NMonitoring::TDynamicCounters::TCounterPtr *newActivity, ui64 currentTimestamp) {
                if (CurrentActivityTime != newActivity) {
                    const ui64 timestamp = std::exchange(LastActivitySwitchTimestamp, currentTimestamp);
                    if (CurrentActivityTime) {
                        **CurrentActivityTime += (LastActivitySwitchTimestamp - timestamp) * Freq;
                    }
                }
                return std::exchange(CurrentActivityTime, newActivity);
            }

            NMonitoring::TDynamicCounters::TCounterPtr *SwitchActivity(
                    NMonitoring::TDynamicCounters::TCounterPtr *newActivity) {
                return SwitchActivity(newActivity, GetCycleCountFast());
            }

            class TActivityMeasure {
                TShard& Shard;
                NMonitoring::TDynamicCounters::TCounterPtr *PrevActivityTime;

            public:
                TActivityMeasure(TShard& shard, NMonitoring::TDynamicCounters::TCounterPtr *activityTime)
                    : Shard(shard)
                    , PrevActivityTime(Shard.SwitchActivity(activityTime))
                {}

                ~TActivityMeasure() {
                    Shard.SwitchActivity(PrevActivityTime);
                }
            };

#define ACTIVITY(NAME) if (TActivityMeasure __measure{*this, NAME}; false); else

            void InitRing(TRingSlot& slot, bool sqpoll, ui32 sqThreadIdleMs, TRingSlot *shareWith) {
                auto tryIt = [&](std::optional<ui32> sqThreadIdleMs) {
                    io_uring_params params{};
                    if (sqpoll) {
                        params.flags |= IORING_SETUP_SQPOLL;
                        if (sqThreadIdleMs) {
                            params.sq_thread_idle = *sqThreadIdleMs;
                        }
                    }
                    if (shareWith) {
                        params.flags |= IORING_SETUP_ATTACH_WQ;
                        params.wq_fd = shareWith->Ring.ring_fd;
                    }
                    return io_uring_queue_init_params(RingQueueDepth, &slot.Ring, &params) == 0;
                };
                if (!tryIt(sqThreadIdleMs) && !tryIt(std::nullopt)) {
                    Y_ABORT("failed to initialize ring");
                }
                // liburing maps the rings with raw syscalls, so MSan never sees the mapping and may keep stale
                // poisoned shadow from earlier use of these addresses; kernel-written CQEs would then look uninitialized
                NSan::Unpoison(slot.Ring.sq.ring_ptr, slot.Ring.sq.ring_sz);
                NSan::Unpoison(slot.Ring.cq.ring_ptr, slot.Ring.cq.ring_sz);
            }

            // Reserve a sparse fixed-file table on the ring before the worker starts. Prefer the 5.19+
            // sparse helper; fall back to registering an array of -1 (supported since ~5.5, covers 5.13).
            void InitFixedFiles(TRingSlot& slot, ui32 fixedFilesPerRing) {
                if (!fixedFilesPerRing) {
                    return;
                }
                int ret = io_uring_register_files_sparse(&slot.Ring, fixedFilesPerRing);
                if (ret != 0) {
                    std::vector<int> minusOnes(fixedFilesPerRing, -1);
                    ret = io_uring_register_files(&slot.Ring, minusOnes.data(), minusOnes.size());
                }
                if (ret != 0) {
                    return;
                }
                slot.FixedFilesEnabled = true;
                slot.FreeIndices.resize(fixedFilesPerRing);
                std::iota(slot.FreeIndices.rbegin(), slot.FreeIndices.rend(), 0);
            }

            void BindSessionFixedFile(TSession& session) {
                Y_DEBUG_ABORT_UNLESS(session.FixedFileIndex == -1);
                Y_DEBUG_ABORT_UNLESS(session.XdcFixedFileIndex == -1);
                Y_DEBUG_ABORT_UNLESS(session.PreferredRingIdx < Rings.size());
                auto& slot = Rings[session.PreferredRingIdx];
                if (!slot.FixedFilesEnabled || slot.FreeIndices.empty()) {
                    return;
                }

                auto bindOne = [&](const TIntrusivePtr<NInterconnect::TStreamSocket>& socket, int& indexOut) {
                    if (!socket || slot.FreeIndices.empty()) {
                        return;
                    }
                    indexOut = slot.FreeIndices.back();
                    const int fd = *socket;
                    const int ret = io_uring_register_files_update(&slot.Ring, indexOut, &fd, 1);
                    if (ret != 1) {
                        indexOut = -1;
                    } else {
                        slot.FreeIndices.pop_back();
                    }
                };
                bindOne(session.Socket, session.FixedFileIndex);
                bindOne(session.XdcSocket, session.XdcFixedFileIndex);
            }

            void UnbindSessionFixedFile(TSession& session) {
                auto unbindOne = [&](int& index) {
                    if (index == -1) {
                        return;
                    }
                    Y_DEBUG_ABORT_UNLESS(session.PreferredRingIdx < Rings.size());
                    auto& slot = Rings[session.PreferredRingIdx];
                    Y_DEBUG_ABORT_UNLESS(slot.FixedFilesEnabled);
                    const int clear = -1;
                    const int ret = io_uring_register_files_update(&slot.Ring, index, &clear, 1);
                    Y_ABORT_UNLESS(ret == 1, "io_uring_register_files_update(clear) failed: %s", strerror(-ret));
                    slot.FreeIndices.push_back(index);
                    index = -1;
                };
                unbindOne(session.FixedFileIndex);
                unbindOne(session.XdcFixedFileIndex);
            }

            // Shared recv pool: prefer buf_ring (5.19+), else legacy provide_buffers (5.7+ / 5.13).
            void InitProvidedBuffers(ui32 ringIdx, TRingSlot& slot, ui32 poolBufCount, bool allowBufRing) {
                if (!poolBufCount) {
                    return;
                }
                slot.PoolBufCount = poolBufCount;
                slot.BufGroupId = ProvidedBufGroupId;
                size_t numb = static_cast<size_t>(MinReadBufferSize) * poolBufCount;
                slot.PoolMemory = static_cast<char*>(malloc(numb));
                NSan::Poison(slot.PoolMemory, numb);

                if (allowBufRing) {
                    const unsigned entries = NextPowerOfTwo(poolBufCount);
                    int err = 0;
                    slot.BufRing = io_uring_setup_buf_ring(&slot.Ring, entries, slot.BufGroupId, 0, &err);
                    if (slot.BufRing) {
                        slot.BufRingEntries = entries;
                        slot.BufRingEnabled = true;
                        const int mask = io_uring_buf_ring_mask(entries);
                        for (size_t i = 0; i < poolBufCount; ++i) {
                            char *addr = slot.PoolMemory + i * MinReadBufferSize;
                            io_uring_buf_ring_add(slot.BufRing, addr, MinReadBufferSize, i, mask, i);
                        }
                        io_uring_buf_ring_advance(slot.BufRing, poolBufCount);
                        slot.ProvidedBuffersEnabled = true;
                        return;
                    }
                }

                // Legacy provide_buffers: one SQE installs the whole contiguous slab.
                io_uring_sqe *sqe = GetSQE(nullptr, kOpProvideBuffers, ringIdx);
                Y_ABORT_UNLESS(sqe);
                io_uring_prep_provide_buffers(sqe, slot.PoolMemory, MinReadBufferSize, poolBufCount, slot.BufGroupId, 0);
                slot.ProvidedBuffersEnabled = true;
            }

            void PublishLoadSample(ui64 busyDelta, ui64 totalDelta) {
                // Keep a short EWMA-like window by decaying prior samples and adding the latest slice.
                constexpr ui64 DecayNum = 3;
                constexpr ui64 DecayDen = 4;
                const ui64 prevBusy = Load.Busy.load(std::memory_order_relaxed);
                const ui64 prevTotal = Load.Total.load(std::memory_order_relaxed);
                Load.Busy.store(prevBusy * DecayNum / DecayDen + busyDelta, std::memory_order_relaxed);
                Load.Total.store(prevTotal * DecayNum / DecayDen + totalDelta, std::memory_order_relaxed);
            }

        public:
            static NMonitoring::IHistogramCollectorPtr TimeCollector() {
                return NMonitoring::ExponentialHistogram(22, 2, 1000);
            }

            TShard(TUringEngine& engine, ui32 shardIdx, const NMonitoring::TDynamicCounterPtr& shardCounters,
                    const TInterconnectSettings::TV2& v2, TShardLoad& load, TShard *shareRingsWith)
#define COUNTER(NAME, DERIV) NAME(shardCounters->GetCounter(#NAME, DERIV))
                : Engine(engine)
                , ShardIdx(shardIdx)
                , COUNTER(SessionsRegistered, true)
                , COUNTER(SessionsUnregistered, true)
                , COUNTER(EventsSent, true)
                , COUNTER(EventsReceivedCallback, true)
                , COUNTER(EventsReceivedActorSystem, true)
                , COUNTER(DirectReceiveCallbacksRegistered, true)
                , COUNTER(DirectReceiveCallbacksUnregistered, true)
                , COUNTER(BytesSent, true)
                , COUNTER(BytesCopied, true)
                , COUNTER(BytesAliased, true)
                , COUNTER(BytesReceived, true)
                , COUNTER(SQEAllocated, true)
                , COUNTER(SubmitCount, true)
                , COUNTER(CQEProcessed, true)
                , COUNTER(EventWakeups, true)
                , COUNTER(PushedAsFirst, true)
                , COUNTER(PushedTotal, true)
                , COUNTER(ReadUnavail, true)
                , COUNTER(WriteUnavail, true)
                , COUNTER(ReadsToPool, true)
                , COUNTER(ReadsToBuffer, true)
                , COUNTER(ReadsNoBufs, true)
                , COUNTER(SessionsMigratedOut, true)
                , COUNTER(SessionsMigratedIn, true)
                , COUNTER(OutOfOrderCameIn, true)
                , COUNTER(OutOfOrderProcessed, true)
                , COUNTER(DeadPeersDetected, true)
                , COUNTER(CompressedBatches, true)
                , COUNTER(CompressionMisses, true)
                , COUNTER(CompressedXdcBlocks, true)
                , COUNTER(XdcCompressionMisses, true)
                , COUNTER(CompressedLogicalBytes, true)
                , COUNTER(CompressedWireBytes, true)
                , COUNTER(RawStages, true)
#define TOTAL_TIME(NAME) NAME(shardCounters->GetCounter("TotalTime/" #NAME, true))
                , TOTAL_TIME(CompleteWaitTotalTime)
                , TOTAL_TIME(SubmitTotalTime)
                , TOTAL_TIME(ApplyBytesReadTotalTime)
                , TOTAL_TIME(ApplyBytesWrittenTotalTime)
                , TOTAL_TIME(SerializeEventTotalTime)
                , TOTAL_TIME(ReceiveCallbackTotalTime)
                , TOTAL_TIME(ProcessCompletionsTotalTime)
                , TOTAL_TIME(ProcessPendingCommandsTotalTime)
                , TOTAL_TIME(ProcessTouchedSessionsTotalTime)
                , TOTAL_TIME(SerializeTotalTime)
                , TOTAL_TIME(DestroyEventsTotalTime)
                , TOTAL_TIME(CompressTotalTime)
                , CommandDeliveryTime(shardCounters->GetNamedHistogram("sensor", "CommandDeliveryTime", TimeCollector()))
                , EventToWireTime(shardCounters->GetNamedHistogram("sensor", "EventToWireTime", TimeCollector()))
                , CommandExecTime(shardCounters->GetNamedHistogram("sensor", "CommandExecTime", TimeCollector()))
                , SubmitExecTime(shardCounters->GetNamedHistogram("sensor", "SubmitExecTime", TimeCollector()))
                , SerializeTime(shardCounters->GetNamedHistogram("sensor", "SerializeTime", TimeCollector()))
                , CompletionsProcessedAtOnce(shardCounters->GetNamedHistogram("sensor", "CompletionsProcessedAtOnce", NMonitoring::ExponentialHistogram(10, 2)))
                , SubmissionsProcessedAtOnce(shardCounters->GetNamedHistogram("sensor", "SubmissionsProcessedAtOnce", NMonitoring::ExponentialHistogram(12, 2)))
#undef TOTAL_TIME
#undef COUNTER
                , Load(load)
                , MinReadBufferSize(v2.MinReadBufferSize)
                , MinWriteBufferSize(v2.MinWriteBufferSize)
                , MaxWriteBufferSize(v2.MaxWriteBufferSize)
            {
                const ui32 sqThreadIdleMs = v2.SqThreadIdleMs
                    ? v2.SqThreadIdleMs
                    : TUringContext::SqThreadIdleMs;

                const bool allowBufRing = !GetEnv("YDB_IC_V2_DISABLE_BUF_RING");

                EventFd = eventfd(0, 0);
                if (EventFd == -1) {
                    Y_ABORT("eventfd() failed: %s", strerror(errno));
                }

                Rings.resize(v2.RingsPerShard);
                for (ui32 i = 0; i < Rings.size(); ++i) {
                    auto& slot = Rings[i];

                    InitRing(slot, v2.EnableSQPOLL, sqThreadIdleMs, shareRingsWith ? &shareRingsWith->Rings[i] : nullptr);

                    // Must run before Start(): io_uring_register waits for the ring to idle, which deadlocks
                    // if a worker/SQPOLL thread already holds a ref inside io_uring_enter.
                    if (v2.EnableFixedFiles) {
                        InitFixedFiles(slot, v2.FixedFilesPerRing);
                    }

                    if (v2.EnableProvidedBuffers) {
                        InitProvidedBuffers(i, slot, v2.PoolBufCount, allowBufRing);
                    }

                    if (i > 0) {
                        if (int res = io_uring_register_eventfd(&slot.Ring, EventFd); res < 0) {
                            Y_ABORT("failed to register eventfd along with ring: %s", strerror(-res));
                        }
                    }
                }

                TimerFd = timerfd_create(CLOCK_MONOTONIC, 0);
                Y_ABORT_UNLESS(TimerFd != -1);

                // Keep the timer armed for the shard lifetime. Disarming while an io_uring read is
                // outstanding would leave a stuck SQE; idle CPU is controlled via sq_thread_idle instead.
                const TDuration tickPeriod = Engine.TickPeriod;
                itimerspec spec{};
                spec.it_interval.tv_sec = tickPeriod.Seconds();
                spec.it_interval.tv_nsec = tickPeriod.NanoSecondsOfSecond();
                spec.it_value = spec.it_interval;
                if (timerfd_settime(TimerFd, 0, &spec, nullptr) < 0) {
                    Y_ABORT("timerfd_settime failed: %s", strerror(errno));
                }

                // The tick drives liveness, which may be much more frequent than rebalancing needs to be.
                TicksPerRebalance = Max<ui64>(1, RebalancePeriod.GetValue() / tickPeriod.GetValue());
            }

            ~TShard() {
                Stop(); // joins the worker thread, so no completion will be dispatched after this point
                for (auto& slot : Rings) {
                    if (slot.BufRing) {
                        io_uring_free_buf_ring(&slot.Ring, slot.BufRing, slot.BufRingEntries, slot.BufGroupId);
                        slot.BufRing = nullptr;
                    }
                    io_uring_queue_exit(&slot.Ring);
                }
                DrainQueue(); // free commands that were enqueued after the worker stopped (teardown races)
                close(EventFd);
                close(TimerFd);
                // remaining registered sessions are freed as the Sessions container is destroyed
            }

            void Start() {
                Worker = std::thread(std::bind(&TShard::WorkerThread, this));
            }

            void Register(std::unique_ptr<TSession> session) {
                ++*SessionsRegistered;

                // this would be the session's first event, so its sequencing is not the problem
                SendInternal(reinterpret_cast<ui64>(session.release()), static_cast<ui32>(ENetwork::EvRegisterSession),
                    {}, nullptr, false);
            }

            void AcceptMigrated(std::unique_ptr<TSession> session) {
                ++*SessionsMigratedIn;

                // this event isn't the first one, but its sequence doesn't matter, because all further events are kept
                // in order and forwarded to the new processor
                SendInternal(reinterpret_cast<ui64>(session.release()), static_cast<ui32>(ENetwork::EvRegisterSession),
                    {}, nullptr, false);
            }

            void Enqueue(TIncomingEventQueue::TRecord&& record) {
                const bool first = IncomingEventQueue.Push(std::move(record));
                if (first) {
                    ++*PushedAsFirst;
                }
                ++*PushedTotal;
                if (first && WaitingForCQ.load(std::memory_order_acquire)) {
                    // first command while waiting on CQ: kick the worker via the pipe on ring 0
                    const ui64 value = 1; // this commands adds 1 to the counter stored in eventfd
                    ssize_t res;
                    while ((res = write(EventFd, &value, sizeof(value))) != sizeof(value)) {
                        if (res == -1 && errno == EINTR) {
                            continue;
                        } else {
                            Y_ABORT("write() to eventfd failed: %s", strerror(errno));
                        }
                    }
                    ++*EventWakeups;
                }
            }

            void Send(ui64 conn, std::unique_ptr<IEventHandle> ev, TIntrusivePtr<IReceiveCallback> replyCallback) {
                ++*EventsSent;

                // handle output queue size here
                const size_t size = ev->HasBuffer() ? ev->GetChainBuffer()->GetSize() :
                    ev->HasEvent() ? ev->GetBase()->CalculateSerializedSizeCached() : 0;
                if (size > Engine.Common->Settings.MaxSerializedEventSize) {
                    return SendInternal(conn, static_cast<ui32>(ENetwork::EvUringEventTooLarge), {}, nullptr, true);
                }
                auto& session = *reinterpret_cast<TSession*>(conn);
                const ui64 newQueueSize = size + session.TotalOutputQueueSize.fetch_add(size, std::memory_order_relaxed);
                if (const ui64 limit = Engine.Common->Settings.SendBufferDieLimitInMB; limit && newQueueSize > limit * 1_MB) {
                    return SendInternal(conn, static_cast<ui32>(ENetwork::EvUringQueueOverload), {}, nullptr, true);
                }

                // this event is strictly sequenced
                SendImpl(conn, std::move(ev), std::move(replyCallback), true);
            }

            void Unregister(ui64 conn) {
                ++*SessionsUnregistered;

                // this event is sequenced too
                SendInternal(conn, static_cast<ui32>(ENetwork::EvUnregisterSession), {}, nullptr, true);
            }

            void RegisterReceiveCallback(ui64 conn, TActorId localActorId, TIntrusivePtr<IReceiveCallback> callback) {
                ++*(callback ? DirectReceiveCallbacksRegistered : DirectReceiveCallbacksUnregistered);

                // this event's ordering is important
                SendInternal(conn, static_cast<ui32>(ENetwork::EvRegisterCallback), localActorId, std::move(callback),
                    true);
            }

            void Stop() {
                if (Worker.joinable()) {
                    SendInternal(0, static_cast<ui32>(ENetwork::EvStop), {}, nullptr, false);
                    Worker.join();
                    // The worker is stopped, so it is now safe to touch the sessions directly. Shut every
                    // socket down so the peer observes the disconnect promptly instead of only when this shard
                    // (and thus the sockets it still references) is finally destroyed. The session objects
                    // themselves stay alive until the shard is destroyed.
                    for (const auto& session : Sessions) {
                        if (session->Socket) {
                            session->Socket->Shutdown(SHUT_RDWR);
                        }
                    }
                }
            }

            void IssueMonRequest(ui64 conn, NMon::TEvHttpInfoRes::TPtr ev) {
                // send this event serializable, otherwise we can get a race
                SendImpl(conn, IEventHandle::CreateUnique(TActorId(), TActorId(),
                    NActors::NewEvent<TEvUringMonRequest>(std::move(ev))), nullptr, true);
            }

        private:
            // Pops and frees any commands still sitting in the queue after the worker has stopped. Mirrors
            // the ownership handling of the worker loop: destroys the embedded TEventPayload and reclaims a
            // TSession handed off via an unprocessed EvRegisterSession.
            void DrainQueue() {
                while (auto record = IncomingEventQueue.Pop()) {
                    if (record->Ev->Type == static_cast<ui32>(ENetwork::EvRegisterSession)) {
                        delete reinterpret_cast<TSession*>(record->Conn);
                    }
                }
            }

            void SendImpl(ui64 conn, std::unique_ptr<IEventHandle> ev, TIntrusivePtr<IReceiveCallback> replyCallback,
                    bool ensureSequence) {
                ui64 seqNo = 0;
                if (Y_LIKELY(ensureSequence)) {
                    Y_DEBUG_ABORT_UNLESS(conn);
                    auto& session = *reinterpret_cast<TSession*>(conn);
                    seqNo = session.IncomingSeqNo.fetch_add(1);
                }
                Enqueue(TIncomingEventQueue::TRecord{
                    std::move(ev),
                    conn,
                    std::move(replyCallback),
                    GetCycleCountFast(),
                    seqNo,
                });
            }

            void SendInternal(ui64 conn, ui32 type, TActorId sender, TIntrusivePtr<IReceiveCallback> callback,
                    bool ensureSequence) {
                SendImpl(conn, std::make_unique<IEventHandle>(type, 0, TActorId(), sender, nullptr, 0),
                    std::move(callback), ensureSequence);
            }

            // GetSQE returns next available SQ entry, setting up ItemsToSubmit counter in order to commence submission
            // on the end of the worker loop. Event/timer control ops always use ring 0.
            io_uring_sqe *GetSQE(TSession *session, EOperationType op, int ringIdx = -1) {
                io_uring_sqe *sqe = nullptr;

                if (ringIdx != -1) {
                    TRingSlot& ring = Rings[ringIdx];
                    sqe = io_uring_get_sqe(&ring.Ring);
                    if (!sqe) { // submit queue is full: try to submit something to free it up
                        DoSubmit(ring);
                        sqe = io_uring_get_sqe(&ring.Ring);
                    }
                } else {
                    for (size_t i = 0; !sqe && i < Rings.size(); ++i) {
                        ringIdx = (i + OpShift) % Rings.size();
                        TRingSlot& ring = Rings[ringIdx];
                        sqe = io_uring_get_sqe(&ring.Ring);
                    }
                    for (size_t i = 0; !sqe && i < Rings.size(); ++i) {
                        ringIdx = (i + OpShift) % Rings.size();
                        TRingSlot& ring = Rings[ringIdx];
                        DoSubmit(ring);
                        sqe = io_uring_get_sqe(&ring.Ring);
                    }
                    if (sqe) {
                        ++OpShift;
                    }
                }

                if (sqe) {
                    Y_DEBUG_ABORT_UNLESS(ringIdx != -1);
                    if (op == kOpRead) {
                        Y_DEBUG_ABORT_UNLESS(session);
                        Y_DEBUG_ABORT_UNLESS(session->ReadPendingRingIdx == -1);
                        session->ReadPendingRingIdx = ringIdx;
                    } else if (op == kOpXdcRead) {
                        Y_DEBUG_ABORT_UNLESS(session);
                        Y_DEBUG_ABORT_UNLESS(session->XdcReadPendingRingIdx == -1);
                        session->XdcReadPendingRingIdx = ringIdx;
                    }
                    ++Rings[ringIdx].ItemsToSubmit;
                    uintptr_t sessionId = reinterpret_cast<uintptr_t>(session);
                    Y_ABORT_UNLESS((sessionId & kOpMask) == 0);
                    io_uring_sqe_set_data64(sqe, sessionId | op);
                    Y_DEBUG_ABORT_UNLESS(op == kOpEvent || op == kOpTimer || op == kOpProvideBuffers
                        ? session == nullptr
                        : session != nullptr);
                    ++*SQEAllocated;
                }
                return sqe;
            }

            void PutEventReadRequest() {
                io_uring_sqe *sqe = GetSQE(nullptr, kOpEvent, 0 /* first ring strict */);
                Y_ABORT_UNLESS(sqe, "failed to obtain event SQE: SQ overflow");
                PrepNonSeekableRead(sqe, EventFd, &EventFdReadBuffer, sizeof(EventFdReadBuffer), &EventFdIov);
            }

            void PutTimer() {
                io_uring_sqe *sqe = GetSQE(nullptr, kOpTimer);
                Y_ABORT_UNLESS(sqe, "failed to obtain timer SQE: SQ overflow");
                PrepNonSeekableRead(sqe, TimerFd, &ReadTimerBuffer, sizeof(ReadTimerBuffer), &TimerFdIov);
            }

            // DoSubmit performs actual io_uring submit operation for all allocated entries during the worker loop
            void DoSubmit(TRingSlot& slot) {
                ui64 enterTimestamp;

                ACTIVITY(&SubmitTotalTime) {
                    enterTimestamp = LastActivitySwitchTimestamp;

                    for (;;) {
                        int res = io_uring_submit(&slot.Ring);
                        if (res == -EINTR) {
                            continue;
                        }
                        if (res < 0) {
                            Y_ABORT("io_uring_submit() failed: %s", strerror(-res));
                        }
                        break;
                    }
                }

                ++*SubmitCount;
                SubmitExecTime->Collect((LastActivitySwitchTimestamp - enterTimestamp) * Freq);
                SubmissionsProcessedAtOnce->Collect(slot.ItemsToSubmit, 1u);
                // ring-level record: every SQE prepared so far (including write-submit ones) is now in the kernel
                LWPROBE(IO, 0, "ring-submit", false, slot.ItemsToSubmit, 0);
                slot.ItemsToSubmit = 0;
            }

            void WorkerThread() {
                pthread_setname_np(pthread_self(), "IC_uring");

                // Arm pipe + timer
                PutEventReadRequest();
                PutTimer();

                LastActivitySwitchTimestamp = GetCycleCountFast();
                ui64 loopStartTimestamp = LastActivitySwitchTimestamp;

                for (;;) {
                    // process pending CQ events from every ring
                    SwitchActivity(&ProcessCompletionsTotalTime, loopStartTimestamp);
                    bool progress = ProcessCompletions();

                    // process pending events and commands
                    SwitchActivity(&ProcessPendingCommandsTotalTime);
                    bool stopping = false;
                    progress |= ProcessPendingCommands(&stopping);
                    if (stopping) {
                        break;
                    }

                    // process touched sessions
                    SwitchActivity(&ProcessTouchedSessionsTotalTime);
                    while (!TouchedSessions.Empty()) {
                        TSession *session = TouchedSessions.PopFront();
                        MaybeIssueReadForSession(*session);
                        MaybeIssueXdcReadForSession(*session);
                        MaybeIssueWriteForSession(*session);
                        if (MaybeFinishMigrate(*session)) {
                            continue;
                        }
                        MaybeEraseSession(*session);
                    }

                    // A previous compression step can touch a session even without a new command or CQE.
                    // Submit its writes before doing further compression or waiting for the kernel.
                    for (auto& slot : Rings) {
                        if (slot.ItemsToSubmit) {
                            DoSubmit(slot);
                        }
                    }
                    if (!CompressionSessions.Empty()) {
                        SwitchActivity(&CompressTotalTime);
                        progress |= ProcessCompression();
                    }

                    // wait for CQ in there is no progress
                    SwitchActivity(&CompleteWaitTotalTime);
                    const ui64 waitStartTimestamp = LastActivitySwitchTimestamp;
                    if (!progress) {
                        WaitingForCQ.store(true, std::memory_order_release);

                        // it is critical we first set WaitingForCQ, and then rechecking the queue
                        if (IncomingEventQueue.IsEmpty()) {
                            // wait for the ring waiting for EventFd
                            io_uring_cqe *cqe;
                            LWPROBE(IO, 0, "ring-wait", false, Rings.front().ItemsToSubmit, 0);
                            if (int res = io_uring_wait_cqe(&Rings.front().Ring, &cqe); res && res != -EINTR) {
                                Y_ABORT("io_uring_wait_cqe() failed: %s", strerror(-res));
                            }
                        }

                        WaitingForCQ.store(false, std::memory_order_relaxed);
                    }

                    const ui64 loopEndTimestamp = GetCycleCountFast();
                    const ui64 total = loopEndTimestamp - loopStartTimestamp;
                    const ui64 wait = loopEndTimestamp - waitStartTimestamp;
                    const ui64 work = wait < total ? total - wait : 0;
                    PublishLoadSample(work, total);
                    loopStartTimestamp = loopEndTimestamp;
                }
            }

            ////////////////////////////////////////////////////////////////////////////////////////////////////////////
            // compression

            bool IsIoReady() {
                if (!IncomingEventQueue.IsEmpty()) {
                    return true;
                }
                for (const auto& slot : Rings) {
                    if (io_uring_cq_ready(&slot.Ring)) {
                        return true;
                    }
                }
                return false;
            }

            void AccountCompressionStats(const TV2CompressedOutput::TStats& before,
                    const TV2CompressedOutput::TStats& after) {
                auto add = [](NMonitoring::TDynamicCounters::TCounterPtr& counter, ui64 prev, ui64 cur) {
                    if (cur != prev) {
                        *counter += cur - prev;
                    }
                };
                add(CompressedBatches, before.MainBatchesCompressed, after.MainBatchesCompressed);
                add(CompressionMisses, before.MainBatchesMissed, after.MainBatchesMissed);
                add(CompressedXdcBlocks, before.XdcBlocksCompressed, after.XdcBlocksCompressed);
                add(XdcCompressionMisses, before.XdcBlocksMissed, after.XdcBlocksMissed);
                add(CompressedLogicalBytes, before.MainBatchLogicalBytes + before.XdcBlockLogicalBytes,
                    after.MainBatchLogicalBytes + after.XdcBlockLogicalBytes);
                add(CompressedWireBytes, before.MainBatchWireBytes + before.XdcBlockWireBytes,
                    after.MainBatchWireBytes + after.XdcBlockWireBytes);
                add(RawStages, before.RawStages, after.RawStages);
            }

            // One bounded compression step for every linked session, while I/O is not ready. A session qualifies
            // only while a write is outstanding: without one, the write path has already staged its data raw (an
            // idle socket never waits for compression), and the session was touched when the write completed.
            // Every served session is touched, so it gets its next write issued on an idle socket and links itself
            // again if unstaged data remains.
            bool ProcessCompression() {
                bool progress = false;
                while (!CompressionSessions.Empty()) {
                    if (progress && IsIoReady()) {
                        break; // the rest stay linked and are served after the ready I/O
                    }
                    TSession& session = *CompressionSessions.PopFront();
                    if (session.Terminated || session.MigrateTargetShard != ShardIdx
                            || !(session.WritePending || session.XdcWritePending)) {
                        continue;
                    }

                    if (session.OutgoingSpans.empty()) {
                        SerializeOutgoing(session, TV2Compression::MaxBlockSize, TV2Compression::MaxBlockSize);
                        if (session.Terminated || session.OutgoingSpans.empty()) {
                            continue;
                        }
                    }
                    TV2CompressedOutput& compressor = *session.Compressor;
                    const TV2CompressedOutput::TStats before = compressor.GetStats();
                    const auto step = compressor.CompressStep(session.OutgoingSpans, session.XdcOutgoingSpans,
                        Codec, session.MainWireRoom());
                    if (!step.LogicalBytes) {
                        // Nothing could be consumed; the session gets linked again by the write path when it has
                        // something new, so it must not keep the loop busy here.
                        continue;
                    }
                    progress = true; // also keeps the loop from waiting while the session sits in TouchedSessions

                    const auto& after = compressor.GetStats();
                    AccountCompressionStats(before, after);
                    LWPROBE(IO, reinterpret_cast<ui64>(&session),
                        !step.Xdc ? "compress-main" : after.XdcBlocksCompressed > before.XdcBlocksCompressed
                            ? "compress-xdc" : "compress-xdc-miss",
                        step.Xdc, step.LogicalBytes,
                        step.Xdc ? session.XdcUnsentBytes : session.UnsentBytes);

                    TouchedSessions.PushBack(&session);
                }
                return progress;
            }

            ////////////////////////////////////////////////////////////////////////////////////////////////////////////
            // command processing

            bool ProcessPendingCommands(bool *stopping) {
                bool progress = false;
                ui64 cycleCountOnEnter = 0;

                while (auto record = IncomingEventQueue.Pop()) {
                    progress = true;
                    if (record->Ev->Type == static_cast<ui32>(ENetwork::EvStop)) {
                        *stopping = true;
                        break;
                    }

                    if (!cycleCountOnEnter) {
                        cycleCountOnEnter = GetCycleCountFast();
                    }

                    if (Y_LIKELY(record->SeqNo)) {
                        auto& session = *reinterpret_cast<TSession*>(record->Conn);
                        if (Sessions.find(&session) == Sessions.end()) { // forward event to other shard
                            Engine.GetShard(record->Conn).Enqueue(std::move(*record));
                        } else if (record->SeqNo != session.ExpectedSeqNo) {
                            LWPROBE(Command, record->Conn, record->SeqNo, session.ExpectedSeqNo,
                                record->Ev->Type, record->Ev->Cookie);
                            Y_DEBUG_ABORT_UNLESS(session.ExpectedSeqNo < record->SeqNo);
                            session.PendingRecordsHeap.push_back(std::move(*record));
                            std::ranges::push_heap(session.PendingRecordsHeap, std::greater<ui64>{},
                                &TIncomingEventQueue::TRecord::SeqNo);
                            ++*OutOfOrderCameIn;
                        } else {
                            LWPROBE(Command, record->Conn, record->SeqNo, session.ExpectedSeqNo,
                                record->Ev->Type, record->Ev->Cookie);
                            // process this event
                            const bool isUnregister = record->Ev->Type == static_cast<ui32>(ENetwork::EvUnregisterSession);
                            ProcessIncomingEvent(&record.value());
                            if (!isUnregister) {
                                ++session.ExpectedSeqNo;

                                // check if there are other events in the process queue
                                if (auto& heap = session.PendingRecordsHeap; Y_UNLIKELY(!heap.empty())) {
                                    while (!heap.empty() && heap.front().SeqNo == session.ExpectedSeqNo) {
                                        std::ranges::pop_heap(heap, std::greater<ui64>{}, &TIncomingEventQueue::TRecord::SeqNo);
                                        LWPROBE(Command, heap.back().Conn, heap.back().SeqNo, session.ExpectedSeqNo,
                                            heap.back().Ev->Type, heap.back().Ev->Cookie);
                                        ProcessIncomingEvent(&heap.back());
                                        ++session.ExpectedSeqNo;
                                        heap.pop_back();
                                        ++*OutOfOrderProcessed;
                                    }
                                    if (heap.empty()) {
                                        heap.shrink_to_fit();
                                    }
                                }
                            }
                        }
                    } else {
                        // process unsequenced event
                        ProcessIncomingEvent(&record.value());
                    }

                    const ui64 cycleCountOnExit = GetCycleCountFast();
                    CommandDeliveryTime->Collect((cycleCountOnEnter - record->ReceivedTimestamp) * Freq);
                    CommandExecTime->Collect((cycleCountOnExit - cycleCountOnEnter) * Freq);
                    cycleCountOnEnter = cycleCountOnExit;
                }

                return progress;
            }

            void ProcessIncomingEvent(TIncomingEventQueue::TRecord *record) {
                switch (record->Ev->Type) {
                    case static_cast<ui32>(ENetwork::EvRegisterCallback):
                        if (TSession& session = GetSession(record); record->Callback) {
                            session.ReceiveCallbacks[record->Ev->Sender] = std::move(record->Callback);
                        } else {
                            session.ReceiveCallbacks.erase(record->Ev->Sender);
                        }
                        break;

                    case static_cast<ui32>(ENetwork::EvRegisterSession): {
                        std::unique_ptr<TSession> session(reinterpret_cast<TSession*>(record->Conn));
                        session->PreferredRingIdx = OpShift++ % Rings.size();
                        session->OwnerShard.store(ShardIdx, std::memory_order_release);
                        BindSessionFixedFile(*session);
                        const auto [it, inserted] = Sessions.emplace(std::move(session));
                        Y_ABORT_UNLESS(inserted);
                        TouchedSessions.PushBack(it->get());
                        break;
                    }

                    case static_cast<ui32>(ENetwork::EvUnregisterSession): {
                        TSession& session = GetSession(record);
                        // Do NOT free the session while it still has an armed recv or an in-flight
                        // writev: their io_uring completions carry a raw pointer to this object and
                        // would dereference freed memory. Mark it terminated (so no new ops are armed)
                        // and erase only once both are drained. The session actor has already shut the
                        // socket down before requesting unregistration, so the pending ops complete
                        // promptly (EOF/EPIPE).
                        session.Terminated = true;
                        session.UnregisterRequested = true;
                        session.UnlinkFromCompression();
                        if (session.ReadPending) { // cancel pending read in order to unregister the session
                            CancelOp(session, kOpRead, session.ReadPendingRingIdx);
                        }
                        if (session.XdcReadPending) {
                            CancelOp(session, kOpXdcRead, session.XdcReadPendingRingIdx);
                        }
                        TouchedSessions.PushBack(&session);
                        break;
                    }

                    case static_cast<ui32>(ENetwork::EvStop):
                        Y_ABORT();

                    case static_cast<ui32>(ENetwork::EvUringMonRequest):
                        ProcessMonRequest(GetSession(record), std::move(record->Ev->Get<TEvUringMonRequest>()->Ev));
                        break;

                    case static_cast<ui32>(ENetwork::EvUringQueueOverload): {
                        TSession& session = GetSession(record);
                        session.Disconnect(TDisconnectReason::QueueOverload());
                        break;
                    }

                    case static_cast<ui32>(ENetwork::EvUringEventTooLarge): {
                        TSession& session = GetSession(record);
                        session.Disconnect(TDisconnectReason::EventTooLarge());
                        break;
                    }

                    default: {
                        TSession& session = GetSession(record);
                        if (record->Callback) { // register callback coming along with the message
                            session.ReceiveCallbacks[record->Ev->Sender] = std::move(record->Callback);
                        }
                        session.Serializer.Push(std::move(record->Ev));
                        // A compressed session also wants new data while its writes are in flight: serialized
                        // early, it can be compressed before the socket becomes idle.
                        if (!session.WritePending || (session.XdcSocket && !session.XdcWritePending)
                                || session.Compressor) {
                            TouchedSessions.PushBack(&session);
                        }
                        break;
                    }
                }
            }

            ////////////////////////////////////////////////////////////////////////////////////////////////////////////
            // monitoring

            void ProcessMonRequest(TSession& session, NMon::TEvHttpInfoRes::TPtr ev) {
                TStringOutput str(const_cast<TString&>(static_cast<NMon::TEvHttpInfoRes*>(ev->Get())->Answer));
                session.RenderHtml(str, Engine.DeadPeerTimeout, Engine.PingPeriod);
                Engine.Client->Send(std::unique_ptr<IEventHandle>(ev.Release()));
            }

            ////////////////////////////////////////////////////////////////////////////////////////////////////////////
            // io_uring completion handlers

            bool ProcessCompletions() {
                bool progress = false;
                i64 completionsProcessedAtOnce = 0;
                for (ui32 ringIdx = 0; ringIdx < Rings.size(); ++ringIdx) {
                    auto& slot = Rings[ringIdx];
                    io_uring_cqe *cqes[CqeBatchSize];
                    while (const unsigned n = io_uring_peek_batch_cqe(&slot.Ring, cqes, CqeBatchSize)) {
                        progress = true; // we did something with the queues
                        for (unsigned i = 0; i < n; ++i) {
                            DispatchCompletion(*cqes[i], ringIdx);
                        }
                        io_uring_cq_advance(&slot.Ring, n);
                        completionsProcessedAtOnce += n;
                        if (n < CqeBatchSize) {
                            break;
                        }
                    }
                }
                if (completionsProcessedAtOnce) {
                    CompletionsProcessedAtOnce->Collect(completionsProcessedAtOnce, 1u);
                }
                return progress;
            }

            void DispatchCompletion(io_uring_cqe& cqe, ui32 ringIdx) {
                auto *session = reinterpret_cast<TSession*>(uintptr_t(cqe.user_data) & ~uintptr_t(kOpMask));
                Y_ABORT_UNLESS(!(cqe.flags & IORING_CQE_F_MORE)); // not expecting multiple completions
                const auto op = static_cast<EOperationType>(cqe.user_data & kOpMask);
                switch (op) {
                    case kOpEvent:
                        Y_DEBUG_ABORT_UNLESS(session == nullptr);
                        Y_DEBUG_ABORT_UNLESS(cqe.res == sizeof(EventFdReadBuffer));
                        PutEventReadRequest();
                        break;

                    case kOpRead:
                        Y_DEBUG_ABORT_UNLESS(session != nullptr);
                        Y_DEBUG_ABORT_UNLESS(session->ReadPendingRingIdx != -1);
                        session->ReadPendingRingIdx = -1;
                        DispatchRead(*session, cqe.res, cqe.flags, ringIdx);
                        break;

                    case kOpWrite:
                        Y_DEBUG_ABORT_UNLESS(session != nullptr);
                        DispatchWrite(*session, cqe.res, /*xdc=*/ false);
                        break;

                    case kOpXdcRead:
                        Y_DEBUG_ABORT_UNLESS(session != nullptr);
                        Y_DEBUG_ABORT_UNLESS(session->XdcReadPendingRingIdx != -1);
                        session->XdcReadPendingRingIdx = -1;
                        DispatchXdcRead(*session, cqe.res);
                        break;

                    case kOpXdcWrite:
                        Y_DEBUG_ABORT_UNLESS(session != nullptr);
                        DispatchWrite(*session, cqe.res, /*xdc=*/ true);
                        break;

                    case kOpTimer:
                        Y_DEBUG_ABORT_UNLESS(session == nullptr);
                        DispatchTimer();
                        PutTimer();
                        break;

                    case kOpCancel:
                        // Original op completes with -ECANCELED; the cancel SQE itself needs no action.
                        break;

                    case kOpProvideBuffers:
                        // Legacy pool recycle completed; nothing else to do (failure just leaks one slot).
                        break;
                }
                ++*CQEProcessed;
            }

            void DispatchTimer() {
                const ui64 now = GetCycleCountFast();

                for (auto& session : Sessions) {
                    if (session->Terminated || session->MigrateTargetShard != ShardIdx) {
                        continue;
                    }

                    LWPROBE(SessionQueue, reinterpret_cast<ui64>(session.get()), session->IncomingSeqNo.load(),
                        session->ExpectedSeqNo, session->PendingRecordsHeap.size(),
                        session->PendingRecordsHeap.empty() ? 0 : session->PendingRecordsHeap.front().SeqNo,
                        session->Serializer.IsTrafficPending());
                    LWPROBE(SessionIO, reinterpret_cast<ui64>(session.get()), session->BytesSent,
                        session->Deserializer.GetWireBytesMain(), session->UnsentBytes, session->XdcUnsentBytes,
                        session->ReadPending, session->WritePending,
                        session->XdcReadPending, session->XdcWritePending);
                    // Anything arriving from the peer -- payload, ping request, ping response -- counts as
                    // proof of life; when nothing has for the whole timeout, the link is declared dead. The
                    // peer keeps the stream flowing either by pinging us or by answering our pings, so this
                    // works on both sides of the connection.
                    if (now - session->LastInputActivityTimestamp >= Engine.DeadPeerTimeoutCycles) {
                        ++*DeadPeersDetected;
                        session->Disconnect(TDisconnectReason::DeadPeer());
                        continue;
                    }

                    if (session->SendPings && session->PingRequestSentTimestamp == 0 &&
                            now - session->LastPingSentTimestamp >= Engine.PingPeriodCycles) {
                        session->SendPingRequest(now);
                        TouchedSessions.PushBack(session.get());
                    }
                }

                // Rebalancing is far less urgent than liveness, so it runs on its own, coarser period to
                // limit churn under short load spikes.
                if (++TicksSinceRebalance >= TicksPerRebalance) {
                    TicksSinceRebalance = 0;
                    MaybeOffload();
                }
            }

            void MaybeOffload() {
                if (Engine.Shards.size() < 2 || Sessions.size() < 2 || Load.BusyFraction() < OffloadBusyThreshold) {
                    return;
                }

                ui32 bestTarget = ShardIdx;
                ui32 bestBusy = Max<ui32>();
                for (ui32 i = 0; i < Engine.Shards.size(); ++i) {
                    if (i == ShardIdx) {
                        continue;
                    }
                    if (const ui32 busy = Engine.ShardLoads[i].BusyFraction(); busy < bestBusy) {
                        bestBusy = busy;
                        bestTarget = i;
                    }
                }
                if (bestTarget == ShardIdx || bestBusy > StealBusyThreshold) {
                    return;
                }

                TSession *candidate = nullptr;
                for (auto& session : Sessions) {
                    if (session->IsMigratable(ShardIdx)) {
                        candidate = session.get();
                        break;
                    }
                }
                if (!candidate) {
                    return;
                }

                candidate->MigrateTargetShard = bestTarget;
                LWPROBE(IO, reinterpret_cast<ui64>(candidate), "migrate-start", false,
                    (candidate->WritePending ? 1 : 0) | (candidate->XdcWritePending ? 2 : 0),
                    candidate->UnsentBytes + candidate->XdcUnsentBytes);

                if (candidate->ReadPending) {
                    CancelOp(*candidate, kOpRead, candidate->ReadPendingRingIdx);
                }
                if (candidate->XdcReadPending) {
                    CancelOp(*candidate, kOpXdcRead, candidate->XdcReadPendingRingIdx);
                }
                if (candidate->SecureSocket && candidate->WritePending) {
                    CancelOp(*candidate, kOpWrite, candidate->PreferredRingIdx);
                }
                if (candidate->XdcSecureSocket && candidate->XdcWritePending) {
                    CancelOp(*candidate, kOpXdcWrite, candidate->PreferredRingIdx);
                }

                TouchedSessions.PushBack(candidate);
            }

            void CancelOp(TSession& session, EOperationType op, int ringIdx) {
                Y_DEBUG_ABORT_UNLESS(ringIdx != -1);
                io_uring_sqe *sqe = GetSQE(&session, kOpCancel, ringIdx);
                Y_ABORT_UNLESS(sqe, "failed to obtain cancel SQE");
                const ui64 targetUserData = reinterpret_cast<uintptr_t>(&session) | op;
                io_uring_prep_cancel64(sqe, targetUserData, 0);
            }

            bool MaybeFinishMigrate(TSession& session) {
                if (session.MigrateTargetShard == ShardIdx || session.ReadPending || session.WritePending
                        || session.XdcReadPending || session.XdcWritePending || session.Terminated) {
                    return false;
                }

                // Drop the fixed-file binding on this shard before handing the session off; the destination
                // rebinds in its EvRegisterSession handler. Safe: no ops are in flight.
                UnbindSessionFixedFile(session);
                // The list belongs to this worker; the destination links the session again when it is touched.
                session.UnlinkFromCompression();

                auto it = Sessions.find(&session);
                Y_DEBUG_ABORT_UNLESS(it != Sessions.end());
                auto node = Sessions.extract(it);
                Y_DEBUG_ABORT_UNLESS(node);

                ++*SessionsMigratedOut;
                LWPROBE(IO, reinterpret_cast<ui64>(&session), "migrate-complete", false, session.MigrateTargetShard,
                    session.UnsentBytes + session.XdcUnsentBytes);
                Engine.Shards[session.MigrateTargetShard]->AcceptMigrated(std::move(node.value()));

                return true;
            }

            static bool& SecurePendingFlag(TSession& session, bool xdc, bool read) {
                return xdc
                    ? (read ? session.XdcReadPending : session.XdcWritePending)
                    : (read ? session.ReadPending : session.WritePending);
            }

            static EOperationType SecureOperation(bool xdc, bool read) {
                return xdc
                    ? (read ? kOpXdcRead : kOpXdcWrite)
                    : (read ? kOpRead : kOpWrite);
            }

            io_uring_sqe* GetSecureSQE(TSession& session, bool xdc, bool read) {
                return GetSQE(&session, SecureOperation(xdc, read), session.PreferredRingIdx);
            }

            void SubmitSecureRetry(TSession& session, bool xdc, bool read) {
                io_uring_sqe *sqe = GetSecureSQE(session, xdc, read);
                Y_ABORT_UNLESS(sqe);
                io_uring_prep_nop(sqe);
                SecurePendingFlag(session, xdc, read) = true;
                LWPROBE(IO, reinterpret_cast<ui64>(&session), read ? "tls-read-retry-submit" : "tls-retry-submit", xdc, 0,
                    xdc ? session.XdcUnsentBytes : session.UnsentBytes);
            }

            void SubmitSecurePoll(TSession& session, bool xdc, bool read) {
                auto *socket = xdc ? session.XdcSecureSocket : session.SecureSocket;
                Y_ABORT_UNLESS(socket);
                Y_ABORT_UNLESS(!socket->WantRead() || !socket->WantWrite());
                const unsigned events = socket->WantRead() ? POLLIN
                    : socket->WantWrite() ? POLLOUT
                    : read ? POLLIN : POLLOUT;

                io_uring_sqe *sqe = GetSecureSQE(session, xdc, read);
                Y_ABORT_UNLESS(sqe);
                const int fixed = xdc ? session.XdcFixedFileIndex : session.FixedFileIndex;
                io_uring_prep_poll_add(sqe, fixed >= 0 ? fixed : static_cast<int>(*socket), events);
                if (fixed >= 0) {
                    sqe->flags |= IOSQE_FIXED_FILE;
                }
                SecurePendingFlag(session, xdc, read) = true;
                LWPROBE(IO, reinterpret_cast<ui64>(&session), "tls-poll-submit", xdc, events,
                    xdc ? session.XdcUnsentBytes : session.UnsentBytes);
            }

            void ApplyMainRead(TSession& session, size_t num, const char *poolData = nullptr) {
                *BytesReceived += num;

                session.ReceiveCycles = 0;
                session.EventsReceivedCallback = 0;
                session.EventsReceivedActorSystem = 0;
                ACTIVITY(&ApplyBytesReadTotalTime) {
                    // Remember the last input for dead-peer detection.
                    session.LastInputActivityTimestamp = LastActivitySwitchTimestamp;
                    if (poolData) {
                        session.ApplyBytesReadCopy(poolData, num, MinReadBufferSize, &Codec);
                        ++*ReadsToPool;
                    } else {
                        session.ApplyBytesRead(num, &Codec);
                        ++*ReadsToBuffer;
                    }

                    LastActivitySwitchTimestamp += session.ReceiveCycles;
                    *ReceiveCallbackTotalTime += session.ReceiveCycles * Freq;
                    if (const ui64 n = session.EventsReceivedCallback) {
                        *EventsReceivedCallback += n;
                    }
                    if (const ui64 n = session.EventsReceivedActorSystem) {
                        *EventsReceivedActorSystem += n;
                    }
                }
            }

            void MaybeIssueSecureRead(TSession& session) {
                auto& socket = *session.SecureSocket;
                TMutableContiguousSpan span = session.GetReadSpan();
                TString err;
                ssize_t res;
                do {
                    res = socket.Recv(span.data(), span.size(), &err);
                } while (res == -EINTR);

                if (res > 0) {
                    ApplyMainRead(session, res);
                    if (session.Terminated) {
                        return;
                    }
                    if (socket.HasPending()) {
                        SubmitSecureRetry(session, false, true);
                    } else {
                        SubmitSecurePoll(session, false, true);
                    }
                } else if (res == -EAGAIN || res == -EWOULDBLOCK) {
                    SubmitSecurePoll(session, false, true);
                } else if (res == 0) {
                    session.Disconnect(TDisconnectReason::EndOfStream());
                } else {
                    session.Disconnect(TDisconnectReason::FromErrno(-res));
                }
            }

            void DispatchSecureRead(TSession& session, i32 res, bool xdc) {
                // TLS completions are readiness or immediate-retry notifications; actual decryption happens
                // when the touched session is processed.
                if (!session.Terminated && res < 0 && res != -ECANCELED) {
                    if (res == -EAGAIN) {
                        ++*ReadUnavail;
                    } else {
                        session.Disconnect(TDisconnectReason::FromErrno(-res));
                    }
                }
                LWPROBE(IO, reinterpret_cast<ui64>(&session), "tls-read-complete", xdc, res,
                    xdc ? session.XdcUnsentBytes : session.UnsentBytes);
                TouchedSessions.PushBack(&session);
            }

            void DispatchRead(TSession& session, i32 res, ui32 cqeFlags, ui32 ringIdx) {
                Y_DEBUG_ABORT_UNLESS(session.ReadPending);
                session.ReadPending = false;

                if (session.SecureSocket) {
                    return DispatchSecureRead(session, res, false);
                }

                LWPROBE(IO, reinterpret_cast<ui64>(&session), "read-complete", false, res, session.UnsentBytes);

                TRingSlot& slot = Rings[ringIdx];

                unsigned poolBid = 0;
                char *poolData = nullptr;
                if (cqeFlags & IORING_CQE_F_BUFFER) {
                    poolBid = cqeFlags >> IORING_CQE_BUFFER_SHIFT;
                    Y_ABORT_UNLESS(poolBid < slot.PoolBufCount);
                    poolData = slot.PoolMemory + static_cast<size_t>(poolBid) * MinReadBufferSize;
                }

                if (session.Terminated) {
                    // teardown in progress: don't retry the read or re-arm; just let the session drain toward erasure below
                } else if (res == -ECANCELED) {
                    // cancelled without migrate (should be rare); re-arm unless terminating
                } else if (res == -EAGAIN) {
                    ++*ReadUnavail;
                } else if (res == -ENOBUFS) {
                    // no pool buffer available: allocate buffer for ordinary read and retry
                    ++*ReadsNoBufs;
                    session.GetReadSpan();
                } else if (res < 0) {
                    session.Disconnect(TDisconnectReason::FromErrno(-res));
                } else if (res == 0) {
                    session.Disconnect(TDisconnectReason::EndOfStream());
                } else {
                    ApplyMainRead(session, res, poolData);
                }

                if (poolData) { // recycle processed pool entry, if any
                    if (slot.BufRingEnabled) {
                        const int mask = io_uring_buf_ring_mask(slot.BufRingEntries);
                        io_uring_buf_ring_add(slot.BufRing, poolData, MinReadBufferSize, poolBid, mask, 0);
                        io_uring_buf_ring_advance(slot.BufRing, 1);
                    } else {
                        // Legacy path: re-provide via SQE on the owning ring (completed as kOpProvideBuffers).
                        io_uring_sqe *sqe = GetSQE(nullptr, kOpProvideBuffers, ringIdx);
                        Y_ABORT_UNLESS(sqe);
                        io_uring_prep_provide_buffers(sqe, poolData, MinReadBufferSize, 1, slot.BufGroupId, poolBid);
                    }
                }

                TouchedSessions.PushBack(&session);
            }

            void MaybeIssueReadForSession(TSession& session) {
                if (session.ReadPending || session.Terminated || session.MigrateTargetShard != ShardIdx) {
                    return;
                }
                if (session.SecureSocket) {
                    return MaybeIssueSecureRead(session);
                }

                auto& slot = Rings[session.PreferredRingIdx];
                io_uring_sqe *sqe = GetSQE(&session, kOpRead, session.PreferredRingIdx);
                Y_ABORT_UNLESS(sqe);

                TMutableContiguousSpan span(nullptr, MinReadBufferSize);

                if (session.ReadTarget.AtMinimum() && slot.ProvidedBuffersEnabled && session.ReadBuffer.empty()) {
                    // we're reading into automatically located pool buffer
                    sqe->flags |= IOSQE_BUFFER_SELECT;
                    sqe->buf_group = slot.BufGroupId;
                    Y_DEBUG_ABORT_UNLESS(span.size());
                    io_uring_prep_read(sqe, *session.Socket, span.data(), span.size(), -1);
                } else {
                    // we're reading into session's ReadBuffer, so we need to possibly allocate buffer and get its read span
                    span = session.GetReadSpan();
                    Y_DEBUG_ABORT_UNLESS(span.size());
                    PrepNonSeekableRead(sqe, *session.Socket, span.data(), span.size(), &session.ReadIov);
                }

                if (session.FixedFileIndex >= 0) {
                    sqe->fd = session.FixedFileIndex;
                    sqe->flags |= IOSQE_FIXED_FILE;
                }

                session.ReadPending = true;
                LWPROBE(IO, reinterpret_cast<ui64>(&session), "read-submit", false, span.size(), session.UnsentBytes);
            }

            void ApplyWrite(TSession& session, size_t num, bool xdc) {
                *BytesSent += num;
                ACTIVITY(&ApplyBytesWrittenTotalTime) {
                    session.ApplyBytesWritten(num, xdc, &EventToWireTimeVec);
                    for (const ui64 time : EventToWireTimeVec) {
                        EventToWireTime->Collect(time * Freq, 1u);
                    }
                    EventToWireTimeVec.clear();
                }
                *DestroyEventsTotalTime += Engine.Client->GetAndResetDestroyEventsCycles() * Freq;
            }

            void DispatchWrite(TSession& session, i32 res, bool xdc) {
                bool& pending = xdc ? session.XdcWritePending : session.WritePending;
                const bool secure = xdc ? session.XdcSecureSocket : session.SecureSocket;
                Y_ABORT_UNLESS(pending);
                pending = false;

                if (session.Terminated) {
                    // teardown in progress: don't retry the write or re-arm; just let the session drain toward erasure below
                } else if (res == -ECANCELED) {
                    // we should probably restart operation
                } else if (res == -EAGAIN) {
                    ++*WriteUnavail;
                } else if (res < 0) {
                    session.Disconnect(TDisconnectReason::FromErrno(-res));
                } else if (secure) {
                    // The TLS operation is retried when the touched session is processed.
                } else if (res == 0) {
                    session.Disconnect(TDisconnectReason::EndOfStream());
                } else {
                    ApplyWrite(session, res, xdc);
                }

                LWPROBE(IO, reinterpret_cast<ui64>(&session), secure ? "tls-write-complete" : "write-complete", xdc, res,
                    xdc ? session.XdcUnsentBytes : session.UnsentBytes);
                TouchedSessions.PushBack(&session);
            }

            void SerializeOutgoing(TSession& session, size_t mainLimit, size_t xdcLimit) {
                if (!session.CanSerialize()) {
                    return;
                }
                ACTIVITY(&SerializeTotalTime) {
                    session.Serialize(MinWriteBufferSize, MaxWriteBufferSize, mainLimit, xdcLimit);
                    if (session.Terminated) {
                        return;
                    }
                    const ui64 serializeEventTime = session.Serializer.GetSerializeEventTime();
                    LastActivitySwitchTimestamp += serializeEventTime;
                    *SerializeEventTotalTime += serializeEventTime * Freq;
                    *BytesCopied += session.Serializer.GetBytesCopied();
                    *BytesAliased += session.Serializer.GetBytesAliased();
                }
            }

            void MaybeIssueWriteForSession(TSession& session) {
                if (session.Terminated || session.MigrateTargetShard != ShardIdx) {
                    return;
                }
                if (session.Compressor) {
                    return IssueCompressedWrites(session);
                }
                SerializeOutgoing(session, Max<size_t>(), Max<size_t>());
                if (session.Terminated) {
                    return;
                }
                SubmitReadyWrites(session);
            }

            void SubmitWrite(TSession& session, bool xdc) {
                if (auto *socket = xdc ? session.XdcSecureSocket : session.SecureSocket) {
                    const iovec& iov = (xdc ? session.XdcIov : session.Iov)[0];
                    Y_ABORT_UNLESS((xdc ? session.XdcIovLen : session.IovLen) == 1);
                    TString err;
                    ssize_t res;
                    do {
                        res = socket->Send(iov.iov_base, iov.iov_len, &err);
                    } while (res == -EINTR);

                    if (res > 0) {
                        ApplyWrite(session, res, xdc);
                        SubmitSecureRetry(session, xdc, false);
                    } else if (res == -EAGAIN || res == -EWOULDBLOCK) {
                        SubmitSecurePoll(session, xdc, false);
                    } else if (res == 0) {
                        session.Disconnect(TDisconnectReason::EndOfStream());
                    } else {
                        session.Disconnect(TDisconnectReason::FromErrno(-res));
                    }
                    LWPROBE(IO, reinterpret_cast<ui64>(&session), "tls-write", xdc, res,
                        xdc ? session.XdcUnsentBytes : session.UnsentBytes);
                    return;
                }

                io_uring_sqe *sqe = GetSQE(&session, xdc ? kOpXdcWrite : kOpWrite, session.PreferredRingIdx);
                Y_ABORT_UNLESS(sqe);
                const int fixed = xdc ? session.XdcFixedFileIndex : session.FixedFileIndex;
                const auto& socket = xdc ? session.XdcSocket : session.Socket;
                io_uring_prep_writev(sqe, fixed >= 0 ? fixed : static_cast<int>(*socket),
                    xdc ? session.XdcIov : session.Iov, xdc ? session.XdcIovLen : session.IovLen, NonSeekableOffset);
                if (fixed >= 0) {
                    sqe->flags |= IOSQE_FIXED_FILE;
                }
                (xdc ? session.XdcWritePending : session.WritePending) = true;
                LWPROBE(IO, reinterpret_cast<ui64>(&session), "write-submit", xdc,
                    xdc ? session.XdcBytesToWriteLastTime : session.BytesToWriteLastTime,
                    xdc ? session.XdcUnsentBytes : session.UnsentBytes);
            }

            void IssueCompressedWrites(TSession& session) {
                TV2CompressedOutput& compressor = *session.Compressor;
                SubmitReadyWrites(session);
                if (session.Terminated) {
                    return;
                }
                if (!session.WritePending && !session.XdcWritePending) {
                    // Bound the work before the first write and leave room for a second batch on either socket.
                    if (session.OutgoingSpans.empty()) {
                        const auto firstBatch = [&](size_t window) {
                            return Min<size_t>(MinWriteBufferSize, window / 2);
                        };
                        SerializeOutgoing(session, firstBatch(session.SerializeWindow.GetMainSize()),
                            firstBatch(session.SerializeWindow.GetXdcSize()));
                        if (session.Terminated) {
                            return;
                        }
                    }
                    const auto before = compressor.GetStats();
                    if (const size_t bytes = compressor.StageRaw(session.OutgoingSpans, session.XdcOutgoingSpans, MinWriteBufferSize)) {
                        AccountCompressionStats(before, compressor.GetStats());
                        LWPROBE(IO, reinterpret_cast<ui64>(&session), "stage-raw", false, bytes, session.UnsentBytes);
                        SubmitReadyWrites(session);
                    }
                }
                if (!session.Terminated && (session.WritePending || session.XdcWritePending)
                        && !session.IsLinkedForCompression()
                        && (!session.OutgoingSpans.empty() || session.CanSerialize())) {
                    CompressionSessions.PushBack(&session);
                }
            }

            void SubmitReadyWrites(TSession& session) {
                // Preparing main first grants XDC credit through the PUSHes covered by that write.
                if (!session.WritePending && session.PrepareIovec()) {
                    SubmitWrite(session, false);
                }
                if (session.Terminated) {
                    return;
                }
                if (!session.XdcWritePending && session.XdcSocket && session.PrepareXdcIovec()) {
                    SubmitWrite(session, true);
                }
            }

            void DispatchXdcRead(TSession& session, i32 res) {
                Y_ABORT_UNLESS(session.XdcReadPending);
                session.XdcReadPending = false;

                if (session.XdcSecureSocket) {
                    return DispatchSecureRead(session, res, true);
                }

                LWPROBE(IO, reinterpret_cast<ui64>(&session), "read-complete", true, res, session.XdcUnsentBytes);

                if (session.Terminated) {
                } else if (res == -ECANCELED) {
                } else if (res == -EAGAIN) {
                    ++*ReadUnavail;
                } else if (res < 0) {
                    session.Disconnect(TDisconnectReason::FromErrno(-res));
                } else if (res == 0) {
                    session.Disconnect(TDisconnectReason::EndOfStream());
                } else {
                    *BytesReceived += res;
                    session.LastInputActivityTimestamp = LastActivitySwitchTimestamp;
                    // the kernel filled the iovecs behind MSan's back, mark received bytes as initialized
                    for (size_t i = 0, remain = res; remain; ++i) {
                        const size_t n = Min(remain, session.XdcReadIov[i].iov_len);
                        NSan::Unpoison(session.XdcReadIov[i].iov_base, n);
                        remain -= n;
                    }
                    session.TryProtocol([&] {
                        session.Deserializer.CommitXdcBytes(res, &session, session.SessionId, &Codec);
                    });
                }

                TouchedSessions.PushBack(&session);
            }

            void MaybeIssueXdcReadForSession(TSession& session) {
                if (!session.XdcSocket) {
                    // The peer framed XDC destinations on a session we have no second socket for, so
                    // nothing will ever fill them and every channel involved would stall silently.
                    // Negotiation is symmetric, so this only happens if the peer is misbehaving.
                    if (session.Deserializer.HasXdcReadPending() && !session.Terminated) {
                        session.Disconnect(TDisconnectReason::FormatError());
                    }
                    return;
                }
                if (session.XdcReadPending || session.Terminated || session.MigrateTargetShard != ShardIdx) {
                    return;
                }
                if (!session.Deserializer.HasXdcReadPending()) {
                    return;
                }

                TIoVec tmp[MaxSpansPerWrite];
                const size_t n = session.Deserializer.PrepareXdcReadv(tmp,
                    session.XdcSecureSocket ? 1 : MaxSpansPerWrite, MaxXdcReadBytes);
                if (!n) {
                    return;
                }
                for (size_t i = 0; i < n; ++i) {
                    session.XdcReadIov[i] = {
                        .iov_base = tmp[i].Data,
                        .iov_len = tmp[i].Size,
                    };
                }

                if (session.XdcSecureSocket) {
                    auto& socket = *session.XdcSecureSocket;
                    TString err;
                    ssize_t res;
                    do {
                        res = socket.Recv(session.XdcReadIov[0].iov_base, session.XdcReadIov[0].iov_len, &err);
                    } while (res == -EINTR);

                    if (res > 0) {
                        *BytesReceived += res;
                        session.LastInputActivityTimestamp = LastActivitySwitchTimestamp;
                        NSan::Unpoison(session.XdcReadIov[0].iov_base, res);
                        session.TryProtocol([&] {
                            session.Deserializer.CommitXdcBytes(res, &session, session.SessionId, &Codec);
                        });
                        if (session.Terminated || !session.Deserializer.HasXdcReadPending()) {
                            return;
                        }
                        if (socket.HasPending()) {
                            SubmitSecureRetry(session, true, true);
                        } else {
                            SubmitSecurePoll(session, true, true);
                        }
                    } else if (res == -EAGAIN || res == -EWOULDBLOCK) {
                        SubmitSecurePoll(session, true, true);
                    } else if (res == 0) {
                        session.Disconnect(TDisconnectReason::EndOfStream());
                    } else {
                        session.Disconnect(TDisconnectReason::FromErrno(-res));
                    }
                    return;
                }

                io_uring_sqe *sqe = GetSQE(&session, kOpXdcRead, session.PreferredRingIdx);
                Y_ABORT_UNLESS(sqe);
                const int fdOrIndex = session.XdcFixedFileIndex >= 0
                    ? session.XdcFixedFileIndex
                    : static_cast<int>(*session.XdcSocket);
                io_uring_prep_readv(sqe, fdOrIndex, session.XdcReadIov, n, NonSeekableOffset);
                if (session.XdcFixedFileIndex >= 0) {
                    sqe->flags |= IOSQE_FIXED_FILE;
                }
                session.XdcReadPending = true;
            }

            ////////////////////////////////////////////////////////////////////////////////////////////////////////////
            // commands from outer threads

            TSession& GetSession(TIncomingEventQueue::TRecord *record) {
                TSession *ptr = reinterpret_cast<TSession*>(record->Conn);
                Y_ABORT_UNLESS(Sessions.find(ptr) != Sessions.end());
                return *ptr;
            }

            // Frees an unregistered session once it has no io_uring operation in flight. It is unsafe to
            // erase earlier because any pending read/write completion references the session by raw pointer.
            void MaybeEraseSession(TSession& session) {
                if (session.UnregisterRequested && !session.ReadPending && !session.WritePending
                        && !session.XdcReadPending && !session.XdcWritePending) {
                    // Release the fixed-file slot while the socket is still alive, then drop the session
                    // (which closes the fd via TStreamSocket's destructor).
                    UnbindSessionFixedFile(session);
                    auto it = Sessions.find(&session);
                    Y_ABORT_UNLESS(it != Sessions.end());
                    Sessions.erase(it);
                }
            }
        };

        std::vector<std::unique_ptr<TShard>> Shards;
        std::vector<TShardLoad> ShardLoads;
        std::atomic_uint64_t NextShardIdx;

        NMonitoring::TDynamicCounterPtr UringCounters;

    public:
        TUringEngine(TIntrusivePtr<TInterconnectProxyCommon> common)
            : Common(std::move(common))
            , ChecksumEvents(Common->Settings.V2.ChecksumEvents)
            , DeadPeerTimeout(CalculateDeadPeerTimeout(Common->Settings))
            , PingPeriod(CalculatePingPeriod(Common->Settings, DeadPeerTimeout))
            , TickPeriod(CalculateTickPeriod(PingPeriod))
            , DeadPeerTimeoutCycles(DurationToCycles(DeadPeerTimeout))
            , PingPeriodCycles(DurationToCycles(PingPeriod))
            , CompressionSettings(MakeCompressionSenderSettings(Common->Settings.V2))
            , UringCounters(Common->MonCounters->GetSubgroup("subsystem", "uring"))
        {
            const auto& v2 = Common->Settings.V2;
            ShardLoads = std::vector<TShardLoad>(v2.Threads);
            Shards.reserve(v2.Threads);
            for (ui32 i = 0; i < v2.Threads; ++i) {
                Shards.push_back(std::make_unique<TShard>(*this,
                    i, // shardIdx
                    UringCounters->GetSubgroup("shard", "0" /*ToString(i)*/),
                    v2,
                    ShardLoads[i],
                    v2.ShareRingsAmongThreads && !Shards.empty() ? Shards.front().get() : nullptr));
            }
            for (auto& shard : Shards) {
                shard->Start();
            }
        }

        ~TUringEngine() {
            Stop();
        }

        void SetClient(IUringEngineClientPtr client) override {
            Y_ABORT_UNLESS(client);
            Y_ABORT_UNLESS(!Client);
            Client = std::move(client);
            Client->Start(TUringEnginePtr(this));
        }

        ui64 Register(TIntrusivePtr<NInterconnect::TStreamSocket> socket, const TActorId& sessionActorId,
                TScopeId peerScopeId, std::function<void(TDisconnectReason)> onDisconnectCallback,
                bool sendPings, std::shared_ptr<std::atomic<int64_t>> clockSkew,
                std::shared_ptr<std::atomic<uint64_t>> pingRTT,
                TIntrusivePtr<NInterconnect::TStreamSocket> xdcSocket, TV2CompressionMode compression) override {
            if (Stopping) {
                return 0; // engine is shutting down; caller treats 0 as a failed registration and terminates
            }
            Y_ABORT_UNLESS(Client);

            // Prefer the currently least-loaded shard (in-process signal); fall back to round-robin.
            ui32 shardIdx = NextShardIdx++ % Shards.size();
            ui32 bestBusy = ShardLoads[shardIdx].BusyFraction();
            for (ui32 i = 0; i < ShardLoads.size(); ++i) {
                if (const ui32 busy = ShardLoads[i].BusyFraction(); busy < bestBusy) {
                    bestBusy = busy;
                    shardIdx = i;
                }
            }

            const auto& v2 = Common->Settings.V2;
            const ui32 tcpBuf = Common->Settings.TCPSocketBufferSize;
            const ui32 maxSerializeWindowSize = ClampIoSize(v2.MinSerializeWindowSize,
                v2.MaxSerializeWindowSize, tcpBuf);
            const ui32 maxReadBufferSize = ClampIoSize(v2.MinReadBufferSize, v2.MaxReadBufferSize, tcpBuf);

            auto session = std::make_unique<TSession>(shardIdx, std::move(socket), sessionActorId,
                ChecksumEvents, peerScopeId, std::move(onDisconnectCallback), *Client, sendPings,
                std::move(clockSkew), std::move(pingRTT), std::move(xdcSocket), compression.Main);
            session->ReadTarget = TReadTarget(v2.MinReadBufferSize, maxReadBufferSize);
            session->MainScratch = TScratchTarget(v2.MinWriteBufferSize, v2.MaxWriteBufferSize);
            session->XdcScratch = TScratchTarget(v2.MinWriteBufferSize, v2.MaxWriteBufferSize);
            session->SerializeWindow = TSerializeWindow(v2.MinSerializeWindowSize, maxSerializeWindowSize,
                /*hasXdc=*/ bool(session->XdcSocket));
            if (compression.Main) {
                // There is nothing to carry XDC blocks without the second socket.
                compression.Xdc = compression.Xdc && session->XdcSocket;
                session->Compressor = std::make_unique<TV2CompressedOutput>(compression, CompressionSettings);
                session->Deserializer.EnableCompression(compression);
            }
            const ui64 conn = reinterpret_cast<ui64>(session.get());
            Shards[shardIdx]->Register(std::move(session));
            return conn;
        }

        TShard& GetShard(ui64 conn) const {
            // OwnerShard is the indirection for dynamic mapping: stable conn handle, mutable owner.
            return *Shards[reinterpret_cast<TSession*>(conn)->OwnerShard.load(std::memory_order_acquire)];
        }

        void Send(ui64 conn, std::unique_ptr<IEventHandle> ev, TIntrusivePtr<IReceiveCallback> replyCallback) override {
            // Sessions may still forward events during actor-system teardown (DeferPreStop runs Stop() before
            // executor threads are joined), so drop rather than abort. Checking Stopping before touching the
            // shard/conn keeps this safe: Stop() only joins workers, it never frees shards or sessions.
            if (Stopping) {
                return;
            }
            GetShard(conn).Send(conn, std::move(ev), std::move(replyCallback));
        }

        void Unregister(ui64 conn) override {
            if (Stopping) {
                return;
            }
            GetShard(conn).Unregister(conn);
        }

        void RegisterReceiveCallback(ui64 conn, TActorId localActorId, TIntrusivePtr<IReceiveCallback> callback) override {
            if (Stopping) {
                return;
            }
            GetShard(conn).RegisterReceiveCallback(conn, localActorId, std::move(callback));
        }

        void Stop() override {
            // Quiesce the reaper/worker threads (so no completion is posted to a torn-down actor system) but
            // keep shards and their registered sessions alive: executor threads may still be running and may
            // call in with live conn pointers. The memory is released later in the destructor, once the actor
            // system is fully stopped and no more calls can arrive.
            if (!Stopping.exchange(true)) {
                for (auto& shard : Shards) {
                    shard->Stop();
                }
                if (Client) {
                    Client->Stop();
                }
                // Common holds this engine, so keeping a reference to it here would make the pair
                // unreclaimable. The workers are joined by now and nothing dereferences Common past this
                // point (all of its data the engine needs is cached in const members).
                Common.Reset();
            }
        }

        void IssueMonRequest(ui64 conn, NMon::TEvHttpInfoRes::TPtr ev) override {
            GetShard(conn).IssueMonRequest(conn, std::move(ev));
        }

        ui64 GetTotalOutputQueueSize(ui64 conn) override {
            return reinterpret_cast<TSession*>(conn)->TotalOutputQueueSize.load(std::memory_order_relaxed);
        }
    };

    TUringEnginePtr CreateUringEngine(TIntrusivePtr<TInterconnectProxyCommon> common) {
        if (!TUringContext::IsAvailable()) {
            return nullptr;
        }
        Y_ABORT_UNLESS(common);
        Y_ABORT_UNLESS(common->MonCounters);
        return MakeIntrusive<TUringEngine>(std::move(common));
    }

} // namespace NActors
