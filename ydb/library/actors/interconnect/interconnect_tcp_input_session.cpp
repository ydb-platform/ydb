#include "interconnect_tcp_session.h"
#include "interconnect_tcp_proxy.h"
#include "v2_event_serializer.h"
#include "xdc_limits.h"
#include "rdma/events.h"
#include "rdma/mem_pool.h"
#include <ydb/library/actors/core/probes.h>
#include <ydb/library/actors/util/datetime.h>
#include <ydb/library/actors/wilson/wilson_process_epoch.h>

#include <google/protobuf/arena.h>

#include <cstddef>
#include <variant>

#define YDB_LOG_THIS_FILE_COMPONENT ::NActorsServices::INTERCONNECT_SESSION

#define YDB_LOG_THIS_FILE_COMPONENT ::NActorsServices::INTERCONNECT_SESSION

namespace NActors {
    LWTRACE_USING(ACTORLIB_PROVIDER);

    static constexpr size_t RdmaReadCredArenaSize = 512;

    void TReceiveContext::TPerChannelContext::PrepareCatchBuffer() {
        size_t bytesToCatch = FetchOffset;
        for (auto it = XdcBuffers.begin(), end = it + FetchIndex; it != end; ++it) {
            bytesToCatch += it->size();
        }

        XdcCatchBuffer = TRcBuf::Uninitialized(bytesToCatch);
        XdcCatchBytesRead = 0;
    }

    void TReceiveContext::TPerChannelContext::ApplyCatchBuffer() {
        if (auto buffer = std::exchange(XdcCatchBuffer, {})) {
            Y_ABORT_UNLESS(XdcCatchBytesRead >= buffer.size());

            const size_t offset = XdcCatchBytesRead % buffer.size();
            const char *begin = buffer.data();
            const char *mid = begin + offset;
            const char *end = begin + buffer.size();
            Y_DEBUG_ABORT_UNLESS(begin <= mid && mid < end);

            TRope rope;
            rope.Insert(rope.End(), TRcBuf(TRcBuf::Piece, mid, end, buffer));
            if (begin != mid) {
                rope.Insert(rope.End(), TRcBuf(TRcBuf::Piece, begin, mid, buffer));
            }

            DropFront(&rope, buffer.size());
        } else {
            Y_DEBUG_ABORT_UNLESS(!XdcCatchBytesRead);
        }
    }

    int TReceiveContext::TPerChannelContext::FetchBuffers(ui16 channel, size_t numBytes,
            std::deque<std::tuple<ui16, TMutableContiguousSpan>>& outQ) {
        Y_DEBUG_ABORT_UNLESS(numBytes);
        auto it = XdcBuffers.begin() + FetchIndex;
        for (;;) {
            if (it == XdcBuffers.end()) {
                return -1;
            }
            Y_DEBUG_ABORT_UNLESS(it != XdcBuffers.end());
            const TMutableContiguousSpan span = it->SubSpan(FetchOffset, numBytes);
            outQ.emplace_back(channel, span);
            numBytes -= span.size();
            FetchOffset += span.size();
            if (FetchOffset == it->size()) {
                ++FetchIndex;
                ++it;
                FetchOffset = 0;
            }
            if (!numBytes) {
                break;
            }
        }
        return 0;
    }

    static bool NeedReallocateRdma(const NInterconnect::NRdma::TMemRegionSlice& region, ui32 copySizeThreshold) {
        return !region.Empty() && region.GetSize() < copySizeThreshold;
    }

    static void ReallocPayload(TRope& rope, ui32 copySizeThreshold) {
        for (TRope::TIterator it = rope.Begin(); it != rope.End(); ++it) {
            TRcBuf& chunk = it.GetChunk();
            const auto& region = NInterconnect::NRdma::TryExtractFromRcBuf(chunk);
            if (NeedReallocateRdma(region, copySizeThreshold)) {
                chunk = TRcBuf::Copy(chunk.GetContiguousSpan(), chunk.Headroom(), chunk.Tailroom());
            }
        }
    }

    TReceiveContext::TPerChannelContext::ScheduleRdmaReadRequestsResult TReceiveContext::TPerChannelContext::ScheduleRdmaReadRequests(
        const NActorsInterconnect::TRdmaCreds& creds, NInterconnect::NRdma::ICq::TPtr cq, TActorId notify, ui16 channel)
    {
        using namespace NInterconnect::NRdma;
        auto& pendingEvent = PendingEvents.back();

        // In most cases we will have one wr per cred
        std::unique_ptr<IIbVerbsBuilder> verbsBuilder = CreateIbVerbsBuilder(creds.CredsSize());

        // Resume writing at the offset saved when credentials for this payload were split across RDMA_READ commands.
        ui32 mrOffset = pendingEvent.RdmaBufferOffset;

        TMonotonic curTime = TMonotonic::Now();
        auto reply = [notify, channel, curTime](NActors::TActorSystem* as, TEvRdmaIoDone* ioDone) {
            TEvRdmaReadDone* rdmaReadDone = NActors::NewEvent<TEvRdmaReadDone>(std::unique_ptr<TEvRdmaIoDone>(ioDone), curTime, channel);
                as->Send(IEventHandle::Create(notify, TActorId(), rdmaReadDone));
        };

        if (!creds.CredsSize()) {
            // Nothing to read.
            return TRdmaReadReqOk{};
        }

        if (pendingEvent.RdmaBuffers.empty()) {
            return TRdmaReadReqFormatError{};
        }

        auto curMemReg = pendingEvent.RdmaBuffers.front();

        for (const auto& cred : creds.GetCreds()) {

            ui32 credOffset = 0;
            struct {
                ui64 Address;
                ui64 Size;
                ui32 Rkey;
            } credCopy {
                .Address = cred.GetAddress(),
                .Size = cred.GetSize(),
                .Rkey = cred.GetRkey(),
            };
            do {
                if (pendingEvent.RdmaBuffers.empty() || mrOffset >= curMemReg.GetSize()) {
                    return TRdmaReadReqFormatError{};
                }

                credCopy.Address = cred.GetAddress() + credOffset;
                credCopy.Size = std::min(cred.GetSize() - credOffset, (ui64)curMemReg.GetSize() - mrOffset);

                // We need to capture qp to guarantee it will be alive until we have rdma reads inflight
                // QP is part of TRdmaReadContext which is captured here
                auto cb = [readCtx = pendingEvent.RdmaReadContext, size=credCopy.Size, reply, curMemReg](NActors::TActorSystem* as, TEvRdmaIoDone* ioDone) {
                    if (!ioDone->IsSuccess()) {
                        reply(as, ioDone);
                        return;
                    }

                    size_t before = readCtx->SizeLeft.fetch_sub(size, std::memory_order_relaxed);
                    Y_ABORT_UNLESS(before >= size);
                    if (before == size) {
                        reply(as, ioDone);
                    } else {
                        delete ioDone; // Clean up the event
                    }
                    Y_UNUSED(curMemReg);
                };

                verbsBuilder->AddReadVerb(
                    reinterpret_cast<char*>(curMemReg.GetAddr()) + mrOffset,
                    curMemReg.GetLKey(pendingEvent.RdmaReadContext->Qp->GetDeviceIndex()),
                    reinterpret_cast<void*>(credCopy.Address),
                    credCopy.Rkey,
                    credCopy.Size,
                    std::move(cb)
                );

                mrOffset += credCopy.Size;
                credOffset += credCopy.Size;

                if (mrOffset == curMemReg.GetSize()) {  // section finished
                    pendingEvent.RdmaBuffers.pop_front();
                    mrOffset = 0;
                    if (pendingEvent.RdmaBuffers.empty()) {
                        break;
                    } else {
                        curMemReg = pendingEvent.RdmaBuffers.front();
                    }
                }
            } while (credOffset < cred.GetSize());
        }

        pendingEvent.RdmaBufferOffset = mrOffset;

        auto err = cq->DoWrBatchAsync(pendingEvent.RdmaReadContext->Qp, std::move(verbsBuilder));
        if (err) {
            return *err;
        }
        return TRdmaReadReqOk{};
    }

    void TReceiveContext::TPerChannelContext::DropFront(TRope *from, size_t numBytes) {
        Y_DEBUG_ABORT_UNLESS(from || !XdcCatchBuffer);

        size_t n = numBytes;
        for (auto& pendingEvent : PendingEvents) {
            const size_t numBytesInEvent = Min(n, pendingEvent.XdcSizeLeft);
            pendingEvent.XdcSizeLeft -= numBytesInEvent;
            n -= numBytesInEvent;
            if (!n) {
                break;
            }
        }

        while (numBytes) {
            Y_DEBUG_ABORT_UNLESS(!XdcBuffers.empty());
            auto& front = XdcBuffers.front();
            if (from) {
                from->ExtractFrontPlain(front.data(), Min(numBytes, front.size()));
            }
            if (numBytes < front.size()) {
                front = front.SubSpan(numBytes, Max<size_t>());
                if (!FetchIndex) { // we are sending this very buffer, adjust sending offset
                    Y_DEBUG_ABORT_UNLESS(numBytes <= FetchOffset);
                    FetchOffset -= numBytes;
                }
                break;
            } else {
                numBytes -= front.size();
                Y_DEBUG_ABORT_UNLESS(FetchIndex);
                --FetchIndex;
                XdcBuffers.pop_front();
            }
        }
    }

    TInputSessionTCP::TInputSessionTCP(TInterconnectProxyCommon::TPtr common,
            NInterconnect::NRdma::TQueuePair::TPtr qp, NInterconnect::NRdma::ICq::TPtr cq)
        : TActor<TInputSessionTCP>(&TInputSessionTCP::WorkingState)
        , Common(std::move(common))
        , RdmaQp(std::move(qp))
        , RdmaCq(std::move(cq))
    {
    }

    void TInputSessionTCP::StartRecieve(const TActorId& sessionId, TIntrusivePtr<NInterconnect::TStreamSocket> socket,
            TIntrusivePtr<NInterconnect::TStreamSocket> xdcSocket, TIntrusivePtr<TReceiveContext> context,
            std::shared_ptr<IInterconnectMetrics> metrics, ui32 nodeId, ui64 lastConfirmed,
            TDuration deadPeerTimeout, TSessionParams params) {
        TraceConnectionEpoch = 0;
        SessionId = sessionId;
        Socket = std::move(socket);
        XdcSocket = std::move(xdcSocket);
        Context = std::move(context);
        NodeId = nodeId;
        Params = std::move(params);
        ConfirmedByInput = lastConfirmed;
        Metrics = std::move(metrics);
        DeadPeerTimeout = deadPeerTimeout;

        Y_ABORT_UNLESS(Context);
        Y_ABORT_UNLESS(Socket);
        Y_ABORT_UNLESS(SessionId);
        Y_ABORT_UNLESS(!Params.UseExternalDataChannel == !XdcSocket);

        Metrics->SetClockSkewMicrosec(0);

        Context->UpdateInFlight = false;
        Context->NextUpdatePending = false;

        // ensure that we do not spawn new session while the previous one is still alive
        auto sessions = ++Context->NumInputSessions;
        Y_ABORT_UNLESS(sessions == 1, "sessions# %" PRIu64, ui64(sessions));

        // calculate number of bytes to catch
        for (auto& context : Context->ChannelArray) {
            context.PrepareCatchBuffer();
        }
        for (auto& [channel, context] : Context->ChannelMap) {
            context.PrepareCatchBuffer();
        }

        UsageHisto.fill(0);
        InputTrafficArray.fill(0);

        XXH3_64bits_reset(&XxhashXdcState);

        SetPrefix(YDB_LOG_CREATE_MESSAGE(
                {"selfActorKind", "InputSession"},
                {"selfActorId", SelfId()},
                {"nodeId", NodeId}));

        // Dead-peer watchdog and session-side periodic ping are a single logical user-space liveness mechanism.
        // They must be switched off together; otherwise one actor may still assume legacy liveness while the
        // other already relies on kernel keepalive/user-timeout.
        //
        // UseKernelLivenessMode() intentionally mirrors the condition in TInterconnectSessionTCP.
        if (!UseKernelLivenessMode()) {
            Schedule(DeadPeerTimeout, NActors::NewEvent<TEvCheckDeadPeer>());
        }
        if (RdmaQp) {
            YDB_LOG_DEBUG("InputSession created, rdma qp",
                {"logPrefix", LogPrefix},
                {"marker", "ICRDMA"},
                {"num", RdmaQp->GetQpNum()});
        } else {
            YDB_LOG_DEBUG("InputSession created",
                {"logPrefix", LogPrefix},
                {"marker", "ICIS01"});
        }
        LastReceiveTimestamp = TActivationContext::Monotonic();
        OnStartRecieveReady();
        TActivationContext::Send(new IEventHandle(EvResumeReceiveData, 0, SelfId(), {}, nullptr, 0));
    }

    void TInputSessionTCP::OnStartRecieveReady() {
    }



    TInterconnectSessionRdma::TInterconnectSessionRdma(
        TInterconnectProxyTCP* const proxy,
        NInterconnect::NRdma::TQueuePair::TPtr rdmaQp,
        NInterconnect::NRdma::ICq::TPtr rdmaCq)
        : TInputSessionTCP(proxy->Common, std::move(rdmaQp), std::move(rdmaCq))
    {
        UnsafeBecome(&TInterconnectSessionRdma::SyncStateFunc);
    };

    bool TInterconnectSessionRdma::ToSyncMode(TActorId syncActor, NInterconnect::NRdma::ICq::TPtr& cq) noexcept {
        ui32 qpNum = RdmaQp->GetQpNum();
        if (!cq->RegisterQpAsync(qpNum, SelfId())) {
            return false;
        }
        SyncActor = syncActor;
        DeregisterCb = [cq, qpNum]() {
            cq->DeregisterQpAsync(qpNum);
        };
        return true;
    }

    void TInterconnectSessionRdma::ToTransitionMode() noexcept {
        Become(&TInterconnectSessionRdma::TransitionStateFunc);
    }

    void TInterconnectSessionRdma::PassAway() {
        if (auto deregister = std::exchange(DeregisterCb, {})) {
            deregister();
        }
        TInputSessionTCP::PassAway();
    }

    void TInterconnectSessionRdma::AbortPreInit() noexcept {
        RdmaQp->ToErrorState();
        PassAway();
    }

    void TInterconnectSessionRdma::HandleSrqSyncState(NInterconnect::NRdma::TEvRdmaIoReceiveDone::TPtr& ev) {
        TlsActivationContext->Send(ev->Forward(SyncActor));
    }

    void TInterconnectSessionRdma::OnStartRecieveReady() {
        Become(&TInterconnectSessionRdma::TransitionStateFunc);
        TActivationContext::Send(new IEventHandle(EvProcessEarlyRdmaRecvs, 0, SelfId(), {}, nullptr, 0));
    }

    void TInterconnectSessionRdma::ProcessEarlyRdmaRecvs() {
        while (!EarlyRdmaRecvs.empty()) {
            auto pending = std::move(EarlyRdmaRecvs.front());
            EarlyRdmaRecvs.pop_front();
            if (!ProcessWorkingEvent(pending)) {
                return;
            }
        }
        Become(&TInterconnectSessionRdma::WorkingState);
    }

    void TInterconnectSessionRdma::HandleSrqTransitionState(NInterconnect::NRdma::TEvRdmaIoReceiveDone::TPtr& ev) {
        EarlyRdmaRecvs.emplace_back(ev.Release());
    }

    STATEFN(TInputSessionTCP::WorkingState) {
        ProcessWorkingEvent(ev);
    }

    bool TInputSessionTCP::ProcessWorkingEvent(TAutoPtr<IEventHandle>& ev) {
        std::unique_ptr<IEventBase> termEv;

        if (Context->Terminated) {
            PassAway();
            return false;
        }

        const bool poisonPill = ev->GetTypeRewrite() == TEvents::TSystem::PoisonPill;
        try {
            WorkingStateImpl(ev);
        } catch (const TExReestablishConnection& ex) {
            YDB_LOG_DEBUG("ReestablishConnection",
                {"logPrefix", LogPrefix},
                {"marker", "ICIS09"},
                {"reason", ex.Reason});
            termEv = NActors::MakeEventUnique<TEvSocketDisconnect>(std::move(ex.Reason));
        } catch (const TExDestroySession& ex) {
            YDB_LOG_DEBUG("DestroySession",
                {"logPrefix", LogPrefix},
                {"marker", "ICIS13"},
                {"reason", ex.Reason});
            termEv.reset(TInterconnectSessionTCP::NewEvTerminate(std::move(ex.Reason)));
        }

        if (termEv) {
            --Context->NumInputSessions;
            Send(SessionId, termEv.release());
            PassAway();
            Socket.Reset();
            return false;
        }

        return !poisonPill;
    }

    void TInputSessionTCP::CloseInputSession() {
        CloseInputSessionRequested = true;
        ReceiveDataTCP(true);
    }

    void TInputSessionTCP::Handle(TEvPollerReady::TPtr ev) {
        auto *msg = ev->Get();

        bool useful = false;
        bool writeBlocked = false;

        if (msg->Socket == Socket) {
            useful = std::exchange(Context->MainReadPending, false);
            writeBlocked = Context->MainWriteBlocked;
        } else if (msg->Socket == XdcSocket) {
            useful = std::exchange(Context->XdcReadPending, false);
            writeBlocked = Context->XdcWriteBlocked;
        }

        if (useful) {
            Metrics->IncUsefulReadWakeups();
        } else if (!ev->Cookie) {
            Metrics->IncSpuriousReadWakeups();
        }

        ReceiveDataTCP(!UseRdmaSendReceiveTransport() || msg->Socket == Socket);

        if (Params.Encryption && writeBlocked && ev->Sender != SessionId) {
            Send(SessionId, ev->Release().Release());
        }
    }

    void TInputSessionTCP::Handle(TEvPollerRegisterResult::TPtr ev) {
        auto *msg = ev->Get();
        if (msg->Socket == Socket) {
            PollerToken = std::move(msg->PollerToken);
        } else if (msg->Socket == XdcSocket) {
            XdcPollerToken = std::move(msg->PollerToken);
        }
        ReceiveDataTCP(!UseRdmaSendReceiveTransport() || msg->Socket == Socket);
    }

    void TInputSessionTCP::Handle(NInterconnect::NRdma::TEvRdmaReadDone::TPtr& ev) {
        if (!ev->Get()->Event->IsSuccess()) {
            YDB_LOG_ERROR("Rdma IO failed",
                {"logPrefix", LogPrefix},
                {"marker", "ICRDMA"},
                {"source", ev->Get()->Event->GetErrSource().data()},
                {"errCode", ev->Get()->Event->GetErrCode()});
            throw TExDestroySession({TDisconnectReason::RdmaError()});
        }
        TMonotonic cur = TMonotonic::Now();
        TDuration passed = cur - ev->Get()->ReadScheduledTs;
        Metrics->UpdateRdmaReadTimeHistogram(passed.MicroSeconds());
        ProcessEvents(GetPerChannelContext(ev->Get()->Channel));
    }

    void TInputSessionTCP::ReceiveDataMainChannelRdma(NInterconnect::NRdma::TEvRdmaIoReceiveDone::TPtr& ev) {
        if (!ev->Get()->IsSuccess()) {
            YDB_LOG_ERROR("RDMA RECEIVE failed",
                {"logPrefix", LogPrefix},
                {"marker", "ICRDMA"},
                {"source", ev->Get()->GetErrSource().data()},
                {"errCode", ev->Get()->GetErrCode()});
            throw TExDestroySession({TDisconnectReason::RdmaError()});
        }

        auto& received = std::get<NInterconnect::NRdma::TEvRdmaIoReceiveDone::TSuccess>(ev->Get()->Record).Buf;
        const size_t bytes = received.GetSize();
        if (bytes) {
            IncomingData.Insert(IncomingData.End(), std::move(received));
            Metrics->AddTotalBytesRead(bytes);
            BytesRdmaRecieved += bytes;
            LastReceiveTimestamp = TActivationContext::Monotonic();
        }

        ReceiveDataTCP(false);
    }

    void TInputSessionTCP::ReceiveDataTCP() {
        ReceiveDataTCP(!UseRdmaSendReceiveTransport());
    }

    void TInputSessionTCP::ReceiveDataTCP(bool readMainChannel) {
        ReadMainChannelRequested |= readMainChannel;

        TTimeLimit limit(GetMaxCyclesPerEvent());
        ui64 numDataBytes = 0;

        YDB_LOG_DEBUG("ReceiveData called",
            {"logPrefix", LogPrefix},
            {"marker", "ICIS02"});

        bool enoughCpu = true;
        bool progress = false;

        for (;;) {
            if (progress && limit.CheckExceeded()) {
                // we have hit processing time limit for this message, send notification to resume processing a bit later
                TActivationContext::Send(new IEventHandle(EvResumeReceiveData, 0, SelfId(), {}, nullptr, 0));
                enoughCpu = false;
                ++CpuStarvationEvents;
                break;
            }

            // clear iteration progress
            progress = false;

            // try to process already fetched part from IncomingData
            switch (State) {
                case EState::HEADER:
                    if (IncomingData.GetSize() < sizeof(TTcpPacketHeader_v2)) {
                        break;
                    } else {
                        ProcessHeader();
                        progress = true;
                        continue;
                    }

                case EState::PAYLOAD:
                    Y_DEBUG_ABORT_UNLESS(PayloadSize);
                    if (!IncomingData) {
                        break;
                    } else {
                        ProcessPayload(&numDataBytes);
                        progress = true;
                        continue;
                    }
            }

            // try to read more data into buffers
            if (ReadMainChannelRequested) {
                if (ReadMore()) {
                    progress = true;
                } else {
                    ReadMainChannelRequested = false;
                }
            }
            progress |= ReadXdc(&numDataBytes);

            if (!progress) { // no progress was made during this iteration
                PreallocateBuffers();
                break;
            }
        }

        if (enoughCpu) {
            SetEnoughCpu(true);
            StarvingInRow = 0;
        } else {
            SetEnoughCpu(++StarvingInRow < StarvingInRowForNotEnoughCpu);
        }

        // calculate ping time
        auto it = std::min_element(PingQ.begin(), PingQ.end());
        const TDuration ping = it != PingQ.end() ? *it : TDuration::Zero();

        // send update to main session actor if something valuable has changed
        if (!UpdateFromInputSession) {
            UpdateFromInputSession = THolder<TEvUpdateFromInputSession>(NActors::NewEvent<TEvUpdateFromInputSession>(ConfirmedByInput, numDataBytes, ping));
        } else {
            Y_ABORT_UNLESS(ConfirmedByInput >= UpdateFromInputSession->ConfirmedByInput);
            UpdateFromInputSession->ConfirmedByInput = ConfirmedByInput;
            UpdateFromInputSession->NumDataBytes += numDataBytes;
            UpdateFromInputSession->Ping = Min(UpdateFromInputSession->Ping, ping);
        }

        if (Context->UpdateInFlight || Context->NextUpdatePending) {
            Context->NextUpdatePending = true;
            Y_ABORT_UNLESS(UpdateFromInputSession);
        } else {
            Context->UpdateInFlight = true;
            Send(SessionId, UpdateFromInputSession.Release());
        }

        for (size_t channel = 0; channel < InputTrafficArray.size(); ++channel) {
            if (auto& value = InputTrafficArray[channel]) {
                Metrics->AddInputChannelsIncomingTraffic(channel, std::exchange(value, 0));
            }
        }
        for (auto& [channel, value] : std::exchange(InputTrafficMap, {})) {
            if (value) {
                Metrics->AddInputChannelsIncomingTraffic(channel, std::exchange(value, 0));
            }
        }
    }

    void TInputSessionTCP::ProcessHeader() {
        TTcpPacketHeader_v2 header;
        const bool success = IncomingData.ExtractFrontPlain(&header, sizeof(header));
        Y_ABORT_UNLESS(success);
        PayloadSize = header.PayloadLength;
        const ui64 serial = header.Serial;
        const ui64 confirm = header.Confirm;
        if (!Params.Encryption) {
            ChecksumExpected = std::exchange(header.Checksum, 0);
            if (Params.UseXxhash) {
                XXH3_64bits_reset(&XxhashState);
                XXH3_64bits_update(&XxhashState, &header, sizeof(header));
                if (!PayloadSize) {
                    Checksum = XXH3_64bits_digest(&XxhashState);
                }
            } else {
                Checksum = Crc32cExtendMSanCompatible(0, &header, sizeof(header)); // start calculating checksum now
            }
            if (!PayloadSize && Checksum != ChecksumExpected) {
                YDB_LOG_ERROR("Payload checksum error",
                    {"logPrefix", LogPrefix},
                    {"marker", "ICIS10"});
                throw TExReestablishConnection{TDisconnectReason::ChecksumError()};
            }
        }
        if (PayloadSize >= 65536) {
            YDB_LOG_CRIT("Payload is way too big",
                {"logPrefix", LogPrefix},
                {"marker", "ICIS07"});
            throw TExDestroySession{TDisconnectReason::FormatError()};
        }
        if (ConfirmedByInput < confirm) {
            ConfirmedByInput = confirm;
            if (AtomicGet(Context->ControlPacketId) <= confirm && !NewPingProtocol) {
                ui64 sendTime = AtomicGet(Context->ControlPacketSendTimer);
                TDuration duration = CyclesToDuration(GetCycleCountFast() - sendTime);
                const auto durationUs = duration.MicroSeconds();
                if (UseRdmaSendReceiveTransport()) {
                    Metrics->UpdatePingTimeRdmaHistogram(durationUs);
                } else {
                    Metrics->UpdatePingTimeHistogram(durationUs);
                }
                PingQ.push_back(duration);
                if (PingQ.size() > 16) {
                    PingQ.pop_front();
                }
                AtomicSet(Context->ControlPacketId, 0ULL);
            }
        }
        if (PayloadSize) {
            const ui64 expectedMin = Context->GetLastPacketSerialToConfirm() + 1;
            const ui64 expectedMax = Context->LastProcessedSerial + 1;
            Y_DEBUG_ABORT_UNLESS(expectedMin <= expectedMax);
            if (CurrentSerial ? serial != CurrentSerial + 1 : (serial == 0 || serial > expectedMin)) {
                YDB_LOG_CRIT("Packet serial number mismatch",
                    {"logPrefix", LogPrefix},
                    {"marker", "ICIS06"},
                    {"serial", serial},
                    {"expectedMin", expectedMin},
                    {"expectedMax", expectedMax},
                    {"currentSerial", CurrentSerial});
                throw TExDestroySession{TDisconnectReason::FormatError()};
            }
            IgnorePayload = serial != expectedMax;
            CurrentSerial = serial;
            State = EState::PAYLOAD;
            Y_DEBUG_ABORT_UNLESS(!Payload);
        } else if (serial & TTcpPacketBuf::PingRequestMask) {
            Send(SessionId, NActors::NewEvent<TEvProcessPingRequest>(serial & ~TTcpPacketBuf::PingRequestMask));
        } else if (serial & TTcpPacketBuf::PingResponseMask) {
            const ui64 sent = serial & ~TTcpPacketBuf::PingResponseMask;
            const ui64 received = GetCycleCountFast();
            HandlePingResponse(CyclesToDuration(received - sent));
        } else if (serial & TTcpPacketBuf::ClockMask) {
            HandleClock(TInstant::MicroSeconds(serial & ~TTcpPacketBuf::ClockMask));
        }
        if (!PayloadSize) {
            ++PacketsReadFromSocket;
        }
    }

    void TInputSessionTCP::ProcessPayload(ui64 *numDataBytes) {
        const size_t numBytes = Min(PayloadSize, IncomingData.GetSize());
        IncomingData.ExtractFront(numBytes, &Payload);
        *numDataBytes += numBytes;
        PayloadSize -= numBytes;
        if (PayloadSize) {
            return; // there is still some data to receive in the Payload rope
        }
        InboundPacketQ.push_back(TInboundPacket{CurrentSerial, 0});
        State = EState::HEADER;
        if (!Params.Encryption) { // see if we are checksumming packet body
            for (const auto&& [data, size] : Payload) {
                if (Params.UseXxhash) {
                    XXH3_64bits_update(&XxhashState, data, size);
                } else {
                    Checksum = Crc32cExtendMSanCompatible(Checksum, data, size);
                }
            }
            if (Params.UseXxhash) {
                Checksum = XXH3_64bits_digest(&XxhashState);
            }
            if (Checksum != ChecksumExpected) { // validate payload checksum
                YDB_LOG_ERROR("Payload checksum error",
                    {"logPrefix", LogPrefix},
                    {"marker", "ICIS04"});
                throw TExReestablishConnection{TDisconnectReason::ChecksumError()};
            }
        }
        while (Payload) {
            // extract channel part header from the payload stream
            TChannelPart part;
            if (!Payload.ExtractFrontPlain(&part, sizeof(part))) {
                YDB_LOG_CRIT("Missing TChannelPart header in payload",
                    {"logPrefix", LogPrefix},
                    {"marker", "ICIS14"});
                throw TExDestroySession{TDisconnectReason::FormatError()};
            } else if (Payload.GetSize() < part.Size) {
                YDB_LOG_CRIT("Payload format error",
                    {"logPrefix", LogPrefix},
                    {"marker", "ICIS08"},
                    {"channelPart", part});
                throw TExDestroySession{TDisconnectReason::FormatError()};
            }

            const ui16 channel = part.GetChannel();
            auto& context = GetPerChannelContext(channel);
            auto& pendingEvent = context.PendingEvents.empty() || context.PendingEvents.back().EventData
                ? context.PendingEvents.emplace_back()
                : context.PendingEvents.back();

            if (part.IsXdc()) { // external data channel command packet
                XdcCommands.resize(part.Size);
                const bool success = Payload.ExtractFrontPlain(XdcCommands.data(), XdcCommands.size());
                Y_ABORT_UNLESS(success);
                ProcessXdcCommand(channel, context);
            } else if (IgnorePayload) { // throw payload out
                Payload.EraseFront(part.Size);
            } else if (!part.IsLastPart()) { // just ordinary inline event data
                Payload.ExtractFront(part.Size, &pendingEvent.InternalPayload);
            } else { // event final block
                TEventDescr2 v2;

                if (part.Size != sizeof(v2)) {
                    YDB_LOG_CRIT("Incorrect last part of an event",
                        {"logPrefix", LogPrefix},
                        {"marker", "ICIS11"});
                    throw TExDestroySession{TDisconnectReason::FormatError()};
                }

                const bool success = Payload.ExtractFrontPlain(&v2, sizeof(v2));
                Y_ABORT_UNLESS(success);

                pendingEvent.EventData = TEventData{
                    v2.Type,
                    v2.Flags,
                    v2.Recipient,
                    v2.Sender,
                    v2.Cookie,
                    NWilson::TTraceId(v2.TraceId),
                    v2.Checksum,
#if IC_FORCE_HARDENED_PACKET_CHECKS
                    v2.Len
#endif
                };

                Metrics->IncInputChannelsIncomingEvents(channel);
                // In case of rdma we call ProcessEvents from rdma io callback handler
                // and we need to process packet queue from ProcessEvents to make sure ack will be sent.
                // But LastProcessedSerial increasing here after ProcessEvents calls. So this violate invariant inside
                // ProcessInboundPacketQ
                // The simplest way to fix it - the flag which forbids to call ProcessInboundPacketQ if ProcessEvents
                // has been called here
                ProcessEvents(context, false);
            }

            const ui32 traffic = sizeof(part) + part.Size;
            if (channel < InputTrafficArray.size()) {
                InputTrafficArray[channel] += traffic;
            } else {
                InputTrafficMap[channel] += traffic;
            }
        }

        // mark packet as processed
        if (IgnorePayload) {
            Y_DEBUG_ABORT_UNLESS(CurrentSerial <= Context->LastProcessedSerial);
        } else {
            ++Context->LastProcessedSerial;
            Y_DEBUG_ABORT_UNLESS(CurrentSerial == Context->LastProcessedSerial);
        }
        XdcCatchStream.Ready = Context->LastProcessedSerial == CurrentSerial;
        ApplyXdcCatchStream();
        ProcessInboundPacketQ(0, 0);

        ++PacketsReadFromSocket;
        ++DataPacketsReadFromSocket;
        IgnoredDataPacketsFromSocket += IgnorePayload;
    }

    void TInputSessionTCP::UpdateInboundPacketQ(ui64& numXdcBytesRead, ui64& numRdmaBytesRead) {
        for (auto& packet: InboundPacketQ) {
            if (numXdcBytesRead == 0 && numRdmaBytesRead == 0) {
                break;
            }

            const size_t xdcBytes = Min(numXdcBytesRead, packet.XdcUnreadBytes);
            numXdcBytesRead -= xdcBytes;
            packet.XdcUnreadBytes -= xdcBytes;

            const size_t rdmaBytes = Min(numRdmaBytesRead, packet.RdmaUnreadBytes);
            numRdmaBytesRead -= rdmaBytes;
            packet.RdmaUnreadBytes -= rdmaBytes;
        }
    }

    void TInputSessionTCP::ProcessInboundPacketQ(ui64 numXdcBytesRead, ui64 numRdmaBytesRead) {
        UpdateInboundPacketQ(numXdcBytesRead, numRdmaBytesRead);

        for (; !InboundPacketQ.empty(); InboundPacketQ.pop_front()) {
            auto& front = InboundPacketQ.front();

            if (front.XdcUnreadBytes || front.RdmaUnreadBytes) { // we haven't finished this packet yet
                Y_ABORT_UNLESS(!numXdcBytesRead && !numRdmaBytesRead);
                break;
            }

            Y_DEBUG_ABORT_UNLESS(front.Serial + InboundPacketQ.size() - 1 <= Context->LastProcessedSerial,
                "front.Serial# %" PRIu64 " LastProcessedSerial# %" PRIu64 " InboundPacketQ.size# %zu",
                front.Serial, Context->LastProcessedSerial, InboundPacketQ.size());

            if (Context->GetLastPacketSerialToConfirm() < front.Serial && !Context->AdvanceLastPacketSerialToConfirm(front.Serial)) {
                throw TExReestablishConnection{TDisconnectReason::NewSession()};
            }
        }
    }

    TRcBuf TInputSessionTCP::AllocateRcBuf(ui64 size, ui64 headroom, ui64 tailroom, ui64 alignment, bool isRdma) {
        if (isRdma) {
            Y_ABORT_UNLESS(Common->RdmaMemPool, "RdmaMemPool is not initialized");
            auto buffer = Common->RdmaMemPool->AllocRcBuf(size + headroom + tailroom, NInterconnect::NRdma::IMemPool::EMPTY);
            if (!buffer) {
                return {};
            }
            buffer->TrimFront(size + tailroom);
            buffer->TrimBack(size);
            return buffer.value();
        } else {
            return AllocateXdcSectionBuffer(size, headroom, tailroom, alignment);
        }
    }

    void TInputSessionTCP::ProcessXdcCommand(ui16 channel, TReceiveContext::TPerChannelContext& context) {
        const char *ptr = XdcCommands.data();
        const char *end = ptr + XdcCommands.size();
        while (ptr != end) {
            switch (const auto cmd = static_cast<EXdcCommand>(*ptr++)) {
                case EXdcCommand::DECLARE_SECTION:
                case EXdcCommand::DECLARE_SECTION_INLINE:
                case EXdcCommand::DECLARE_SECTION_RDMA: {
                    // extract and validate command parameters
                    const ui64 headroom = NInterconnect::NDetail::DeserializeNumber(&ptr, end);
                    const ui64 size = NInterconnect::NDetail::DeserializeNumber(&ptr, end);
                    const ui64 tailroom = NInterconnect::NDetail::DeserializeNumber(&ptr, end);
                    const ui64 alignment = NInterconnect::NDetail::DeserializeNumber(&ptr, end);
                    if (headroom == Max<ui64>() || size == Max<ui64>() || tailroom == Max<ui64>() || alignment == Max<ui64>()) {
                        YDB_LOG_CRIT("XDC command format error",
                            {"logPrefix", LogPrefix},
                            {"marker", "ICIS00"});
                        throw TExDestroySession{TDisconnectReason::FormatError()};
                    }
                    if (!IsXdcSectionGeometryInRange(size, headroom, tailroom, alignment)) {
                        YDB_LOG_CRIT("XDC section geometry out of range",
                            {"logPrefix", LogPrefix},
                            {"marker", "ICIS20"},
                            {"size", size},
                            {"headroom", headroom},
                            {"tailroom", tailroom},
                            {"alignment", alignment});
                        throw TExDestroySession{TDisconnectReason::FormatError()};
                    }

                    if (!IgnorePayload) { // process command if packet is being applied
                        auto& pendingEvent = context.PendingEvents.back();
                        if (!FitsXdcDeclaredLimit(size, pendingEvent.DeclaredSize, EventMaxByteSize)) {
                            YDB_LOG_CRIT("XDC declared size exceeds the maximum event size",
                                {"logPrefix", LogPrefix},
                                {"marker", "ICIS21"},
                                {"declaredSize", pendingEvent.DeclaredSize},
                                {"size", size});
                            throw TExDestroySession{TDisconnectReason::FormatError()};
                        }
                        pendingEvent.DeclaredSize += size;
                        const bool isInline = cmd == EXdcCommand::DECLARE_SECTION_INLINE;
                        const bool isRdma = cmd == EXdcCommand::DECLARE_SECTION_RDMA;
                        pendingEvent.SerializationInfo.Sections.push_back(TEventSectionInfo{headroom, size, tailroom,
                            alignment, isInline, isRdma});

                        Y_ABORT_UNLESS(!isInline || Params.UseXdcShuffle);
                        if (!isInline) {
                            // allocate buffer and push it into the payload
                            auto buffer = AllocateRcBuf(size, headroom, tailroom, alignment, isRdma);
                            if (!buffer) {
                                YDB_LOG_CRIT("Unable to allocate rcbuf for section",
                                    {"logPrefix", LogPrefix},
                                    {"marker", "ICRDMA"},
                                    {"sz", size},
                                    {"useRdma", isRdma});
                                throw TExDestroySession{TDisconnectReason::FormatError()};
                            }
                            if (isRdma) {
                                if (size) {
                                    pendingEvent.RdmaBuffers.push_back(NInterconnect::NRdma::TryExtractFromRcBuf(buffer));
                                }
                                if (!pendingEvent.RdmaReadContext) {
                                    pendingEvent.RdmaReadContext = MakeIntrusive<TRdmaReadContext>(RdmaQp);
                                    pendingEvent.RdmaSize = 0;
                                }
                                pendingEvent.RdmaReadContext->SizeLeft += size;
                                pendingEvent.RdmaSize += size;
                            } else {
                                if (size) {
                                    context.XdcBuffers.push_back(buffer.GetContiguousSpanMut());
                                }
                                pendingEvent.XdcSizeLeft += size;
                                ++XdcSections;
                            }
                            pendingEvent.ExternalPayload.Insert(pendingEvent.ExternalPayload.End(), TRope(std::move(buffer)));
                        }
                    }
                    continue;
                }

                case EXdcCommand::PUSH_DATA:
                case EXdcCommand::PUSH_DATA_NO_CHECKSUMS: {
                    const size_t cmdLen = sizeof(ui16) + ((Params.Encryption || (cmd == EXdcCommand::PUSH_DATA_NO_CHECKSUMS)) ? 0 : sizeof(ui32));
                    if (static_cast<size_t>(end - ptr) < cmdLen) {
                        YDB_LOG_CRIT("XDC command format error",
                            {"logPrefix", LogPrefix},
                            {"marker", "ICIS18"});
                        throw TExDestroySession{TDisconnectReason::FormatError()};
                    }

                    const ui16 size = ReadUnaligned<ui16>(ptr);
                    if (!size) {
                        YDB_LOG_CRIT("XDC empty payload",
                            {"logPrefix", LogPrefix},
                            {"marker", "ICIS03"});
                        throw TExDestroySession{TDisconnectReason::FormatError()};
                    }

                    // HandleXdcChecksum is noop if Params.Encryption is set
                    if (!Params.Encryption) {
                        if (cmd == EXdcCommand::PUSH_DATA) {
                            const ui32 checksumExpected = ReadUnaligned<ui32>(ptr + sizeof(ui16));
                            XdcChecksumQ.emplace_back(size, checksumExpected);
                        }
                        else {
                            XdcChecksumQ.emplace_back(size, std::nullopt);
                        }
                    }

                    // account channel and number of bytes in XDC for this packet
                    auto& packet = InboundPacketQ.back();
                    packet.XdcUnreadBytes += size;

                    if (IgnorePayload) {
                        // this packet was already marked as 'processed', all commands had been executed, but we must
                        // parse XDC stream from this packet correctly
                        const bool apply = Context->GetLastPacketSerialToConfirm() < CurrentSerial &&
                            GetPerChannelContext(channel).XdcCatchBuffer;
                        XdcCatchStream.BytesPending += size;
                        XdcCatchStream.Markup.emplace_back(channel, apply, size);
                    } else {
                        // find buffers and acquire data buffer pointers
                        if (context.FetchBuffers(channel, size, XdcInputQ) == -1) {
                            YDB_LOG_CRIT("FetchBuffers: end of buffers",
                                {"logPrefix", LogPrefix},
                                {"marker", "ICIS28"});
                            throw TExDestroySession{TDisconnectReason::FormatError()};
                        }
                    }

                    ptr += cmdLen;
                    ++XdcRefs;
                    continue;
                }

                case NActors::EXdcCommand::RDMA_READ:
                case NActors::EXdcCommand::RDMA_READ_NO_CHECKSUMS: {
                    using namespace NInterconnect::NRdma;
                    if (!RdmaQp || !RdmaCq) {
                        YDB_LOG_CRIT("Unexpected XDC RDMA_READ command without RDMA QP",
                            {"logPrefix", LogPrefix},
                            {"marker", "ICIS22"});
                        throw TExDestroySession{TDisconnectReason::FormatError()};
                    }
                    TQueuePair& qp = *RdmaQp.get();
                    // Qp can be moved in to err (or init) state by output session actor (which is works on the same mailbox)
                    // some verbs implementations lost notifications in case of post WR on the QP with unexpected state so check state here
                    // allows to prevent such situations
                    TQueuePair::TQpState res = qp.GetState(false);
                    if (std::holds_alternative<TQueuePair::TQpErr>(res)) {
                        YDB_LOG_ERROR("Unable to get qp state",
                            {"logPrefix", LogPrefix},
                            {"marker", "ICRDMA"},
                            {"qpNum", qp.GetQpNum()},
                            {"err", std::get<TQueuePair::TQpErr>(res).Err});
                        throw TExDestroySession{TDisconnectReason::RdmaError()};
                    }
                    TQueuePair::TQpS* qpState = std::get_if<TQueuePair::TQpS>(&res);
                    Y_ABORT_UNLESS(qpState);
                    if (!TQueuePair::IsRtsState(*qpState)) {
                        YDB_LOG_ERROR("Qp is not ready, unable to submit rdma READ",
                            {"logPrefix", LogPrefix},
                            {"marker", "ICRDMA"},
                            {"qpNum", qp.GetQpNum()},
                            {"state", qpState->State});
                        throw TExDestroySession{TDisconnectReason::RdmaError()};
                    }

                    if (ptr + sizeof(ui16) > end) {
                        YDB_LOG_CRIT("XDC command format error, no cred size",
                            {"logPrefix", LogPrefix},
                            {"marker", "ICRDMA"});
                        throw TExDestroySession{TDisconnectReason::FormatError()};
                    }

                    const ui16 credsSerializedSize = ReadUnaligned<ui16>(ptr);
                    ptr += sizeof(ui16);
                    if (!credsSerializedSize) {
                        YDB_LOG_CRIT("XDC RDMA_READ command with zero size",
                            {"logPrefix", LogPrefix},
                            {"marker", "ICRDMA"});
                        throw TExDestroySession{TDisconnectReason::FormatError()};
                    }

                    if (ptr + credsSerializedSize + sizeof(ui32) > end) {
                        YDB_LOG_CRIT("XDC command format error, invalid cred data",
                            {"logPrefix", LogPrefix},
                            {"marker", "ICRDMA"});
                        throw TExDestroySession{TDisconnectReason::FormatError()};
                    }

                    alignas(std::max_align_t) char credsBuffer[RdmaReadCredArenaSize];
                    google::protobuf::Arena arena(credsBuffer, sizeof(credsBuffer));
                    auto* creds = google::protobuf::Arena::CreateMessage<NActorsInterconnect::TRdmaCreds>(&arena);
                    if (!creds->ParseFromArray(ptr, credsSerializedSize)) {
                        YDB_LOG_CRIT("XDC command format error, malformed RDMA credentials",
                            {"logPrefix", LogPrefix},
                            {"marker", "ICRDMA"});
                        throw TExDestroySession{TDisconnectReason::FormatError()};
                    }
                    ptr += credsSerializedSize;

                    if (cmd == EXdcCommand::RDMA_READ && Params.ChecksumRdmaEvent) {
                        context.PendingEvents.back().RdmaReadCumulativeCheckSum = ReadUnaligned<ui32>(ptr);
                    } else {
                        context.PendingEvents.back().RdmaReadCumulativeCheckSum = std::nullopt;
                    }

                    ptr += sizeof(ui32);
                    auto err = context.ScheduleRdmaReadRequests(*creds, RdmaCq, SelfId(), channel);
                    if (std::holds_alternative<TReceiveContext::TPerChannelContext::TRdmaReadReqFormatError>(err)) {
                        YDB_LOG_CRIT("RDMA_READ error: invalid receive buffer state",
                            {"logPrefix", LogPrefix},
                            {"marker", "ICIS22"});
                        throw TExDestroySession{TDisconnectReason::FormatError()};
                    } else if (std::holds_alternative<ICq::TBusy>(err)) {
                        YDB_LOG_CRIT("RDMA_READ error: can not allocate cq work request: busy",
                            {"logPrefix", LogPrefix},
                            {"marker", "ICIS20"});
                        throw TExDestroySession{TDisconnectReason::RdmaError()};
                    } else if (std::holds_alternative<ICq::TErr>(err)) {
                        YDB_LOG_CRIT("RDMA_READ error: can not allocate cq work request: error",
                            {"logPrefix", LogPrefix},
                            {"marker", "ICIS21"});
                        throw TExDestroySession{TDisconnectReason::RdmaError()};
                    }
                    auto& packet = InboundPacketQ.back();
                    for (const auto& cred : creds->GetCreds()) {
                        RdmaBytesReadScheduled += cred.GetSize();
                        RdmaWrReadScheduled++;
                        packet.RdmaUnreadBytes += cred.GetSize();
                    }
                    continue;
                }
            }

            YDB_LOG_CRIT("Unexpected XDC command",
                {"logPrefix", LogPrefix},
                {"marker", "ICIS15"});
            throw TExDestroySession{TDisconnectReason::FormatError()};
        }
    }

    void TInputSessionTCP::ProcessEvents(TReceiveContext::TPerChannelContext& context, bool processPacketQueue) {
        for (; !context.PendingEvents.empty(); context.PendingEvents.pop_front()) {
            auto& pendingEvent = context.PendingEvents.front();
            size_t rdmaSizeLeft = pendingEvent.RdmaReadContext ? pendingEvent.RdmaReadContext->SizeLeft.load() : 0;
            if (!pendingEvent.EventData || pendingEvent.XdcSizeLeft || rdmaSizeLeft) {
                break; // event is not ready yet
            }
            auto& descr = *pendingEvent.EventData;
            ui64 z = 0;

            UpdateInboundPacketQ(z, pendingEvent.RdmaSize);
            if (processPacketQueue) {
                ProcessInboundPacketQ(0,0);
            }

            std::optional<ui32> rdmaReadChecksum;
            if (pendingEvent.RdmaReadCumulativeCheckSum) {
                XXH3_state_t state;
                XXH3_64bits_reset(&state);

                auto externalIt = pendingEvent.ExternalPayload.Begin();
                auto consumeExternal = [&externalIt](size_t size, XXH3_state_t* checksumState) {
                    while (size) {
                        Y_ABORT_UNLESS(externalIt.Valid());
                        const size_t len = Min(size, externalIt.ContiguousSize());
                        if (checksumState) {
                            XXH3_64bits_update(checksumState, externalIt.ContiguousData(), len);
                        }
                        externalIt += len;
                        size -= len;
                    }
                };

                for (const auto& section : pendingEvent.SerializationInfo.Sections) {
                    if (!section.IsInline) {
                        consumeExternal(section.Size, section.IsRdmaCapable ? &state : nullptr);
                    }
                }

                rdmaReadChecksum = XXH3_64bits_digest(&state);
            }

            // create aggregated payload
            TRope payload;
            if (!pendingEvent.SerializationInfo.Sections.empty()) {
                // unshuffle inline and external payloads into single event content
                auto flushAccumulated = [&](TRope*& prev, size_t& accumSize) {
                    if (accumSize) {
                        prev->ExtractFront(accumSize, &payload);
                        accumSize = 0;
                    }
                };

                TRope *prev = nullptr;
                size_t accumSize = 0;
                for (const auto& s : pendingEvent.SerializationInfo.Sections) {
                    TRope *rope = s.IsInline
                        ? &pendingEvent.InternalPayload
                        : &pendingEvent.ExternalPayload;

                    if (s.IsInline && s.Alignment > 1 && s.Size) {
                        flushAccumulated(prev, accumSize);
                        auto it = rope->Begin();
                        const bool alreadyAligned = it.Valid()
                            && it.ContiguousSize() >= s.Size
                            && reinterpret_cast<uintptr_t>(it.ContiguousData()) % s.Alignment == 0;
                        if (alreadyAligned) {
                            rope->ExtractFront(s.Size, &payload);
                        } else {
                            // Headroom/tailroom are already handled when the section buffer is allocated; merging only
                            // sees the serialized bytes of size s.Size and must preserve alignment for inline sections.
                            TRcBuf buffer = AllocateRcBuf(s.Size, s.Headroom, s.Tailroom, s.Alignment, false);
                            const bool success = rope->ExtractFrontPlain(buffer.GetDataMut(), s.Size);
                            Y_ABORT_UNLESS(success);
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

                if (pendingEvent.InternalPayload || pendingEvent.ExternalPayload) {
                    YDB_LOG_CRIT("Unprocessed payload remains after shuffling",
                        {"logPrefix", LogPrefix},
                        {"marker", "ICIS19"},
                        {"descrType", descr.Type},
                        {"internalPayloadSize", pendingEvent.InternalPayload.size()},
                        {"externalPayloadSize", pendingEvent.ExternalPayload.size()});
                    Y_DEBUG_ABORT_UNLESS(false);
                    throw TExReestablishConnection{TDisconnectReason::FormatError()};
                }
            }

            // we add any remains of internal payload to the end
            if (auto& rope = pendingEvent.InternalPayload) {
                rope.ExtractFront(rope.size(), &payload);
            }
            // and ensure there is no unprocessed external payload
            Y_ABORT_UNLESS(!pendingEvent.ExternalPayload);

#if IC_FORCE_HARDENED_PACKET_CHECKS
            if (descr.Len != payload.GetSize()) {
                YDB_LOG_CRIT("Event length mismatch",
                    {"logPrefix", LogPrefix},
                    {"marker", "ICIS17"},
                    {"descrType", descr.Type},
                    {"expected", payload.GetSize()},
                    {"descrLen", descr.Len});
                throw TExReestablishConnection{TDisconnectReason::ChecksumError()};
            }
#endif

            ui32 checksum = 0;
            if (descr.Checksum) {
                for (const auto&& [data, size] : payload) {
                    checksum = Crc32cExtendMSanCompatible(checksum, data, size);
                }
                if (checksum != descr.Checksum) {
                    YDB_LOG_CRIT("Event checksum error",
                        {"logPrefix", LogPrefix},
                        {"marker", "ICIS05"},
                        {"descrType", descr.Type});
                    throw TExReestablishConnection{TDisconnectReason::ChecksumError()};
                }
            }
            if (rdmaReadChecksum) {
                if (*rdmaReadChecksum != *pendingEvent.RdmaReadCumulativeCheckSum) {
                    YDB_LOG_CRIT("Event rdma checksum error",
                        {"logPrefix", LogPrefix},
                        {"marker", "ICIS05"},
                        {"descrType", descr.Type});
                    throw TExReestablishConnection{TDisconnectReason::ChecksumError()};
                }
            }
            pendingEvent.SerializationInfo.IsExtendedFormat = descr.Flags & IEventHandle::FlagExtendedFormat;

            ReallocPayload(payload, Common->Settings.RdmaPayloadCopySizeThreshold);

            auto ev = std::make_unique<IEventHandle>(SessionId,
                descr.Type,
                descr.Flags & ~IEventHandle::FlagExtendedFormat,
                descr.Recipient,
                descr.Sender,
                MakeIntrusive<TEventSerializedData>(std::move(payload), std::move(pendingEvent.SerializationInfo)),
                descr.Cookie,
                Params.PeerScopeId,
                std::move(descr.TraceId));
            if (Common->EventFilter && !Common->EventFilter->CheckIncomingEvent(*ev, Common->LocalScopeId)) {
                Metrics->IncScopeErrors();
                YDB_LOG_CRIT("Event dropped due to scope error",
                    {"logPrefix", LogPrefix},
                    {"marker", "ICIC03"},
                    {"peerNodeId", NodeId},
                    {"peer", Metrics->GetHumanFriendlyPeerHostName().data()},
                    {"localScopeId", ScopeIdToString(Common->LocalScopeId).data()},
                    {"peerScopeId", ScopeIdToString(Params.PeerScopeId).data()},
                    {"descrType", descr.Type});
                ev.reset();
            }
            if (ev) {
                // Give the direct-session interface a chance to consume the event via a registered
                // receiver; otherwise fall back to normal actor-system delivery.
                NWilson::TSpan handoff;
                if (ev->TraceId && ev->TraceId.GetVerbosity() >= 15) {
                    handoff = NWilson::TSpan(15, NWilson::TTraceId(ev->TraceId),
                        "Interconnect.ReceiverHandoff", NWilson::EFlags::AUTO_END);
                }
                if (handoff) {
                    if (!TraceConnectionEpoch) {
                        TraceConnectionEpoch = RandomNumber<ui64>(Max<i64>()) + 1;
                    }
                    handoff.Attribute("ydb.process.epoch", static_cast<i64>(NWilson::GetProcessTraceEpoch()));
                    handoff.Attribute("ydb.ic.receive_connection_epoch", static_cast<i64>(TraceConnectionEpoch));
                    handoff.Attribute("ydb.ic.peer_node_id", static_cast<i64>(NodeId));
                    handoff.Attribute("ydb.ic.event_type", static_cast<i64>(descr.Type));
                    handoff.Attribute("ydb.ic.message_token", ev->TraceId.ToTraceresponseHeader());
                    handoff.Attribute("ydb.ic.source_x1", static_cast<i64>(ev->Sender.RawX1()));
                    handoff.Attribute("ydb.ic.source_x2", static_cast<i64>(ev->Sender.RawX2()));
                    handoff.Attribute("ydb.ic.recipient_x1", static_cast<i64>(ev->GetRecipientRewrite().RawX1()));
                    handoff.Attribute("ydb.ic.recipient_x2", static_cast<i64>(ev->GetRecipientRewrite().RawX2()));
                    handoff.Event("event reconstructed", {{"monotonic_us", static_cast<i64>(TMonotonic::Now().MicroSeconds())}});
                    ev->TraceId = handoff.GetTraceId();
                }
                TAutoPtr<IEventHandle> evPtr(ev.release());
                if (!Context->DirectSession->DeliverIncoming(evPtr)) {
                    const bool accepted = TActivationContext::Send(evPtr.Release());
                    if (handoff) {
                        handoff.Attribute("ydb.ic.delivery_route", TString("actor_system"));
                        handoff.Attribute("ydb.ic.actor_system_send_accepted", accepted);
                    }
                } else if (handoff) {
                    handoff.Attribute("ydb.ic.delivery_route", TString("direct_session"));
                }
                if (handoff) {
                    handoff.Event("receiver handoff returned", {{"monotonic_us", static_cast<i64>(TMonotonic::Now().MicroSeconds())}});
                    handoff.End();
                }
            }
        }
    }

    void TInputSessionTCP::HandleConfirmUpdate() {
        Y_ABORT_UNLESS(UpdateFromInputSession);
        Y_ABORT_UNLESS(!Context->UpdateInFlight);
        Y_ABORT_UNLESS(Context->NextUpdatePending);
        Context->UpdateInFlight = true;
        Context->NextUpdatePending = false;
        Send(SessionId, UpdateFromInputSession.Release());
    }

    ssize_t TInputSessionTCP::Read(NInterconnect::TStreamSocket& socket, const TPollerToken::TPtr& token,
            bool *readPending, const TIoVec *iov, size_t num) {
        for (;;) {
            ssize_t recvres = 0;
            TString err;
            LWPROBE_IF_TOO_LONG(SlowICReadFromSocket, ms) {
                do {
                    const ui64 begin = GetCycleCountFast();
                    if (num == 1) {
                        recvres = socket.Recv(iov->Data, iov->Size, &err);
                    } else {
                        recvres = socket.ReadV(reinterpret_cast<const iovec*>(iov), num);
                    }
                    const ui64 end = GetCycleCountFast();
                    Metrics->IncRecvSyscalls((end - begin) * 1'000'000 / GetCyclesPerMillisecond());
                } while (recvres == -EINTR);
            }

            YDB_LOG_DEBUG("Read",
                {"logPrefix", LogPrefix},
                {"marker", "ICIS12"},
                {"recvres", recvres},
                {"num", num},
                {"err", err.data()});

            if (recvres <= 0 || CloseInputSessionRequested) {
                if ((-recvres != EAGAIN && -recvres != EWOULDBLOCK) || CloseInputSessionRequested) {
                    TString message = CloseInputSessionRequested ? "connection closed by debug command"
                        : recvres == 0 ? "connection closed by peer"
                        : err ? err
                        : Sprintf("socket: %s", strerror(-recvres));

                    YDB_LOG_NOTICE_COMP(::NActorsServices::INTERCONNECT_NETWORK, message,
                        {"logPrefix", LogPrefix},
                        {"selfNodeId", ::NActors::TActivationContext::AsActorContext().SelfID.NodeId()},
                        {"peerNodeId", NodeId},
                    );

                    throw TExReestablishConnection{CloseInputSessionRequested ? TDisconnectReason::Debug() :
                        recvres == 0 ? TDisconnectReason::EndOfStream() : TDisconnectReason::FromErrno(-recvres)};
                } else if (token && !*readPending) {
                    if (socket.RequestReadNotificationAfterWouldBlock(*token)) {
                        continue; // can try again
                    } else {
                        *readPending = true;
                    }
                }
                return -1;
            }

            return recvres;
        }
    }

    constexpr ui64 GetUsageCountClearMask(size_t items, int bits) {
        ui64 mask = 0;
        for (size_t i = 0; i < items; ++i) {
            mask |= ui64(1 << bits - 2) << i * bits;
        }
        return mask;
    }

    bool TInputSessionTCP::ReadMore() {
        PreallocateBuffers();

        TStackVec<TIoVec, MaxBuffers> buffs;
        for (auto& item : Buffers) {
            buffs.push_back({item.GetDataMut(), item.size()});
            if (Params.Encryption) {
                break; // do not put more than one buffer in queue to prevent using ReadV
            }
#ifdef _win_
            break; // do the same thing for Windows build
#endif
        }

        ssize_t recvres = Read(*Socket, PollerToken, &Context->MainReadPending, buffs.data(), buffs.size());
        if (recvres == -1) {
            return false;
        }

        Y_ABORT_UNLESS(recvres > 0);
        Metrics->AddTotalBytesRead(recvres);
        BytesReadFromSocket += recvres;

        size_t numBuffersCovered = 0;

        while (recvres) {
            Y_ABORT_UNLESS(!Buffers.empty());
            auto& buffer = Buffers.front();
            const size_t bytes = Min<size_t>(recvres, buffer.size());
            recvres -= bytes;
            if (const size_t newSize = buffer.size() - bytes) {
                IncomingData.Insert(IncomingData.End(), TRcBuf(TRcBuf::Piece, buffer.data(), bytes, buffer));
                buffer.TrimFront(newSize);
            } else {
                IncomingData.Insert(IncomingData.End(), std::move(buffer));
                Buffers.pop_front();
            }
            ++numBuffersCovered;
        }

        if (Buffers.empty()) { // we have read all the data, increase number of buffers
            CurrentBuffers = Min(CurrentBuffers * 2, MaxBuffers);
        } else {
            Y_DEBUG_ABORT_UNLESS(numBuffersCovered);

            const size_t index = numBuffersCovered - 1;

            static constexpr ui64 itemMask = (1 << BitsPerUsageCount) - 1;

            const size_t word = index / ItemsPerUsageCount;
            const size_t offset = index % ItemsPerUsageCount * BitsPerUsageCount;

            if ((UsageHisto[word] >> offset & itemMask) == itemMask) { // time to shift
                for (ui64& w : UsageHisto) {
                    static constexpr ui64 mask = GetUsageCountClearMask(ItemsPerUsageCount, BitsPerUsageCount);
                    w = (w & mask) >> 1;
                }
            }
            UsageHisto[word] += ui64(1) << offset;

            while (CurrentBuffers > 1) {
                const size_t index = CurrentBuffers - 1;
                if (UsageHisto[index / ItemsPerUsageCount] >> index % ItemsPerUsageCount * BitsPerUsageCount & itemMask) {
                    break;
                } else {
                    --CurrentBuffers;
                }
            }
        }

        LastReceiveTimestamp = TActivationContext::Monotonic();

        return true;
    }

    bool TInputSessionTCP::ReadXdcCatchStream(ui64 *numDataBytes) {
        bool progress = false;

        while (XdcCatchStream.BytesPending) {
            if (!XdcCatchStream.Buffer) {
                XdcCatchStream.Buffer = TRcBuf::Uninitialized(64 * 1024);
            }

            const size_t numBytesToRead = Min<size_t>(XdcCatchStream.BytesPending, XdcCatchStream.Buffer.size());

            TIoVec iov{XdcCatchStream.Buffer.GetDataMut(), numBytesToRead};
            ssize_t recvres = Read(*XdcSocket, XdcPollerToken, &Context->XdcReadPending, &iov, 1);
            if (recvres == -1) {
                return progress;
            }

            HandleXdcChecksum({XdcCatchStream.Buffer.data(), static_cast<size_t>(recvres)});

            XdcCatchStream.BytesPending -= recvres;
            XdcCatchStream.BytesProcessed += recvres;
            *numDataBytes += recvres;
            BytesReadFromXdcSocket += recvres;

            // scatter read data
            const char *in = XdcCatchStream.Buffer.data();
            while (recvres) {
                Y_DEBUG_ABORT_UNLESS(!XdcCatchStream.Markup.empty());
                auto& [channel, apply, bytes] = XdcCatchStream.Markup.front();
                size_t bytesInChannel = Min<size_t>(recvres, bytes);
                bytes -= bytesInChannel;
                recvres -= bytesInChannel;

                if (apply) {
                    auto& context = GetPerChannelContext(channel);
                    while (bytesInChannel) {
                        const size_t offset = context.XdcCatchBytesRead % context.XdcCatchBuffer.size();
                        TMutableContiguousSpan out = context.XdcCatchBuffer.GetContiguousSpanMut().SubSpan(offset, bytesInChannel);
                        memcpy(out.data(), in, out.size());
                        context.XdcCatchBytesRead += out.size();
                        in += out.size();
                        bytesInChannel -= out.size();
                    }
                } else {
                    in += bytesInChannel;
                }

                if (!bytes) {
                    XdcCatchStream.Markup.pop_front();
                }
            }

            progress = true;
        }

        ApplyXdcCatchStream();

        return progress;
    }

    void TInputSessionTCP::ApplyXdcCatchStream() {
        if (!XdcCatchStream.Applied && XdcCatchStream.Ready && !XdcCatchStream.BytesPending) {
            Y_DEBUG_ABORT_UNLESS(XdcCatchStream.Markup.empty());

            auto process = [&](auto& context) {
                context.ApplyCatchBuffer();
                ProcessEvents(context);
            };
            for (auto& context : Context->ChannelArray) {
                process(context);
            }
            for (auto& [channel, context] : Context->ChannelMap) {
                process(context);
            }

            ProcessInboundPacketQ(XdcCatchStream.BytesProcessed, 0);

            XdcCatchStream.Buffer = {};
            XdcCatchStream.Applied = true;
        }
    }

    bool TInputSessionTCP::ReadXdc(ui64 *numDataBytes) {
        bool progress = ReadXdcCatchStream(numDataBytes);

        // exit if we have no work to do
        if (XdcInputQ.empty() || !XdcCatchStream.Applied) {
            return progress;
        }

        TStackVec<TIoVec, 64> buffs;
        size_t size = 0;
        for (auto& [channel, span] : XdcInputQ) {
            buffs.push_back(TIoVec{span.data(), span.size()});
            size += span.size();
            if (buffs.size() == 64 || size >= 1024 * 1024 || Params.Encryption) {
                break;
            }
        }

        ssize_t recvres = Read(*XdcSocket, XdcPollerToken, &Context->XdcReadPending, buffs.data(), buffs.size());
        if (recvres == -1) {
            return progress;
        }

        // calculate stream checksums
        {
            size_t bytesToChecksum = recvres;
            for (const auto& iov : buffs) {
                const size_t n = Min(bytesToChecksum, iov.Size);
                HandleXdcChecksum({static_cast<const char*>(iov.Data), n});
                bytesToChecksum -= n;
                if (!bytesToChecksum) {
                    break;
                }
            }
        }

        Y_ABORT_UNLESS(recvres > 0);
        Metrics->AddTotalBytesRead(recvres);
        *numDataBytes += recvres;
        BytesReadFromXdcSocket += recvres;

        // cut the XdcInputQ deque
        for (size_t bytesToCut = recvres; bytesToCut; ) {
            Y_ABORT_UNLESS(!XdcInputQ.empty());
            auto& [channel, span] = XdcInputQ.front();
            size_t n = Min(bytesToCut, span.size());
            bytesToCut -= n;
            if (n == span.size()) {
                XdcInputQ.pop_front();
            } else {
                span = span.SubSpan(n, Max<size_t>());
                Y_ABORT_UNLESS(!bytesToCut);
            }

            Y_DEBUG_ABORT_UNLESS(n);
            auto& context = GetPerChannelContext(channel);
            context.DropFront(nullptr, n);
            ProcessEvents(context);
        }

        // drop fully processed inbound packets
        ProcessInboundPacketQ(recvres, 0);

        LastReceiveTimestamp = TActivationContext::Monotonic();

        return true;
    }

    void TInputSessionTCP::HandleXdcChecksum(TContiguousSpan span) {
        if (Params.Encryption) {
            return;
        }
        while (span.size()) {
            Y_DEBUG_ABORT_UNLESS(!XdcChecksumQ.empty());
            auto& [size, expected] = XdcChecksumQ.front();
            const size_t n = Min<size_t>(size, span.size());
            if (expected) {
                if (Params.UseXxhash) {
                    XXH3_64bits_update(&XxhashXdcState, span.data(), n);
                } else {
                    XdcCurrentChecksum = Crc32cExtendMSanCompatible(XdcCurrentChecksum, span.data(), n);
                }
            }
            span = span.SubSpan(n, Max<size_t>());
            size -= n;
            if (!size) {
                if (expected) {
                    if (Params.UseXxhash) {
                        XdcCurrentChecksum = XXH3_64bits_digest(&XxhashXdcState);
                        XXH3_64bits_reset(&XxhashXdcState);
                    }
                    if (XdcCurrentChecksum != *expected) {
                        YDB_LOG_ERROR("Payload checksum error",
                            {"logPrefix", LogPrefix},
                            {"marker", "ICIS16"});
                        throw TExReestablishConnection{TDisconnectReason::ChecksumError()};
                    }
                }
                XdcChecksumQ.pop_front();
                XdcCurrentChecksum = 0;
            }
        }
    }

    void TInputSessionTCP::PreallocateBuffers() {
        // ensure that we have exactly "numBuffers" in queue
        LWPROBE_IF_TOO_LONG(SlowICReadLoopAdjustSize, ms) {
            while (Buffers.size() < CurrentBuffers) {
                Buffers.push_back(TRcBuf::Uninitialized(Common->Settings.PreallocatedBufferSize));
            }
        }
    }

    void TInputSessionTCP::PassAway() {
        if (Metrics) {
            Metrics->SetClockSkewMicrosec(0);
        }
        TActor<TInputSessionTCP>::PassAway();
    }

    void TInputSessionTCP::HandleCheckDeadPeer() {
        const TMonotonic now = TActivationContext::Monotonic();
        if (now >= LastReceiveTimestamp + DeadPeerTimeout) {
            ReceiveDataTCP();
            if (Socket && now >= LastReceiveTimestamp + DeadPeerTimeout) {
                // nothing has changed, terminate session
                throw TExDestroySession{TDisconnectReason::DeadPeer()};
            }
        }
        Schedule(LastReceiveTimestamp + DeadPeerTimeout, NActors::NewEvent<TEvCheckDeadPeer>());
    }

    void TInputSessionTCP::HandlePingResponse(TDuration passed) {
        PingQ.push_back(passed);
        if (PingQ.size() > 16) {
            PingQ.pop_front();
        }
        const TDuration ping = *std::min_element(PingQ.begin(), PingQ.end());
        const auto pingUs = ping.MicroSeconds();
        Context->PingRTT_us = pingUs;
        NewPingProtocol = true;
        if (UseRdmaSendReceiveTransport()) {
            Metrics->UpdatePingTimeRdmaHistogram(pingUs);
        } else {
            Metrics->UpdatePingTimeHistogram(pingUs);
        }
    }

    void TInputSessionTCP::HandleClock(TInstant clock) {
        const TInstant here = TInstant::Now(); // wall clock
        const TInstant remote = clock + TDuration::MicroSeconds(Context->PingRTT_us / 2);
        i64 skew = remote.MicroSeconds() - here.MicroSeconds();
        SkewQ.push_back(skew);
        if (SkewQ.size() > 16) {
            SkewQ.pop_front();
        }
        i64 clockSkew = SkewQ.front();
        for (i64 skew : SkewQ) {
            if (abs(skew) < abs(clockSkew)) {
                clockSkew = skew;
            }
        }
        Context->ClockSkew_us = clockSkew;
        Metrics->SetClockSkewMicrosec(clockSkew);
    }

    TReceiveContext::TPerChannelContext& TInputSessionTCP::GetPerChannelContext(ui16 channel) const {
        return channel < std::size(Context->ChannelArray)
            ? Context->ChannelArray[channel]
            : Context->ChannelMap[channel];
    }

    void TInputSessionTCP::GenerateHttpInfo(NMon::TEvHttpInfoRes::TPtr ev) {
        TStringStream str;
        ev->Get()->Output(str);
        NInterconnect::NRdma::ICq::TWrStats wrStats {0, 0};
        if (RdmaCq) {
            wrStats = RdmaCq->GetWrStats();
        }

        HTML(str) {
            DIV_CLASS("panel panel-info") {
                DIV_CLASS("panel-heading") {
                    str << "Input Session";
                }
                DIV_CLASS("panel-body") {
                    TABLE_CLASS("table") {
                        TABLEHEAD() {
                            TABLER() {
                                TABLEH() {
                                    str << "Sensor";
                                }
                                TABLEH() {
                                    str << "Value";
                                }
                            }
                        }
#define MON_VAR(KEY) \
    TABLER() { \
        TABLED() { str << #KEY; } \
        TABLED() { str << (KEY); } \
    }

                        TABLEBODY() {
                            MON_VAR(BytesReadFromSocket)
                            MON_VAR(PacketsReadFromSocket)
                            MON_VAR(DataPacketsReadFromSocket)
                            MON_VAR(IgnoredDataPacketsFromSocket)
                            MON_VAR(BytesRdmaRecieved)

                            MON_VAR(BytesReadFromXdcSocket)
                            MON_VAR(XdcSections)
                            MON_VAR(XdcRefs)
                            MON_VAR(CpuStarvationEvents)

                            MON_VAR(PayloadSize)
                            MON_VAR(InboundPacketQ.size())
                            MON_VAR(XdcInputQ.size())
                            MON_VAR(Buffers.size())
                            MON_VAR(IncomingData.GetSize())
                            MON_VAR(Payload.GetSize())
                            MON_VAR(CurrentBuffers)

                            MON_VAR(Context->LastProcessedSerial)
                            MON_VAR(ConfirmedByInput)
                            MON_VAR(RdmaQp);
                            MON_VAR(RdmaBytesReadScheduled);
                            MON_VAR(RdmaWrReadScheduled);
                            MON_VAR(wrStats.Total);
                            MON_VAR(wrStats.Ready);
                        }
                    }
                }
            }
        }

        TActivationContext::Send(IEventHandle::Create(ev->Recipient, ev->Sender, NActors::NewEvent<NMon::TEvHttpInfoRes>(str.Str())));
    }

}
