#include "interconnect_tcp_proxy.h"
#include "interconnect_tcp_session.h"
#include "interconnect_handshake.h"
#include "interconnect_zc_processor.h"
#include "subscriber_liveness_checker.h"
#include "rdma/ctx.h"

#include <ydb/library/actors/core/probes.h>
#include <ydb/library/actors/core/log.h>
#include <ydb/library/actors/core/interconnect.h>
#include <ydb/library/actors/struct_log/text_writer.h>
#include <ydb/library/actors/util/datetime.h>
#include <ydb/library/actors/protos/services_common.pb.h>
#include <library/cpp/html/pcdata/pcdata.h>
#include <library/cpp/monlib/service/pages/templates.h>

#include <tuple>

#define YDB_LOG_THIS_FILE_COMPONENT ::NActorsServices::INTERCONNECT_SESSION

namespace NActors {
    LWTRACE_USING(ACTORLIB_PROVIDER);

    template<typename T>
    T Coalesce(T&& x) {
        return x;
    }

    template<typename T, typename T2, typename... TRest>
    typename std::common_type<T, T2, TRest...>::type Coalesce(T&& first, T2&& mid, TRest&&... rest) {
        if (first != typename std::remove_reference<T>::type()) {
            return first;
        } else {
            return Coalesce(std::forward<T2>(mid), std::forward<TRest>(rest)...);
        }
    }

    TStringBuf FormatActivityName(ui32 activityIndex) {
        return activityIndex == Max<ui32>() ? TStringBuf("manual") : GetActivityTypeName(activityIndex);
    }

    TStringBuf FormatEventTypeName(const TString& eventTypeName) {
        return eventTypeName.empty() ? TStringBuf("manual") : TStringBuf(eventTypeName);
    }

    class TInterconnectSessionTCP::TTcpWriteStrategy final : public IWriteStrategy {
        TInterconnectSessionTCP& Session;
        const TIntrusivePtr<NInterconnect::TStreamSocket>& Socket;
        const TPollerToken::TPtr& PollerToken;
        bool& WriteBlocked;
        ui64& BytesWritten;

    public:
        TTcpWriteStrategy(TInterconnectSessionTCP& session,
                const TIntrusivePtr<NInterconnect::TStreamSocket>& socket,
                const TPollerToken::TPtr& pollerToken, bool& writeBlocked, ui64& bytesWritten)
            : Session(session)
            , Socket(socket)
            , PollerToken(pollerToken)
            , WriteBlocked(writeBlocked)
            , BytesWritten(bytesWritten)
        {}

        size_t Write(NInterconnect::TOutgoingStream& stream, size_t maxBytes) override {
            if (!stream || !Socket || WriteBlocked) {
                return 0;
            }

            for (;;) {
                if (const ssize_t res = Session.Write(stream, *Socket, maxBytes); res > 0) {
                    BytesWritten += res;
                    return res;
                } else if (res == -1) {
                    if (PollerToken && Socket->RequestWriteNotificationAfterWouldBlock(*PollerToken)) {
                        continue;
                    }
                    WriteBlocked = true;
                } else if (res != 0) {
                    Y_UNREACHABLE();
                }
                return 0;
            }
        }

        size_t GetMaxBytesAtOnce() const override {
            return 256 * 1024;
        }

        size_t GetExpectedWriteLength() const override {
            return Socket ? Socket->ExpectedWriteLength() : 0;
        }

        bool IsWriteBlocked() const override {
            return WriteBlocked;
        }
    };

    class TInterconnectSessionTCP::TRdmaSendStrategy final : public IWriteStrategy {
        TInterconnectSessionTCP& Session;

    public:
        explicit TRdmaSendStrategy(TInterconnectSessionTCP& session)
            : Session(session)
        {}

        size_t Write(NInterconnect::TOutgoingStream& stream, size_t maxBytes) override {
            if (!stream) {
                return 0;
            }

            static constexpr size_t MaxRdmaSendSge = 16;

            Y_ABORT_UNLESS(Session.RdmaQp);
            Y_ABORT_UNLESS(Session.RdmaCq);

            TStackVec<NInterconnect::NRdma::TSendSge, MaxRdmaSendSge> sgList;
            std::array<NInterconnect::NRdma::TMemRegionPtr, MaxRdmaSendSge> regions;
            const size_t sgeLimit = Min((int)MaxRdmaSendSge,
                Max<int>(1, Session.RdmaQp->GetCtx()->GetMaxSge()));
            const size_t totalBytes = stream.ProduceRdmaSendVec(sgList, sgeLimit, maxBytes);

            // The verbs builder does not own send buffers; keep their regions alive until completion.
            for (size_t i = 0; i < sgList.size(); ++i) {
                regions[i] = NInterconnect::NRdma::TMemRegionPtr(
                    const_cast<NInterconnect::NRdma::TMemRegion*>(sgList[i].MemRegion));
            }

            if (sgList.empty()) {
                YDB_LOG_ERROR("RDMA main produced empty SG list",
                    {"marker", "ICRDMA"},
                    {"isOutOfBand", &stream == &Session.OutOfBandStream},
                    {"streamSize", stream.CalculateOutgoingSize()},
                    {"streamUnsent", stream.CalculateUnsentSize()},
                    {"sendQueueSize", stream.GetSendQueueSize()});
                Session.ReestablishConnectionWithHandshake(TDisconnectReason::RdmaError());
                return 0;
            }

            auto builder = NInterconnect::NRdma::CreateIbVerbsBuilder(1);
            const TActorId selfId = Session.SelfId();
            builder->AddSendVerb(std::span<const NInterconnect::NRdma::TSendSge>(sgList.data(), sgList.size()),
                [selfId, regions{std::move(regions)}](TActorSystem* as, NInterconnect::NRdma::TEvRdmaIoDone* ioDone) {
                    as->Send(selfId, ioDone);
                    Y_UNUSED(regions);
                });

            if (Session.RdmaCq->DoWrBatchAsync(Session.RdmaQp, std::move(builder))) {
                YDB_LOG_ERROR("RDMA send post failed",
                    {"marker", "ICRDMA"});
                Session.ReestablishConnectionWithHandshake(TDisconnectReason::RdmaError());
                return 0;
            }

            ++Session.RdmaSendWrSubmitted;
            return totalBytes;
        }

        size_t GetMaxBytesAtOnce() const override {
            // One SEND WR consumes one posted SRQ receive buffer of this size on the peer.
            return TTcpPacketBuf::FullPacketSize;
        }

        size_t GetExpectedWriteLength() const override {
            return 0;
        }

        bool IsWriteBlocked() const override {
            return false;
        }
    };

    TInterconnectSessionTCP::TInterconnectSessionTCP(TInterconnectProxyTCP* const proxy)
        : TActor(&TInterconnectSessionTCP::StateFunc)
        , Created(TInstant::Now())
        , Proxy(proxy)
        , CloseOnIdleWatchdog(GetCloseOnIdleTimeout(), std::bind(&TThis::OnCloseOnIdleTimerHit, this))
        , LostConnectionWatchdog(GetLostConnectionTimeout(), std::bind(&TThis::OnLostConnectionTimerHit, this))
        , KernelLivenessMode(Params.UseKernelLiveness)
        , TotalOutputQueueSize(0)
        , OutputStuckFlag(false)
        , OutputQueueUtilization(16)
        , OutputCounter(0ULL)
        , ZcProcessor(proxy->Common->Settings.SocketSendOptimization == ESocketSendOptimization::IC_MSG_ZEROCOPY)
    {
        PartUpdateTimestamp = GetCycleCountFast();
        ReceiveContext.Reset(new TReceiveContext);
    }

    TInterconnectSessionTCP::TInterconnectSessionTCP(
        TInterconnectProxyTCP* const proxy,
        NInterconnect::NRdma::TQueuePair::TPtr rdmaQp)
        : TInterconnectSessionTCP(proxy)
    {
        RdmaQp = rdmaQp;
    }

    TInterconnectSessionTCP::~TInterconnectSessionTCP() {
        // close socket ASAP when actor system is being shut down
        if (Socket) {
            Socket->Shutdown(SHUT_RDWR);
        }
        if (XdcSocket) {
            XdcSocket->Shutdown(SHUT_RDWR);
        }
    }

    void TInterconnectSessionTCP::Init(const TSessionParams& params) {
        Params = params;
        if (Params.AllowRdmaSendReceive) {
            OutgoingStream = NInterconnect::TOutgoingStream(Proxy->Common->RdmaMemPool);
            OutOfBandStream = NInterconnect::TOutgoingStream(Proxy->Common->RdmaMemPool);
        }
        Proxy->Metrics->SetPeerScopeId(Params.PeerScopeId);
        Proxy->Metrics->SetConnected(0);
        DirectSession = std::make_shared<TDirectSessionV1>(TActivationContext::ActorSystem(), SelfId(), Proxy->PeerNodeId);
        ReceiveContext->DirectSession = DirectSession;
        auto destroyCallback = [as = TActivationContext::ActorSystem(), id = Proxy->Common->DestructorId](THolder<IEventBase> event) {
            as->Send(id, event.Release());
        };
        Pool = std::make_unique<TEventHolderPool>(Proxy->Common, std::move(destroyCallback));
        ChannelScheduler.ConstructInPlace(Proxy->PeerNodeId, Proxy->Common->ChannelsConfig, Proxy->Metrics,
            Proxy->Common->Settings.MaxSerializedEventSize, Params, Proxy->Common->RdmaMemPool);
        if (const TDuration interval = Proxy->Common->Settings.SubscriberLivenessCheckInterval;
                interval != TDuration::Zero()) {
            Schedule(interval, new TEvCheckSubscriberLiveness);
        }

        SetPrefix(YDB_LOG_CREATE_MESSAGE(
            {"selfActorKind", "Session"},
            {"selfActorId", SelfId()},
            {"nodeId", Proxy->PeerNodeId}));
        YDB_LOG_INFO_CTX_COMP(*TlsActivationContext, NActorsServices::INTERCONNECT_STATUS, "Session created",
            {"logPrefix", LogPrefix},
            {"peerNodeId", Proxy->PeerNodeId});
        SendUpdateToWhiteboard();
    }

    void TInterconnectSessionTCP::HandleProcessDirectSessionQueue() {
        // Runs on the shared session/input-session mailbox thread, so applying registration commands
        // here does not race with incoming-event dispatch.
        DirectSession->ApplyPendingCommands();
    }

    std::optional<ui8> TInterconnectSessionTCP::GetXDCFlags() const noexcept {
        std::optional<ui8> flags;
        using NInterconnect::NRdma::TQueuePair;
        if (XdcSocket) {
            flags = TInterconnectProxyTCP::TProxyStats::NONE;
            if (ZcProcessor.ZcStateIsOk()) {
                *flags |= TInterconnectProxyTCP::TProxyStats::MSG_ZERO_COPY_SEND;
            }
            if (RdmaQp) {
                TQueuePair::TQpState res = RdmaQp->GetState(false);
                TQueuePair::TQpS* qpState = std::get_if<TQueuePair::TQpS>(&res);
                if (qpState) {
                    if (TQueuePair::IsRtsState(*qpState)) {
                        *flags |= TInterconnectProxyTCP::TProxyStats::RDMA_READ;
                    }
                }
            }
        }
        return flags;
    }

    void TInterconnectSessionTCP::CloseInputSession() {
        Send(ReceiverId, new TEvInterconnect::TEvCloseInputSession);
    }

    IInterconnectSession::ERdmaState TInterconnectSessionTCP::GetRdmaState() const {
        if (RdmaQp) {
            using NInterconnect::NRdma::TQueuePair;
            const TQueuePair::TQpState res = RdmaQp->GetState(false);
            const TQueuePair::TQpS* qpState = std::get_if<TQueuePair::TQpS>(&res);
            if (qpState && TQueuePair::IsRtsState(*qpState)) {
                return ERdmaState::Active;
            }
        }
        return Params.UseRdmaRead || RdmaQp
            ? ERdmaState::Present
            : ERdmaState::None;
    }

    void TInterconnectSessionTCP::Handle(TEvTerminate::TPtr& ev) {
        Terminate(ev->Get()->Reason);
    }

    void TInterconnectSessionTCP::HandlePoison() {
        Terminate(TDisconnectReason());
    }

    void TInterconnectSessionTCP::Terminate(TDisconnectReason reason) {
        YDB_LOG_INFO_COMP(::NActorsServices::INTERCONNECT_SESSION, "Terminate socket",
            {"logPrefix", LogPrefix},
            {"marker", "ICS01"},
            {"socket", (Socket ? i64(*Socket) : -1)},
            {"reason", reason});

        // Move RdmaQp to the error state to prevent read our memory from the peer side after possible desctuction events
        if (RdmaQp) {
            RdmaQp->ToErrorState();
        }

        IActor::InvokeOtherActor(*Proxy, &TInterconnectProxyTCP::UnregisterSession, this);
        ShutdownSocket(std::move(reason));

        // disconnect the direct interface so racing user threads observe a clean shutdown; the handle
        // itself stays published in ReceiveContext for the input session's whole lifetime
        DirectSession->Shutdown();

        ReceiveContext->Terminated = true; // prevent further message generation by receiving actor
        for (const auto& kv : Subscribers) {
            Send(kv.first, new TEvInterconnect::TEvNodeDisconnected(Proxy->PeerNodeId), 0, kv.second.Cookie);
            Proxy->Metrics->AddSubscribersByActivity(kv.second.ActivityIndex, -1);
        }
        Proxy->Metrics->SubSubscribersCount(Subscribers.size());
        Subscribers.clear();

        for (auto& d : DelayedEvents) {
            if (NWilson::TSpan* wilsonSpan = d.Span.GetWilsonSpanPtr()) {
                wilsonSpan->EndError("nondelivery");
            } else if (NActors::TDelayedEventSpan* retroSpan = d.Span.GetRetroSpanPtr()) {
                retroSpan->EndError();
            }
            TActivationContext::Send(IEventHandle::ForwardOnNondelivery(d.Event, TEvents::TEvUndelivered::Disconnected));
        }
        DelayedEvents.clear();

        std::unique_ptr<NInterconnect::IZcGuard> guard = ZcProcessor.GetGuard();

        ChannelScheduler->ForEach([&](TEventOutputChannel& channel) {
            channel.ProcessUndelivered(*Pool, guard.get());
        });

        if (ReceiverId) {
            Send(ReceiverId, new TEvents::TEvPoisonPill);
        }

        SendUpdateToWhiteboard(false);

        Proxy->Metrics->SubOutputBuffersTotalSize(TotalOutputQueueSize);
        Proxy->Metrics->SubInflightDataAmount(InflightDataAmount);
        Proxy->Metrics->SubInflightRdmaDataAmount(RdmaInflightDataAmount);

        YDB_LOG_INFO_CTX_COMP(*TlsActivationContext, NActorsServices::INTERCONNECT_STATUS, "Session destroyed",
            {"logPrefix", LogPrefix},
            {"peerNodeId", Proxy->PeerNodeId});

        guard->Terminate(std::move(Pool), XdcSocket, TlsActivationContext->AsActorContext());

        SetOutputStuckFlag(false);

        TActor::PassAway();
    }

    void TInterconnectSessionTCP::PassAway() {
        Y_ABORT("TInterconnectSessionTCP::PassAway() can't be called directly");
    }

    void TInterconnectSessionTCP::Enqueue(STATEFN_SIG) {
        Proxy->ValidateEvent(ev, "Enqueue");

        YDB_LOG_DEBUG_COMP(::NActorsServices::INTERCONNECT_SESSION, "Send event",
            {"logPrefix", LogPrefix},
            {"marker", "ICS02"},
            {"from", ev->Sender},
            {"to", ev->Recipient});
        ++MessagesGot;

        ui16 evChannel = ev->GetChannel();
        auto& oChannel = ChannelScheduler->GetOutputChannel(evChannel);
        const bool wasWorking = oChannel.IsWorking();

        TInstant now = TlsActivationContext->Now();

        const auto [dataSize, event] = oChannel.Push(*ev, *Pool, now);
        LWTRACK(ForwardEvent, event->Orbit, Proxy->PeerNodeId, event->Descr.Type, event->Descr.Flags, LWACTORID(event->Descr.Recipient), LWACTORID(event->Descr.Sender), event->Descr.Cookie, event->EventSerializedSize);

        TotalOutputQueueSize += dataSize;
        Proxy->Metrics->AddOutputBuffersTotalSize(dataSize);
        if (!wasWorking) {
            // this channel has returned to work -- it was empty and this we have just put first event in the queue
            ChannelScheduler->AddToHeap(oChannel, EqualizeCounter);
        }

        SetOutputStuckFlag(true);
        Proxy->Metrics->UpdateNumEventsInQueueHistogram(NumEventsInQueue);
        ++NumEventsInQueue;
        if (State == EState::Idle) {
            UpdateState(EState::Utilized);
        }
        RearmCloseOnIdle();

        LWTRACK(EnqueueEvent, event->Orbit, Proxy->PeerNodeId, NumEventsInQueue, GetWriteBlockedTotal(), evChannel, oChannel.GetQueueSize(), oChannel.GetBufferedAmountOfData());

        // check for overloaded queues
        ui64 sendBufferDieLimit = Proxy->Common->Settings.SendBufferDieLimitInMB * ui64(1 << 20);
        if (sendBufferDieLimit != 0 && TotalOutputQueueSize > sendBufferDieLimit) {
            YDB_LOG_ERROR_COMP(::NActorsServices::INTERCONNECT_SESSION, "Output queue is overloaded, actual bytes, limit is",
                {"logPrefix", LogPrefix},
                {"marker", "ICS03"},
                {"socket", Socket ? i64(*Socket) : -1},
                {"totalOutputQueueSize", TotalOutputQueueSize},
                {"sendBufferDieLimit", sendBufferDieLimit});
            return Terminate(TDisconnectReason::QueueOverload());
        }

        ui64 outputBuffersTotalSizeLimit = Proxy->Common->Settings.OutputBuffersTotalSizeLimitInMB * ui64(1 << 20);
        if (outputBuffersTotalSizeLimit != 0 && static_cast<ui64>(Proxy->Metrics->GetOutputBuffersTotalSize()) > outputBuffersTotalSizeLimit) {
            YDB_LOG_ERROR_COMP(::NActorsServices::INTERCONNECT_SESSION, "Exceeded total limit on output buffers size",
                {"logPrefix", LogPrefix},
                {"marker", "ICS77"});
            if (AtomicTryLock(&Proxy->Common->StartedSessionKiller)) {
                CreateSessionKillingActor(Proxy->Common);
            }
        }

        ScheduleTrafficGenerationAfterEnqueue();
    }

    void TInterconnectSessionTCP::Forward(STATEFN_SIG) {
        Proxy->ValidateEvent(ev, "Forward");

        if (ev->Flags & IEventHandle::FlagSubscribeOnSession) {
            Subscribe(ev);
        }

        EnqueueForward(std::move(ev));
    }

    void TInterconnectSessionTCP::ForwardWithSubscribe(STATEFN_SIG) {
        Proxy->ValidateEvent(ev, "ForwardWithSubscribe");

        auto msg = ev->Release<TEvForwardSubscribeSession>();
        Y_ABORT_UNLESS(msg->Event);

        YDB_LOG_DEBUG_COMP(::NActorsServices::INTERCONNECT_SESSION, "Subscribe for session state",
            {"logPrefix", LogPrefix},
            {"marker", "ICS12"},
            {"sender", msg->Event->Sender});
        UpdateSubscriber(msg->Event->Sender, msg->Event->Cookie, msg->ActivityIndex, std::move(msg->EventTypeName),
            std::move(msg->StackTrace));
        Send(msg->Event->Sender, new TEvInterconnect::TEvNodeConnected(Proxy->PeerNodeId, DirectSession), 0, msg->Event->Cookie);

        EnqueueForward(TAutoPtr<IEventHandle>(msg->Event.Release()));
    }

    void TInterconnectSessionTCP::EnqueueForward(TAutoPtr<IEventHandle> ev) {
        Y_ABORT_UNLESS(ev);

        if (Y_UNLIKELY(Proxy->Common->Settings.EventDelay)) {
            auto& d = DelayedEvents.emplace_back();
            d.Event = std::move(ev);
            if (Y_UNLIKELY(d.Event->TraceId)) {
                d.Span = NActors::TDelayedEventSpan::TUniversal(15 /*max verbosity*/, std::move(d.Event->TraceId), "Interconnect.Delay");
                // Reparent event to the delay span
                d.Event->TraceId = d.Span.GetTraceId();
            }
            Schedule(Proxy->Common->Settings.EventDelay, new TEvInterconnect::TEvForwardDelayed);
        } else {
            Enqueue(ev);
        }
    }

    void TInterconnectSessionTCP::ForwardDelayed() {
        Y_ABORT_UNLESS(!DelayedEvents.empty());
        auto d = std::move(DelayedEvents.front());
        DelayedEvents.pop_front();
        d.Span.EndOk();
        Enqueue(d.Event);
    }

    void TInterconnectSessionTCP::Subscribe(STATEFN_SIG) {
        YDB_LOG_DEBUG_COMP(::NActorsServices::INTERCONNECT_SESSION, "Subscribe for session state",
            {"logPrefix", LogPrefix},
            {"marker", "ICS04"},
            {"sender", ev->Sender});
        UpdateSubscriber(ev->Sender, ev->Cookie);
        Send(ev->Sender, new TEvInterconnect::TEvNodeConnected(Proxy->PeerNodeId, DirectSession), 0, ev->Cookie);
    }

    void TInterconnectSessionTCP::Unsubscribe(STATEFN_SIG) {
        YDB_LOG_DEBUG_COMP(::NActorsServices::INTERCONNECT_SESSION, "Unsubscribe for session state",
            {"logPrefix", LogPrefix},
            {"marker", "ICS05"},
            {"sender", ev->Sender});
        if (const auto it = Subscribers.find(ev->Sender); it != Subscribers.end()) {
            Proxy->Metrics->AddSubscribersByActivity(it->second.ActivityIndex, -1);
            Subscribers.erase(it);
            Proxy->Metrics->SubSubscribersCount(1);
        }
    }

    void TInterconnectSessionTCP::CheckSubscriberLiveness() {
        const TDuration interval = Proxy->Common->Settings.SubscriberLivenessCheckInterval;
        if (interval == TDuration::Zero()) {
            return;
        }

        RegisterSubscriberLivenessChecker(SelfId(), Subscribers);
        Schedule(interval, new TEvCheckSubscriberLiveness);
    }

    void TInterconnectSessionTCP::UpdateSubscriber(const TActorId& actorId, ui64 cookie, ui32 activityIndex, TString eventTypeName,
            TString stackTrace) {
        auto updateInfo = [&] (TSubscriberInfo& info) {
            info.Cookie = cookie;
            info.ActivityIndex = activityIndex;
            info.EventTypeName = eventTypeName;
            info.StackTrace = stackTrace;
        };

        auto historyKey = TSubscriberHistoryKey(stackTrace, activityIndex, eventTypeName);
        if (const auto it = SubscriberHistory.find(historyKey); it != SubscriberHistory.end()) {
            ++it->second;
        } else if (SubscriberHistory.size() < MaxSubscriberHistoryEntries) {
            SubscriberHistory.emplace(std::move(historyKey), 1);
        } else {
            SubscriberHistoryOverflow = true;
        }

        const auto [it, inserted] = Subscribers.emplace(actorId, TSubscriberInfo{});
        if (inserted) {
            Proxy->Metrics->IncSubscribersCount();
            Proxy->Metrics->AddSubscribersByActivity(activityIndex, +1);
        } else if (it->second.ActivityIndex != activityIndex) {
            Proxy->Metrics->AddSubscribersByActivity(it->second.ActivityIndex, -1);
            Proxy->Metrics->AddSubscribersByActivity(activityIndex, +1);
        }
        updateInfo(it->second);
    }

    THolder<TEvHandshakeAck> TInterconnectSessionTCP::ProcessHandshakeRequest(TEvHandshakeAsk::TPtr& ev) {
        TEvHandshakeAsk *msg = ev->Get();

        // close existing input session, if any, and do nothing upon its destruction
        ReestablishConnection({}, false, TDisconnectReason::NewSession());
        const ui64 lastInputSerial = ReceiveContext->LockLastPacketSerialToConfirm();

        YDB_LOG_INFO_COMP(::NActorsServices::INTERCONNECT_SESSION, "Incoming handshake",
            {"logPrefix", LogPrefix},
            {"marker", "ICS08"},
            {"self", msg->Self},
            {"peer", msg->Peer},
            {"counter", msg->Counter},
            {"lastInputSerial", lastInputSerial});

        return MakeHolder<TEvHandshakeAck>(msg->Peer, lastInputSerial, Params);
    }

    void TInterconnectSessionTCP::SetNewConnection(TEvHandshakeDone::TPtr& ev) {
        if (ReceiverId) {
            // upon destruction of input session actor invoke this callback again
            ReestablishConnection(std::move(ev), false, TDisconnectReason::NewSession());
            return;
        }

        YDB_LOG_INFO_COMP(::NActorsServices::INTERCONNECT_SESSION, "Handshake done socket",
            {"logPrefix", LogPrefix},
            {"marker", "ICS09"},
            {"sender", ev->Sender},
            {"self", ev->Get()->Self},
            {"peer", ev->Get()->Peer},
            {"socket", i64(*ev->Get()->Socket)},
            {"qpNum", (ev->Get()->RdmaHanshakeResult.IsOk() ? (int)ev->Get()->RdmaHanshakeResult.GetOk()->RdmaQp->GetQpNum() : -1)});

        NewConnectionSet = TActivationContext::Now();
        BytesWrittenToSocket = 0;

        SendBufferSize = ev->Get()->Socket->GetSendBufferSize();
        Socket = std::move(ev->Get()->Socket);
        XdcSocket = std::move(ev->Get()->XdcSocket);

        RdmaQp.reset();
        RdmaCq.reset();
        if (auto rdmaSuccess = ev->Get()->RdmaHanshakeResult.GetOk()) {
            RdmaCq = std::move(rdmaSuccess->RdmaCq);
            RdmaQp = std::move(rdmaSuccess->RdmaQp);
        }

        if (XdcSocket) {
            ZcProcessor.ApplySocketOption(*XdcSocket);
        }

        // Apply kernel-liveness decision for this concrete transport connection.
        KernelLivenessMode = ev->Get()->Params.UseKernelLiveness;

        // there may be a race
        const ui64 nextPacket = Max(LastConfirmed, ev->Get()->NextPacket);

        // arm watchdogs
        RearmCloseOnIdle();

        // reset activity timestamps
        LastInputActivityTimestamp = LastPayloadActivityTimestamp = LastPingTimestamp = TActivationContext::Monotonic();
        ClockSkewPingTimestamp = TMonotonic::Max();

        YDB_LOG_INFO_COMP(::NActorsServices::INTERCONNECT_SESSION, "Traffic start",
            {"logPrefix", LogPrefix},
            {"marker", "ICS10"});

        // reset parameters to initial values
        WriteBlockedByFullSendBuffer = false;
        ReceiveContext->MainWriteBlocked = false;
        ReceiveContext->XdcWriteBlocked = false;
        ReceiveContext->MainReadPending = false;
        ReceiveContext->XdcReadPending = false;

        // create input session actor
        ReceiveContext->UnlockLastPacketSerialToConfirm();
        // Keep most session params stable, but pass current transport-level liveness mode.
        TSessionParams inputSessionParams = Params;
        inputSessionParams.UseKernelLiveness = KernelLivenessMode;

        TInputSessionTCP* inputSession = nullptr;
        if (ev->Get()->RdmaHanshakeResult.HasPreinitedSession()) {
            inputSession = ev->Get()->RdmaHanshakeResult.ReleasePreinitedSession();
            ReceiverId = IActor::InvokeOtherActor(*inputSession, &TInputSessionTCP::SelfId);
        } else {
            inputSession = new TInputSessionTCP(Proxy->Common, RdmaQp, RdmaCq);
            ReceiverId = RegisterWithSameMailbox(inputSession);
        }

        IActor::InvokeOtherActor(*inputSession, &TInputSessionTCP::StartRecieve, SelfId(), Socket, XdcSocket,
            ReceiveContext, Proxy->Metrics, Proxy->PeerNodeId, nextPacket, GetDeadPeerTimeout(), std::move(inputSessionParams));

        // register our socket in poller actor
        YDB_LOG_DEBUG_COMP(::NActorsServices::INTERCONNECT_SESSION, "Registering socket in PollerActor",
            {"logPrefix", LogPrefix},
            {"marker", "ICS11"});
        const bool success = Send(MakePollerActorId(), new TEvPollerRegister(Socket, ReceiverId, SelfId()));
        Y_ABORT_UNLESS(success);
        if (XdcSocket) {
            const bool success = Send(MakePollerActorId(), new TEvPollerRegister(XdcSocket, ReceiverId, SelfId()));
            Y_ABORT_UNLESS(success);
        }

        LostConnectionWatchdog.Disarm();
        Proxy->Metrics->SetPeerScopeId(Params.PeerScopeId);
        Proxy->Metrics->SetConnected(1);
        YDB_LOG_INFO_CTX_COMP(*TlsActivationContext, NActorsServices::INTERCONNECT_STATUS, "Connected",
            {"logPrefix", LogPrefix},
            {"peerNodeId", Proxy->PeerNodeId});
        if (Proxy->Common->Settings.MergePerHostCounters) {
            YDB_LOG_INFO_COMP(::NActorsServices::INTERCONNECT_SESSION, "Peer-level connect",
                {"logPrefix", LogPrefix},
                {"marker", "ICS80"},
                {"peerNodeId", Proxy->PeerNodeId},
                {"peer", Proxy->Metrics->GetHumanFriendlyPeerHostName().data()},
                {"host", Proxy->TechnicalPeerHostName.data()});
        }

        // arm pinger timer
        ResetFlushLogic();

        ////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
        // REINITIALIZE SEND QUEUE
        //
        // scan through send queue and leave only those packets who have data -- we will simply resend them; drop all other
        // auxiliary packets; also reset packet metrics to zero to start sending from the beginning
        // also reset send queue

        // drop confirmed packets first as we do not need unwanted retransmissions
        OutgoingStream.RewindToEnd();
        XdcStream.RewindToEnd();
        XdcOffset = Max<size_t>();
        OutgoingOffset = 0;
        OutgoingIndex = SendQueue.size();
        DropConfirmed(nextPacket);
        OutgoingStream.Rewind();
        OutOfBandStream = UseRdmaSendReceiveTransport()
            ? NInterconnect::TOutgoingStream(Proxy->Common->RdmaMemPool)
            : NInterconnect::TOutgoingStream();
        XdcStream.Rewind();
        OutgoingOffset = XdcOffset = 0;
        OutgoingIndex = 0;
        ForcedWriteLength = 0;

        TStringBuilder stringPrefix;
        NActors::NStructuredLog::TTextWriter TextWriter;
        TextWriter.Write(stringPrefix, LogPrefix);

        const ui64 serial = OutputCounter - SendQueue.size() + 1;
        Y_ABORT_UNLESS(serial > LastConfirmed, "%s serial# %" PRIu64 " LastConfirmed# %" PRIu64, stringPrefix.data(), serial, LastConfirmed);
        YDB_LOG_DEBUG_COMP(::NActorsServices::INTERCONNECT_SESSION, "Rewind SendQueue",
            {"logPrefix", LogPrefix},
            {"marker", "ICS06"},
            {"size", SendQueue.size()},
            {"lastConfirmed", LastConfirmed},
            {"nextSerial", serial});

        SetOutputStuckFlag(NumEventsInQueue != 0);
        SwitchStuckPeriod();

        LastHandshakeDone = TActivationContext::Now();

        GenerateTraffic();

        SendUpdateToWhiteboard(true, false);
    }

    void TInterconnectSessionTCP::Handle(TEvUpdateFromInputSession::TPtr& ev) {
        if (ev->Sender == ReceiverId) {
            TEvUpdateFromInputSession& msg = *ev->Get();

            // update ping time
            Ping = msg.Ping;
            LWPROBE(UpdateFromInputSession, Proxy->PeerNodeId, Ping.MillisecondsFloat());

            bool needConfirm = false;

            // update activity timer for dead peer checker
            LastInputActivityTimestamp = TActivationContext::Monotonic();

            if (msg.NumDataBytes) {
                UnconfirmedBytes += msg.NumDataBytes;
                if (UnconfirmedBytes >= GetTotalInflightAmountOfData() / 4) {
                    needConfirm = true;
                } else {
                    SetForcePacketTimestamp(Proxy->Common->Settings.ForceConfirmPeriod);
                }

                // reset payload watchdog that controls close-on-idle behaviour
                LastPayloadActivityTimestamp = TActivationContext::Monotonic();
                RearmCloseOnIdle();
            }

            LWPROBE_IF_TOO_LONG(SlowICDropConfirmed, Proxy->PeerNodeId, ms) {
                DropConfirmed(msg.ConfirmedByInput);
            }

            // if we haven't generated any packets, then make a lone Flush packet without any data
            if (needConfirm && Socket) {
                ++ConfirmPacketsForcedBySize;
                MakePacket(false);
            }

            GenerateTraffic();

            Y_ABORT_UNLESS(ReceiveContext->UpdateInFlight);
            ReceiveContext->UpdateInFlight = false;
            if (ReceiveContext->NextUpdatePending) {
                Send(ev->Sender, new TEvConfirmUpdate);
            }
        }
    }

    void TInterconnectSessionTCP::IssueRam(ERamKind kind, bool forceImmediate) {
        TDuration delay;
        if (forceImmediate || kind == ERamKind::CpuContinuation) {
            delay = TDuration::Zero();
        } else if (kind == ERamKind::NagleDeadline) {
            delay = Proxy->Common->Settings.AppLevelNagleTimeout;
        } else {
            delay = Proxy->Common->Settings.BatchPeriod;
        }
        const bool delayed = delay != TDuration::Zero();

        if (!RamInQueue || (!delayed && RamInQueue->Delayed)) {
            auto ev = std::make_unique<TEvRam>(kind, delayed);
            RamInQueue = ev.get();
            auto handle = std::make_unique<IEventHandle>(SelfId(), SelfId(), ev.release());
            if (kind == ERamKind::NagleDeadline) {
                ++AppLevelNagleDeadlineScheduled;
            } else if (forceImmediate) {
                ++AppLevelNagleFullBatchWakeups;
            }
            if (delayed) {
                TActivationContext::Schedule(delay, handle.release());
            } else {
                TActivationContext::Send(handle.release());
            }
            LWPROBE(StartRam, Proxy->PeerNodeId);
            RamStartedCycles = GetCycleCountFast();
        }
    }

    void TInterconnectSessionTCP::ScheduleTrafficGenerationAfterEnqueue() {
        const auto& settings = Proxy->Common->Settings;
        if (!settings.EnableAppLevelNagle) {
            IssueRam(ERamKind::ActorBatch);
            return;
        }

        if (TotalOutputQueueSize >= MaxBytesToProduce) {
            IssueRam(ERamKind::ActorBatch, true);
        } else if (OutgoingIndex && LastConfirmed < OutputCounter) {
            IssueRam(ERamKind::NagleDeadline);
        } else {
            IssueRam(ERamKind::ActorBatch);
        }
    }

    void TInterconnectSessionTCP::HandleRam(TEvRam::TPtr& ev) {
        if (ev->Get() == RamInQueue) {
            if (ev->Get()->Kind == ERamKind::NagleDeadline) {
                ++AppLevelNagleDeadlineFired;
            }
            LWPROBE(FinishRam, Proxy->PeerNodeId, NHPTimer::GetSeconds(GetCycleCountFast() - ev->SendTime) * 1000.0);
            RamInQueue = nullptr;
            GenerateTraffic();
        }
    }

    void TInterconnectSessionTCP::GenerateTraffic() {
        if (RamInQueue && RamInQueue->Kind == ERamKind::NagleDeadline) {
            RamInQueue = nullptr;
        }

        if (!TimeLimit) {
            TimeLimit.emplace(GetMaxCyclesPerEvent());
        }

        if (NumEventsInQueue || OutgoingStream || OutOfBandStream || XdcStream) {
            UpdateState(EState::Utilized);
        }

        // generate ping request, if needed
        IssuePingRequest();

        bool notEnoughCpu = false;

        while (Socket) {
            ProducePackets();
            if (!Socket) {
                return;
            }

            const bool useRdmaMain = UseRdmaSendReceiveTransport();

            if (useRdmaMain) {
                TRdmaSendStrategy writer(*this);
                WriteData(writer);
            } else {
                TTcpWriteStrategy writer(*this, Socket, PollerToken,
                    ReceiveContext->MainWriteBlocked, BytesWrittenToSocket);
                WriteData(writer);
            }

            if (!Socket) {
                return;
            }

            bool canProducePackets;
            bool canWriteData;

            canProducePackets = NumEventsInQueue && (InflightDataAmount + RdmaInflightDataAmount) < GetTotalInflightAmountOfData() &&
                GetUnsentSize() < GetUnsentLimit();

            const bool canWriteMain = useRdmaMain
                ? (OutgoingStream || OutOfBandStream)
                : (OutgoingStream || OutOfBandStream) && !ReceiveContext->MainWriteBlocked;
            const bool canWriteXdc = XdcStream && !ReceiveContext->XdcWriteBlocked;
            canWriteData = canWriteMain || canWriteXdc;

            if (!canProducePackets && !canWriteData) {
                SetEnoughCpu(true); // we do not starve
                StarvingInRow = 0;
                break;
            } else if (TimeLimit->CheckExceeded()) {
                SetEnoughCpu(++StarvingInRow < StarvingInRowForNotEnoughCpu);
                IssueRam(ERamKind::CpuContinuation);
                notEnoughCpu = true;
                break;
            }
        }

        // account traffic changes
        ChannelScheduler->ForEach([](TEventOutputChannel& channel) {
            channel.AccountTraffic();
        });

        // equalize channel weights
        EqualizeCounter += ChannelScheduler->Equalize();

        // update state
        const bool finished = !NumEventsInQueue && !OutgoingStream && !OutOfBandStream && !XdcStream;
        UpdateState(finished ? EState::Idle : notEnoughCpu ? EState::WaitingCpu : EState::Utilized);
    }

    void TInterconnectSessionTCP::ProducePackets() {
        // first, we create as many data packets as we can generate under certain conditions; they include presence
        // of events in channels queues and in flight fitting into requested limit; after we hit one of these conditions
        // we exit cycle
        ui32 bytesProduced = 0;
        // Give more chanse to send XDC command via regular channel after RDMA region preparation.
        // It reduces rdma memory usage and latency but in theory may also decrease effecincy of regular tcp channel in case of mixed RDMA + TCP traffic
        // TODO (dcherednik): recheck impact on the huge clusters
        const ui64 rdmaBytesToProduce = RdmaInflightDataAmount;
        while (NumEventsInQueue &&  (InflightDataAmount + RdmaInflightDataAmount) < GetTotalInflightAmountOfData() && GetUnsentSize() < GetUnsentLimit()) {
            if ((bytesProduced && TimeLimit->CheckExceeded()) || bytesProduced >= MaxBytesToProduce || RdmaInflightDataAmount > rdmaBytesToProduce) {
                break;
            }
            try {
                // Break loop in case of prealocation failure
                if (ui32 packetSize = MakePacket(true)) {
                    bytesProduced += packetSize;
                } else {
                    return;
                }
            } catch (const TExSerializedEventTooLarge& ex) {
                // terminate session if the event can't be serialized properly
                YDB_LOG_CRIT_COMP(::NActorsServices::INTERCONNECT, "Serialized event is too large",
                    {"logPrefix", LogPrefix},
                    {"marker", "ICS31"},
                    {"exType", ex.Type});
                return Terminate(TDisconnectReason::EventTooLarge());
            }
        }
    }

    void TInterconnectSessionTCP::StartHandshake() {
        YDB_LOG_INFO("Start handshake",
            {"logPrefix", LogPrefix},
            {"marker", "ICS15"});
        if (GetRdmaState() != ERdmaState::None) {
            YDB_LOG_NOTICE("Start initial handshake instead of graceful reconnect for RDMA session",
                {"logPrefix", LogPrefix},
                {"marker", "ICRDMA"});
            IActor::InvokeOtherActor(*Proxy, &TInterconnectProxyTCP::StartInitialHandshake);
            return;
        }
        IActor::InvokeOtherActor(*Proxy, &TInterconnectProxyTCP::StartResumeHandshake, ReceiveContext->LockLastPacketSerialToConfirm());
    }

    void TInterconnectSessionTCP::ReestablishConnectionWithHandshake(TDisconnectReason reason) {
        ReestablishConnection({}, true, std::move(reason));
    }

    void TInterconnectSessionTCP::ReestablishConnection(TEvHandshakeDone::TPtr&& ev, bool startHandshakeOnSessionClose,
            TDisconnectReason reason) {
        if (Socket) {
            YDB_LOG_INFO_COMP(::NActorsServices::INTERCONNECT_SESSION, "Reestablish connection",
                {"logPrefix", LogPrefix},
                {"marker", "ICS13"});
            ShutdownSocket(std::move(reason)); // stop sending/receiving on socket
            PendingHandshakeDoneEvent = std::move(ev);
            StartHandshakeOnSessionClose = startHandshakeOnSessionClose;
            if (!ReceiverId) {
                ReestablishConnectionExecute();
            }
        }
    }

    void TInterconnectSessionTCP::OnDisconnect(TEvSocketDisconnect::TPtr& ev) {
        if (ev->Sender == ReceiverId) {
            if (ev->Get()->Reason == TDisconnectReason::EndOfStream() && !NumEventsInQueue && OutputCounter == LastConfirmed) {
                return Terminate(ev->Get()->Reason);
            }

            const bool wasConnected(Socket);
            YDB_LOG_INFO_COMP(::NActorsServices::INTERCONNECT_SESSION, "Socket disconnect",
                {"logPrefix", LogPrefix},
                {"marker", "ICS07"},
                {"socket", Socket ? i64(*Socket) : -1},
                {"reason", ev->Get()->Reason});
            ReceiverId = TActorId(); // reset receiver actor id as we have no more receiver yet
            if (wasConnected) {
                // we were sucessfully connected and did not expect failure, so it arrived from the input side; we should
                // restart handshake process, closing our part of socket first
                ShutdownSocket(ev->Get()->Reason);
                StartHandshake();
            } else {
                ReestablishConnectionExecute();
            }
        }
    }

    void TInterconnectSessionTCP::ShutdownSocket(TDisconnectReason reason) {
        if (Socket) {
            if (const TString& s = reason.ToString()) {
                Proxy->Metrics->IncDisconnectByReason(s);
            }

            YDB_LOG_INFO_COMP(::NActorsServices::INTERCONNECT_SESSION, "Shutdown socket",
                {"logPrefix", LogPrefix},
                {"marker", "ICS25"},
                {"reason", reason});
            Proxy->UpdateErrorStateLog(TActivationContext::Now(), "close_socket", reason.ToString().data());
            Socket->Shutdown(SHUT_RDWR);
            Socket.Reset();
            Proxy->Metrics->IncDisconnections();
            CloseOnIdleWatchdog.Disarm();
            LostConnectionWatchdog.Rearm(SelfId());
            Proxy->Metrics->SetConnected(0);
            Proxy->RegisterDisconnect();
            SetOutputStuckFlag(false);
            YDB_LOG_INFO_CTX_COMP(*TlsActivationContext, NActorsServices::INTERCONNECT_STATUS, "Disconnected",
                {"logPrefix", LogPrefix},
                {"peerNodeId", Proxy->PeerNodeId});
            if (Proxy->Common->Settings.MergePerHostCounters) {
                YDB_LOG_NOTICE_COMP(::NActorsServices::INTERCONNECT_SESSION, "Peer-level disconnect",
                    {"logPrefix", LogPrefix},
                    {"marker", "ICS81"},
                    {"peerNodeId", Proxy->PeerNodeId},
                    {"peer", Proxy->Metrics->GetHumanFriendlyPeerHostName().data()},
                    {"host", Proxy->TechnicalPeerHostName.data()},
                    {"reason", reason});
            }
        }
        if (XdcSocket) {
            // call shutdown but do not call close and do not free wrapper object - we need descriptor to finish ZC op
            XdcSocket->Shutdown(SHUT_RDWR);
        }
        UpdateState(EState::Idle);
        SendUpdateToWhiteboard(true, false);
    }

    void TInterconnectSessionTCP::ReestablishConnectionExecute() {
        bool startHandshakeOnSessionClose = std::exchange(StartHandshakeOnSessionClose, false);
        TEvHandshakeDone::TPtr ev = std::move(PendingHandshakeDoneEvent);

        if (startHandshakeOnSessionClose) {
            StartHandshake();
        } else if (ev) {
            SetNewConnection(ev);
        }
    }

    void TInterconnectSessionTCP::Handle(TEvPollerReady::TPtr& ev) {
        YDB_LOG_DEBUG_COMP(::NActorsServices::INTERCONNECT_SESSION, "HandleReadyWrite",
            {"logPrefix", LogPrefix},
            {"marker", "ICS29"},
            {"writeBlockedByFullSendBuffer", WriteBlockedByFullSendBuffer ? "true" : "false"});

        auto *msg = ev->Get();
        bool useful = false;
        bool readPending = false;

        if (msg->Socket == Socket) {
            useful = std::exchange(ReceiveContext->MainWriteBlocked, false);
            readPending = ReceiveContext->MainReadPending;
        } else if (msg->Socket == XdcSocket) {
            useful = std::exchange(ReceiveContext->XdcWriteBlocked, false);
            readPending = ReceiveContext->XdcReadPending;
        }

        if (useful) {
            Proxy->Metrics->IncUsefulWriteWakeups();
        } else if (!ev->Cookie) {
            Proxy->Metrics->IncSpuriousWriteWakeups();
        }

        if (Params.Encryption && readPending && ev->Sender != ReceiverId) {
            Send(ReceiverId, ev->Release().Release());
        }

        GenerateTraffic();
    }

    void TInterconnectSessionTCP::Handle(TEvPollerRegisterResult::TPtr ev) {
        auto *msg = ev->Get();
        bool sendPollerReady = false;

        if (msg->Socket == Socket) {
            PollerToken = std::move(msg->PollerToken);
            sendPollerReady = ReceiveContext->MainWriteBlocked;
        } else if (msg->Socket == XdcSocket) {
            XdcPollerToken = std::move(msg->PollerToken);
            sendPollerReady = ReceiveContext->XdcWriteBlocked;
        }

        if (sendPollerReady) {
            Send(SelfId(), new TEvPollerReady(msg->Socket, false, true));
        }
    }

    void TInterconnectSessionTCP::WriteData(IWriteStrategy& mainWriter) {
        // total bytes written during this call
        ui64 written = 0;

        auto sendQueueIt = SendQueue.begin() + OutgoingIndex;
        size_t bytesToSendInMain = mainWriter.GetMaxBytesAtOnce();

        Y_DEBUG_ABORT_UNLESS(OutgoingIndex < SendQueue.size() || (OutgoingIndex == SendQueue.size() && !OutgoingOffset && !OutgoingStream));

        if (OutOfBandStream) {
            bytesToSendInMain = 0;

            if (!ForcedWriteLength && OutgoingOffset) {
                ForcedWriteLength = 1; // send at least one byte from current packet
            }

            // align send up to packet boundary
            size_t offset = OutgoingOffset;
            for (auto it = sendQueueIt; ForcedWriteLength; ++it, offset = 0) {
                Y_DEBUG_ABORT_UNLESS(it != SendQueue.end());
                bytesToSendInMain += it->PacketSize - offset; // send remainder of current packet
                ForcedWriteLength -= Min(it->PacketSize - offset, ForcedWriteLength);
            }
        }

        if (bytesToSendInMain) {
            const size_t w = mainWriter.Write(OutgoingStream, bytesToSendInMain);
            OutgoingStream.Advance(w);
            written += w;

            // adjust sending queue iterator
            for (OutgoingOffset += w; OutgoingOffset && sendQueueIt->PacketSize <= OutgoingOffset; ++sendQueueIt, ++OutgoingIndex) {
                OutgoingOffset -= sendQueueIt->PacketSize;
            }

            if (OutOfBandStream) {
                BytesAlignedForOutOfBand += w;
                bytesToSendInMain -= w;
            }

            ForcedWriteLength = mainWriter.GetExpectedWriteLength();
            if (!Socket) {
                if (written) {
                    Proxy->Metrics->AddTotalBytesWritten(written);
                }
                return;
            }
        }

        if (!bytesToSendInMain && !ForcedWriteLength) {
            if (const size_t w = mainWriter.Write(OutOfBandStream, mainWriter.GetMaxBytesAtOnce())) {
                OutOfBandStream.Advance(w);
                OutOfBandStream.DropFront(w);
                OutOfBandBytesSent += w;
                written += w;
            }
            if (!Socket) {
                if (written) {
                    Proxy->Metrics->AddTotalBytesWritten(written);
                }
                return;
            }
        }

        if (XdcSocket) {
            ZcProcessor.ProcessNotification(*XdcSocket);
            if (!(ZcProcessor.ZcStateIsOk() || ZcProcessor.ZcStateIsDisabled())) {
                TString err = ZcProcessor.ExtractErrText();
                if (err) {
                    YDB_LOG_WARN_COMP(::NActorsServices::INTERCONNECT_SESSION, "ZeroCopy op was non",
                        {"logPrefix", LogPrefix},
                        {"marker", "ICS26"},
                        {"success", err.data()});

                    Proxy->UpdateErrorStateLog(TActivationContext::Now(), "zc_error", err.data());
                }
            }
        }

        TTcpWriteStrategy xdcWriter(*this, XdcSocket, XdcPollerToken,
            ReceiveContext->XdcWriteBlocked, XdcBytesSent);
        if (const size_t w = xdcWriter.Write(XdcStream, xdcWriter.GetMaxBytesAtOnce())) {
            XdcStream.Advance(w);
            XdcOffset += w;
            written += w;
        }

        if (written) {
            Proxy->Metrics->AddTotalBytesWritten(written);
        }

        DropConfirmed(LastConfirmed);

        const bool writeBlockedByFullSendBuffer =
            mainWriter.IsWriteBlocked() || ReceiveContext->XdcWriteBlocked;
        if (WriteBlockedByFullSendBuffer < writeBlockedByFullSendBuffer) { // became blocked
            WriteBlockedCycles = GetCycleCountFast();
            YDB_LOG_DEBUG_COMP(::NActorsServices::INTERCONNECT_SESSION, "Hit send buffer limit",
                {"logPrefix", LogPrefix},
                {"marker", "ICS18"});
        } else if (writeBlockedByFullSendBuffer < WriteBlockedByFullSendBuffer) { // became unblocked
            WriteBlockedTotal += TDuration::Seconds(NHPTimer::GetSeconds(GetCycleCountFast() - WriteBlockedCycles));
        }
        WriteBlockedByFullSendBuffer = writeBlockedByFullSendBuffer;
    }

    void TInterconnectSessionTCP::Handle(NInterconnect::NRdma::TEvRdmaIoDone::TPtr& ev) {
        ++RdmaSendWrCompleted;
        if (!ev->Get()->IsSuccess()) {
            YDB_LOG_NOTICE("RDMA send failed",
                {"logPrefix", LogPrefix},
                {"marker", "ICRDMA"},
                {"source", ev->Get()->GetErrSource().data()},
                {"errCode", ev->Get()->GetErrCode()});
            ReestablishConnectionWithHandshake(TDisconnectReason::RdmaError());
            return;
        }
    }

    ssize_t TInterconnectSessionTCP::HandleWriteResult(ssize_t r, const TString& err) {
        if (r > 0) {
            return r;
        } else if (-r != EAGAIN && -r != EWOULDBLOCK) {
            const TString message = r == 0 ? "connection closed by peer"
                : err ? err
                : Sprintf("socket: %s", strerror(-r));

            YDB_LOG_NOTICE_COMP(::NActorsServices::INTERCONNECT_NETWORK, message,
                {"logPrefix", LogPrefix},
                {"selfNodeId", ::NActors::TActivationContext::AsActorContext().SelfID.NodeId()},
                {"peerNodeId", Proxy->PeerNodeId});

            if (r == 0 && !NumEventsInQueue && LastConfirmed == OutputCounter) {
                Terminate(TDisconnectReason::EndOfStream());
            } else {
                ReestablishConnectionWithHandshake(r == 0 ? TDisconnectReason::EndOfStream() : TDisconnectReason::FromErrno(-r));
            }
            return 0; // error indicator
        } else {
            return -1; // temporary error
        }
    }

    ssize_t TInterconnectSessionTCP::Write(NInterconnect::TOutgoingStream& stream, NInterconnect::TStreamSocket& socket,
            size_t maxBytes) {
        LWPROBE_IF_TOO_LONG(SlowICWriteData, Proxy->PeerNodeId, ms) {
            constexpr ui32 iovLimit = 256;

            ui32 maxElementsInIOV;
            if (Params.Encryption) {
                maxElementsInIOV = 1;
            } else {
#if defined(_win_)
                maxElementsInIOV = 1;
#elif defined(_linux_)
                maxElementsInIOV = Min<ui32>(iovLimit, sysconf(_SC_IOV_MAX));
#else
                maxElementsInIOV = 64;
#endif
            }

            // Note1: Zero copy socket write has noticiable overhead for memory managment inside kernel.
            // So now we try to use ZC only for XDC
            // Note2: Current socket encryption implementation does not allow to pass flags
            const bool tryZc = (XdcSocket && !Params.Encryption) ? (int)socket == (int)*XdcSocket : false;

            TStackVec<TConstIoVec, iovLimit> wbuffers;
            TStackVec<NInterconnect::TOutgoingStream::TBufController, iovLimit> zeroCtrl;

            stream.ProduceIoVec(wbuffers, maxElementsInIOV, maxBytes, tryZc ? &zeroCtrl : nullptr);
            Y_ABORT_UNLESS(!wbuffers.empty());

            TString err;
            ssize_t r = 0;
            { // issue syscall with timing
                const ui64 begin = GetCycleCountFast();

                if (zeroCtrl) {
                    r = ZcProcessor.ProcessSend(wbuffers, socket, zeroCtrl);
                    if (r < 0) {
                        err = ZcProcessor.GetErrReason();
                    }
                } else {
                    do {
                        if (wbuffers.size() == 1) {
                            auto& front = wbuffers.front();
                            r = socket.Send(front.Data, front.Size, &err);
                        } else {
                            r = socket.WriteV(reinterpret_cast<const iovec*>(wbuffers.data()), wbuffers.size());
                        }
                    } while (r == -EINTR);
                }

                const ui64 end = GetCycleCountFast();
                Proxy->Metrics->IncSendSyscalls((end - begin) * 1'000'000 / GetCyclesPerMillisecond());
            }

            return HandleWriteResult(r, err);
        }

        Y_UNREACHABLE();
    }

    void TInterconnectSessionTCP::SetForcePacketTimestamp(TDuration period) {
        if (period != TDuration::Max()) {
            // randomize period a bit
            period = TDuration::FromValue(period.GetValue() - RandomNumber<ui64>(period.GetValue() / 10));
            const TMonotonic when = TActivationContext::Monotonic() + period;
            if (when < ForcePacketTimestamp) {
                ForcePacketTimestamp = when;
                ScheduleFlush();
            }
        }
    }

    void TInterconnectSessionTCP::ScheduleFlush() {
        const TMonotonic nextFlushTimestamp = UseKernelLivenessMode()
            ? Min(ForcePacketTimestamp, ClockSkewPingTimestamp)
            : ForcePacketTimestamp;
        if (nextFlushTimestamp != TMonotonic::Max() && (FlushSchedule.empty() || nextFlushTimestamp < FlushSchedule.top())) {
            Schedule(nextFlushTimestamp, new TEvFlush);
            FlushSchedule.push(nextFlushTimestamp);
            MaxFlushSchedule = Max(MaxFlushSchedule, FlushSchedule.size());
            ++FlushEventsScheduled;
        }
    }

    void TInterconnectSessionTCP::HandleFlush() {
        const TMonotonic now = TActivationContext::Monotonic();
        while (FlushSchedule && now >= FlushSchedule.top()) {
            FlushSchedule.pop();
        }
        if (Socket) {
            if (now >= ForcePacketTimestamp) {
                ++ConfirmPacketsForcedByTimeout;
                ++FlushEventsProcessed;
                MakePacket(false); // just generate confirmation packet if we have preconditions for this
            }
            const TMonotonic nextFlushTimestamp = UseKernelLivenessMode()
                ? Min(ForcePacketTimestamp, ClockSkewPingTimestamp)
                : ForcePacketTimestamp;
            if (nextFlushTimestamp != TMonotonic::Max() && now < nextFlushTimestamp) {
                ScheduleFlush();
            }
            GenerateTraffic();
        }
    }

    void TInterconnectSessionTCP::ResetFlushLogic() {
        ForcePacketTimestamp = TMonotonic::Max();
        UnconfirmedBytes = 0;
        if (UseKernelLivenessMode()) {
            const TDuration clockSkewPingTimeout = Proxy->Common->Settings.ClockSkewPingTimeout;
            if (clockSkewPingTimeout == TDuration::Zero()) {
                ClockSkewPingTimestamp = TMonotonic::Max();
            } else {
                ClockSkewPingTimestamp = LastPingTimestamp + clockSkewPingTimeout;
                ScheduleFlush();
            }
        } else {
            Y_DEBUG_ABORT_UNLESS(ClockSkewPingTimestamp == TMonotonic::Max());
            const TDuration ping = Proxy->Common->Settings.PingPeriod;
            if (ping != TDuration::Zero() && !NumEventsInQueue) {
                SetForcePacketTimestamp(ping);
            }
        }
    }

    ui32 TInterconnectSessionTCP::MakePacket(bool data, TMaybe<ui64> pingMask) {
        NInterconnect::TOutgoingStream& stream = data ? OutgoingStream : OutOfBandStream;

#ifndef NDEBUG
        const size_t outgoingStreamSizeBefore = stream.CalculateOutgoingSize();
        const size_t xdcStreamSizeBefore = XdcStream.CalculateOutgoingSize();
#endif

        stream.Align();
        XdcStream.Align();

        const bool usePreallocatedInternalStream = UseRdmaSendReceiveTransport();
        if (usePreallocatedInternalStream &&
                !stream.PreallocateForWriting(TTcpPacketBuf::FullPacketSize)) {
            Proxy->Metrics->IncRdmaSendBufferAllocationFails();

            YDB_LOG_NOTICE("RDMA send buffer preallocation failed",
                {"logPrefix", LogPrefix},
                {"marker", "ICRDMA"},
                {"data", data},
                {"queuedEvents", NumEventsInQueue},
                {"streamSize", stream.CalculateOutgoingSize()},
                {"streamUnsent", stream.CalculateUnsentSize()});
            ReestablishConnectionWithHandshake(TDisconnectReason::RdmaError());
            return 0;
        }

        TTcpPacketOutTask packet(Params, stream, XdcStream, usePreallocatedInternalStream);
        ui64 serial = 0;

        if (data) {
            // generate serial for this data packet
            serial = ++OutputCounter;

            // fill the data packet
            Y_ABORT_UNLESS(NumEventsInQueue);
            LWPROBE_IF_TOO_LONG(SlowICFillSendingBuffer, Proxy->PeerNodeId, ms) {
                FillSendingBuffer(packet, serial);
            }
            Y_ABORT_UNLESS(!packet.IsEmpty());

            InflightDataAmount += packet.GetDataSize();
            RdmaInflightDataAmount += packet.GetRdmaPayloadSize();
            Proxy->Metrics->AddInflightDataAmount(packet.GetDataSize());
            Proxy->Metrics->AddInflightRdmaDataAmount(packet.GetRdmaPayloadSize());
            if ((InflightDataAmount + RdmaInflightDataAmount) > GetTotalInflightAmountOfData()) {
                Proxy->Metrics->IncInflyLimitReach();
            }

            if (AtomicGet(ReceiveContext->ControlPacketId) == 0) {
                AtomicSet(ReceiveContext->ControlPacketSendTimer, GetCycleCountFast());
                AtomicSet(ReceiveContext->ControlPacketId, OutputCounter);
            }

            // update payload activity timer
            LastPayloadActivityTimestamp = TActivationContext::Monotonic();
        } else if (pingMask) {
            serial = *pingMask;
        }

        const ui64 lastInputSerial = ReceiveContext->GetLastPacketSerialToConfirm();

        packet.Finish(serial, lastInputSerial);

        // count number of bytes pending for write
        const size_t packetSize = packet.GetPacketSize();

#ifndef NDEBUG
        const size_t outgoingStreamSizeAfter = stream.CalculateOutgoingSize();
        const size_t xdcStreamSizeAfter = XdcStream.CalculateOutgoingSize();

        Y_ABORT_UNLESS(outgoingStreamSizeAfter == outgoingStreamSizeBefore + packetSize &&
            xdcStreamSizeAfter == xdcStreamSizeBefore + packet.GetExternalSize(),
            "outgoingStreamSizeBefore# %zu outgoingStreamSizeAfter# %zu packetSize# %zu"
            " xdcStreamSizeBefore# %zu xdcStreamSizeAfter# %zu externalSize# %" PRIu32,
            outgoingStreamSizeBefore, outgoingStreamSizeAfter, packetSize,
            xdcStreamSizeBefore, xdcStreamSizeAfter, packet.GetExternalSize());
#endif

        // put outgoing packet metadata here
        if (data) {
            SendQueue.push_back(TOutgoingPacket{
                static_cast<ui32>(packetSize),
                static_cast<ui32>(packet.GetExternalSize()),
                packet.GetRdmaPayloadSize()
            });
        }

        YDB_LOG_DEBUG_COMP(::NActorsServices::INTERCONNECT_SESSION, "Outgoing packet",
            {"logPrefix", LogPrefix},
            {"marker", "ICS22"},
            {"serial", serial},
            {"confirm", lastInputSerial},
            {"dataSize", packet.GetDataSize()},
            {"rdmaPayload", packet.GetRdmaPayloadSize()},
            {"inflightDataAmount", InflightDataAmount},
            {"rdmaInflightDataAmount", RdmaInflightDataAmount});

        // reset forced packet sending timestamp as we have confirmed all received data
        ResetFlushLogic();

        ++PacketsGenerated;

        return packetSize;
    }

    void TInterconnectSessionTCP::DropConfirmed(ui64 confirm) {
        YDB_LOG_DEBUG_COMP(::NActorsServices::INTERCONNECT_SESSION, "Confirm",
            {"logPrefix", LogPrefix},
            {"marker", "ICS23"},
            {"count", confirm});

        bool checkResult = (LastConfirmed <= confirm && confirm <= OutputCounter);
        TStringBuilder stringPrefix;
        if (Y_UNLIKELY(!(checkResult))) {
            NActors::NStructuredLog::TTextWriter TextWriter;
            TextWriter.Write(stringPrefix, LogPrefix);
        }

        Y_ABORT_UNLESS(checkResult,
            "%s confirm# %" PRIu64 " LastConfirmed# %" PRIu64 " OutputCounter# %" PRIu64,
            stringPrefix.data(), confirm, LastConfirmed, OutputCounter);
        LastConfirmed = confirm;

        std::optional<ui64> lastDroppedSerial;
        ui32 numDropped = 0;

        // drop confirmed packets; this also includes any auxiliary packets as their serial is set to zero, effectively
        // making Serial <= confirm true
        size_t bytesDropped = 0;
        size_t bytesDroppedFromXdc = 0;
        size_t bytesDroppedFromRdma = 0;
        ui64 frontPacketSerial = OutputCounter - SendQueue.size() + 1;
        Y_DEBUG_ABORT_UNLESS(OutgoingIndex < SendQueue.size() || (OutgoingIndex == SendQueue.size() && !OutgoingOffset && !OutgoingStream),
            "OutgoingIndex# %zu SendQueue.size# %zu OutgoingOffset# %zu Unsent# %zu Total# %zu",
            OutgoingIndex, SendQueue.size(), OutgoingOffset, OutgoingStream.CalculateUnsentSize(),
            OutgoingStream.CalculateOutgoingSize());
        while (OutgoingIndex && frontPacketSerial <= confirm && SendQueue.front().ExternalSize <= XdcOffset) {
            auto& front = SendQueue.front();
            lastDroppedSerial.emplace(frontPacketSerial);
            XdcOffset -= front.ExternalSize;
            bytesDropped += front.PacketSize;
            bytesDroppedFromXdc += front.ExternalSize;
            bytesDroppedFromRdma += front.RdmaPayloadSize;
            ++numDropped;

            ++frontPacketSerial;
            SendQueue.pop_front();
            --OutgoingIndex;
        }

        if (!numDropped) {
            return;
        }

        const ui64 droppedDataAmount = bytesDropped + bytesDroppedFromXdc - sizeof(TTcpPacketHeader_v2) * numDropped;
        OutgoingStream.DropFront(bytesDropped);
        XdcStream.DropFront(bytesDroppedFromXdc);
        if (lastDroppedSerial) {
            ChannelScheduler->ForEach([&](TEventOutputChannel& channel) {
                channel.DropConfirmed(*lastDroppedSerial, *Pool);
            });
        }

        PacketsConfirmed += numDropped;
        InflightDataAmount -= droppedDataAmount;
        RdmaInflightDataAmount -= bytesDroppedFromRdma;
        Proxy->Metrics->SubInflightDataAmount(droppedDataAmount);
        Proxy->Metrics->SubInflightRdmaDataAmount(bytesDroppedFromRdma);
        LWPROBE(DropConfirmed, Proxy->PeerNodeId, droppedDataAmount, InflightDataAmount);

        YDB_LOG_DEBUG_COMP(::NActorsServices::INTERCONNECT_SESSION, "Exit bytes bytes bytes dropped rdma bytes dropped packets",
            {"logPrefix", LogPrefix},
            {"marker", "ICS24"},
            {"inflightDataAmount", InflightDataAmount},
            {"rdmaInflightDataAmount", RdmaInflightDataAmount},
            {"droppedDataAmount", droppedDataAmount},
            {"bytesDroppedFromRdma", bytesDroppedFromRdma},
            {"numDropped", numDropped});

        Pool->Trim(); // send any unsent free requests

        RearmCloseOnIdle();
    }

    void TInterconnectSessionTCP::FillSendingBuffer(TTcpPacketOutTask& task, ui64 serial) {
        ui32 bytesGenerated = 0;

        Y_ABORT_UNLESS(NumEventsInQueue);
        while (NumEventsInQueue) {
            TEventOutputChannel *channel = ChannelScheduler->PickChannelWithLeastConsumedWeight();
            Y_DEBUG_ABORT_UNLESS(!channel->IsEmpty());

            // generate some data within this channel
            const ui64 netBefore = channel->GetBufferedAmountOfData();
            const ui32 grossBefore = task.GetDataSize();
            const bool eventDone = channel->FeedBuf(task, serial, RdmaQp ? RdmaQp->GetDeviceIndex() : -1);
            const ui32 grossAfter = task.GetDataSize();
            Y_DEBUG_ABORT_UNLESS(grossBefore <= grossAfter);
            const ui32 gross = grossAfter - grossBefore;
            channel->UnaccountedTraffic += gross;
            const ui64 netAfter = channel->GetBufferedAmountOfData();
            Y_DEBUG_ABORT_UNLESS(netAfter <= netBefore, "netBefore# %" PRIu64 " netAfter# %" PRIu64, netBefore, netAfter); // net amount should shrink
            const ui64 net = netBefore - netAfter; // number of net bytes serialized

            // adjust metrics for local and global queue size
            TotalOutputQueueSize -= net;
            Proxy->Metrics->SubOutputBuffersTotalSize(net);
            bytesGenerated += gross;
            Y_DEBUG_ABORT_UNLESS(gross || !net, "net# %" PRIu64 " gross# %" PRIu32, net, gross);

            // return it back to queue or delete, depending on whether this channel is still working or not
            ChannelScheduler->FinishPick(gross, EqualizeCounter);

            // update some stats if the packet was fully serialized
            if (eventDone) {
                ++MessagesWrittenToBuffer;

                Y_ABORT_UNLESS(NumEventsInQueue);
                --NumEventsInQueue;

                if (!NumEventsInQueue) {
                    SetOutputStuckFlag(false);
                }
            }

            if (!gross) { // no progress -- almost full packet buffer
                break;
            }
        }

        Y_ABORT_UNLESS(bytesGenerated); // ensure we are not stalled in serialization
    }

    ui32 TInterconnectSessionTCP::CalculateQueueUtilization() {
        SwitchStuckPeriod();
        ui64 sumBusy = 0, sumPeriod = 0;
        for (auto iter = OutputQueueUtilization.begin(); iter != OutputQueueUtilization.end() - 1; ++iter) {
            sumBusy += iter->first;
            sumPeriod += iter->second;
        }
        return sumBusy * 1000000 / sumPeriod;
    }

    void TInterconnectSessionTCP::SendUpdateToWhiteboard(bool connected, bool reschedule) {
        using EFlag = TWhiteboardSessionStatus::EFlag;
        const ui32 utilization = Socket ? CalculateQueueUtilization() : 0;

        if (const auto& callback = Proxy->Common->UpdateWhiteboard) {
            EFlag flagState = EFlag::RED;

            if (Socket) {
                flagState = EFlag::GREEN;

                do {
                    if (!UseKernelLivenessMode()) {
                        auto lastInputDelay = TActivationContext::Monotonic() - LastInputActivityTimestamp;
                        if (lastInputDelay * 4 >= GetDeadPeerTimeout() * 3) {
                            flagState = EFlag::ORANGE;
                            break;
                        } else if (lastInputDelay * 2 >= GetDeadPeerTimeout()) {
                            flagState = EFlag::YELLOW;
                        }
                    }

                    // check utilization
                    if (utilization > 875000) { // 7/8
                        flagState = EFlag::ORANGE;
                        break;
                    } else if (utilization > 500000) { // 1/2
                        flagState = EFlag::YELLOW;
                    }
                } while (false);
            }

            callback({
                .ActorSystem = TActivationContext::ActorSystem(),
                .PeerNodeId = Proxy->PeerNodeId,
                .PeerName = Proxy->Metrics->GetHumanFriendlyPeerHostName(),
                .Connected = connected,
                .SessionClosed = !connected,
                .SessionPendingConnection = connected && !Socket,
                .SessionConnected = connected && Socket,
                .ConnectStatus = flagState,
                .ClockSkewUs = ReceiveContext->ClockSkew_us,
                .SameScope = Proxy->Common->LocalScopeId == Params.PeerScopeId,
                .PingTimeUs = ReceiveContext->PingRTT_us,
                .ScopeId = Params.PeerScopeId,
                .Utilization = Utilized,
                .ConnectTime = LastHandshakeDone.MilliSeconds(),
                .BytesWrittenToSocket = BytesWrittenToSocket,
                .PeerBridgePileName = Proxy->PeerBridgePileName.value_or(""),
            });
        }

        if (connected && reschedule) {
            Schedule(TDuration::Seconds(1), new TEvents::TEvWakeup);
        }
    }

    void TInterconnectSessionTCP::SetOutputStuckFlag(bool state) {
        if (OutputStuckFlag == state)
            return;

        if (OutputQueueUtilization.Size() == 0)
            return;

        auto& lastpair = OutputQueueUtilization.Last();
        if (state)
            lastpair.first -= GetCycleCountFast();
        else
            lastpair.first += GetCycleCountFast();

        OutputStuckFlag = state;

        if (state) {
            Proxy->Common->AddSessionWithDataInQueue();
        } else {
            Proxy->Common->RemoveSessionWithDataInQueue();
        }
    }

    void TInterconnectSessionTCP::SwitchStuckPeriod() {
        auto now = GetCycleCountFast();
        if (OutputQueueUtilization.Size() != 0) {
            auto& lastpair = OutputQueueUtilization.Last();
            lastpair.second = now - lastpair.second;
            if (OutputStuckFlag)
                lastpair.first += now;
        }

        OutputQueueUtilization.Push(std::pair<ui64, ui64>(0, now));
        if (OutputStuckFlag)
            OutputQueueUtilization.Last().first -= now;
    }

    TDuration TInterconnectSessionTCP::GetDeadPeerTimeout() const {
        return Coalesce(Proxy->Common->Settings.DeadPeer, DEFAULT_DEADPEER_TIMEOUT);
    }

    TDuration TInterconnectSessionTCP::GetCloseOnIdleTimeout() const {
        return Proxy->Common->Settings.CloseOnIdle;
    }

    TDuration TInterconnectSessionTCP::GetLostConnectionTimeout() const {
        return Coalesce(Proxy->Common->Settings.LostConnection, DEFAULT_LOST_CONNECTION_TIMEOUT);
    }

    ui32 TInterconnectSessionTCP::GetTotalInflightAmountOfData() const {
        return Coalesce(Proxy->Common->Settings.TotalInflightAmountOfData, DEFAULT_TOTAL_INFLIGHT_DATA);
    }

    ui64 TInterconnectSessionTCP::GetMaxCyclesPerEvent() const {
        return DurationToCycles(TDuration::MicroSeconds(50));
    }

    void TInterconnectSessionTCP::IssuePingRequest() {
        const TDuration period = UseKernelLivenessMode()
            ? Proxy->Common->Settings.ClockSkewPingTimeout
            : PingPeriodicity;
        if (period == TDuration::Zero()) {
            return;
        }
        const TMonotonic now = TActivationContext::Monotonic();
        if (now >= LastPingTimestamp + period) {
            YDB_LOG_DEBUG_COMP(::NActorsServices::INTERCONNECT_SESSION, "Issuing ping request",
                {"logPrefix", LogPrefix},
                {"marker", "ICS00"});
            LastPingTimestamp = now;
            if (Socket) {
                MakePacket(false, GetCycleCountFast() | TTcpPacketBuf::PingRequestMask);
                MakePacket(false, TInstant::Now().MicroSeconds() | TTcpPacketBuf::ClockMask);
            }
        }
    }

    void TInterconnectSessionTCP::Handle(TEvProcessPingRequest::TPtr ev) {
        if (Socket) {
            MakePacket(false, ev->Get()->Payload | TTcpPacketBuf::PingResponseMask);
            GenerateTraffic();
        }
    }

    void TInterconnectSessionTCP::UpdateUtilization() {
        Proxy->Metrics->SetUtilization(1'000'000 * Utilized, 1'000'000 * Starving);
    }

    void TInterconnectSessionTCP::GenerateHttpInfo(NMon::TEvHttpInfoRes::TPtr& ev) {
        TStringStream str;
        ev->Get()->Output(str);

        HTML(str) {
            DIV_CLASS("panel panel-info") {
                DIV_CLASS("panel-heading") {
                    str << "Session";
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
                        TABLEBODY() {
                            TABLER() {
                                TABLED() {
                                    str << "Encryption";
                                }
                                TABLED() {
                                    str << (Params.Encryption ? "<font color=green>Enabled</font>" : "<font color=red>Disabled</font>");
                                }
                            }
                            if (auto *x = dynamic_cast<NInterconnect::TSecureSocket*>(Socket.Get())) {
                                TABLER() {
                                    TABLED() {
                                        str << "Cipher name";
                                    }
                                    TABLED() {
                                        str << x->GetCipherName();
                                    }
                                }
                                TABLER() {
                                    TABLED() {
                                        str << "Cipher bits";
                                    }
                                    TABLED() {
                                        str << x->GetCipherBits();
                                    }
                                }
                                TABLER() {
                                    TABLED() {
                                        str << "Protocol";
                                    }
                                    TABLED() {
                                        str << x->GetProtocolName();
                                    }
                                }
                                TABLER() {
                                    TABLED() {
                                        str << "Peer CN";
                                    }
                                    TABLED() {
                                        str << x->GetPeerCommonName();
                                    }
                                }
                                TABLER() {
                                    TABLED() {
                                        str << "Signature algorithm";
                                    }
                                    TABLED() {
                                        str << x->GetSignatureAlgorithm();
                                    }
                                }
                            }
                            TABLER() {
                                TABLED() { str << "AuthOnly CN"; }
                                TABLED() { str << Params.AuthCN; }
                            }
                            TABLER() {
                                TABLED() {
                                    str << "Local scope id";
                                }
                                TABLED() {
                                    str << ScopeIdToString(Proxy->Common->LocalScopeId);
                                }
                            }
                            TABLER() {
                                TABLED() {
                                    str << "Peer scope id";
                                }
                                TABLED() {
                                    str << ScopeIdToString(Params.PeerScopeId);
                                }
                            }
                            TABLER() {
                                TABLED() {
                                    str << "This page generated at";
                                }
                                TABLED() {
                                    str << TActivationContext::Now() << " / " << Now();
                                }
                            }
                            TABLER() {
                                TABLED() {
                                    str << "SelfID";
                                }
                                TABLED() {
                                    str << SelfId().ToString();
                                }
                            }
                            TABLER() {
                                TABLED() { str << "Frame version/Checksum"; }
                                TABLED() { str << (Params.Encryption ? "v2/none" : Params.UseXxhash ? "v2/xxhash" : "v2/crc32c"); }
                            }
                            TABLER() {
                                TABLED() { str << "RdmaMode" ; }
                                TABLED() {
                                    if (Params.UseRdmaRead || Params.AllowRdmaSendReceive) {
                                        str << "On";
                                        if (Params.UseRdmaRead && Params.ChecksumRdmaEvent) {
                                            str << " | SoftwareChecksum";
                                        }
                                        if (Params.AllowRdmaSendReceive) {
                                            str << " | SendReceive";
                                        }
                                    } else {
                                        str << "Off";
                                    }
                                }
                            }
#define MON_VAR(NAME)     \
    TABLER() {            \
        TABLED() {        \
            str << #NAME; \
        }                 \
        TABLED() {        \
            str << NAME;  \
        }                 \
    }

                            MON_VAR(Created)
                            MON_VAR(Params.UseExternalDataChannel)
                            TABLER() {
                                TABLED() { str << "Params.UseKernelLiveness"; }
                                TABLED() { str << UseKernelLivenessMode(); }
                            }
                            MON_VAR(NewConnectionSet)
                            MON_VAR(ReceiverId)
                            MON_VAR(MessagesGot)
                            MON_VAR(MessagesWrittenToBuffer)
                            MON_VAR(PacketsGenerated)
                            MON_VAR(PacketsConfirmed)
                            MON_VAR(ConfirmPacketsForcedBySize)
                            MON_VAR(ConfirmPacketsForcedByTimeout)

                            TABLER() {
                                TABLED() {
                                    str << "Virtual self ID";
                                }
                                TABLED() {
                                    str << Proxy->SessionVirtualId.ToString();
                                }
                            }
                            TABLER() {
                                TABLED() {
                                    str << "Virtual peer ID";
                                }
                                TABLED() {
                                    str << Proxy->RemoteSessionVirtualId.ToString();
                                }
                            }
                            TABLER() {
                                TABLED() {
                                    str << "Socket";
                                }
                                TABLED() {
                                    str << (Socket ? i64(*Socket) : -1);
                                }
                            }
                            TABLER() {
                                TABLED() {
                                    str << "XDC socket";
                                }
                                TABLED() {
                                    str << (XdcSocket ? i64(*XdcSocket) : -1);
                                }
                            }

                            ui32 unsentQueueSize = Socket ? Socket->GetUnsentQueueSize() : 0;

                            const TMonotonic now = TActivationContext::Monotonic();

                            MON_VAR(OutputStuckFlag)
                            MON_VAR(SendQueue.size())
                            MON_VAR(NumEventsInQueue)
                            MON_VAR(TotalOutputQueueSize)
                            MON_VAR(InflightDataAmount)
                            MON_VAR(RdmaInflightDataAmount)
                            MON_VAR(unsentQueueSize)
                            MON_VAR(SendBufferSize)
                            MON_VAR(now - LastInputActivityTimestamp)
                            MON_VAR(now - LastPayloadActivityTimestamp)
                            MON_VAR(LastHandshakeDone)
                            MON_VAR(OutputCounter)
                            MON_VAR(LastConfirmed)
                            MON_VAR(FlushSchedule.size())
                            MON_VAR(MaxFlushSchedule)
                            MON_VAR(FlushEventsScheduled)
                            MON_VAR(FlushEventsProcessed)

                            MON_VAR(GetWriteBlockedTotal())

                            MON_VAR(BytesWrittenToSocket)
                            MON_VAR(XdcBytesSent)

                            MON_VAR(OutgoingStream.CalculateOutgoingSize())
                            MON_VAR(OutgoingStream.CalculateUnsentSize())
                            MON_VAR(OutgoingStream.GetSendQueueSize())
                            MON_VAR(OutgoingOffset)
                            MON_VAR(OutgoingIndex)

                            MON_VAR(OutOfBandStream.CalculateOutgoingSize())
                            MON_VAR(OutOfBandStream.CalculateUnsentSize())
                            MON_VAR(OutOfBandStream.GetSendQueueSize())
                            MON_VAR(BytesAlignedForOutOfBand)
                            MON_VAR(OutOfBandBytesSent)

                            MON_VAR(XdcStream.CalculateOutgoingSize())
                            MON_VAR(XdcStream.CalculateUnsentSize())
                            MON_VAR(XdcStream.GetSendQueueSize())
                            MON_VAR(XdcOffset)

                            MON_VAR(RdmaSendWrSubmitted)
                            MON_VAR(RdmaSendWrCompleted)

                            MON_VAR(CpuStarvationEvents)
                            MON_VAR(CpuStarvationEventsOnWriteData)
                            MON_VAR(AppLevelNagleDeadlineScheduled)
                            MON_VAR(AppLevelNagleDeadlineFired)
                            MON_VAR(AppLevelNagleFullBatchWakeups)

                            UpdateState();

                            TABLER() {
                                TABLED() { str << "Utilization"; }
                                TABLED() {
                                    str << Sprintf("%.1f%%", 100 * Utilized) << " / " << Sprintf("%.1f%%", Starving);
                                }
                            }

                            TString clockSkew;
                            i64 x = GetClockSkew();
                            if (x < 0) {
                                clockSkew = Sprintf("-%s", TDuration::MicroSeconds(-x).ToString().data());
                            } else {
                                clockSkew = Sprintf("+%s", TDuration::MicroSeconds(x).ToString().data());
                            }

                            MON_VAR(now - LastPingTimestamp)
                            MON_VAR(GetPingRTT())
                            MON_VAR(clockSkew)

                            MON_VAR(GetDeadPeerTimeout())
                            MON_VAR(GetTotalInflightAmountOfData())
                            MON_VAR(GetCloseOnIdleTimeout())
                            MON_VAR(Subscribers.size())
                            MON_VAR(SubscriberHistory.size())
                            TABLER() {
                                TABLED() { str << "ZeroCopy state"; }
                                TABLED() { str << ZcProcessor.GetCurrentStateName(); }
                            }
                            TABLER() {
                                TABLED() { str << "ZeroCopy confirmed send with copy / confirmed send total"; }
                                TABLED() {
                                    str << Sprintf("%lu / %lu", ZcProcessor.GetConfirmedWithCopy(), ZcProcessor.GetConfirmed());
                                }
                            }
                            TABLER() {
                                TABLED() { str << "ZeroCopy lag (in transfers)"; }
                                TABLED() {
                                    str << ZcProcessor.GetZcLag();
                                }
                            }
                            TABLER() {
                                TABLED() { str << "ZeroCopy send bytes (total)"; }
                                TABLED() {
                                    str << ZcProcessor.GetSendAsZcBytes();
                                }
                            }
                        }
                    }
                }
            }

            const bool collectSubscriptionStackTrace = Proxy->Common->Settings.CollectSubscriptionStackTrace;
            auto aggregateSubscribers = [&](const auto& subscribers) {
                TSubscriberHistory subscriberGroups;
                for (const auto& [actorId, info] : subscribers) {
                    Y_UNUSED(actorId);
                    ++subscriberGroups[TSubscriberHistoryKey(info.StackTrace, info.ActivityIndex, info.EventTypeName)];
                }
                return subscriberGroups;
            };

            auto renderSubscriberGroups = [&](TStringBuf title, const TSubscriberHistory& subscriberGroups,
                    bool showOverflowWarning = false) {
                if (subscriberGroups.empty() && !showOverflowWarning) {
                    return;
                }

                DIV_CLASS("panel panel-info") {
                    DIV_CLASS("panel-heading") {
                        str << title;
                    }
                    DIV_CLASS("panel-body") {
                        if (showOverflowWarning) {
                            DIV_CLASS("alert alert-warning") {
                                str << "Subscription history storage limit of " << MaxSubscriberHistoryEntries
                                    << " aggregated entries has been reached; new history groups are no longer added.";
                            }
                        }
                        TABLE_CLASS("table table-sortable") {
                            TABLEHEAD() {
                                TABLER() {
                                    TABLEH() { str << "Count"; }
                                    TABLEH() { str << "Activity"; }
                                    if (collectSubscriptionStackTrace) {
                                        TABLEH() { str << "EventTypeName"; }
                                    }
                                    if (collectSubscriptionStackTrace) {
                                        TABLEH() { str << "StackTrace"; }
                                    }
                                }
                            }
                            TABLEBODY() {
                                for (const auto& [groupKey, count] : subscriberGroups) {
                                    const auto& [stackTrace, activityIndex, eventTypeName] = groupKey;
                                    TABLER() {
                                        TABLED() { str << count; }
                                        TABLED() { str << EncodeHtmlPcdata(FormatActivityName(activityIndex)); }
                                        if (collectSubscriptionStackTrace) {
                                            TABLED() { str << EncodeHtmlPcdata(FormatEventTypeName(eventTypeName)); }
                                            TABLED() {
                                                if (stackTrace.empty()) {
                                                    str << "manual";
                                                } else {
                                                    PRE() {
                                                        str << EncodeHtmlPcdata(stackTrace);
                                                    }
                                                }
                                            }
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            };

            renderSubscriberGroups("Subscriptions", aggregateSubscribers(Subscribers));
            renderSubscriberGroups("Subscription history", SubscriberHistory, SubscriberHistoryOverflow);
        }

        auto h = std::make_unique<IEventHandle>(ev->Recipient, ev->Sender, new NMon::TEvHttpInfoRes(str.Str()));
        if (ReceiverId) {
            h->Rewrite(h->Type, ReceiverId);
        }
        TActivationContext::Send(h.release());
    }

    void TInterconnectSessionKiller::Bootstrap() {
        auto sender = SelfId();
        const auto eventFabric = [&sender](const TActorId& recp) -> IEventHandle* {
            auto ev = new TEvSessionBufferSizeRequest();
            return new IEventHandle(recp, sender, ev, IEventHandle::FlagTrackDelivery);
        };
        RepliesNumber = TActivationContext::ActorSystem()->BroadcastToProxies(eventFabric);
        Become(&TInterconnectSessionKiller::StateFunc);
    }

    void CreateSessionKillingActor(TInterconnectProxyCommon::TPtr common) {
        TActivationContext::ActorSystem()->Register(new TInterconnectSessionKiller(common));
    }
}
