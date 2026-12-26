#include "interconnect_tcp_session_v2.h"
#include "interconnect_tcp_proxy.h"
#include "subscriber_liveness_checker.h"

#include <util/stream/str.h>
#include <util/string/cast.h>

#define YDB_LOG_THIS_FILE_COMPONENT ::NActorsServices::INTERCONNECT_SESSION

namespace NActors {

    class TInterconnectSessionTCPv2::TDirectSessionV2 final : public IDirectSession {
        TIntrusivePtr<IUringEngine> Engine;
        ui64 Conn;
        std::atomic_bool Stopped{false};

    public:
        TDirectSessionV2(TIntrusivePtr<IUringEngine> engine, ui64 conn)
            : Engine(std::move(engine))
            , Conn(conn)
        {}

        bool Send(TAutoPtr<IEventHandle> ev, TIntrusivePtr<IReceiveCallback> replyCallback) override {
            if (Stopped) {
                return false;
            }
            Engine->Send(Conn, std::unique_ptr<IEventHandle>(ev.Release()), std::move(replyCallback));
            return true;
        }

        void RegisterReceiveCallback(const TActorId& localActorId, TIntrusivePtr<IReceiveCallback> callback) override {
            if (Stopped) {
                return;
            }
            Engine->RegisterReceiveCallback(Conn, localActorId, std::move(callback));
        }

        void UnregisterReceiveCallback(const TActorId& localActorId) override {
            if (Stopped) {
                return;
            }
            Engine->RegisterReceiveCallback(Conn, localActorId, nullptr);
        }

        void Shutdown() {
            Stopped.store(true);
        }
    };

    TInterconnectSessionTCPv2::TInterconnectSessionTCPv2(TInterconnectProxyTCP* const proxy)
        : TActor(&TInterconnectSessionTCPv2::StateFunc)
        , Proxy(proxy)
    {}

    void TInterconnectSessionTCPv2::Init(const TSessionParams& params) {
        Params = params;
        Y_ABORT_UNLESS(!Params.AuthOnly);
        Proxy->Metrics->SetPeerScopeId(Params.PeerScopeId);
        Proxy->Metrics->SetConnected(0, EInterconnectSessionVersion::V2);
        SetPrefix(YDB_LOG_CREATE_MESSAGE(
            {"selfActorKind", "SessionV2"},
            {"selfActorId", SelfId()},
            {"nodeId", Proxy->PeerNodeId}));
        if (const TDuration interval = Proxy->Common->Settings.SubscriberLivenessCheckInterval;
                interval != TDuration::Zero()) {
            Schedule(interval, NActors::NewEvent<TEvPrivate::TEvCheckSubscriberLiveness>());
        }
        YDB_LOG_INFO("V2 session created",
            {"logPrefix", LogPrefix},
            {"marker", "ICS90"});
    }

    void TInterconnectSessionTCPv2::SetNewConnection(TEvHandshakeDone::TPtr& ev) {
        // v2 establishes exactly one connection for its lifetime (no continuation)
        Y_ABORT_UNLESS(!Socket, "TInterconnectSessionTCPv2 does not support connection continuation");

        YDB_LOG_INFO("Handshake done",
            {"logPrefix", LogPrefix},
            {"marker", "ICS91"},
            {"sender", ev->Sender},
            {"self", ev->Get()->Self},
            {"peer", ev->Get()->Peer},
            {"socket", i64(*ev->Get()->Socket)},
            {"compression", Params.GetCompressionName()});

        Socket = std::move(ev->Get()->Socket);
        XdcSocket = std::move(ev->Get()->XdcSocket);

        Proxy->Metrics->SetConnected(1, EInterconnectSessionVersion::V2);

        // Register the socket with the shared io_uring engine and start driving traffic.
        Y_ABORT_UNLESS(Proxy->Common->UringEngineV2);
        auto onDisconnectCallback = [selfId = SelfId(), as = TActivationContext::ActorSystem()](TDisconnectReason reason) {
            as->Send(selfId, NActors::NewEvent<TEvPrivate::TEvTerminate>(reason));
        };
        // OpenSSL performs nonblocking socket operations on encrypted sessions; plain sessions use io_uring
        // data operations and can leave the descriptor in blocking mode.
        if (!Params.Encryption) {
            SetNonBlock(*Socket, false);
        }
        const bool useXdc = Params.UseExternalDataChannel && XdcSocket;
        if (useXdc && !Params.Encryption) {
            SetNonBlock(*XdcSocket, false);
        }
        EngineHandle = Proxy->Common->UringEngineV2->Register(Socket, SelfId(), Params.PeerScopeId,
            onDisconnectCallback, SelfId().NodeId() < Proxy->PeerNodeId, ClockSkew, PingRTT,
            useXdc ? XdcSocket : TIntrusivePtr<NInterconnect::TStreamSocket>{}, GetCompressionMode());
        if (!EngineHandle) {
            YDB_LOG_ERROR("V2 io_uring engine failed to register the connection",
                {"logPrefix", LogPrefix},
                {"marker", "ICS99"});
            return Terminate(TDisconnectReason::LostConnection());
        }

        DirectSession = std::make_shared<TDirectSessionV2>(Proxy->Common->UringEngineV2, EngineHandle);
    }

    void TInterconnectSessionTCPv2::Terminate(TDisconnectReason reason) {
        YDB_LOG_INFO("V2 session terminated",
            {"logPrefix", LogPrefix},
            {"marker", "ICS92"},
            {"reason", reason});

        if (const TString& s = reason.ToString()) {
            Proxy->Metrics->IncDisconnectByReason(s);
        }

        Proxy->UpdateErrorStateLog(TActivationContext::Now(), "close_socket", reason.ToString().data());
        Proxy->Metrics->IncDisconnections();
        Proxy->Metrics->SetConnected(0, EInterconnectSessionVersion::V2);
        Proxy->RegisterDisconnect();

        IActor::InvokeOtherActor(*Proxy, &TInterconnectProxyTCP::UnregisterSession, this);

        // atomically disconnect the direct interface so racing user threads observe a clean shutdown
        if (DirectSession) {
            DirectSession->Shutdown();
        }

        // Shutting down the socket forces any in-flight writev/recv to complete promptly.
        if (Socket) {
            Socket->Shutdown(SHUT_RDWR);
        }
        if (XdcSocket) {
            XdcSocket->Shutdown(SHUT_RDWR);
        }

        for (const auto& [actorId, info] : Subscribers) {
            Send(actorId, NActors::NewEvent<TEvInterconnect::TEvNodeDisconnected>(Proxy->PeerNodeId), 0, info.Cookie);
        }
        Subscribers.clear();

        Proxy->Common->UringEngineV2->Unregister(EngineHandle);

        TActor::PassAway();
    }

    THolder<TEvHandshakeAck> TInterconnectSessionTCPv2::ProcessHandshakeRequest(TEvHandshakeAsk::TPtr& ev) {
        Y_UNUSED(ev);
        // v2 does not support continuation; the proxy is expected to reject such requests via
        // SupportsContinuation(), so we should never get here.
        Y_ABORT("TInterconnectSessionTCPv2 does not support handshake continuation");
    }

    void TInterconnectSessionTCPv2::StartHandshake() {
        // no continuation -- lost connection means the session is gone
        YDB_LOG_INFO("StartHandshake on v2 session -> terminating (no continuation)",
            {"logPrefix", LogPrefix},
            {"marker", "ICS93"});
        Terminate(TDisconnectReason::LostConnection());
    }

    void TInterconnectSessionTCPv2::ReestablishConnectionWithHandshake(TDisconnectReason reason) {
        // no continuation -- lost connection means the session is gone
        YDB_LOG_INFO("ReestablishConnectionWithHandshake on v2 session -> terminating (no continuation)",
            {"logPrefix", LogPrefix},
            {"marker", "ICS94"});
        Terminate(std::move(reason));
    }

    void TInterconnectSessionTCPv2::CloseInputSession() {
        // v2 has no separate input session; a request to close the input means the connection is being
        // torn down
        Terminate(TDisconnectReason::UserRequest());
    }

    void TInterconnectSessionTCPv2::AddSubscriber(const TActorId& actorId, ui64 cookie, ui32 activityIndex) {
        Subscribers[actorId] = {
            .Cookie = cookie,
            .ActivityIndex = activityIndex,
        };
    }

    IEventBase* TInterconnectSessionTCPv2::MakeNodeConnectedEvent() const {
        return NActors::NewEvent<TEvInterconnect::TEvNodeConnected>(Proxy->PeerNodeId, DirectSession);
    }

    void TInterconnectSessionTCPv2::EnqueueOutgoing(TAutoPtr<IEventHandle> ev) {
        if (Proxy->Common->Settings.V2.EnablePreserializeEvents) {
            ev->Preserialize(Params.UseExternalDataChannel);
        }
        Proxy->Common->UringEngineV2->Send(EngineHandle, std::unique_ptr<IEventHandle>(ev.Release()));
    }

    void TInterconnectSessionTCPv2::Forward(STATEFN_SIG) {
        Proxy->ValidateEvent(ev, "Forward");
        if (ev->Flags & IEventHandle::FlagSubscribeOnSession) {
            AddSubscriber(ev->Sender, ev->Cookie);
            Send(ev->Sender, MakeNodeConnectedEvent(), 0, ev->Cookie);
        }
        EnqueueOutgoing(std::move(ev));
    }

    void TInterconnectSessionTCPv2::ForwardWithSubscribe(STATEFN_SIG) {
        Proxy->ValidateEvent(ev, "ForwardWithSubscribe");
        auto msg = ev->Release<TEvForwardSubscribeSession>();
        Y_ABORT_UNLESS(msg->Event);
        AddSubscriber(msg->Event->Sender, msg->Event->Cookie, msg->ActivityIndex);
        Send(msg->Event->Sender, MakeNodeConnectedEvent(), 0, msg->Event->Cookie);
        EnqueueOutgoing(TAutoPtr<IEventHandle>(msg->Event.Release()));
    }

    void TInterconnectSessionTCPv2::HandleSubscribe(STATEFN_SIG) {
        YDB_LOG_DEBUG("Subscribe for session state",
            {"logPrefix", LogPrefix},
            {"marker", "ICS96"},
            {"sender", ev->Sender});
        AddSubscriber(ev->Sender, ev->Cookie);
        Send(ev->Sender, MakeNodeConnectedEvent(), 0, ev->Cookie);
    }

    void TInterconnectSessionTCPv2::HandleUnsubscribe(STATEFN_SIG) {
        YDB_LOG_DEBUG("Unsubscribe for session state",
            {"logPrefix", LogPrefix},
            {"marker", "ICS97"},
            {"sender", ev->Sender});
        Subscribers.erase(ev->Sender);
    }

    void TInterconnectSessionTCPv2::CheckSubscriberLiveness() {
        const TDuration interval = Proxy->Common->Settings.SubscriberLivenessCheckInterval;
        if (interval == TDuration::Zero()) {
            return;
        }

        RegisterSubscriberLivenessChecker(SelfId(), Subscribers);
        Schedule(interval, NActors::NewEvent<TEvPrivate::TEvCheckSubscriberLiveness>());
    }

    void TInterconnectSessionTCPv2::HandlePoison() {
        Terminate(TDisconnectReason::UserRequest());
    }

    ui64 TInterconnectSessionTCPv2::GetTotalOutputQueueSize() const {
        return Proxy->Common->UringEngineV2->GetTotalOutputQueueSize(EngineHandle);
    }

    std::optional<ui8> TInterconnectSessionTCPv2::GetXDCFlags() const {
        if (Params.UseExternalDataChannel && XdcSocket) {
            return TInterconnectProxyTCP::TProxyStats::NONE;
        }
        return std::nullopt;
    }

    TV2CompressionMode TInterconnectSessionTCPv2::GetCompressionMode() const {
        const bool useXdc = Params.UseExternalDataChannel && XdcSocket;
        return TV2CompressionMode{
            .Main = Params.UseCompressionZstd,
            .Xdc = Params.UseCompressionZstd && Params.UseXdcCompression && useXdc,
        };
    }

    void TInterconnectSessionTCPv2::GenerateHttpInfo(NMon::TEvHttpInfoRes::TPtr& ev) {
        TStringOutput str(const_cast<TString&>(static_cast<NMon::TEvHttpInfoRes*>(ev->Get())->Answer));
        str << "<div class=\"panel panel-info\">"
               "<div class=\"panel-heading\">Session (v2)</div>"
               "<div class=\"panel-body\">";
        str << "<table class=\"table\">";
        str << "<tr><td>EngineHandle</td><td>" << EngineHandle << "</td></tr>";
        str << "<tr><td>Subscribers.size()</td><td>" << Subscribers.size() << "</td></tr>";
        str << "<tr><td>Params.Encryption</td><td>" << Params.Encryption << "</td></tr>";
        str << "<tr><td>Params.UseExternalDataChannel</td><td>" << Params.UseExternalDataChannel << "</td></tr>";
        str << "<tr><td>Params.UseCompressionZstd</td><td>" << Params.UseCompressionZstd << "</td></tr>";
        str << "<tr><td>Params.UseXdcCompression</td><td>" << Params.UseXdcCompression << "</td></tr>";
        str << "<tr><td>Compression</td><td>" << Params.GetCompressionName() << "</td></tr>";
        str << "</table>";
        str << "</div></div>";
        Proxy->Common->UringEngineV2->IssueMonRequest(EngineHandle, std::move(ev));
    }

}
