#include "http_proxy.h"
#include "http_proxy_sock_impl.h"
#include "http_proxy_ssl.h"
#include "http2.h"
#include "http2_frames.h"

#include <openssl/x509.h>
#include <openssl/pem.h>

#include <util/string/cast.h>
#include <util/string/strip.h>

#include <type_traits>

#define YDB_LOG_THIS_FILE_COMPONENT HttpLog

namespace NHttp {

using namespace NActors;

template <typename TSocketImpl>
class TIncomingConnectionActor : public TActor<TIncomingConnectionActor<TSocketImpl>>, public TSocketImpl, virtual public THttpConfig {
public:
    using TBase = TActor<TIncomingConnectionActor<TSocketImpl>>;
    using TBase::Send;
    using TBase::Schedule;
    using TBase::SelfId;
    using TBase::Become;

    static constexpr bool RecycleRequests = true;

    std::shared_ptr<TPrivateEndpointInfo> Endpoint;
    SocketAddressType Address;
    TList<THttpIncomingRequestPtr> Requests;

    struct TResponseState {
        THttpOutgoingResponsePtr Response;
        NActors::TActorId ProgressNotificationActor; // The actor to send progress notifications to
        ui64 ProgressNotificationCookie = 0; // Cookie for progress notifications
        ui64 ProgressNotificationBytes = 0; // The byte interval for progress notifications
        ui64 ProgressBytes = 0; // Total bytes sent so far
        ui64 ProgressChunks = 0; // Total data chunks sent so far

        operator bool() const {
            return Response != nullptr;
        }
    };

    THashMap<THttpIncomingRequestPtr, TResponseState> Responses;
    THttpIncomingRequestPtr CurrentRequest;
    TResponseState CurrentResponse;
    TDeque<THttpIncomingRequestPtr> RecycledRequests;

    // HTTP/2 state (allocated on demand when protocol is detected as HTTP/2)
    struct THttp2State {
        std::unique_ptr<NHttp2::TSession> Session;

        struct TStreamState {
            THttpIncomingRequestPtr Request;
            TVector<TEvHttpProxy::TEvSubscribeForCancel::TPtr> CancelSubscribers;
        };
        THashMap<uint32_t, TStreamState> StreamStates;

        TString OutputBuffer;
        size_t OutputOffset = 0;
        size_t PendingWriteSize = 0; // for SSL_write retry with same length
        bool Error = false;
    };
    std::unique_ptr<THttp2State> H2;

    THPTimer InactivityTimer;
    TEvPollerReady* InactivityEvent = nullptr;

    TPollerToken::TPtr PollerToken;
    TEvHttpProxy::TEvSubscribeForCancel::TPtr CancelSubscriber;

    TString MTlsClientCertificate;

    // Protocol detection buffer (used only during StateDetecting for h2c)
    char DetectionBuffer[24]; // NHttp2::CONNECTION_PREFACE.size()
    size_t DetectionSize = 0;

    TIncomingConnectionActor(
            std::shared_ptr<TPrivateEndpointInfo> endpoint,
            TIntrusivePtr<TSocketDescriptor> socket,
            SocketAddressType address,
            THttpIncomingRequestPtr recycledRequest = nullptr)
        : TBase(&TIncomingConnectionActor::StateAccepting)
        , TSocketImpl(std::move(socket))
        , Endpoint(std::move(endpoint))
        , Address(address)
    {
        if (recycledRequest != nullptr) {
            RecycledRequests.emplace_back(std::move(recycledRequest));
        }
        TSocketImpl::SetNonBlock();
    }

    static constexpr char ActorName[] = "IN_CONNECTION_ACTOR";

    void CleanupRequest(THttpIncomingRequestPtr& request) {
        if (RecycleRequests) {
            request->Clear();
            RecycledRequests.push_back(std::move(request));
        } else {
            request = nullptr;
        }
    }

    void CleanupResponse(THttpOutgoingResponsePtr& response) {
        CleanupRequest(response->Request);
        // TODO: maybe recycle too?
        response = nullptr;
    }

    TAutoPtr<IEventHandle> AfterRegister(const TActorId& self, const TActorId& parent) override {
        return IEventHandle::New(self, parent, NActors::NewEvent<TEvents::TEvBootstrap>());
    }

    void PassAway() override {
        if (CancelSubscriber) {
            Send(CancelSubscriber->Sender, NActors::NewEvent<TEvHttpProxy::TEvRequestCancelled>(), 0, CancelSubscriber->Cookie);
        }
        if (H2) {
            if (H2->Session && !H2->Error) {
                H2->Session->SendGoaway();
                FlushHttp2Output(); // best-effort, may fail silently
            }
            for (const auto& [streamId, state] : H2->StreamStates) {
                for (const auto& subscriber : state.CancelSubscribers) {
                    NotifyCancelled(subscriber);
                }
            }
            H2->StreamStates.clear();
        }
        Send(Endpoint->Owner, NActors::NewEvent<TEvHttpProxy::TEvHttpIncomingConnectionClosed>(SelfId(), std::move(RecycledRequests)));
        TSocketImpl::Shutdown();
        TBase::PassAway();
    }

protected:
    void Bootstrap() {
        InactivityTimer.Reset();
        Schedule(Endpoint->InactivityTimeout, InactivityEvent = NActors::NewEvent<TEvPollerReady>(nullptr, false, false));
        YDB_LOG_DEBUG("Incoming connection opened",
            {"socket", TSocketImpl::GetRawSocket()},
            {"address", Address});
        OnAccept();
    }

    void OnAccept() {
        int res;
        bool read = false, write = false;
        for (;;) {
            if ((res = TSocketImpl::OnAccept(Endpoint, read, write)) != 1) {
                if (-res == EAGAIN) {
                    if (PollerToken && PollerToken->RequestReadNotificationAfterWouldBlock()) {
                        continue;
                    }
                    return; // wait for further notifications
                } else {
                    YDB_LOG_ERROR("Connection closed - error in Accept",
                        {"socket", TSocketImpl::GetRawSocket()},
                        {"address", Address},
                        {"strerror", strerror(-res)});
                    return PassAway();
                }
            }
            break;
        }
        ExtractClientCertificate();
        // Check for HTTP/2 via ALPN negotiation after TLS handshake
        if constexpr (std::is_same_v<TSocketImpl, TSecureSocketImpl>) {
            if (Endpoint->AllowHttp2 && this->GetAlpnProtocol() == "h2") {
                YDB_LOG_DEBUG("ALPN negotiated h2, switching to HTTP/2",
                    {"socket", TSocketImpl::GetRawSocket()},
                    {"address", Address});
                SwitchToHttp2();
                return;
            }
        }
        // For plain connections with HTTP/2 enabled, detect h2c preface
        if constexpr (std::is_same_v<TSocketImpl, TPlainSocketImpl>) {
            if (Endpoint->AllowHttp2) {
                Become(&TIncomingConnectionActor::StateDetecting);
                TryDetectProtocol();
                return;
            }
        }
        Become(&TIncomingConnectionActor::StateConnected);
        Send(SelfId(), NActors::NewEvent<TEvPollerReady>(nullptr, true, true));
    }

    void ExtractClientCertificate() {
        if constexpr (std::is_base_of_v<TSecureSocketImpl, TSocketImpl>) {
            if (Endpoint->Secure && this->Ssl) {
                if (TSslHelpers::TSslHolder<X509> peerCert{SSL_get_peer_certificate(this->Ssl.Get())}) {
                    TSslHelpers::TSslHolder<BIO> bio(BIO_new(BIO_s_mem()));
                    if (bio && PEM_write_bio_X509(bio.Get(), peerCert.Get()) > 0) {
                        char* pemData = nullptr;
                        size_t pemLen = BIO_get_mem_data(bio.Get(), &pemData);
                        if (pemData && pemLen > 0) {
                            MTlsClientCertificate = TString(pemData, pemLen);
                        }
                    }
                } // else: client did not provide certificate; that's OK
            }
        }
    }

    void TryDetectProtocol() {
        for (;;) {
            size_t toRead = sizeof(DetectionBuffer) - DetectionSize;
            bool read = false, write = false;
            ssize_t res = TSocketImpl::Recv(DetectionBuffer + DetectionSize, toRead, read, write);
            if (res > 0) {
                InactivityTimer.Reset();
                DetectionSize += static_cast<size_t>(res);
                if (DetectionSize >= 3) {
                    TStringBuf peek(DetectionBuffer, DetectionSize);
                    if (peek.StartsWith(NHttp2::CONNECTION_PREFACE.Head(DetectionSize))) {
                        if (DetectionSize >= NHttp2::CONNECTION_PREFACE.size()) {
                            // Full preface matched -> HTTP/2
                            SwitchToHttp2();
                            // Feed the already-read preface to the session
                            H2->Session->Feed(DetectionBuffer, DetectionSize);
                            return;
                        }
                        // Partial match, need more data
                        if (PollerToken) {
                            if (!read && !write) {
                                read = true;
                            }
                            if (PollerToken->RequestNotificationAfterWouldBlock(read, write)) {
                                continue;
                            }
                        }
                        return;
                    }
                    // Not HTTP/2 preface -> HTTP/1.1
                    SwitchToHttp1();
                    return;
                }
                // Less than 3 bytes, need more
                if (PollerToken) {
                    if (!read && !write) {
                        read = true;
                    }
                    if (PollerToken->RequestNotificationAfterWouldBlock(read, write)) {
                        continue;
                    }
                }
                return;
            } else if (-res == EAGAIN || -res == EWOULDBLOCK) {
                if (PollerToken) {
                    if (!read && !write) {
                        read = true;
                    }
                    if (PollerToken->RequestReadNotificationAfterWouldBlock()) {
                        continue;
                    }
                }
                return;
            } else if (-res == EINTR) {
                continue;
            } else {
                PassAway();
                return;
            }
        }
    }

    void SwitchToHttp1() {
        // Feed detection bytes into CurrentRequest before switching to HTTP/1.1
        if (RecycleRequests && !RecycledRequests.empty()) {
            CurrentRequest = std::move(RecycledRequests.front());
            RecycledRequests.pop_front();
            CurrentRequest->Address = Address;
            CurrentRequest->Endpoint = Endpoint;
            CurrentRequest->MTlsClientCertificate = MTlsClientCertificate;
        } else {
            CurrentRequest = new THttpIncomingRequest(Endpoint, Address, MTlsClientCertificate);
        }
        CurrentRequest->EnsureEnoughSpaceAvailable();
        std::memcpy(CurrentRequest->Pos(), DetectionBuffer, DetectionSize);
        CurrentRequest->Advance(DetectionSize);
        Become(&TIncomingConnectionActor::StateConnected);
        if (!CurrentRequest->IsDone() || DispatchHttp1Request()) {
            Send(SelfId(), NActors::NewEvent<TEvPollerReady>(nullptr, true, true));
        }
    }

    void SwitchToHttp2() {
        YDB_LOG_DEBUG("Switching to HTTP/2",
            {"socket", TSocketImpl::GetRawSocket()},
            {"address", Address});
        InitHttp2Session();
        Become(&TIncomingConnectionActor::StateConnectedHttp2);
        Send(SelfId(), NActors::NewEvent<TEvPollerReady>(nullptr, true, true));
    }

    // RFC 7540 §3.2: HTTP/1.1 Upgrade to h2c
    // Returns true if upgrade was initiated (caller should return immediately)
    bool TryUpgradeToHttp2(THttpIncomingRequestPtr& request) {
        if constexpr (!std::is_same_v<TSocketImpl, TPlainSocketImpl>) {
            return false; // h2c upgrade only on plain connections
        }
        if (!Endpoint->AllowHttp2) {
            return false;
        }
        THeaders headers(request->Headers);
        TStringBuf upgrade = headers.Get("Upgrade");
        if (upgrade != "h2c" || headers.Headers.count("HTTP2-Settings") != 1) {
            return false;
        }

        const auto settings = StripString(headers.Get("HTTP2-Settings"), [](auto it) {
            return *it == ' ' || *it == '\t';
        });
        InitHttp2Session();
        if (!H2->Session->ApplyUpgradeSettings(settings)) {
            H2.reset();
            return false;
        }

        YDB_LOG_DEBUG("HTTP/1.1 -> h2c upgrade",
            {"socket", TSocketImpl::GetRawSocket()},
            {"address", Address});

        // Clean up HTTP/1.1 request pipeline state
        THttpIncomingRequestPtr savedRequest = request;
        Requests.pop_back(); // remove the request we just pushed
        CurrentRequest = nullptr;

        // Prepend 101 Switching Protocols before the SETTINGS frame
        static const TString response101 =
            "HTTP/1.1 101 Switching Protocols\r\n"
            "Connection: Upgrade\r\n"
            "Upgrade: h2c\r\n"
            "\r\n";
        H2->OutputBuffer.insert(H2->OutputBuffer.begin(), response101.begin(), response101.end());

        if (!FlushHttp2Output()) { // send 101 + server connection preface (SETTINGS)
            PassAway();
            return true;
        }

        // Deliver the original request as HTTP/2 stream 1 (per RFC 7540 §3.2)
        // Stream 1 is implicitly half-closed (remote) since the request is complete
        const uint32_t upgradeStreamId = 1;
        H2->Session->RegisterUpgradeStream(savedRequest->URL, savedRequest->Host);
        DispatchHttp2Request(upgradeStreamId, savedRequest);

        Become(&TIncomingConnectionActor::StateConnectedHttp2);
        Send(SelfId(), NActors::NewEvent<TEvPollerReady>(nullptr, true, true));
        return true;
    }

    void InitHttp2Session() {
        H2 = std::make_unique<THttp2State>();
        NHttp2::TSessionCallbacks callbacks;
        callbacks.OnRequest = [this](uint32_t streamId, NHttp2::TStream& stream) {
            OnHttp2Request(streamId, stream);
        };
        callbacks.OnStreamReset = [this](uint32_t streamId) {
            CancelHttp2Request(streamId);
        };
        callbacks.OnSend = [this](TString data) {
            H2->OutputBuffer.append(data);
        };
        callbacks.OnError = [this](TString error) {
            YDB_LOG_ERROR("HTTP/2",
                {"socket", TSocketImpl::GetRawSocket()},
                {"address", Address},
                {"error", error});
            H2->Error = true;
        };
        callbacks.OnGoaway = [this](uint32_t lastStreamId, NHttp2::EErrorCode errorCode) {
            YDB_LOG_DEBUG("GOAWAY received,",
                {"socket", TSocketImpl::GetRawSocket()},
                {"address", Address},
                {"lastStreamId", lastStreamId},
                {"error", static_cast<uint32_t>(errorCode)});
        };
        H2->Session = std::make_unique<NHttp2::TSession>(NHttp2::TSession::ERole::Server, std::move(callbacks));
        H2->Session->Initialize();
    }

    void OnHttp2Request(uint32_t streamId, NHttp2::TStream& stream) {
        THttpIncomingRequestPtr request = NHttp2::StreamToIncomingRequest(stream, Endpoint, Address);
        request->MTlsClientCertificate = MTlsClientCertificate;

        DispatchHttp2Request(streamId, request);
    }

    void DispatchHttp2Request(uint32_t streamId, const THttpIncomingRequestPtr& request) {
        if (Endpoint->RateLimiter.Check(TActivationContext::Now())) {
            YDB_LOG_DEBUG("HTTP/2 stream ->",
                {"socket", TSocketImpl::GetRawSocket()},
                {"address", Address},
                {"streamId", streamId},
                {"method", request->Method},
                {"url", request->URL});
            H2->StreamStates[streamId].Request = request;
            Send(Endpoint->Proxy, NActors::NewEvent<TEvHttpProxy::TEvHttpIncomingRequest>(request));
        } else {
            SendHttp2Response(streamId, request->CreateResponseTooManyRequests());
        }
    }

    void SendHttp2Response(uint32_t streamId, THttpOutgoingResponsePtr response, bool endStream = true) {
        TString status;
        TVector<std::pair<TString, TString>> headers;
        TString body;
        NHttp2::OutgoingResponseToStream(response, status, headers, body);
        H2->Session->SendResponse(streamId, status, headers, body, endStream);
    }

    static constexpr size_t READ_BUFFER_SIZE = 64 * 1024;

    void ReadHttp2Input() {
        char readBuffer[READ_BUFFER_SIZE];
        for (;;) {
            bool read = false, write = false;
            ssize_t res = TSocketImpl::Recv(readBuffer, READ_BUFFER_SIZE, read, write);
            if (res > 0) {
                InactivityTimer.Reset();
                H2->Session->Feed(readBuffer, static_cast<size_t>(res));
                if (H2->Error) {
                    FlushHttp2Output();
                    return PassAway();
                }
                if (!FlushHttp2Output()) {
                    return PassAway();
                }
            } else if (-res == EAGAIN || -res == EWOULDBLOCK) {
                if (PollerToken) {
                    if (!read && !write) {
                        read = true;
                    }
                    if (PollerToken->RequestNotificationAfterWouldBlock(read, write)) {
                        continue;
                    }
                }
                break;
            } else if (-res == EINTR) {
                continue;
            } else if (!res) {
                YDB_LOG_DEBUG("HTTP/2 connection closed",
                    {"socket", TSocketImpl::GetRawSocket()},
                    {"address", Address});
                return PassAway();
            } else {
                YDB_LOG_ERROR("HTTP/2 connection closed - error",
                    {"socket", TSocketImpl::GetRawSocket()},
                    {"address", Address},
                    {"inReceive", strerror(-res)});
                return PassAway();
            }
        }
    }

    bool FlushHttp2Output() {
        while (H2->OutputOffset < H2->OutputBuffer.size()) {
            size_t size = H2->PendingWriteSize ? H2->PendingWriteSize : (H2->OutputBuffer.size() - H2->OutputOffset);
            bool read = false, write = false;
            ssize_t res = TSocketImpl::Send(H2->OutputBuffer.data() + H2->OutputOffset, size, read, write);
            if (res > 0) {
                InactivityTimer.Reset();
                H2->OutputOffset += res;
                H2->PendingWriteSize = 0;
            } else if (-res == EINTR) {
                continue;
            } else if (-res == EAGAIN || -res == EWOULDBLOCK) {
                if (PollerToken) {
                    if (!read && !write) {
                        write = true;
                    }
                    if (PollerToken->RequestNotificationAfterWouldBlock(read, write)) {
                        continue;
                    }
                }
                break;
            } else {
                YDB_LOG_ERROR("HTTP/2 connection closed - error",
                    {"socket", TSocketImpl::GetRawSocket()},
                    {"address", Address},
                    {"inFlushOutput", strerror(-res)});
                H2->Error = true;
                return false;
            }
        }
        if (H2->OutputOffset == H2->OutputBuffer.size()) {
            H2->OutputBuffer.clear();
            H2->OutputOffset = 0;
        } else if (H2->OutputOffset > 0) {
            H2->OutputBuffer = H2->OutputBuffer.substr(H2->OutputOffset);
            H2->OutputOffset = 0;
        }
        return true;
    }

    void HandleDetecting(TEvPollerReady::TPtr& event) {
        if (event->Get() == InactivityEvent) {
            const TDuration passed = TDuration::Seconds(std::abs(InactivityTimer.Passed()));
            if (passed >= Endpoint->InactivityTimeout) {
                YDB_LOG_DEBUG("Connection closed by inactivity timeout during detection",
                    {"socket", TSocketImpl::GetRawSocket()},
                    {"address", Address});
                return PassAway();
            } else {
                Schedule(Endpoint->InactivityTimeout - passed, InactivityEvent = NActors::NewEvent<TEvPollerReady>(nullptr, false, false));
            }
            return;
        }
        TryDetectProtocol();
    }

    void HandleDetecting(TEvPollerRegisterResult::TPtr& ev) {
        PollerToken = std::move(ev->Get()->PollerToken);
        TryDetectProtocol();
    }

    void HandleHttp2(TEvPollerReady::TPtr& event) {
        if (event->Get()->Read) {
            ReadHttp2Input();
        }
        if (event->Get() == InactivityEvent) {
            const TDuration passed = TDuration::Seconds(std::abs(InactivityTimer.Passed()));
            if (passed >= Endpoint->InactivityTimeout) {
                YDB_LOG_DEBUG("HTTP/2 connection closed by inactivity timeout",
                    {"socket", TSocketImpl::GetRawSocket()},
                    {"address", Address});
                if (H2 && H2->Session) {
                    H2->Session->SendGoaway();
                }
                FlushHttp2Output(); // best-effort
                return PassAway();
            } else {
                Schedule(Endpoint->InactivityTimeout - passed, InactivityEvent = NActors::NewEvent<TEvPollerReady>(nullptr, false, false));
            }
        }
        if (event->Get()->Write) {
            if (!FlushHttp2Output()) {
                return PassAway();
            }
        }
    }

    void HandleHttp2(TEvPollerRegisterResult::TPtr& ev) {
        PollerToken = std::move(ev->Get()->PollerToken);
        PollerToken->Request(true, true);
    }

    uint32_t FindHttp2Stream(const THttpIncomingRequestPtr& request) const {
        for (const auto& [streamId, state] : H2->StreamStates) {
            if (state.Request == request) {
                return streamId;
            }
        }
        return 0;
    }

    void NotifyCancelled(const TEvHttpProxy::TEvSubscribeForCancel::TPtr& subscriber) {
        Send(subscriber->Sender, NActors::NewEvent<TEvHttpProxy::TEvRequestCancelled>(), 0, subscriber->Cookie);
    }

    void CancelHttp2Request(uint32_t streamId) {
        auto it = H2->StreamStates.find(streamId);
        if (it == H2->StreamStates.end()) {
            return;
        }
        for (const auto& subscriber : it->second.CancelSubscribers) {
            NotifyCancelled(subscriber);
        }
        H2->StreamStates.erase(it);
    }

    void HandleHttp2(TEvHttpProxy::TEvHttpOutgoingResponse::TPtr& event) {
        auto response = event->Get()->Response;
        auto request = response->GetRequest();
        const uint32_t streamId = FindHttp2Stream(request);
        if (!streamId) {
            return; // the peer may have reset this stream
        }

        YDB_LOG_DEBUG("HTTP/2 stream <-",
            {"socket", TSocketImpl::GetRawSocket()},
            {"address", Address},
            {"streamId", streamId},
            {"status", response->Status},
            {"message", response->Message});

        THolder<TEvHttpProxy::TEvReportSensors> sensors(BuildIncomingRequestSensors(request, response));
        Send(Endpoint->Owner, sensors.Release());

        bool endStream = response->IsDone();
        SendHttp2Response(streamId, response, endStream);
        if (!FlushHttp2Output()) {
            return PassAway();
        }

        if (endStream) {
            H2->StreamStates.erase(streamId);
        }
    }

    static bool DecodeChunkPayload(TStringBuf wire, TString& payload) {
        while (!wire.empty()) {
            const size_t headerEnd = wire.find("\r\n");
            size_t size = 0;
            if (headerEnd == TStringBuf::npos || !TryIntFromString<16>(wire.Head(headerEnd), size)) {
                return false;
            }
            wire.Skip(headerEnd + 2);
            if (size > wire.size() || !wire.SubStr(size).StartsWith("\r\n")) {
                return false;
            }
            payload.append(wire.Head(size));
            wire.Skip(size + 2);
        }
        return true;
    }

    void HandleHttp2(TEvHttpProxy::TEvHttpOutgoingDataChunk::TPtr& event) {
        const auto* message = event->Get();
        const auto& chunk = message->DataChunk;
        const uint32_t streamId = FindHttp2Stream(chunk ? chunk->GetRequest() : message->Request);
        if (!streamId) {
            return; // the peer may have reset this stream
        }

        TString payload;
        if (message->Error || !chunk || !DecodeChunkPayload(TStringBuf(chunk->Data(), chunk->Size()), payload)) {
            YDB_LOG_ERROR("HTTP/2 data chunk failed",
                {"socket", TSocketImpl::GetRawSocket()},
                {"streamId", streamId},
                {"error", message->Error});
            H2->Session->ResetStream(streamId, NHttp2::EErrorCode::INTERNAL_ERROR);
        } else {
            H2->Session->SendData(streamId, payload, chunk->IsEndOfData());
            if (chunk->IsEndOfData()) {
                H2->StreamStates.erase(streamId);
            }
        }
        if (!FlushHttp2Output()) {
            PassAway();
        }
    }

    void HandleHttp2(TEvHttpProxy::TEvSubscribeForCancel::TPtr& event) {
        const uint32_t streamId = FindHttp2Stream(event->Get()->Request);
        if (streamId) {
            H2->StreamStates.at(streamId).CancelSubscribers.push_back(std::move(event));
        } else {
            NotifyCancelled(event);
        }
    }

    void HandleAccepting(TEvPollerRegisterResult::TPtr& ev) {
        PollerToken = std::move(ev->Get()->PollerToken);
        OnAccept();
    }

    void HandleAccepting(NActors::TEvPollerReady::TPtr&) {
        OnAccept();
    }

    TString GetRequestDebugText() {
        TStringBuilder text;
        if (CurrentRequest) {
            text << CurrentRequest->Method << " " << CurrentRequest->URL;
            if (CurrentRequest->Body) {
                text << ", " << CurrentRequest->Body.Size() << " bytes";
            }
        }
        return text;
    }

    bool DispatchHttp1Request() {
        Requests.emplace_back(CurrentRequest);
        CurrentRequest->Timer.Reset();

        if (CurrentRequest->IsReady()) {
            if (TryUpgradeToHttp2(CurrentRequest)) {
                return false;
            }
            if (Endpoint->RateLimiter.Check(TActivationContext::Now())) {
                YDB_LOG_DEBUG("->",
                    {"socket", TSocketImpl::GetRawSocket()},
                    {"address", Address},
                    {"requestDebugText", GetRequestDebugText()});
                YDB_LOG_TRACE("Request:\n",
                    {"socket", TSocketImpl::GetRawSocket()},
                    {"address", Address},
                    {"obfuscatedData", CurrentRequest->GetObfuscatedData()});
                Send(Endpoint->Proxy, NActors::NewEvent<TEvHttpProxy::TEvHttpIncomingRequest>(CurrentRequest));
                CurrentRequest = nullptr;
            } else {
                if (!Respond({.Response = CurrentRequest->CreateResponseTooManyRequests()})) {
                    return false;
                }
                CleanupRequest(CurrentRequest);
            }
        } else if (CurrentRequest->IsError()) {
            YDB_LOG_DEBUG("-!",
                {"socket", TSocketImpl::GetRawSocket()},
                {"address", Address},
                {"requestDebugText", GetRequestDebugText()});
            if (!Respond({.Response = CurrentRequest->CreateResponseBadRequest()})) {
                return false;
            }
            CleanupRequest(CurrentRequest);
        }
        return true;
    }

    void HandleConnected(TEvPollerReady::TPtr& event) {
        if (event->Get()->Read) {
            for (;;) {
                if (CurrentRequest == nullptr) {
                    if (RecycleRequests && !RecycledRequests.empty()) {
                        CurrentRequest = std::move(RecycledRequests.front());
                        RecycledRequests.pop_front();
                        CurrentRequest->Address = Address;
                        CurrentRequest->Endpoint = Endpoint;
                        CurrentRequest->MTlsClientCertificate = MTlsClientCertificate;
                    }  else {
                        CurrentRequest = new THttpIncomingRequest(Endpoint, Address, MTlsClientCertificate);
                    }
                }
                if (!CurrentRequest->EnsureEnoughSpaceAvailable()) {
                    YDB_LOG_DEBUG("Connection closed - not enough space available",
                        {"socket", TSocketImpl::GetRawSocket()},
                        {"address", Address});
                    return PassAway();
                }
                ssize_t need = CurrentRequest->Avail();
                bool read = false, write = false;
                ssize_t res = TSocketImpl::Recv(CurrentRequest->Pos(), need, read, write);
                if (res > 0) {
                    InactivityTimer.Reset();
                    CurrentRequest->Advance(res);
                    if (CurrentRequest->IsDone() && !DispatchHttp1Request()) {
                        return;
                    }
                } else if (-res == EAGAIN || -res == EWOULDBLOCK) {
                    if (PollerToken) {
                        if (!read && !write) {
                            read = true;
                        }
                        if (PollerToken->RequestNotificationAfterWouldBlock(read, write)) {
                            continue;
                        }
                    }
                    break;
                } else if (-res == EINTR) {
                    continue;
                } else if (!res) {
                    // connection closed
                    YDB_LOG_DEBUG("Connection closed",
                        {"socket", TSocketImpl::GetRawSocket()},
                        {"address", Address});
                    return PassAway();
                } else {
                    YDB_LOG_ERROR("Connection closed - error",
                        {"socket", TSocketImpl::GetRawSocket()},
                        {"address", Address},
                        {"inReceive", strerror(-res)});
                    return PassAway();
                }
            }
        }
        if (event->Get() == InactivityEvent) {
            const TDuration passed = TDuration::Seconds(std::abs(InactivityTimer.Passed()));
            if (passed >= Endpoint->InactivityTimeout) {
                YDB_LOG_DEBUG("Connection closed by inactivity timeout",
                    {"socket", TSocketImpl::GetRawSocket()},
                    {"address", Address});
                return PassAway(); // timeout
            } else {
                Schedule(Endpoint->InactivityTimeout - passed, InactivityEvent = NActors::NewEvent<TEvPollerReady>(nullptr, false, false));
            }
        }
        if (event->Get()->Write) {
            FlushOutput();
        }
    }

    void HandleConnected(TEvPollerRegisterResult::TPtr& ev) {
        PollerToken = std::move(ev->Get()->PollerToken);
        PollerToken->Request(true, true);
    }

    void HandleConnected(TEvHttpProxy::TEvHttpOutgoingResponse::TPtr& event) {
        if (event->Get()->Response->IsDone()) {
            CancelSubscriber = nullptr;
        }
        Respond({
            .Response = event->Get()->Response,
            .ProgressNotificationActor = event->Get()->ProgressNotificationBytes > 0 ? event->Sender : TActorId(),
            .ProgressNotificationCookie = event->Cookie,
            .ProgressNotificationBytes = event->Get()->ProgressNotificationBytes,
        });
    }

    static TString GetChunkDebugText(THttpOutgoingDataChunkPtr chunk) {
        TStringBuilder text;
        if (chunk->DataSize) {
            text << "data chunk " << chunk->DataSize << " bytes";
        }
        if (chunk->DataSize && chunk->IsEndOfData()) {
            text << ", ";
        }
        if (chunk->IsEndOfData()) {
            text << "end of stream";
        }
        return text;
    }

    static TString GetResponseDebugText(THttpOutgoingResponsePtr response) {
        TStringBuilder text;
        if (response) {
            text << response->Status << " " << response->Message;
            if (response->Body) {
                text << ", " << response->Body.Size() << " bytes";
            }
        }
        return text;
    }

    void HandleConnected(TEvHttpProxy::TEvHttpOutgoingDataChunk::TPtr& event) {
        if (event->Get()->Error) {
            YDB_LOG_ERROR("Connection closed - DataChunk",
                {"socket", TSocketImpl::GetRawSocket()},
                {"address", Address},
                {"error", event->Get()->Error});
            return PassAway();
        }
        if (CurrentResponse && CurrentResponse.Response == event->Get()->DataChunk->GetResponse()) {
            CurrentResponse.Response->AddDataChunk(event->Get()->DataChunk);
        } else {
            auto itResponse = Responses.find(event->Get()->DataChunk->GetRequest());
            if (itResponse != Responses.end() && itResponse->second.Response == event->Get()->DataChunk->GetResponse()) {
                itResponse->second.Response->AddDataChunk(event->Get()->DataChunk);
            } else {
                YDB_LOG_ERROR("Connection closed - DataChunk request not found",
                    {"socket", TSocketImpl::GetRawSocket()},
                    {"address", Address});
                return PassAway();
            }
        }
        YDB_LOG_DEBUG("<-",
            {"socket", TSocketImpl::GetRawSocket()},
            {"address", Address},
            {"dataChunk", GetChunkDebugText(event->Get()->DataChunk)});
        if (CurrentResponse.Response->CompressContext) {
            YDB_LOG_TRACE("DataChunk:\n(compressed data)",
                {"socket", TSocketImpl::GetRawSocket()},
                {"address", Address});
        } else {
            YDB_LOG_TRACE("DataChunk:\n",
                {"socket", TSocketImpl::GetRawSocket()},
                {"address", Address},
                {"dataChunk", event->Get()->DataChunk->AsString()});
        }
        if (event->Get()->DataChunk->IsEndOfData()) {
            CancelSubscriber = nullptr;
        }
        FlushOutput();
    }

    void HandleConnected(TEvHttpProxy::TEvSubscribeForCancel::TPtr& event) {
        CancelSubscriber = std::move(event);
    }

    bool Respond(TResponseState state) {
        THttpOutgoingResponsePtr response = state.Response;
        THttpIncomingRequestPtr request = response->GetRequest();
        YDB_LOG_DEBUG("<-",
            {"socket", TSocketImpl::GetRawSocket()},
            {"address", Address},
            {"response", GetResponseDebugText(response)},
            {"done", (response->IsDone() ? "done" : "incomplete")});
        if (!response->Status.StartsWith('2') && !response->Status.StartsWith('3') && response->Status != "404") {
            static constexpr size_t MAX_LOGGED_SIZE = 1024;
            YDB_LOG_DEBUG("Dump #_(, address, request",
                {"socket", TSocketImpl::GetRawSocket()},
                {"address", Address},
                {"request", request->GetObfuscatedData().substr(0, MAX_LOGGED_SIZE)});
            YDB_LOG_DEBUG("Dump #_(, address, response",
                {"socket", TSocketImpl::GetRawSocket()},
                {"address", Address},
                {"response", response->GetObfuscatedData().substr(0, MAX_LOGGED_SIZE)});
        } else {
            YDB_LOG_TRACE("Response:\n",
                {"socket", TSocketImpl::GetRawSocket()},
                {"address", Address},
                {"obfuscatedData", response->GetObfuscatedData()});
        }
        THolder<TEvHttpProxy::TEvReportSensors> sensors(BuildIncomingRequestSensors(request, response));
        Send(Endpoint->Owner, sensors.Release());
        if (Requests.empty()) {
            YDB_LOG_ERROR("Connection closed - no request found for response",
                {"socket", TSocketImpl::GetRawSocket()},
                {"address", Address});
            PassAway();
            return false; // no request to respond to
        }
        if (request == Requests.front() && !CurrentResponse) {
            CurrentResponse = std::move(state);
            return FlushOutput();
        } else {
            // we are ahead of our pipeline
            Responses.emplace(request, std::move(state));
            return true;
        }
    }

    bool FlushOutput() {
        while (CurrentResponse) {
            auto& response = CurrentResponse.Response;
            auto* buffer = response->GetActiveBuffer();
            size_t size = buffer->Size();
            if (size == 0) {
                if (response->IsDone()) {
                    Y_ABORT_UNLESS(Requests.front() == response->GetRequest());
                    bool close = response->IsConnectionClose();
                    Requests.pop_front();
                    CleanupResponse(response);
                    if (!Requests.empty()) {
                        auto it = Responses.find(Requests.front());
                        if (it != Responses.end()) {
                            CurrentResponse = std::move(it->second);
                            Responses.erase(it);
                            continue;
                        } else {
                            YDB_LOG_ERROR("Connection closed - FlushOutput request not found",
                                {"socket", TSocketImpl::GetRawSocket()},
                                {"address", Address});
                            PassAway();
                            return false;
                        }
                    } else {
                        if (close) {
                            YDB_LOG_DEBUG("Connection closed",
                                {"socket", TSocketImpl::GetRawSocket()},
                                {"address", Address});
                            PassAway();
                            return false;
                        } else {
                            continue;
                        }
                    }
                } else {
                    return true; // we don't have data to send, but the response is not done yet
                }
            }
            bool read = false, write = false;
            ssize_t res = TSocketImpl::Send(buffer->Data(), size, read, write);
            if (res > 0) {
                InactivityTimer.Reset();
                buffer->ChopHead(res);
                if (CurrentResponse.ProgressNotificationBytes > 0) {
                    bool needToNotify = false;
                    ui64 progressBefore = CurrentResponse.ProgressBytes / CurrentResponse.ProgressNotificationBytes;
                    CurrentResponse.ProgressBytes += res;
                    if (buffer->Size() == 0) { // end of headers / chunk
                        needToNotify = true;
                        if (buffer != response) {
                            // If buffer != response, this means we are at the end of a data chunk (not headers).
                            // This comparison distinguishes between the headers buffer (buffer == response)
                            // and data chunk buffers (buffer != response).
                            CurrentResponse.ProgressChunks++;
                        }
                    } else {
                        ui64 progressAfter = CurrentResponse.ProgressBytes / CurrentResponse.ProgressNotificationBytes;
                        if (progressAfter != progressBefore) {
                            needToNotify = true;
                        }
                    }
                    if (needToNotify) {
                        Send(CurrentResponse.ProgressNotificationActor,
                            NActors::NewEvent<TEvHttpProxy::TEvHttpOutgoingResponseProgress>(CurrentResponse.ProgressBytes, CurrentResponse.ProgressChunks),
                            0, CurrentResponse.ProgressNotificationCookie);
                    }
                }
            } else if (-res == EINTR) {
                continue;
            } else if (-res == EAGAIN || -res == EWOULDBLOCK) {
                if (PollerToken) {
                    if (!read && !write) {
                        write = true;
                    }
                    if (PollerToken->RequestNotificationAfterWouldBlock(read, write)) {
                        continue;
                    }
                }
                break;
            } else {
                CleanupResponse(response);
                YDB_LOG_ERROR("Connection closed - error",
                    {"socket", TSocketImpl::GetRawSocket()},
                    {"address", Address},
                    {"inFlushOutput", strerror(-res)});
                PassAway();
                return false;
            }
        }
        return true;
    }

    STATEFN(StateAccepting) {
        switch (ev->GetTypeRewrite()) {
            cFunc(TEvents::TEvBootstrap::EventType, Bootstrap);
            hFunc(TEvPollerReady, HandleAccepting);
            hFunc(TEvPollerRegisterResult, HandleAccepting);
        }
    }

    STATEFN(StateConnected) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvPollerReady, HandleConnected);
            hFunc(TEvHttpProxy::TEvHttpOutgoingResponse, HandleConnected);
            hFunc(TEvHttpProxy::TEvHttpOutgoingDataChunk, HandleConnected);
            hFunc(TEvHttpProxy::TEvSubscribeForCancel, HandleConnected);
            hFunc(TEvPollerRegisterResult, HandleConnected);
        }
    }

    STATEFN(StateDetecting) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvPollerReady, HandleDetecting);
            hFunc(TEvPollerRegisterResult, HandleDetecting);
        }
    }

    STATEFN(StateConnectedHttp2) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvPollerReady, HandleHttp2);
            hFunc(TEvHttpProxy::TEvHttpOutgoingResponse, HandleHttp2);
            hFunc(TEvHttpProxy::TEvHttpOutgoingDataChunk, HandleHttp2);
            hFunc(TEvHttpProxy::TEvSubscribeForCancel, HandleHttp2);
            hFunc(TEvPollerRegisterResult, HandleHttp2);
        }
    }
};

IActor* CreateIncomingConnectionActor(
        std::shared_ptr<TPrivateEndpointInfo> endpoint,
        TIntrusivePtr<TSocketDescriptor> socket,
        THttpConfig::SocketAddressType address,
        THttpIncomingRequestPtr recycledRequest) {
    if (endpoint->Secure) {
        return new TIncomingConnectionActor<TSecureSocketImpl>(std::move(endpoint), std::move(socket), address, std::move(recycledRequest));
    } else {
        return new TIncomingConnectionActor<TPlainSocketImpl>(std::move(endpoint), std::move(socket), address, std::move(recycledRequest));
    }
}

}
