#include "oidc_protected_page.h"

#include "openid_connect.h"
#include <ydb/mvp/core/mvp_log.h>

#include <ydb/library/actors/core/actor.h>
#include <ydb/library/actors/http/http.h>

#define YDB_LOG_THIS_FILE_COMPONENT EService::MVP

namespace NMVP::NOIDC {

THandlerSessionServiceCheck::THandlerSessionServiceCheck(const NActors::TActorId& sender,
                                                         const NHttp::THttpIncomingRequestPtr& request,
                                                         const NActors::TActorId& httpProxyId,
                                                         const TOpenIdConnectSettings& settings)
    : TMvpLogContextProvider(CreateMvpLogContext(request))
    , Sender(sender)
    , Request(request)
    , HttpProxyId(httpProxyId)
    , Settings(settings)
    , ProtectedPage(Request)
{}

void THandlerSessionServiceCheck::Bootstrap(const NActors::TActorContext& ctx) {
    Send(Sender, new NHttp::TEvHttpProxy::TEvSubscribeForCancel(), NActors::IEventHandle::FlagTrackDelivery);
    if (!ProtectedPage.IsHttpSchemeAllowed() || !ProtectedPage.IsRequestedHostAllowed(Settings.AllowedProxyHosts)) {
        return ReplyAndPassAway(CreateResponseForbiddenHost(Request, ProtectedPage, GetRequestId()));
    }
    NHttp::THeaders headers(Request->Headers);
    TStringBuf authHeader = headers.Get(AUTHORIZATION_HEADER);
    if (Request->Method == "OPTIONS" || IsAuthorizedRequest(authHeader)) {
        ForwardUserRequest(authHeader);
    } else {
        StartOidcProcess(ctx);
    }
}

void THandlerSessionServiceCheck::HandleProxy(NHttp::TEvHttpProxy::TEvHttpIncomingResponse::TPtr event) {
    if (event->Get()->Response != nullptr) {
<<<<<<< HEAD
        YDB_LOG_DEBUG("Incoming response for protected",
            {"logPrefix", GetLogPrefix()},
            {"resource", event->Get()->Response->Status});
=======
        LOG_DEBUG_S(*NActors::TlsActivationContext, EService::MVP, GetLogPrefix() << "Incoming response for protected resource: " << event->Get()->Response->Status);
>>>>>>> main
        if (NeedSendSecureHttpRequest(event->Get()->Response)) {
            NHttp::THttpIncomingResponsePtr response = std::move(event->Get()->Response);
            return SendSecureHttpRequest(response);
        }
    }
    ExtensionManager->StartExtensionProcess(std::move(Request), std::move(event));
    PassAway();
}

void THandlerSessionServiceCheck::HandleIncompleteProxy(NHttp::TEvHttpProxy::TEvHttpIncompleteIncomingResponse::TPtr event) {
    if (event->Get()->Response != nullptr) {
        NHttp::THttpIncomingResponsePtr response = std::move(event->Get()->Response);
<<<<<<< HEAD
        YDB_LOG_DEBUG("Incoming incomplete response for protected",
            {"logPrefix", GetLogPrefix()},
            {"resource", response->Status});
=======
        LOG_DEBUG_S(*NActors::TlsActivationContext, EService::MVP, GetLogPrefix() << "Incoming incomplete response for protected resource: " << response->Status);
>>>>>>> main

        // Do not add X-Request-Id to streaming response headers for now.
        // This path forwards an incomplete upstream response without rebuilding headers.
        StreamResponse = Request->CreateResponseString(response->AsString());
        StreamConnection = event->Sender;

        Send(Sender, new NHttp::TEvHttpProxy::TEvHttpOutgoingResponse(StreamResponse));
    } else {
        static constexpr size_t MAX_LOGGED_SIZE = 1024;
<<<<<<< HEAD
        YDB_LOG_DEBUG("Can not process incomplete request to protected resource",
            {"logPrefix", GetLogPrefix()},
            {"requestObfuscatedData", event->Get()->Request->GetObfuscatedData().substr(0, MAX_LOGGED_SIZE)});
=======
        LOG_DEBUG_S(*NActors::TlsActivationContext, EService::MVP, GetLogPrefix() << "Can not process incomplete request to protected resource:\n" << event->Get()->Request->GetObfuscatedData().substr(0, MAX_LOGGED_SIZE));
>>>>>>> main
        ReplyAndPassAway(CreateResponseForNotExistingResponseFromProtectedResource(Request, "Failed to process streaming response", GetRequestId()));
    }
}

void THandlerSessionServiceCheck::HandleDataChunk(NHttp::TEvHttpProxy::TEvHttpIncomingDataChunk::TPtr event) {
    if (event->Get()->Error) {
<<<<<<< HEAD
        YDB_LOG_DEBUG("Incoming data chunk for protected resource",
            {"logPrefix", GetLogPrefix()},
            {"error", event->Get()->Error});
=======
        LOG_DEBUG_S(*NActors::TlsActivationContext, EService::MVP, GetLogPrefix() << "Incoming data chunk for protected resource error: " << event->Get()->Error);
>>>>>>> main
        Send(Sender, new NHttp::TEvHttpProxy::TEvHttpOutgoingDataChunk(event->Get()->Error));
        return PassAway();
    }

<<<<<<< HEAD
    YDB_LOG_DEBUG("Incoming data chunk for protected resource",
        {"logPrefix", GetLogPrefix()},
        {"chunkSizeBytes", event->Get()->Data.size()});
=======
    LOG_DEBUG_S(*NActors::TlsActivationContext, EService::MVP, GetLogPrefix() << "Incoming data chunk for protected resource: " << event->Get()->Data.size() << " bytes");
>>>>>>> main
    NHttp::THttpOutgoingDataChunkPtr dataChunk;
    if (event->Get()->IsEndOfData()) {
        dataChunk = StreamResponse->CreateIncompleteDataChunk();
        dataChunk->SetEndOfData();
    } else {
        dataChunk = StreamResponse->CreateDataChunk(event->Get()->Data);
    }

    Send(Sender, new NHttp::TEvHttpProxy::TEvHttpOutgoingDataChunk(dataChunk));

    if (dataChunk->IsEndOfData()) {
        PassAway();
    }
}

void THandlerSessionServiceCheck::HandleCancelled() {
<<<<<<< HEAD
    YDB_LOG_DEBUG("Connection closed",
        {"logPrefix", GetLogPrefix()});
=======
    LOG_DEBUG_S(*NActors::TlsActivationContext, EService::MVP, GetLogPrefix() << "Connection closed");
>>>>>>> main
    if (StreamConnection) {
        Send(StreamConnection, new NActors::TEvents::TEvPoisonPill());
    }
    PassAway();
}

void THandlerSessionServiceCheck::HandleUndelivered(NActors::TEvents::TEvUndelivered::TPtr event) {
    if (event->Get()->SourceType == NHttp::TEvHttpProxy::EvSubscribeForCancel) {
        HandleCancelled();
    }
}

bool THandlerSessionServiceCheck::IsAuthorizedRequest(TStringBuf authHeader) {
    if (authHeader.empty()) {
        return false;
    }
    return to_lower(ToString(authHeader)).StartsWith(IAM_TOKEN_SCHEME_LOWER);
}

TDuration THandlerSessionServiceCheck::GetRequestTimeout() const {
    auto path = TStringBuf(ProtectedPage.Url).Before('?');
    for (const auto& [suffix, timeout] : Settings.RequestTimeoutsByPath) {
        if (path.EndsWith(suffix)) {
            return timeout;
        }
    }
    return Settings.DefaultRequestTimeout;
}

void THandlerSessionServiceCheck::ForwardUserRequest(TStringBuf authHeader, bool secure) {
<<<<<<< HEAD
    YDB_LOG_DEBUG("Forward user request bypass OIDC",
        {"logPrefix", GetLogPrefix()});
=======
    LOG_DEBUG_S(*NActors::TlsActivationContext, EService::MVP, GetLogPrefix() << "Forward user request bypass OIDC");
>>>>>>> main

    auto timeout = GetRequestTimeout();
    ExtensionManager = MakeHolder<TExtensionManager>(Sender, Settings, ProtectedPage, TString(authHeader));
    ExtensionManager->SetExtensionTimeout(timeout);
    ExtensionManager->SetLogContext(GetLogContext());
    ExtensionManager->ArrangeExtensions(Request);

    TProxiedRequestParams params(Request, authHeader, secure, ProtectedPage, Settings);
    auto httpRequest = CreateProxiedRequest(params);

    auto requestEvent = std::make_unique<NHttp::TEvHttpProxy::TEvHttpOutgoingRequest>(httpRequest);
    requestEvent->Timeout = timeout;
    requestEvent->AllowConnectionReuse = !Request->IsConnectionClose();
    requestEvent->StreamContentTypes = {
        "multipart/x-mixed-replace",
        "multipart/form-data",
        "text/event-stream",
    };

    Send(HttpProxyId, requestEvent.release());
}

void THandlerSessionServiceCheck::SendSecureHttpRequest(const NHttp::THttpIncomingResponsePtr& response) {
    NHttp::THttpOutgoingRequestPtr request = response->GetRequest();
<<<<<<< HEAD
    YDB_LOG_DEBUG("Try to send request to HTTPS port",
        {"logPrefix", GetLogPrefix()});
=======
    LOG_DEBUG_S(*NActors::TlsActivationContext, EService::MVP, GetLogPrefix() << "Try to send request to HTTPS port");
>>>>>>> main
    NHttp::THeadersBuilder headers {request->Headers};
    ForwardUserRequest(headers.Get(AUTHORIZATION_HEADER), true);
}

void THandlerSessionServiceCheck::ReplyAndPassAway(NHttp::THttpOutgoingResponsePtr httpResponse) {
    Send(Sender, new NHttp::TEvHttpProxy::TEvHttpOutgoingResponse(std::move(httpResponse)));
    PassAway();
}

} // NMVP::NOIDC
