#include "oidc_cleanup_page.h"

#include "oidc_session_create.h"
#include "openid_connect.h"

#define YDB_LOG_THIS_FILE_COMPONENT EService::MVP

namespace NMVP::NOIDC {

THandlerCleanup::THandlerCleanup(const NActors::TActorId& sender,
                                 const NHttp::THttpIncomingRequestPtr& request,
                                 const NActors::TActorId& httpProxyId,
                                 const TOpenIdConnectSettings& settings,
                                 const TString& cookieName)
    : TMvpLogContextProvider(CreateMvpLogContext(request))
    , Sender(sender)
    , Request(request)
    , HttpProxyId(httpProxyId)
    , Settings(settings)
    , CookieName(cookieName)
{}

void THandlerCleanup::Bootstrap() {
<<<<<<< HEAD
    YDB_LOG_DEBUG("Clear cookie",
        {"logPrefix", GetLogPrefix()},
        {"cookieName", CookieName});
=======
    LOG_DEBUG_S(*NActors::TlsActivationContext, EService::MVP, GetLogPrefix() << "Clear cookie: (" << CookieName << ")");
>>>>>>> main

    NHttp::THeadersBuilder responseHeaders;
    responseHeaders.Set("Set-Cookie", ClearSecureCookie(CookieName));
    SetCORS(Request, &responseHeaders);
    SetRequestIdHeader(responseHeaders, GetRequestId());

    ReplyAndPassAway(Request->CreateResponse("200", "OK", responseHeaders));
}

void THandlerCleanup::ReplyAndPassAway(NHttp::THttpOutgoingResponsePtr httpResponse) {
    Send(Sender, new NHttp::TEvHttpProxy::TEvHttpOutgoingResponse(std::move(httpResponse)));
    PassAway();
}

TCleanupPageHandler::TCleanupPageHandler(const NActors::TActorId& httpProxyId, const TOpenIdConnectSettings& settings)
    : TBase(&TCleanupPageHandler::StateWork)
    , HttpProxyId(httpProxyId)
    , Settings(settings)
{}

void TCleanupPageHandler::Handle(NHttp::TEvHttpProxy::TEvHttpIncomingRequest::TPtr event) {
    const auto& request = event->Get()->Request;
    if (request->Method == "OPTIONS") {
        Send(event->Sender, new NHttp::TEvHttpProxy::TEvHttpOutgoingResponse(CreateOptionsResponse(request)));
        return;
    }
    Register(new THandlerCleanup(event->Sender, event->Get()->Request, HttpProxyId, Settings, CreateNameSessionCookie(Settings.ClientId)));
}

} // NMVP::NOIDC
