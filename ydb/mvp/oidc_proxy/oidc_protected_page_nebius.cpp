#include "oidc_protected_page_nebius.h"

#include "context.h"
#include "openid_connect.h"

#include <ydb/mvp/core/appdata.h>
#include <ydb/mvp/core/mvp_tokens.h>
#include <ydb/mvp/core/mvp_log.h>

#include <ydb/library/actors/http/http.h>
#include <library/cpp/json/json_reader.h>

#define YDB_LOG_THIS_FILE_COMPONENT EService::MVP

namespace NMVP::NOIDC {

THandlerSessionServiceCheckNebius::THandlerSessionServiceCheckNebius(const NActors::TActorId& sender,
                                                                     const NHttp::THttpIncomingRequestPtr& request,
                                                                     const NActors::TActorId& httpProxyId,
                                                                     const TOpenIdConnectSettings& settings)
    : THandlerSessionServiceCheck(sender, request, httpProxyId, settings)
{}

void THandlerSessionServiceCheckNebius::StartOidcProcess(const NActors::TActorContext&) {
    NHttp::THeaders headers(Request->Headers);
    YDB_LOG_DEBUG("Start OIDC process",
        {"logPrefix", GetLogPrefix()});

    NHttp::TCookies cookies(headers.Get("Cookie"));
    TStringBuf sessionCookieValue = GetCookie(cookies, CreateNameSessionCookie(Settings.ClientId));
    TStringBuf impersonatedCookieValue = GetCookie(cookies, CreateNameImpersonatedCookie(Settings.ClientId));

    TString sessionToken = DecodeToken(sessionCookieValue);
    if (sessionToken) {
        TString impersonatedToken = DecodeToken(impersonatedCookieValue);
        if (impersonatedToken) {
            ExchangeImpersonatedToken(sessionToken, impersonatedToken);
        } else {
            ExchangeSessionToken(sessionToken);
        }
    } else{
        RequestAuthorizationCode();
    }
}

void THandlerSessionServiceCheckNebius::HandleExchange(NHttp::TEvHttpProxy::TEvHttpIncomingResponse::TPtr event) {
    if (!event->Get()->Response) {
        YDB_LOG_DEBUG("Getting access token: Bad Request",
            {"logPrefix", GetLogPrefix()});
        NHttp::THeadersBuilder responseHeaders;
        SetCORS(Request, &responseHeaders);
        SetRequestIdHeader(responseHeaders, GetRequestId());
        responseHeaders.Set("Content-Type", "text/plain");
        return ReplyAndPassAway(Request->CreateResponse("400", "Bad Request", responseHeaders, event->Get()->Error));
    }

    NHttp::THttpIncomingResponsePtr response = std::move(event->Get()->Response);
    YDB_LOG_DEBUG("Getting access token",
        {"logPrefix", GetLogPrefix()},
        {"status", response->Status},
        {"responseMessage", response->Message});
    if (response->Status == "200") {
        TString iamToken;
        static const NJson::TJsonReaderConfig JsonConfig;
        NJson::TJsonValue requestData;
        bool success = NJson::ReadJsonTree(response->Body, &JsonConfig, &requestData);
        if (success) {
            iamToken = requestData["access_token"].GetStringSafe({});
            const TString authHeader = IAM_TOKEN_SCHEME + iamToken;
            return ForwardUserRequest(authHeader);
        }
    } else if (response->Status == "400" || response->Status == "401") {
        YDB_LOG_DEBUG("Getting access token",
            {"logPrefix", GetLogPrefix()},
            {"responseBody", response->Body});
        if (tokenExchangeType == ETokenExchangeType::ImpersonatedToken) {
            return ClearImpersonatedCookie();
        } else {
            return RequestAuthorizationCode();
        }
    }
    // don't know what to do, just forward response
    NHttp::THeadersBuilder responseHeaders;
    responseHeaders.Parse(response->Headers);
    SetRequestIdHeader(responseHeaders, GetRequestId());
    ReplyAndPassAway(Request->CreateResponse(response->Status, response->Message, responseHeaders, response->Body));
}

void THandlerSessionServiceCheckNebius::SendTokenExchangeRequest(const TCgiParameters& params, const ETokenExchangeType exchangeType) {
    tokenExchangeType = exchangeType;
    NHttp::THttpOutgoingRequestPtr httpRequest = NHttp::THttpOutgoingRequest::CreateRequestPost(Settings.GetExchangeEndpointURL());
    httpRequest->Set<&NHttp::THttpRequest::ContentType>("application/x-www-form-urlencoded");

    TMvpTokenator* tokenator = MVPAppData()->Tokenator;
    TString token = "";
    if (tokenator) {
        token = tokenator->GetToken(Settings.SessionServiceTokenName);
    }
    httpRequest->Set("Authorization", token); // Bearer included
    httpRequest->Set<&NHttp::THttpRequest::Body>(params());

    Send(HttpProxyId, new NHttp::TEvHttpProxy::TEvHttpOutgoingRequest(httpRequest));
    Become(&THandlerSessionServiceCheckNebius::StateExchange);
}

void THandlerSessionServiceCheckNebius::ExchangeSessionToken(const TString& sessionToken) {
    YDB_LOG_DEBUG("Exchange session token",
        {"logPrefix", GetLogPrefix()});
    TCgiParameters params;
    params.emplace("grant_type", "urn:ietf:params:oauth:grant-type:token-exchange");
    params.emplace("requested_token_type", "urn:ietf:params:oauth:token-type:access_token");
    params.emplace("subject_token_type", "urn:ietf:params:oauth:token-type:session_token");
    params.emplace("subject_token", sessionToken);

    SendTokenExchangeRequest(params, ETokenExchangeType::SessionToken);
}

void THandlerSessionServiceCheckNebius::ExchangeImpersonatedToken(const TString& sessionToken, const TString& impersonatedToken) {
    YDB_LOG_DEBUG("Exchange impersonated token",
        {"logPrefix", GetLogPrefix()});
    TCgiParameters params;
    params.emplace("grant_type", "urn:ietf:params:oauth:grant-type:token-exchange");
    params.emplace("requested_token_type", "urn:ietf:params:oauth:token-type:access_token");
    params.emplace("subject_token_type", "urn:ietf:params:oauth:token-type:jwt");
    params.emplace("subject_token", impersonatedToken);
    params.emplace("actor_token", sessionToken);
    params.emplace("actor_token_type", "urn:ietf:params:oauth:token-type:session_token");

    SendTokenExchangeRequest(params, ETokenExchangeType::ImpersonatedToken);
}

void THandlerSessionServiceCheckNebius::ClearImpersonatedCookie() {
    TString impersonatedCookieName = CreateNameImpersonatedCookie(Settings.ClientId);
    YDB_LOG_DEBUG("Clear impersonated cookie and retry",
        {"logPrefix", GetLogPrefix()},
        {"impersonatedCookieName", impersonatedCookieName});
    NHttp::THeadersBuilder responseHeaders;
    SetCORS(Request, &responseHeaders);
    SetRequestIdHeader(responseHeaders, GetRequestId());
    responseHeaders.Set("Set-Cookie", ClearSecureCookie(impersonatedCookieName));
    responseHeaders.Set("Location", Request->URL);
    ReplyAndPassAway(Request->CreateResponse("307", "Temporary Redirect", responseHeaders));
}

void THandlerSessionServiceCheckNebius::RequestAuthorizationCode() {
    YDB_LOG_DEBUG("Request authorization code",
        {"logPrefix", GetLogPrefix()});
    NHttp::THttpOutgoingResponsePtr httpResponse = GetHttpOutgoingResponsePtr(Request, Settings, GetRequestId());
    ReplyAndPassAway(std::move(httpResponse));
}

void THandlerSessionServiceCheckNebius::ForwardUserRequest(TStringBuf authHeader, bool secure) {
    THandlerSessionServiceCheck::ForwardUserRequest(authHeader, secure);
    Become(&THandlerSessionServiceCheckNebius::StateWork);
}

bool THandlerSessionServiceCheckNebius::NeedSendSecureHttpRequest(const NHttp::THttpIncomingResponsePtr& response) const {
    if ((response->Status == "400" || response->Status.empty()) && ProtectedPage.Scheme.empty()) {
        return !response->GetRequest()->Secure;
    }
    return false;
}

} // NMVP::NOIDC
