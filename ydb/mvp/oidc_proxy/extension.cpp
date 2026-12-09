#include "extension.h"

#define YDB_LOG_THIS_FILE_COMPONENT EService::MVP

namespace NMVP::NOIDC {

void TExtensionContext::Reply(NHttp::THttpOutgoingResponsePtr httpResponse) {
    NActors::TActivationContext::Send(Sender, std::make_unique<NHttp::TEvHttpProxy::TEvHttpOutgoingResponse>(std::move(httpResponse)));
}

void TExtensionContext::Reply() {
    if (!Params.StatusOverride.empty()) {
        SetRequestIdHeader(*Params.HeadersOverride, GetRequestId());
        return Reply(Params.Request->CreateResponse(Params.StatusOverride, Params.MessageOverride, *Params.HeadersOverride, Params.BodyOverride));
    } else {
        static constexpr size_t MAX_LOGGED_SIZE = 1024;
<<<<<<< HEAD
        YDB_LOG_DEBUG("Can not process request to protected resource",
            {"logPrefix", GetLogPrefix()},
            {"requestObfuscatedData", Params.Request->GetObfuscatedData().substr(0, MAX_LOGGED_SIZE)});
=======
        LOG_DEBUG_S(*NActors::TlsActivationContext, EService::MVP, GetLogPrefix() << "Can not process request to protected resource:\n" << Params.Request->GetObfuscatedData().substr(0, MAX_LOGGED_SIZE));
>>>>>>> main
        return Reply(CreateResponseForNotExistingResponseFromProtectedResource(Params.Request, Params.ResponseError, GetRequestId()));
    }
}

void TExtensionContext::Continue() {
    const auto step = Steps.Next();
    if (step) {
        step->Execute(this);
    } else {
        Reply();
    }
}

std::unique_ptr<IExtension> TExtensionsSteps::Next() {
    if (empty()) {
        return nullptr;
    }
    auto target = std::move(front());
    pop();
    return target;
}

} // NMVP::NOIDC
