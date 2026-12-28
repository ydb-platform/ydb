#include "proxy_service.h"

#include "actor.h"
#include "log.h"
#include "serviceid.h"

#include <ydb/core/ymq/base/secure_protobuf_printer.h>

namespace NKikimr::NSQS {

namespace {

class TReplierToSenderActorCallback : public IReplyCallback {
public:
    explicit TReplierToSenderActorCallback(const TSqsEvents::TEvSqsRequest::TPtr& ev)
        : Sender_(ev->Sender)
        , RequestId_(ev->Get()->Record.GetRequestId())
    {
    }

    void DoSendReply(const NKikimrClient::TSqsResponse& resp) override {
        auto response = NActors::MakeEventUnique<TSqsEvents::TEvSqsResponse>(resp);
        response->Record.SetRequestId(RequestId_);

        RLOG_SQS_REQ_TRACE(RequestId_, "Sending sqs response: " << response->Record);
        const TActorId selfId = TActivationContext::AsActorContext().SelfID;
        TActivationContext::Send(new IEventHandle(Sender_, selfId, response.release()));
    }

private:
    const TActorId Sender_;
    const TString RequestId_;
};

} // namespace

void TSqsProxyService::Bootstrap() {
    LOG_SQS_INFO("Start SQS proxy service actor");
    Become(&TThis::StateFunc);
}

void TSqsProxyService::HandleSqsRequest(TSqsEvents::TEvSqsRequest::TPtr& ev) {
    const auto& request = ev->Get()->Record;
    RLOG_SQS_REQ_DEBUG(request.GetRequestId(), "Received Sqs Request: " << SecureShortUtf8DebugString(request));
    Register(CreateActionActor(request, MakeHolder<TReplierToSenderActorCallback>(ev)));
}

STATEFN(TSqsProxyService::StateFunc) {
    switch (ev->GetTypeRewrite()) {
        hFunc(TSqsEvents::TEvSqsRequest, HandleSqsRequest);
    default:
        LOG_SQS_ERROR("Unknown type of event came to SQS proxy service actor: " << ev->Type << " (" << ev->GetTypeName() << "), sender: " << ev->Sender);
    }
}

IActor* CreateSqsProxyService() {
    return new TSqsProxyService();
}

} // namespace NKikimr::NSQS
