#include "action.h"
#include "common_batch_actor.h"
#include "error.h"
#include "log.h"
#include "params.h"
#include "serviceid.h"

#include <ydb/core/persqueue/public/mlp/mlp.h>

namespace NKikimr::NSQS {

class TPurgeQueueActor
    : public TActionActor<TPurgeQueueActor>
{
public:
    TPurgeQueueActor(const NKikimrClient::TSqsRequest& sourceSqsRequest, THolder<IReplyCallback> cb)
        : TActionActor(sourceSqsRequest, EAction::PurgeQueue, std::move(cb))
    {
    }

private:
    bool DoValidate() override {
        if (!GetQueueName()) {
            MakeError(Response_.MutablePurgeQueue(), NErrors::MISSING_PARAMETER, "No QueueName parameter.");
            return false;
        }

        return true;
    }

    TError* MutableErrorDesc() override {
        return Response_.MutablePurgeQueue()->MutableError();
    }

    void DoAction() override {
        Become(&TThis::StateFunc);

        Register(NPQ::NMLP::CreatePurger(SelfId(), {
            .DatabasePath = GetDatabaseName(),
            .TopicName = GetTopicName(),
            .Consumer = ConsumerName,
        }));
        ++InflightRequests_;
    }

    TString DoGetQueueName() const override {
        return Request().GetQueueName();
    }

    STATEFN(StateFunc) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvWakeup,      HandleWakeup);
            hFunc(NPQ::NMLP::TEvPurgeResponse, Handle);
        }
    }

    void Handle(NPQ::NMLP::TEvPurgeResponse::TPtr& ev) {
        auto& response = *ev->Get();
        --InflightRequests_;
        switch (response.Status) {
            case Ydb::StatusIds::SUCCESS: {
                if (InflightRequests_ == 0) {
                    SendReplyAndDie();
                }
                break;
            }
            default: {
                auto* result = Response_.MutablePurgeQueue();
                if (response.Status == Ydb::StatusIds::SCHEME_ERROR) {
                    // The topic (and therefore the queue) no longer exists: the queue is
                    // being deleted or recreated. Match AWS SQS / GetQueueAttributes and
                    // report NonExistentQueue without leaking the internal topic path.
                    MakeError(result, NErrors::NON_EXISTENT_QUEUE);
                } else {
                    MakeError(result, NErrors::INTERNAL_FAILURE, response.ErrorDescription);
                }
                return SendReplyAndDie();
            }
        }
    }

    const TPurgeQueueRequest& Request() const {
        return SourceSqsRequest_.GetPurgeQueue();
    }

private:
    size_t InflightRequests_ = 0;
};

class TPurgeQueueBatchActor
    : public TCommonBatchActor<TPurgeQueueBatchActor>
{
public:
    TPurgeQueueBatchActor(const NKikimrClient::TSqsRequest& sourceSqsRequest, THolder<IReplyCallback> cb)
        : TCommonBatchActor(sourceSqsRequest, EAction::PurgeQueueBatch, std::move(cb))
    {
    }

private:
    std::vector<NKikimrClient::TSqsRequest> GenerateRequestsFromBatch() const override {
        std::vector<NKikimrClient::TSqsRequest> ret;
        ret.resize(Request().EntriesSize());
        for (size_t i = 0; i < Request().EntriesSize(); ++i) {
            const auto& entry = Request().GetEntries(i);
            auto& req = *ret[i].MutablePurgeQueue();
            *req.MutableAuth() = Request().GetAuth();

            if (Request().HasCredentials()) {
                *req.MutableCredentials() = Request().GetCredentials();
            }

            req.SetQueueName(entry.GetQueueName());
            req.SetId(entry.GetId());
        }
        return ret;
    }

    void OnResponses(std::vector<NKikimrClient::TSqsResponse>&& responses) override {
        Y_ABORT_UNLESS(Request().EntriesSize() == responses.size());
        auto& resp = *Response_.MutablePurgeQueueBatch();
        for (size_t i = 0; i < Request().EntriesSize(); ++i) {
            const auto& reqEntry = Request().GetEntries(i);
            auto& respEntry = *resp.AddEntries();
            Y_ABORT_UNLESS(responses[i].HasPurgeQueue());
            respEntry = std::move(*responses[i].MutablePurgeQueue());
            respEntry.SetId(reqEntry.GetId());
        }
    }

    bool DoValidate() override {
        for (const auto& entry : Request().GetEntries()) {
            if (entry.GetQueueName().empty()) {
                MakeError(MutableErrorDesc(), NErrors::MISSING_PARAMETER, TStringBuilder() << "No QueueName parameter in entry " << entry.GetId() << ".");
                return false;
            }
        }
        return true;
    }

    TError* MutableErrorDesc() override {
        return Response_.MutablePurgeQueueBatch()->MutableError();
    }

    TString DoGetQueueName() const override {
        return {};
    }

    const TPurgeQueueBatchRequest& Request() const {
        return SourceSqsRequest_.GetPurgeQueueBatch();
    }
};

IActor* CreatePurgeQueueActor(const NKikimrClient::TSqsRequest& sourceSqsRequest, THolder<IReplyCallback> cb) {
    return new TPurgeQueueActor(sourceSqsRequest, std::move(cb));
}

IActor* CreatePurgeQueueBatchActor(const NKikimrClient::TSqsRequest& sourceSqsRequest, THolder<IReplyCallback> cb) {
    return new TPurgeQueueBatchActor(sourceSqsRequest, std::move(cb));
}

} // namespace NKikimr::NSQS
