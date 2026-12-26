#include "action.h"
#include "error.h"
#include "log.h"
#include "params.h"
#include "serviceid.h"
#include "executor.h"
#include "yql_result.h"

#include <util/string/ascii.h>
#include <util/string/cast.h>
#include <util/string/join.h>

namespace NKikimr::NSQS {

class TListQueuesActor
    : public TActionActor<TListQueuesActor>
{
public:
    static constexpr bool NeedExistingQueue() {
        return false;
    }

    TListQueuesActor(const NKikimrClient::TSqsRequest& sourceSqsRequest, THolder<IReplyCallback> cb)
        : TActionActor(sourceSqsRequest, EAction::ListQueues, std::move(cb))
    {
    }

private:
    TError* MutableErrorDesc() override {
        return Response_.MutableListQueues()->MutableError();
    }

    void DiscoverQueues() {
        TExecutorBuilder(SelfId(), RequestId_)
            .User(UserName_)
            .QueryId(LIST_QUEUES_ID)
            .RetryOnTimeout()
            .Counters(UserCounters_)
            .Params()
                .Utf8("FOLDERID", FolderId_)
                .Utf8("USER_NAME", UserName_)
                .Utf8("FROM_QUEUE", FromQueue_)
            .ParentBuilder().Start();
    }

    void DoAction() override {
        Become(&TThis::StateFunc);

        if (!UserExists_) {
            if (!IsCloud()) {
                MakeError(Response_.MutableListQueues(), NErrors::OPT_IN_REQUIRED, "The specified account does not exist.");
            } // else respond with an empty list for inexistent account
            SendReplyAndDie();
            return;
        }

        DiscoverQueues();
    }

    TString DoGetQueueName() const override {
        return TString();
    }

private:
    STATEFN(StateFunc) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvWakeup,      HandleWakeup);
            hFunc(TSqsEvents::TEvYqlExecuted, HandleExecuted);
        }
    }

    void HandleExecuted(TSqsEvents::TEvYqlExecuted::TPtr& ev) {
        auto* result = Response_.MutableListQueues();

        if (ev->Get()->IsOk()) {
            auto parser = YqlResultSet(ev->Get()->Record);
            const TString prefix = Request().GetQueueNamePrefix();
            TString lastQueue;
            size_t rows = 0;

            while (parser.TryNextRow()) {
                ++rows;
                const TString name = parser.ColumnParser("QueueName").GetOptionalUtf8().value_or("");
                const TString customQueueName = parser.ColumnParser("CustomQueueName").GetOptionalUtf8().value_or("");
                lastQueue = name;

                if (prefix.empty() || AsciiHasPrefix((IsCloud() ? customQueueName : name), prefix)) {
                    auto* item = result->AddQueues();
                    item->SetQueueName(name);
                    if (IsCloud()) {
                        item->SetQueueUrl(MakeQueueUrl(TString::Join(name, '/', customQueueName)));
                    } else {
                        item->SetQueueUrl(MakeQueueUrl(name));
                    }
                }
            }

            if (YqlResultTruncated(ev->Get()->Record)) {
                if (rows == 0 || lastQueue == FromQueue_) {
                    RLOG_SQS_WARN("List queues scan cursor did not advance");
                    MakeError(result, NErrors::INTERNAL_FAILURE);
                } else {
                    FromQueue_ = lastQueue;
                    DiscoverQueues();
                    return;
                }
            }
        } else {
            RLOG_SQS_WARN("Request failed: " << ev->Get()->Record);
            MakeError(result, NErrors::INTERNAL_FAILURE);
        }

        SendReplyAndDie();
    }

    const TListQueuesRequest& Request() const {
        return SourceSqsRequest_.GetListQueues();
    }

    TString FromQueue_;
};

IActor* CreateListQueuesActor(const NKikimrClient::TSqsRequest& sourceSqsRequest, THolder<IReplyCallback> cb) {
    return new TListQueuesActor(sourceSqsRequest, std::move(cb));
}

} // namespace NKikimr::NSQS
