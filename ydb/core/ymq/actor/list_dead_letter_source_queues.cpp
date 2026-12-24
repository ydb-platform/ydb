#include "action.h"
#include "error.h"
#include "log.h"
#include "params.h"
#include "serviceid.h"
#include "yql_result.h"

#include <ydb/core/ymq/actor/executor.h>

#include <util/string/join.h>
#include <util/string/printf.h>

namespace NKikimr::NSQS {

class TListDeadLetterSourceQueuesActor
    : public TActionActor<TListDeadLetterSourceQueuesActor>
{
public:
    TListDeadLetterSourceQueuesActor(const NKikimrClient::TSqsRequest& sourceSqsRequest, THolder<IReplyCallback> cb)
        : TActionActor(sourceSqsRequest, EAction::ListDeadLetterSourceQueues, std::move(cb))
    {
    }

    static constexpr bool NeedExistingQueue() {
        return true;
    }

    TString DoGetQueueName() const override {
        return Request().GetQueueName();
    }

private:
    STATEFN(StateFunc) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvWakeup,      HandleWakeup);
            hFunc(TSqsEvents::TEvYqlExecuted, HandleExecuted);
        }
    }

    bool DoValidate() override {
        if (!GetQueueName()) {
            MakeError(MutableErrorDesc(), NErrors::MISSING_PARAMETER, "No QueueName parameter.");
            return false;
        }

        return true;
    }

    TError* MutableErrorDesc() override {
        return Response_.MutableListDeadLetterSourceQueues()->MutableError();
    }

    void DoAction() override {
        Become(&TThis::StateFunc);

        TExecutorBuilder builder(SelfId(), RequestId_);
        builder
            .User(UserName_)
            .Queue(GetQueueName())
            .QueueLeader(QueueLeader_)
            .QueryId(LIST_DEAD_LETTER_SOURCE_QUEUES_ID)
            .Counters(QueueCounters_)
            .RetryOnTimeout()
            .Params()
                .Utf8("USER_NAME", UserName_)
                .Utf8("FOLDERID", FolderId_);

        builder.Start();
    }

    void HandleExecuted(TSqsEvents::TEvYqlExecuted::TPtr& ev) {
        auto* result = Response_.MutableListDeadLetterSourceQueues();

        if (ev->Get()->IsOk()) {
            auto parser = YqlResultSet(ev->Get()->Record);

            while (parser.TryNextRow()) {
                const TString name = parser.ColumnParser("QueueName").GetOptionalUtf8().value_or("");
                const TString customQueueName = parser.ColumnParser("CustomQueueName").GetOptionalUtf8().value_or("");

                auto* item = result->AddQueues();
                item->SetQueueName(name);
                if (IsCloud()) {
                    item->SetQueueUrl(MakeQueueUrl(TString::Join(name, '/', customQueueName)));
                } else {
                    item->SetQueueUrl(MakeQueueUrl(name));
                }
            }
        } else {
            RLOG_SQS_WARN("Request failed: " << ev->Get()->Record);
            MakeError(result, NErrors::INTERNAL_FAILURE);
        }

        SendReplyAndDie();
    }

    const TListDeadLetterSourceQueuesRequest& Request() const {
        return SourceSqsRequest_.GetListDeadLetterSourceQueues();
    }
};

IActor* CreateListDeadLetterSourceQueuesActor(const NKikimrClient::TSqsRequest& sourceSqsRequest, THolder<IReplyCallback> cb) {
    return new TListDeadLetterSourceQueuesActor(sourceSqsRequest, std::move(cb));
}

} // namespace NKikimr::NSQS
