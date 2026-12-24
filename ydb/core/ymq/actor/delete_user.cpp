#include "action.h"
#include "error.h"
#include "executor.h"
#include "log.h"
#include "queue_schema.h"

#include "yql_result.h"
#include <ydb/core/ymq/base/helpers.h>

#include <util/generic/set.h>
#include <util/generic/vector.h>

namespace NKikimr::NSQS {

class TDeleteUserActor
    : public TActionActor<TDeleteUserActor>
{
public:
    static constexpr bool NeedExistingQueue() {
        return false;
    }

    TDeleteUserActor(const NKikimrClient::TSqsRequest& sourceSqsRequest, THolder<IReplyCallback> cb)
        : TActionActor(sourceSqsRequest, EAction::DeleteUser, std::move(cb))
    {
    }

private:
    bool DoValidate() override {
        if (!Request().GetUserName()) {
            MakeError(Response_.MutableDeleteUser(), NErrors::MISSING_PARAMETER, "No user name parameter.");
            return false;
        }

        return true;
    }

    TError* MutableErrorDesc() override {
        return Response_.MutableDeleteUser()->MutableError();
    }

    void DoAction() override {
        Become(&TThis::StateFunc);

        DiscoverQueues();
    }

    TString DoGetQueueName() const override {
        return TString();
    }

private:
    STATEFN(StateFunc) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvWakeup,          HandleWakeup);
            hFunc(TSqsEvents::TEvYqlExecuted,  HandleExecuted);
            hFunc(TSqsEvents::TEvQueueDeleted, HandleQueueDeleted);
            hFunc(TSqsEvents::TEvUserDeleted,  HandleUserDeleted);
        }
    }

    void HandleExecuted(TSqsEvents::TEvYqlExecuted::TPtr& ev) {
        const auto& record = ev->Get()->Record;
        auto* result = Response_.MutableDeleteUser();

        if (ev->Get()->IsOk()) {
            auto parser = YqlResultSet(record);
            TString lastQueue;
            size_t rows = 0;

            while (parser.TryNextRow()) {
                ++rows;
                TQueueToDelete queue;
                queue.Name = parser.ColumnParser("QueueName").GetOptionalUtf8().value_or("");
                queue.Version = parser.ColumnParser("Version").GetOptionalUint64().value_or(0);
                queue.IsFifo = parser.ColumnParser("FifoQueue").GetOptionalBool().value_or(false);
                queue.TablesFormat = parser.ColumnParser("TablesFormat").GetOptionalUint32().value_or(0);
                lastQueue = queue.Name;
                QueuesToDelete_.push_back(std::move(queue));
            }

            if (YqlResultTruncated(record)) {
                if (rows == 0 || lastQueue == FromQueue_) {
                    MakeError(result, NErrors::INTERNAL_FAILURE);
                    SendReplyAndDie();
                    return;
                }
                FromQueue_ = lastQueue;
                DiscoverQueues();
                return;
            }

            if (QueuesToDelete_.empty()) {
                Register(
                    new TDeleteUserSchemaActor(
                        Cfg().GetRoot(), Request().GetUserName(), SelfId(), RequestId_, UserCounters_)
                );
                return;
            }

            TString tagsJson = "";
            if (QueueTags_.Defined()) {
                tagsJson = TagsToJson(*QueueTags_);
            }
            for (const auto& queue : QueuesToDelete_) {
                Queues_.insert(queue.Name);
                Register(
                    new TDeleteQueueSchemaActorV2(
                        TQueuePath(Cfg().GetRoot(), Request().GetUserName(), queue.Name, queue.Version),
                        queue.IsFifo,
                        queue.TablesFormat,
                        SelfId(),
                        RequestId_,
                        UserCounters_,
                        FolderId_,
                        tagsJson,
                        UserSID_,
                        MaskedToken_,
                        AuthType_,
                        SourceAddress_
                    )
                );
            }

            return;
        } else {
            RLOG_SQS_WARN("Request failed: " << record);
            MakeError(result, NErrors::INTERNAL_FAILURE);
        }

        SendReplyAndDie();
    }

    void HandleQueueDeleted(TSqsEvents::TEvQueueDeleted::TPtr& ev) {
        if (ev->Get()->Success) {
            Queues_.erase(ev->Get()->QueuePath.QueueName);

            if (Queues_.empty()) {
                Register(
                    new TDeleteUserSchemaActor(
                        Cfg().GetRoot(), Request().GetUserName(), SelfId(), RequestId_, UserCounters_)
                );
            }

            return;
        } else {
            MakeError(Response_.MutableDeleteUser(), NErrors::INTERNAL_FAILURE, ev->Get()->Message);
        }

        SendReplyAndDie();
    }

    void HandleUserDeleted(TSqsEvents::TEvUserDeleted::TPtr& ev) {
        if (ev->Get()->Success) {
        } else {
            MakeError(Response_.MutableDeleteUser(), NErrors::INTERNAL_FAILURE, "Can't delete user: " + ev->Get()->Error);
        }

        SendReplyAndDie();
    }

    const TDeleteUserRequest& Request() const {
        return SourceSqsRequest_.GetDeleteUser();
    }

    void DiscoverQueues() {
        TExecutorBuilder(SelfId(), RequestId_)
            .User(Request().GetUserName())
            .QueryId(LIST_QUEUES_ID)
            .Counters(QueueCounters_)
            .RetryOnTimeout()
            .Params()
                .Utf8("FOLDERID", "")
                .Utf8("USER_NAME", UserName_)
                .Utf8("FROM_QUEUE", FromQueue_)
            .ParentBuilder().Start();
    }

private:
    struct TQueueToDelete {
        TString Name;
        ui64 Version = 0;
        bool IsFifo = false;
        ui32 TablesFormat = 0;
    };

    TSet<TString> Queues_;
    TVector<TQueueToDelete> QueuesToDelete_;
    TString FromQueue_;
};

IActor* CreateDeleteUserActor(const NKikimrClient::TSqsRequest& sourceSqsRequest, THolder<IReplyCallback> cb) {
    return new TDeleteUserActor(sourceSqsRequest, std::move(cb));
}

} // namespace NKikimr::NSQS
