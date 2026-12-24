#include "action.h"
#include "error.h"
#include "executor.h"
#include "log.h"
#include "queue_schema.h"

#include "yql_result.h"
#include <ydb/core/ymq/base/helpers.h>

#include <util/generic/set.h>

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

        TExecutorBuilder(SelfId(), RequestId_)
            .User(Request().GetUserName())
            .QueryId(LIST_QUEUES_ID)
            .Counters(QueueCounters_)
            .RetryOnTimeout()
            .Params()
                .Utf8("FOLDERID", "")
                .Utf8("USER_NAME", UserName_)
            .ParentBuilder().Start();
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
            if (!YqlHasRows(record)) {
                Register(
                    new TDeleteUserSchemaActor(
                        Cfg().GetRoot(), Request().GetUserName(), SelfId(), RequestId_, UserCounters_)
                );
                return;
            }

            while (parser.TryNextRow()) {
                const TString name = parser.ColumnParser("QueueName").GetOptionalUtf8().value_or("");
                const ui64 version = parser.ColumnParser("Version").GetOptionalUint64().value_or(0);
                const bool isFifo = parser.ColumnParser("FifoQueue").GetOptionalBool().value_or(false);
                const ui32 tablesFormat = parser.ColumnParser("TablesFormat").GetOptionalUint32().value_or(0);

                Queues_.insert(name);
                TString tagsJson = "";
                if (QueueTags_.Defined()) {
                    tagsJson = TagsToJson(*QueueTags_);
                }

                Register(
                    new TDeleteQueueSchemaActorV2(
                        TQueuePath(Cfg().GetRoot(), Request().GetUserName(), name, version),
                        isFifo,
                        tablesFormat,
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

private:
    TSet<TString> Queues_;
};

IActor* CreateDeleteUserActor(const NKikimrClient::TSqsRequest& sourceSqsRequest, THolder<IReplyCallback> cb) {
    return new TDeleteUserActor(sourceSqsRequest, std::move(cb));
}

} // namespace NKikimr::NSQS
