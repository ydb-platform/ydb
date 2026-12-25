#include "action.h"
#include "error.h"
#include "executor.h"
#include "log.h"

#include <ydb/core/ymq/actor/cloud_events/cloud_events.h>

#include <ydb/core/ymq/base/constants.h>
#include <ydb/core/ymq/base/limits.h>
#include <ydb/core/ymq/base/dlq_helpers.h>
#include <ydb/core/ymq/base/helpers.h>
#include <ydb/core/ymq/queues/common/key_hashes.h>
#include "yql_result.h"

#include <util/string/cast.h>

namespace NKikimr::NSQS {

class TTagQueueActor
    : public TActionActor<TTagQueueActor>
{
public:
    static constexpr bool NeedQueueAttributes() {
        return true;
    }
    static constexpr bool NeedQueueTags() {
        return true;
    }

    TTagQueueActor(const NKikimrClient::TSqsRequest& sourceSqsRequest, THolder<IReplyCallback> cb)
        : TActionActor(sourceSqsRequest, EAction::TagQueue, std::move(cb))
    {
        auto& map = Tags_.GetMapSafe();
        for (const auto& t : Request().tags()) {
            map.emplace(t.GetKey(), t.GetValue());
        }

        IsCloudEventsEnabled_ = Cfg().HasCloudEventsConfig() && Cfg().GetCloudEventsConfig().GetEnableCloudEvents();
    }

private:

    bool DoValidate() override {
        if (!GetQueueName()) {
            MakeError(Response_.MutableTagQueue(), NErrors::MISSING_PARAMETER, "No QueueName parameter.");
            return false;
        }

        auto validator = TTagValidator(QueueTags_, Tags_);
        if (!validator.Validate()) {
            MakeError(Response_.MutableTagQueue(), NErrors::INVALID_PARAMETER_VALUE, validator.GetError());
            return false;
        }

        TagsJson_ = validator.GetJson();

        return true;
    }

    TError* MutableErrorDesc() override {
        return Response_.MutableTagQueue()->MutableError();
    }

    void DoAction() override {
        Become(&TThis::StateFunc);
        TExecutorBuilder builder(SelfId(), RequestId_);

        if (IsCloudEventsEnabled_) {
            const auto& cloudEvCfg = Cfg().GetCloudEventsConfig();
            TString database = (cloudEvCfg.HasTenantMode() && cloudEvCfg.GetTenantMode()? Cfg().GetRoot() : "");

            auto evId = NCloudEvents::TEventIdGenerator::Generate();
            auto createdAt = TInstant::Now().MilliSeconds();

            builder
                .User(UserName_)
                .Queue(GetQueueName())
                .TablesFormat(TablesFormat())
                .QueueVersion(QueueVersion_.GetRef())
                .Fifo(IsFifoQueue())
                .QueryId(TAG_QUEUE_ID)
                .Counters(QueueCounters_)
                .RetryOnTimeout()
                .Params()
                    .Utf8("NAME", GetQueueName())
                    .Utf8("USER_NAME", UserName_)
                    .Utf8("TAGS", TagsJson_)
                    .Utf8("OLD_TAGS", TagsToJson(*QueueTags_))
                    .Uint64("CLOUD_EVENT_ID", evId)
                    .Uint64("CLOUD_EVENT_NOW", createdAt)
                    .Utf8("CLOUD_EVENT_TYPE", "UpdateMessageQueue")
                    .Utf8("CLOUD_EVENT_CLOUD_ID", UserName_)
                    .Utf8("CLOUD_EVENT_FOLDER_ID", FolderId_)
                    .Utf8("CLOUD_EVENT_USER_SID", UserSID_)
                    .Utf8("CLOUD_EVENT_USER_MASKED_TOKEN", MaskedToken_)
                    .Utf8("CLOUD_EVENT_AUTHTYPE", AuthType_)
                    .Utf8("CLOUD_EVENT_PEERNAME", SourceAddress_)
                    .Utf8("CLOUD_EVENT_REQUEST_ID", RequestId_);
        } else {
            builder
                .User(UserName_)
                .Queue(GetQueueName())
                .TablesFormat(TablesFormat())
                .QueueVersion(QueueVersion_.GetRef())
                .Fifo(IsFifoQueue())
                .QueryId(TAG_QUEUE_ID)
                .Counters(QueueCounters_)
                .RetryOnTimeout()
                .Params()
                    .Utf8("NAME", GetQueueName())
                    .Utf8("USER_NAME", UserName_)
                    .Utf8("TAGS", TagsJson_)
                    .Utf8("OLD_TAGS", TagsToJson(*QueueTags_));
        }

        builder.Start();
    }

    TString DoGetQueueName() const override {
        return Request().GetQueueName();
    }

    STATEFN(StateFunc) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvWakeup, HandleWakeup);
            hFunc(TSqsEvents::TEvYqlExecuted, HandleExecuted);
        }
    }

    TString GetFullCloudEventsTablePath() const {
        if (!Cfg().GetRoot().empty()) {
            return TStringBuilder() << Cfg().GetRoot() << "/" << NCloudEvents::TProcessor::EventTableName;
        } else {
            return TString(NCloudEvents::TProcessor::EventTableName);
        }
    }

    void HandleExecuted(TSqsEvents::TEvYqlExecuted::TPtr& ev) {
        const auto& record = ev->Get()->Record;
        auto* result = Response_.MutableTagQueue();

        if (ev->Get()->IsOk()) {
            const size_t resultIndex = YqlLastResultIndex(record);
            bool updated = false;
            if (YqlHasRows(record, resultIndex)) {
                auto parser = YqlResultSet(record, resultIndex);
                updated = parser.TryNextRow() && YqlBool(parser.ColumnParser("updated"));
            }
            if (updated) {
                RLOG_SQS_DEBUG("Sending clear attributes cache event for queue [" << UserName_ << "/" << GetQueueName() << "]");
                Send(QueueLeader_, MakeHolder<TSqsEvents::TEvClearQueueAttributesCache>());
            } else {
                auto message = "Tag queue query failed, conflicting query in parallel";
                RLOG_SQS_ERROR(message << ": " << record);
                MakeError(result, NErrors::INTERNAL_FAILURE, message);
            }
        } else {
            RLOG_SQS_ERROR("Tag queue query failed answer: " << record);
            MakeError(result, NErrors::INTERNAL_FAILURE);
        }
        SendReplyAndDie();
    }

    const TTagQueueRequest& Request() const {
        return SourceSqsRequest_.GetTagQueue();
    }

private:
    NJson::TJsonMap Tags_;
    TString TagsJson_;
    bool IsCloudEventsEnabled_;
    TString CustomQueueName_ = "";
};

IActor* CreateTagQueueActor(const NKikimrClient::TSqsRequest& sourceSqsRequest, THolder<IReplyCallback> cb) {
    return new TTagQueueActor(sourceSqsRequest, std::move(cb));
}

} // namespace NKikimr::NSQS
