#include "queue_leader.h"
#include "executor.h"
#include "log.h"
#include "yql_result.h"
#include <ydb/core/ymq/actor/serviceid.h>
#include <ydb/core/ymq/queues/common/db_queries_maker.h>
#include <ydb/core/ymq/base/constants.h>
#include <ydb/core/ymq/base/counters.h>
#include <ydb/core/ymq/base/probes.h>
#include <ydb/core/base/appdata.h>
#include <ydb/core/quoter/public/quoter.h>
#include <ydb/core/ymq/queues/common/queries.h>
#include <ydb/core/ymq/queues/common/key_hashes.h>

#include <ydb/library/actors/core/hfunc.h>

#include <library/cpp/json/json_reader.h>

#include <util/random/random.h>
#include <util/system/yassert.h>

LWTRACE_USING(SQS_PROVIDER);

namespace NKikimr::NSQS {

constexpr ui64 REQUEST_CONFIGURATION_TAG = 2;

// Attributes and tags are read by the same query and live in the same cache.
static bool NeedAttributesCache(const TSqsEvents::TEvGetConfiguration& request) {
    return request.AreQueueAttributesNeeded() || request.AreQueueTagsNeeded();
}

TQueueLeader::TQueueLeader(
    TString userName,
    TString queueName,
    TString folderId,
    TString rootUrl,
    TIntrusivePtr<TQueueCounters> counters,
    TIntrusivePtr<TUserCounters> userCounters,
    const TActorId& schemeCache,
    const TIntrusivePtr<TSqsEvents::TQuoterResourcesForActions>& quoterResourcesForUser,
    bool useCPUOptimization
)
    : UserName_(std::move(userName))
    , QueueName_(std::move(queueName))
    , FolderId_(std::move(folderId))
    , RootUrl_(std::move(rootUrl))
    , SchemeCache_(schemeCache)
    , Counters_(std::move(counters))
    , UserCounters_(std::move(userCounters))
    , UseCPUOptimization_(useCPUOptimization)
{
    Y_UNUSED(FolderId_);
    if (quoterResourcesForUser) {
        QuoterResources_ = new TSqsEvents::TQuoterResourcesForActions(*quoterResourcesForUser);
    }
    if (UseCPUOptimization_) {
        LOG_SQS_INFO("Use CPU optimization for queue " << TLogQueueName(UserName_, QueueName_));
    }
}

void TQueueLeader::Bootstrap() {
    Become(&TQueueLeader::StateInit);
    QueueAttributesCacheTime_ = TDuration::MilliSeconds(Cfg().GetQueueAttributesCacheTimeMs());
    RequestConfiguration();
}

void TQueueLeader::BecomeWorking() {
    Become(&TQueueLeader::StateWorking);

    std::vector<TSqsEvents::TEvExecute::TPtr> requests;
    requests.swap(ExecuteRequests_);
    for (auto& req : requests) {
        HandleExecuteWhileWorking(req);
    }

    Send(MakeSqsServiceID(SelfId().NodeId()), NActors::NewEvent<TSqsEvents::TEvLeaderStarted>());
}

STATEFN(TQueueLeader::StateInit) {
    switch (ev->GetTypeRewrite()) {
        cFunc(TEvPoisonPill::EventType, PassAway);
        hFunc(TSqsEvents::TEvGetConfiguration, HandleGetConfigurationWhileIniting);
        hFunc(TSqsEvents::TEvActionCounterChanged, HandleActionCounterChanged);
        hFunc(TSqsEvents::TEvLocalCounterChanged, HandleLocalCounterChanged);
        hFunc(TSqsEvents::TEvExecute, HandleExecuteWhileIniting);
        IgnoreFunc(TSqsEvents::TEvClearQueueAttributesCache); // nothing is cached yet, and the attributes can't be read without the queue version
        hFunc(TSqsEvents::TEvYqlExecuted, HandleExecuted);
        hFunc(TEvWakeup, HandleWakeup);
    default:
        LOG_SQS_ERROR("Unknown type of event came to SQS background queue " << TLogQueueName(UserName_, QueueName_) << " leader actor: " << ev->Type << " (" << ev->GetTypeName() << "), sender: " << ev->Sender);
    }
}

STATEFN(TQueueLeader::StateWorking) {
    switch (ev->GetTypeRewrite()) {
        cFunc(TEvPoisonPill::EventType, PassAway);
        hFunc(TSqsEvents::TEvGetConfiguration, HandleGetConfigurationWhileWorking);
        hFunc(TSqsEvents::TEvActionCounterChanged, HandleActionCounterChanged);
        hFunc(TSqsEvents::TEvLocalCounterChanged, HandleLocalCounterChanged);
        hFunc(TSqsEvents::TEvExecute, HandleExecuteWhileWorking);
        hFunc(TSqsEvents::TEvClearQueueAttributesCache, HandleClearQueueAttributesCache);
        hFunc(TSqsEvents::TEvYqlExecuted, HandleExecuted);
        hFunc(TEvWakeup, HandleWakeup);
    default:
        LOG_SQS_ERROR("Unknown type of event came to SQS background queue " << TLogQueueName(UserName_, QueueName_) << " leader actor: " << ev->Type << " (" << ev->GetTypeName() << "), sender: " << ev->Sender);
    }
}

void TQueueLeader::PassAway() {
    LOG_SQS_INFO("Queue " << TLogQueueName(UserName_, QueueName_) << " leader is dying");

    if (CurrentStateFunc() != &TThis::StateWorking) {
        Send(MakeSqsServiceID(SelfId().NodeId()), NActors::NewEvent<TSqsEvents::TEvLeaderStarted>());
    }

    for (auto& req : GetConfigurationRequests_) {
        AnswerFailed(req);
    }
    GetConfigurationRequests_.clear();

    Y_ABORT_UNLESS(ExecuteRequests_.empty() || CurrentStateFunc() == &TThis::StateInit);

    SET_COUNTER_COUPLE(Counters_, MessagesCount, stored_count, 0);
    SET_COUNTER_COUPLE(Counters_, InflyMessagesCount, inflight_count, 0);
    SET_COUNTER_COUPLE(Counters_, OldestMessageAgeSeconds, oldest_age_milliseconds, 0);

    TActorBootstrapped::PassAway();
}

void TQueueLeader::HandleWakeup(TEvWakeup::TPtr& ev) {
    switch (ev->Get()->Tag) {
    case REQUEST_CONFIGURATION_TAG: {
        RequestConfiguration();
        break;
    }
    default:
        Y_ABORT("Unknown wakeup tag: %lu", ev->Get()->Tag);
    }
}

void TQueueLeader::HandleGetConfigurationWhileIniting(TSqsEvents::TEvGetConfiguration::TPtr& ev) {
    GetConfigurationRequests_.emplace_back(ev);
}

void TQueueLeader::HandleGetConfigurationWhileWorking(TSqsEvents::TEvGetConfiguration::TPtr& ev) {
    const bool cacheIsFresh = QueueAttributes_ && TActivationContext::Now() <= AttributesUpdateTime_ + QueueAttributesCacheTime_;
    if (cacheIsFresh || !NeedAttributesCache(*ev->Get())) {
        AnswerGetConfiguration(ev);
    } else {
        LWPROBE(QueueAttributesCacheMiss, ev->Get()->UserName, ev->Get()->QueueName, ev->Get()->RequestId);
        GetConfigurationRequests_.emplace_back(ev);
        AskQueueAttributes();
    }
}

void TQueueLeader::HandleActionCounterChanged(TSqsEvents::TEvActionCounterChanged::TPtr& ev) {
    auto actionNumber = ev->Get()->Record.GetAction();
    if (actionNumber > EAction::ActionsArraySize) {
        LOG_SQS_DEBUG("Action with number " << actionNumber << " doesn't exist.");
        return;
    }
    EAction action = static_cast<EAction>(actionNumber);
    if (!IsActionForMessage(action) && !Counters_->NeedToShowDetailedCounters()) {
        return;
    }
    ui32 errorsCount = ev->Get()->Record.GetErrorsCount();
    TCountersCouple<TActionCounters*> actionCountersCouple{nullptr, nullptr};
    if (IsActionForQueue(action)) {
        actionCountersCouple.SqsCounters = &Counters_->SqsActionCounters[action];
        if (errorsCount > 0) {
            ADD_COUNTER(actionCountersCouple.SqsCounters, Errors, errorsCount);
        } else {
            INC_COUNTER(actionCountersCouple.SqsCounters, Success);
        }
    }
    if (IsActionForQueueYMQ(action)) {
        actionCountersCouple.YmqCounters = &Counters_->YmqActionCounters[action];
        if (errorsCount > 0) {
            ADD_COUNTER(actionCountersCouple.YmqCounters, Errors, errorsCount);
        } else {
            INC_COUNTER(actionCountersCouple.YmqCounters, Success);
        }
    }
    if (actionCountersCouple.Defined()) {
        COLLECT_HISTOGRAM_COUNTER_COUPLE(actionCountersCouple, Duration, ev->Get()->Record.GetDurationMs());
        auto workingDuration = ev->Get()->Record.GetWorkingDurationMs();
        LOG_SQS_DEBUG("Request " << action << " working duration: " << workingDuration << "ms");
        COLLECT_HISTOGRAM_COUNTER_COUPLE(actionCountersCouple, WorkingDuration, workingDuration);
    }
}

void TQueueLeader::HandleLocalCounterChanged(TSqsEvents::TEvLocalCounterChanged::TPtr& ev) {
    switch (ev->Get()->CounterType) {
        case TSqsEvents::TEvLocalCounterChanged::ECounterType::ReceiveMessageImmediateDuration:
            if (auto* detailedCounters = Counters_ ? Counters_->GetDetailedCounters() : nullptr) {
                COLLECT_HISTOGRAM_COUNTER(detailedCounters, ReceiveMessageImmediate_Duration, ev->Get()->Value);
            }
            break;
        case TSqsEvents::TEvLocalCounterChanged::ECounterType::ReceiveMessageEmptyCount:
            INC_COUNTER_COUPLE(Counters_, ReceiveMessage_EmptyCount, empty_receive_attempts_count_per_second);
            break;
        case TSqsEvents::TEvLocalCounterChanged::ECounterType::MessagesPurged:
            ADD_COUNTER_COUPLE(Counters_, MessagesPurged, purged_count_per_second, ev->Get()->Value);
            break;
        case TSqsEvents::TEvLocalCounterChanged::ECounterType::ClientMessageProcessingDuration:
            COLLECT_HISTOGRAM_COUNTER(Counters_, ClientMessageProcessing_Duration, ev->Get()->Value);
            COLLECT_HISTOGRAM_COUNTER(Counters_, client_processing_duration_milliseconds, ev->Get()->Value);
            break;
    }
}

void TQueueLeader::HandleClearQueueAttributesCache([[maybe_unused]] TSqsEvents::TEvClearQueueAttributesCache::TPtr& ev) {
    AttributesUpdateTime_ = TInstant::Zero();
    QueueAttributes_ = Nothing();
    AskQueueAttributes();
}

void TQueueLeader::HandleExecuteWhileIniting(TSqsEvents::TEvExecute::TPtr& ev) {
    ExecuteRequests_.emplace_back(ev);
}

void TQueueLeader::HandleExecuteWhileWorking(TSqsEvents::TEvExecute::TPtr& ev) {
    Y_ABORT_UNLESS(ev->Get()->QueryIdx < QUERY_VECTOR_SIZE);
    Y_ABORT_UNLESS(ev->Get()->Shard < ShardsCount_);
    ExecuteRequest(ev);
}

void TQueueLeader::ExecuteRequest(TSqsEvents::TEvExecute::TPtr& ev) {
    const TSqsEvents::TEvExecute& req = *ev->Get();
    RLOG_SQS_REQ_DEBUG(req.RequestId, "Executing YQL query(idx=" << req.QueryIdx << ")");
    TDbQueriesMaker queryMaker(
        Cfg().GetRoot(),
        UserName_,
        QueueName_,
        QueueVersion_,
        IsFifoQueue_,
        TablesFormat_
    );
    NYdb::TParams params = req.Params ? *req.Params : NYdb::TParamsBuilder().Build();
    Register(new TYqlExecutionActor(
        SelfId(),
        req.RequestId,
        queryMaker(req.QueryIdx),
        std::move(params),
        req.RetryOnTimeout,
        TQueuePath(Cfg().GetRoot(), UserName_, QueueName_, QueueVersion_),
        Counters_ ? Counters_->GetTransactionCounters() : nullptr,
        [this, ev](const NKqp::TEvKqp::TEvQueryResponse& record) mutable { OnQueryExecuted(ev, record.Record); },
        req.QueryIdx));
}

void TQueueLeader::OnQueryExecuted(TSqsEvents::TEvExecute::TPtr& ev, const NKikimrKqp::TEvQueryResponse& record) {
    const TSqsEvents::TEvExecute& req = *ev->Get();
    if (record.GetYdbStatus() != Ydb::StatusIds::SUCCESS) {
        RLOG_SQS_REQ_WARN(req.RequestId, "Query(idx=" << req.QueryIdx << ") execution error. Queue: [" << UserName_ << "/" << QueueName_ << "]: " << record);
    }

    RLOG_SQS_REQ_DEBUG(req.RequestId, "Sending executed reply");
    Send(req.Sender, MakeHolder<TSqsEvents::TEvYqlExecuted>(record, req.Cb, req.Shard));
}

void TQueueLeader::HandleExecuted(TSqsEvents::TEvYqlExecuted::TPtr& ev) {
    ev->Get()->Call();
}

void TQueueLeader::AnswerGetConfiguration(TSqsEvents::TEvGetConfiguration::TPtr& req) {
    auto resp = THolder(NActors::NewEvent<TSqsEvents::TEvConfiguration>());

    resp->RootUrl = RootUrl_;
    resp->SqsCoreCounters = Counters_->RootCounters.SqsCounters;
    resp->QueueCounters = Counters_;
    resp->UserCounters = UserCounters_;
    resp->TablesFormat = TablesFormat_;
    resp->QueueVersion = QueueVersion_;
    resp->Shards = ShardsCount_;
    resp->UserExists = true;
    resp->QueueExists = true;
    resp->Fifo = IsFifoQueue_;
    resp->TopicCreated = TopicCreated_;
    resp->SchemeCache = SchemeCache_;
    resp->QueueLeader = SelfId();
    resp->QuoterResources = QuoterResources_;

    if (req->Get()->AreQueueAttributesNeeded()) {
        Y_ABORT_UNLESS(QueueAttributes_);
        resp->QueueAttributes = QueueAttributes_;
    }

    if (req->Get()->AreQueueTagsNeeded()) {
        Y_ABORT_UNLESS(QueueTags_);
        resp->QueueTags = QueueTags_;
    }

    Send(req->Sender, std::move(resp));
}

void TQueueLeader::AnswerFailed(TSqsEvents::TEvGetConfiguration::TPtr& ev, bool queueRemoved) {
    auto answer = NActors::MakeEventUnique<TSqsEvents::TEvConfiguration>();
    answer->RootUrl = RootUrl_;
    answer->SqsCoreCounters = Counters_->RootCounters.SqsCounters;
    answer->QueueCounters = Counters_;
    answer->UserCounters = UserCounters_;

    answer->SchemeCache = SchemeCache_;
    answer->QuoterResources = QuoterResources_;
    if (queueRemoved) {
        answer->UserExists = true;
        answer->QueueExists = false;
    } else {
        answer->Fail = true;
    }
    Send(ev->Sender, answer.release());
}

void TQueueLeader::RequestConfiguration() {
    TExecutorBuilder(SelfId(), "")
        .User(UserName_)
        .Queue(QueueName_)
        .TablesFormat(TablesFormat_)
        .RetryOnTimeout()
        .Text(Sprintf(GetQueueParamsQuery, Cfg().GetRoot().c_str()))
        .OnExecuted([this](const NKqp::TEvKqp::TEvQueryResponse& ev) { OnQueueConfiguration(ev.Record); })
        .Counters(Counters_)
        .Params()
            .Utf8("NAME", QueueName_)
            .Utf8("USER_NAME", UserName_)
        .ParentBuilder().StartExecutorActor();
}

void TQueueLeader::OnQueueConfiguration(const NKikimrKqp::TEvQueryResponse& ev) {
    if (ev.GetYdbStatus() == Ydb::StatusIds::SUCCESS) {
        if (YqlHasRows(ev)) {
            auto data = YqlResultSet(ev);
            Y_ABORT_UNLESS(data.TryNextRow());
            ShardsCount_ = data.ColumnParser("Shards").GetOptionalUint64().value_or(0);
            if (auto version = data.ColumnParser("Version").GetOptionalUint64()) {
                QueueVersion_ = *version;
            }
            if (auto tablesFormat = data.ColumnParser("TablesFormat").GetOptionalUint32()) {
                TablesFormat_ = *tablesFormat;
            }
            IsFifoQueue_ = data.ColumnParser("FifoQueue").GetOptionalBool().value_or(false);
            TopicCreated_ = data.ColumnParser("TopicCreated").GetOptionalBool().value_or(false);

            std::vector<TSqsEvents::TEvGetConfiguration::TPtr> needAttributesRequests;
            for (auto& req : GetConfigurationRequests_) {
                if (NeedAttributesCache(*req->Get())) {
                    needAttributesRequests.emplace_back(std::move(req));
                    continue;
                }

                AnswerGetConfiguration(req);
            }
            GetConfigurationRequests_.swap(needAttributesRequests);

            if (!GetConfigurationRequests_.empty()) {
                AskQueueAttributes();
            }

            InitQuoterResources();

            BecomeWorking();
        } else {
            INC_COUNTER(Counters_, QueueMasterStartProblems);
            INC_COUNTER(Counters_, QueueLeaderStartProblems);

            for (auto& req : GetConfigurationRequests_) {
                RLOG_SQS_REQ_DEBUG(req->Get()->RequestId, "Queue [" << req->Get()->QueueName << "] was not found in Queues table for user [" << req->Get()->UserName << "]");
                auto answer = NActors::MakeEventUnique<TSqsEvents::TEvConfiguration>();
                answer->UserExists = true;
                answer->QueueExists = false;
                answer->RootUrl = RootUrl_;
                answer->SqsCoreCounters = Counters_->RootCounters.SqsCounters;
                answer->QueueCounters = Counters_;
                answer->UserCounters = UserCounters_;
                answer->Fail = false;
                answer->SchemeCache = SchemeCache_;
                answer->QuoterResources = QuoterResources_;
                Send(req->Sender, answer.release());
            }
            GetConfigurationRequests_.clear();

            ScheduleGetConfigurationRetry();
        }
    } else {
        INC_COUNTER(Counters_, QueueMasterStartProblems);
        INC_COUNTER(Counters_, QueueLeaderStartProblems);
        FailRequestsDuringStartProblems();
        ScheduleGetConfigurationRetry();
    }
}

void TQueueLeader::FailRequestsDuringStartProblems() {
    for (auto& req : GetConfigurationRequests_) {
        AnswerFailed(req);
    }
    GetConfigurationRequests_.clear();
}

void TQueueLeader::ScheduleGetConfigurationRetry() {
    Schedule(TDuration::MilliSeconds(100 + RandomNumber<ui32>(300)), NActors::NewEvent<TEvWakeup>(REQUEST_CONFIGURATION_TAG));
}

void TQueueLeader::AskQueueAttributes() {
    if (AskQueueAttributesInProcess_) {
        return;
    }
    AskQueueAttributesInProcess_ = true;
    const TString reqId = CreateGuidAsString();
    LOG_SQS_DEBUG("Executing queue " << TLogQueueName(UserName_, QueueName_) << " attributes cache request. Req id: " << reqId);
    TExecutorBuilder(SelfId(), reqId)
        .User(UserName_)
        .Queue(QueueName_)
        .QueueLeader(SelfId())
        .QueryId(INTERNAL_GET_QUEUE_ATTRIBUTES_ID)
        .QueueVersion(QueueVersion_)
        .Fifo(IsFifoQueue_)
        .TablesFormat(TablesFormat_)
        .RetryOnTimeout()
        .OnExecuted([this](const NKqp::TEvKqp::TEvQueryResponse& ev) { OnQueueAttributes(ev.Record); })
        .Counters(Counters_)
        .Params()
            .Uint64("QUEUE_ID_NUMBER", QueueVersion_)
            .Uint64("QUEUE_ID_NUMBER_HASH", GetKeysHash(QueueVersion_))
            .Utf8("NAME", QueueName_)
            .Utf8("USER_NAME", UserName_)
        .ParentBuilder().Start();
}

void TQueueLeader::OnQueueAttributes(const NKikimrKqp::TEvQueryResponse& ev) {
    AskQueueAttributesInProcess_ = false;
    bool queueExists = true;
    if (ev.GetYdbStatus() == Ydb::StatusIds::SUCCESS) {
        queueExists = YqlHasRows(ev, 0);
        if (queueExists) {
            auto attrs = YqlResultSet(ev, 0);
            Y_ABORT_UNLESS(attrs.TryNextRow());

            TString tags = "{}";
            if (YqlHasRows(ev, 1)) {
                auto queues = YqlResultSet(ev, 1);
                if (queues.TryNextRow()) {
                    tags = queues.ColumnParser("Tags").GetOptionalUtf8().value_or("{}");
                    if (queues.ColumnParser("TopicCreated").GetOptionalBool().value_or(false)) {
                        TopicCreated_ = true; // the topic could be created after the leader start
                    }
                }
            }
            NJson::TJsonMap tagsMap;
            NJson::ReadJsonTree(tags, &tagsMap);
            QueueTags_ = std::move(tagsMap);

            TSqsEvents::TQueueAttributes attributes;
            attributes.ContentBasedDeduplication = attrs.ColumnParser("ContentBasedDeduplication").GetOptionalBool().value_or(false);
            attributes.DelaySeconds = TDuration::MilliSeconds(attrs.ColumnParser("DelaySeconds").GetOptionalUint64().value_or(0));
            attributes.FifoQueue = attrs.ColumnParser("FifoQueue").GetOptionalBool().value_or(false);
            attributes.MaximumMessageSize = attrs.ColumnParser("MaximumMessageSize").GetOptionalUint64().value_or(0);
            attributes.MessageRetentionPeriod = TDuration::MilliSeconds(attrs.ColumnParser("MessageRetentionPeriod").GetOptionalUint64().value_or(0));
            attributes.ReceiveMessageWaitTime = TDuration::MilliSeconds(attrs.ColumnParser("ReceiveMessageWaitTime").GetOptionalUint64().value_or(0));
            attributes.VisibilityTimeout = TDuration::MilliSeconds(attrs.ColumnParser("VisibilityTimeout").GetOptionalUint64().value_or(0));

            if (auto ms = attrs.ColumnParser("ShowDetailedCountersDeadline").GetOptionalUint64()) {
                Counters_->ShowDetailedCounters(TInstant::MilliSeconds(*ms));
            }

            QueueAttributes_ = attributes;
            AttributesUpdateTime_ = TActivationContext::Now();
            for (auto& req : GetConfigurationRequests_) {
                AnswerGetConfiguration(req);
            }
            GetConfigurationRequests_.clear();
            return;
        }
    }

    for (auto& req : GetConfigurationRequests_) {
        AnswerFailed(req, !queueExists);
    }
    GetConfigurationRequests_.clear();
}

void TQueueLeader::InitQuoterResources() {
    const auto& cfg = Cfg().GetQuotingConfig();
    if (cfg.GetEnableQuoting()) {
        Y_ABORT_UNLESS(cfg.HasLocalRateLimiterConfig() != cfg.HasKesusQuoterConfig());
        if (cfg.HasLocalRateLimiterConfig()) {
            Y_ABORT_UNLESS(QuoterResources_);
            const auto& rates = cfg.GetLocalRateLimiterConfig().GetRates();
            SendMessageQuoterResource_ = TLocalRateLimiterResource(IsFifoQueue_ ? rates.GetFifoSendMessageRate() : rates.GetStdSendMessageRate());
            ReceiveMessageQuoterResource_ = TLocalRateLimiterResource(IsFifoQueue_ ? rates.GetFifoReceiveMessageRate() : rates.GetStdReceiveMessageRate());
            DeleteMessageQuoterResource_ = TLocalRateLimiterResource(IsFifoQueue_ ? rates.GetFifoDeleteMessageRate() : rates.GetStdDeleteMessageRate());
            ChangeMessageVisibilityQuoterResource_ = TLocalRateLimiterResource(IsFifoQueue_ ? rates.GetFifoChangeMessageVisibilityRate() : rates.GetStdChangeMessageVisibilityRate());
            {
                TSqsEvents::TQuoterResourcesForActions::TResourceDescription res{TEvQuota::TResourceLeaf::QuoterSystem, SendMessageQuoterResource_};
                QuoterResources_->ActionsResources.emplace(EAction::SendMessage, res);
                QuoterResources_->ActionsResources.emplace(EAction::SendMessageBatch, res);
            }
            {
                TSqsEvents::TQuoterResourcesForActions::TResourceDescription res{TEvQuota::TResourceLeaf::QuoterSystem, ReceiveMessageQuoterResource_};
                QuoterResources_->ActionsResources.emplace(EAction::ReceiveMessage, res);
            }
            {
                TSqsEvents::TQuoterResourcesForActions::TResourceDescription res{TEvQuota::TResourceLeaf::QuoterSystem, DeleteMessageQuoterResource_};
                QuoterResources_->ActionsResources.emplace(EAction::DeleteMessage, res);
                QuoterResources_->ActionsResources.emplace(EAction::DeleteMessageBatch, res);
            }
            {
                TSqsEvents::TQuoterResourcesForActions::TResourceDescription res{TEvQuota::TResourceLeaf::QuoterSystem, ChangeMessageVisibilityQuoterResource_};
                QuoterResources_->ActionsResources.emplace(EAction::ChangeMessageVisibility, res);
                QuoterResources_->ActionsResources.emplace(EAction::ChangeMessageVisibilityBatch, res);
            }
        }
    }
}

} // namespace NKikimr::NSQS

template<>
void Out<NKikimr::NSQS::TSqsEvents::TQueueAttributes>(IOutputStream& o,
        typename TTypeTraits<NKikimr::NSQS::TSqsEvents::TQueueAttributes>::TFuncParam x) {
    o << "{ ContentBasedDeduplication: " << x.ContentBasedDeduplication;
    o << " DelaySeconds: " << x.DelaySeconds;
    o << " FifoQueue: " << x.FifoQueue;
    o << " MaximumMessageSize: " << x.MaximumMessageSize;
    o << " MessageRetentionPeriod: " << x.MessageRetentionPeriod;
    o << " ReceiveMessageWaitTime: " << x.ReceiveMessageWaitTime;
    o << " VisibilityTimeout: " << x.VisibilityTimeout;
    o << " }";
}

template<>
void Out<NKikimr::NSQS::TQueuePath>(IOutputStream& o,
        typename TTypeTraits<NKikimr::NSQS::TQueuePath>::TFuncParam path) {
    o << path.GetQueuePath();
}
