#include "queue_leader.h"
#include "executor.h"
#include "log.h"
#include <ydb/public/lib/value/value.h>
#include <ydb/core/ymq/actor/serviceid.h>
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
        hFunc(TSqsEvents::TEvClearQueueAttributesCache, HandleClearQueueAttributesCache);
        hFunc(TSqsEvents::TEvExecuted, HandleExecuted);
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
        hFunc(TSqsEvents::TEvExecuted, HandleExecuted);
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
    if (ev->Get()->NeedQueueAttributes && TActivationContext::Now() <= AttributesUpdateTime_ + QueueAttributesCacheTime_ && QueueAttributes_) {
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
    auto& query = Shards_[ev->Get()->Shard].Queries[ev->Get()->QueryIdx];

    switch (query.State) {
    case EQueryState::Empty:
        query.State = EQueryState::Preparing;
        Prepare(ev);
        break;
    case EQueryState::Preparing:
        RLOG_SQS_REQ_DEBUG(ev->Get()->RequestId, "Waiting query(idx=" << ev->Get()->QueryIdx << ") compilation");
        query.Deferred.push_back(ev);
        break;
    case EQueryState::Cached:
        ExecuteRequest(ev, query.Compiled);
        break;
    }
}

void TQueueLeader::Prepare(TSqsEvents::TEvExecute::TPtr& ev) {
    const TSqsEvents::TEvExecute& req = *ev->Get();
    RLOG_SQS_REQ_DEBUG(req.RequestId, "Preparing query(idx=" << req.QueryIdx << ")");

    TExecutorBuilder(SelfId(), req.RequestId)
        .User(UserName_)
        .Queue(QueueName_)
        .Shard(req.Shard)
        .QueueVersion(QueueVersion_)
        .Fifo(IsFifoQueue_)
        .TablesFormat(TablesFormat_)
        .Mode(NKikimrTxUserProxy::TMiniKQLTransaction::COMPILE)
        .QueryId(req.QueryIdx)
        .RetryOnTimeout(req.RetryOnTimeout)
        .Counters(Counters_)
        .OnExecuted([this, ev](const TSqsEvents::TEvExecuted::TRecord& record) mutable { OnQueryPrepared(ev, record); })
        .StartExecutorActor();
}

void TQueueLeader::OnQueryPrepared(TSqsEvents::TEvExecute::TPtr& ev, const TSqsEvents::TEvExecuted::TRecord& record) {
    const TSqsEvents::TEvExecute& req = *ev->Get();
    auto status = TEvTxUserProxy::TEvProposeTransactionStatus::EStatus(record.GetStatus());
    auto& query = Shards_[req.Shard].Queries[req.QueryIdx];

    if (status == TEvTxUserProxy::TEvProposeTransactionStatus::EStatus::ExecComplete) {
        RLOG_SQS_REQ_DEBUG(req.RequestId, "Query(idx=" << req.QueryIdx << ") has been prepared");

        query.Compiled = record.GetMiniKQLCompileResults().GetCompiledProgram();
        query.State = EQueryState::Cached;

        std::vector<TSqsEvents::TEvExecute::TPtr> requests;
        requests.swap(query.Deferred);
        HandleExecuteWhileWorking(ev);
        for (auto& r : requests) {
            HandleExecuteWhileWorking(r);
        }

    } else {
        RLOG_SQS_REQ_WARN(req.RequestId, "Request preparation error: "
                           << "status=" << status << ", "
                           << "record=" << record);
        Send(req.Sender, MakeHolder<TSqsEvents::TEvExecuted>(record, req.Cb, req.Shard));

        for (const auto& def : query.Deferred) {
            RLOG_SQS_REQ_WARN(def->Get()->RequestId, "Request preparation error: "
                                                         << "status=" << status << ", "
                                                         << "record=" << record);
            Send(def->Get()->Sender, MakeHolder<TSqsEvents::TEvExecuted>(record, def->Get()->Cb, def->Get()->Shard));
        }
        query.Deferred.clear();

        if (!NTxProxy::TResultStatus::IsSoftErrorWithoutSideEffects(status)) {
            RemoveCachedRequest(req.Shard, req.QueryIdx);
        }
    }
}

void TQueueLeader::RemoveCachedRequest(size_t shard, size_t idx) {
    TQuery& query = Shards_[shard].Queries[idx];
    if (query.State == EQueryState::Cached) {
        LOG_SQS_INFO("Remove cached compiled query(idx=" << idx << ") for queue " << TLogQueueName(UserName_, QueueName_, shard));

        query.State = EQueryState::Empty;
        query.Compiled = TString();
    } else if (query.State == EQueryState::Preparing) {
        LOG_SQS_INFO("Clear compiling state for query(idx=" << idx << ") for queue " << TLogQueueName(UserName_, QueueName_, shard));
        Y_ABORT_UNLESS(query.Deferred.empty());

        query.State = EQueryState::Empty;
        query.Compiled = TString();
    }
}

void TQueueLeader::ExecuteRequest(TSqsEvents::TEvExecute::TPtr& ev, const TString& compiled) {
    const TSqsEvents::TEvExecute& req = *ev->Get();
    RLOG_SQS_REQ_DEBUG(req.RequestId, "Executing compiled query(idx=" << req.QueryIdx << ")");
    TExecutorBuilder builder(SelfId(), req.RequestId);
    builder
        .User(UserName_)
        .Queue(QueueName_)
        .Shard(req.Shard)
        .QueueVersion(QueueVersion_)
        .Fifo(IsFifoQueue_)
        .TablesFormat(TablesFormat_)
        .QueryId(req.QueryIdx)
        .Bin(compiled)
        .RetryOnTimeout(req.RetryOnTimeout)
        .Counters(Counters_)
        .OnExecuted([this, ev](const TSqsEvents::TEvExecuted::TRecord& record) mutable { OnQueryExecuted(ev, record); });

    builder.Request().Record.MutableTransaction()->MutableMiniKQLTransaction()->MutableParams()->MutableProto()->CopyFrom(req.Params);
    builder.StartExecutorActor();
}

void TQueueLeader::OnQueryExecuted(TSqsEvents::TEvExecute::TPtr& ev, const TSqsEvents::TEvExecuted::TRecord& record) {
    const TSqsEvents::TEvExecute& req = *ev->Get();
    bool retried = false;
    auto status = TEvTxUserProxy::TEvProposeTransactionStatus::EStatus(record.GetStatus());
    if (status != TEvTxUserProxy::TEvProposeTransactionStatus::EStatus::ExecComplete) {
        RLOG_SQS_REQ_WARN(req.RequestId, "Query(idx=" << req.QueryIdx << ") execution error. Queue: [" << UserName_ << "/" << QueueName_ << "]: " << record);

        if (!NTxProxy::TResultStatus::IsSoftErrorWithoutSideEffects(status)) {
            TQuery& query = Shards_[req.Shard].Queries[req.QueryIdx];
            if (query.State != EQueryState::Preparing) {
                RemoveCachedRequest(req.Shard, req.QueryIdx);
            }
            if (TSqsEvents::TEvExecuted::IsResolvingError(record)) {
                retried = true;
                RLOG_SQS_REQ_DEBUG(req.RequestId, "Trying to recompile and execute query second time");
                HandleExecuteWhileWorking(ev);
            }
        }
    }

    if (!retried) {
        RLOG_SQS_REQ_DEBUG(req.RequestId, "Sending executed reply");
        Send(req.Sender, MakeHolder<TSqsEvents::TEvExecuted>(record, req.Cb, req.Shard));
    }
}

void TQueueLeader::HandleExecuted(TSqsEvents::TEvExecuted::TPtr& ev) {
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

    if (req->Get()->NeedQueueAttributes) {
        Y_ABORT_UNLESS(QueueAttributes_);
        resp->QueueAttributes = QueueAttributes_;
    }

    if (req->Get()->NeedQueueTags) {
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
        .OnExecuted([this](const TSqsEvents::TEvExecuted::TRecord& ev) { OnQueueConfiguration(ev); })
        .Counters(Counters_)
        .Params()
            .Utf8("NAME", QueueName_)
            .Utf8("USER_NAME", UserName_)
        .ParentBuilder().StartExecutorActor();
}

void TQueueLeader::OnQueueConfiguration(const TSqsEvents::TEvExecuted::TRecord& ev) {
    if (ev.GetStatus() == TEvTxUserProxy::TEvProposeTransactionStatus::EStatus::ExecComplete) {
        using NKikimr::NClient::TValue;
        const TValue val(TValue::Create(ev.GetExecutionEngineEvaluatedResponse()));

        if (bool(val["exists"])) {
            const auto data(val["queue"]);
            ShardsCount_ = data["Shards"];
            if (data["Version"].HaveValue()) {
                QueueVersion_ = ui64(data["Version"]);
            }
            if (data["TablesFormat"].HaveValue()) {
                TablesFormat_ = ui32(data["TablesFormat"]);
            }
            IsFifoQueue_ = bool(data["FifoQueue"]);
            TopicCreated_ = data["TopicCreated"].HaveValue() ? bool(data["TopicCreated"]) : false;
            Shards_.resize(ShardsCount_);

            std::vector<TSqsEvents::TEvGetConfiguration::TPtr> needAttributesRequests;
            for (auto& req : GetConfigurationRequests_) {
                if (req->Get()->NeedQueueAttributes) {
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
        .OnExecuted([this](const TSqsEvents::TEvExecuted::TRecord& ev) { OnQueueAttributes(ev); })
        .Counters(Counters_)
        .Params()
            .Uint64("QUEUE_ID_NUMBER", QueueVersion_)
            .Uint64("QUEUE_ID_NUMBER_HASH", GetKeysHash(QueueVersion_))
            .Utf8("NAME", QueueName_)
            .Utf8("USER_NAME", UserName_)
        .ParentBuilder().Start();
}

void TQueueLeader::OnQueueAttributes(const TSqsEvents::TEvExecuted::TRecord& ev) {
    AskQueueAttributesInProcess_ = false;
    const ui32 status = ev.GetStatus();
    bool queueExists = true;
    if (status == TEvTxUserProxy::TEvProposeTransactionStatus::EStatus::ExecComplete) {
        using NKikimr::NClient::TValue;
        const TValue val(TValue::Create(ev.GetExecutionEngineEvaluatedResponse()));

        queueExists = val["queueExists"];
        if (queueExists) {
            NJson::TJsonMap tagsMap;
            NJson::ReadJsonTree(TString(val["tags"]), &tagsMap);
            QueueTags_ = std::move(tagsMap);

            const TValue& attrs(val["attrs"]);

            TSqsEvents::TQueueAttributes attributes;
            attributes.ContentBasedDeduplication = attrs["ContentBasedDeduplication"];
            attributes.DelaySeconds = TDuration::MilliSeconds(attrs["DelaySeconds"]);
            attributes.FifoQueue = attrs["FifoQueue"];
            attributes.MaximumMessageSize = attrs["MaximumMessageSize"];
            attributes.MessageRetentionPeriod = TDuration::MilliSeconds(attrs["MessageRetentionPeriod"]);
            attributes.ReceiveMessageWaitTime = TDuration::MilliSeconds(attrs["ReceiveMessageWaitTime"]);
            attributes.VisibilityTimeout = TDuration::MilliSeconds(attrs["VisibilityTimeout"]);

            const TValue showDetailedCountersDeadline = attrs["ShowDetailedCountersDeadline"];
            if (showDetailedCountersDeadline.HaveValue()) {
                const ui64 ms = showDetailedCountersDeadline;
                Counters_->ShowDetailedCounters(TInstant::MilliSeconds(ms));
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
