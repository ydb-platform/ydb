#include "executor.h"
#include "log.h"
#include "yql_result.h"
#include <ydb/core/ymq/actor/cfg/cfg.h>

#include <ydb/core/base/appdata_fwd.h>
#include <ydb/core/kqp/common/simple/services.h>
#include <ydb/core/protos/tx_proxy.pb.h>
#include <ydb/core/protos/schemeshard/operations.pb.h>
#include <ydb/core/ymq/queues/common/db_queries_maker.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/proto/accessor.h>

#include <util/generic/ptr.h>
#include <util/generic/utility.h>
#include <util/random/random.h>

namespace NKikimr::NSQS {

constexpr ui64 EXECUTE_RETRY_WAKEUP_TAG = 1;

static TString YqlDatabase() {
    return AppData()->SqsConfig.GetRoot() == "/Root/SQS" ? "/Root" : AppData()->SqsConfig.GetRoot();
}

TExecutorBuilder::TExecutorBuilder(TActorId parent, const TString& requestId)
    : Parent_(parent)
    , RequestId_(requestId)
{
}

TString TExecutorBuilder::ResolveQueryText() const {
    if (!QueryText_.empty()) {
        return QueryText_;
    }
    if (!HasQueryId()) {
        return {};
    }
    TDbQueriesMaker queryMaker(
        Cfg().GetRoot(),
        UserName_,
        QueueName_,
        QueueVersion_,
        IsFifoQueue_,
        TablesFormat_
    );
    return queryMaker(QueryId_);
}

NYdb::TParams TExecutorBuilder::BuildParams() {
    if (Parameters_) {
        return Parameters_->Build();
    }
    return NYdb::TParamsBuilder().Build();
}

void TExecutorBuilder::Start() {
    if (!CreateExecutorActor_ && HasQueryId() && QueueName_) {
        SendToQueueLeader();
    } else {
        StartExecutorActor();
    }
}

void TExecutorBuilder::StartExecutorActor() {
    TQueuePath path(Cfg().GetRoot(), UserName_, QueueName_, QueueVersion_);
    const TString query = ResolveQueryText();
    if (HasQueryId()) {
        RLOG_SQS_DEBUG("Starting YQL executor actor for query(idx=" << QueryId_ << ")");
    } else {
        RLOG_SQS_DEBUG("Starting YQL executor actor for text query");
    }

    THolder<TYqlExecutionActor> actor =
        MakeHolder<TYqlExecutionActor>(
            Parent_,
            RequestId_,
            query,
            BuildParams(),
            RetryOnTimeout_,
            path,
            TransactionCounters_,
            Callback_,
            HasQueryId() ? TMaybe<EQueryId>(QueryId_) : Nothing());

    TActivationContext::Register(actor.Release());
}

void TExecutorBuilder::SendToQueueLeader() {
    Y_ABORT_UNLESS(QueueLeaderActor_);

    auto ev = NActors::MakeEventUnique<TSqsEvents::TEvExecute>(
        Parent_, RequestId_, TQueuePath(Cfg().GetRoot(), UserName_, QueueName_, QueueVersion_), QueryId_, 0);
    ev->RetryOnTimeout = RetryOnTimeout_;
    ev->Cb = std::move(Callback_);
    ev->Params = BuildParams();

    RLOG_SQS_DEBUG("Sending execute request for query(idx=" << QueryId_ << ") to queue leader");

    TActivationContext::Send(IEventHandle::Create(QueueLeaderActor_, Parent_, ev.release()));
}

TYqlExecutionActor::TYqlExecutionActor(
        const TActorId sender,
        TString requestId,
        TString query,
        NYdb::TParams params,
        bool retryOnTimeout,
        const TQueuePath& path,
        const TIntrusivePtr<TTransactionCounters>& counters,
        TSqsEvents::TYqlExecutedCallback cb,
        TMaybe<EQueryId> queryId)
    : Sender_(sender)
    , RequestId_(std::move(requestId))
    , Cb_(std::move(cb))
    , Query_(std::move(query))
    , Params_(std::move(params))
    , QueryId_(queryId)
    , Counters_(counters)
    , QueuePath_(path)
    , RetryOnTimeout_(retryOnTimeout)
{}

void TYqlExecutionActor::Bootstrap() {
    StartTs_ = TActivationContext::Now();
    Execute();
    Become(&TYqlExecutionActor::AwaitState);
}

void TYqlExecutionActor::Execute() {
    auto ev = MakeHolder<NKqp::TEvKqp::TEvQueryRequest>();
    auto* request = ev->Record.MutableRequest();

    request->SetIsInternalCall(true);
    request->SetAction(NKikimrKqp::QUERY_ACTION_EXECUTE);
    request->SetType(NKikimrKqp::QUERY_TYPE_SQL_DML);
    request->SetKeepSession(false);
    request->SetQuery(Query_);
    request->SetUsePublicResponseDataFormat(true);
    request->SetDatabase(YqlDatabase());
    request->SetTimeoutMs(3 * Cfg().GetTransactionTimeoutMs());
    request->MutableQueryCachePolicy()->set_keep_in_cache(true);

    request->MutableTxControl()->mutable_begin_tx()->mutable_serializable_read_write();
    request->MutableTxControl()->set_commit_tx(true);

    if (!Params_.Empty()) {
        *request->MutableYdbParameters() = NYdb::TProtoAccessor::GetProtoMap(Params_);
    }

    RLOG_SQS_TRACE(GetRequestType() << " Queue " << TLogQueueName(QueuePath_) << " Execute YQL: " << Query_);
    StartExecutionTs_ = TActivationContext::Now();
    Send(NKqp::MakeKqpProxyID(SelfId().NodeId()), ev.Release());
    ++AttemptNumber_;
    INC_COUNTER(Counters_, TransactionsInfly);
}

bool TYqlExecutionActor::ShouldRetry(Ydb::StatusIds::StatusCode status) const {
    switch (status) {
        case Ydb::StatusIds::UNAVAILABLE:
        case Ydb::StatusIds::OVERLOADED:
        case Ydb::StatusIds::ABORTED:
        case Ydb::StatusIds::SESSION_BUSY:
            return true;
        case Ydb::StatusIds::TIMEOUT:
        case Ydb::StatusIds::UNDETERMINED:
            return RetryOnTimeout_;
        default:
            return false;
    }
}

void TYqlExecutionActor::HandleResponse(NKqp::TEvKqp::TEvQueryResponse::TPtr& ev) {
    const TDuration executionDuration = TActivationContext::Now() - StartExecutionTs_;
    const auto status = ev->Get()->Record.GetYdbStatus();
    RLOG_SQS_DEBUG(GetRequestType() << " Queue " << TLogQueueName(QueuePath_) << " Attempt " << AttemptNumber_ << " execution duration: " << executionDuration.MilliSeconds() << "ms");
    if (Counters_) {
        DEC_COUNTER(Counters_, TransactionsInfly);
        INC_COUNTER(Counters_, TransactionsCount);
        if (QueryId_.Defined()) {
            Counters_->QueryTypeCounters[*QueryId_].TransactionsCount->Inc();
        }
    }

    const bool ok = status == Ydb::StatusIds::SUCCESS;
    const bool retryableError = !ok && ShouldRetry(status);
    if (retryableError) {
        RLOG_SQS_WARN(GetRequestType() << " Queue " << TLogQueueName(QueuePath_) << " Retryable error in YQL execution result: " << YqlIssuesToString(*ev->Get()));
    } else if (!ok) {
        RLOG_SQS_ERROR(GetRequestType() << " Queue " << TLogQueueName(QueuePath_) << " Error in YQL execution result: " << YqlIssuesToString(*ev->Get()));
    } else {
        PrevAttemptWaitTime_ = TDuration::Zero();
        if (QueryId_ && Counters_) {
            Counters_->QueryTypeCounters[*QueryId_].TransactionDuration->Collect(executionDuration.MilliSeconds());
        }
        RLOG_SQS_TRACE(GetRequestType() << " Queue " << TLogQueueName(QueuePath_) << " Sending YQL execution result");
    }

    const bool timeout = retryableError && RetryTimeoutExpired();
    if (retryableError && timeout) {
        INC_COUNTER(Counters_, TransactionRetryTimeouts);
        RLOG_SQS_ERROR(GetRequestType() << " Queue " << TLogQueueName(QueuePath_) << " Can't retry. Timeout.");
    }
    if (retryableError && !timeout) {
        ScheduleRetry();
        return;
    }

    if (!ok && Counters_) {
        INC_COUNTER(Counters_, TransactionsFailed);
        if (QueryId_.Defined()) {
            Counters_->QueryTypeCounters[*QueryId_].TransactionsFailed->Inc();
        }
    }
    Reply(ev);
}

void TYqlExecutionActor::Reply(NKqp::TEvKqp::TEvQueryResponse::TPtr& ev) {
    Send(Sender_, MakeHolder<TSqsEvents::TEvYqlExecuted>(ev->Get()->Record, Cb_));
    LogRequestDuration();
    PassAway();
}

void TYqlExecutionActor::HandleWakeup(TEvWakeup::TPtr& ev) {
    Y_ABORT_UNLESS(ev->Get()->Tag == EXECUTE_RETRY_WAKEUP_TAG);
    Execute();
}

TDuration TYqlExecutionActor::NextAttemptWaitDuration() const {
    const auto& cfg = Cfg();
    const TDuration attemptWaitTime = ClampVal(PrevAttemptWaitTime_ * 2,
                                               TDuration::MilliSeconds(cfg.GetTransactionRetryWaitDurationMs()),
                                               TDuration::MilliSeconds(cfg.GetTransactionMaxRetryWaitDurationMs()));
    return attemptWaitTime;
}

bool TYqlExecutionActor::RetryTimeoutExpired() {
    const auto& cfg = Cfg();
    return TActivationContext::Now() + NextAttemptWaitDuration() >= StartTs_ + TDuration::MilliSeconds(cfg.GetTransactionTimeoutMs());
}

void TYqlExecutionActor::ScheduleRetry() {
    INC_COUNTER(Counters_, TransactionRetries);
    const auto& cfg = Cfg();
    const TDuration randomComponent = TDuration::MilliSeconds(RandomNumber<ui64>(cfg.GetTransactionRetryWaitDurationMs() / 2));
    const TDuration attemptWaitTime = NextAttemptWaitDuration();
    PrevAttemptWaitTime_ = attemptWaitTime;
    const TDuration waitTime = attemptWaitTime + randomComponent;
    RLOG_SQS_WARN(GetRequestType() << " Queue " << TLogQueueName(QueuePath_) << " Retry YQL transaction in " << waitTime.MilliSeconds() << "ms");
    this->Schedule(waitTime, NActors::NewEvent<TEvWakeup>(EXECUTE_RETRY_WAKEUP_TAG));
}

void TYqlExecutionActor::LogRequestDuration() {
    const TInstant endTime = TActivationContext::Now();
    const TDuration duration = endTime - StartTs_;
    RLOG_SQS_DEBUG(GetRequestType() << " Queue " << TLogQueueName(QueuePath_) << " execution duration: " << duration.MilliSeconds() << "ms");
}

TString TYqlExecutionActor::GetRequestType() const {
    TStringBuilder ret;
    if (QueryId_.Defined()) {
        ret << "Query(idx=" << *QueryId_ << ")";
    } else {
        ret << "YQL query";
    }
    return std::move(ret);
}

void TYqlExecutionActor::PassAway() {
    TActorBootstrapped<TYqlExecutionActor>::PassAway();
}

TSchemeExecutionActor::TSchemeExecutionActor(
        const TActorId sender,
        TString requestId,
        THolder<TRequest> req,
        bool retryOnTimeout,
        const TQueuePath& path,
        const TIntrusivePtr<TTransactionCounters>& counters,
        TSqsEvents::TExecutedCallback cb)
    : Sender_(sender)
    , RequestId_(std::move(requestId))
    , Cb_(cb)
    , Request_(std::move(req))
    , Counters_(counters)
    , QueuePath_(path)
    , RetryOnTimeout_(retryOnTimeout)
{}

void TSchemeExecutionActor::Bootstrap() {
    StartTs_ = TActivationContext::Now();

    auto& transaction = *Request_->Record.MutableTransaction();
    if (RequestId_) {
        transaction.SetUserRequestId(RequestId_);
    }

    ProceedWithExecution();
    Become(&TSchemeExecutionActor::AwaitState);
}

void TSchemeExecutionActor::ProceedWithExecution() {
    THolder<TRequest> ev = MakeHolder<TRequest>();
    ev->Record.CopyFrom(Request_->Record);

    RLOG_SQS_TRACE(GetRequestType() << " Queue " << TLogQueueName(QueuePath_) << " Execute scheme transaction: " << ev->Record);
    StartExecutionTs_ = TActivationContext::Now();
    Send(MakeTxProxyID(), std::move(ev));
    ++AttemptNumber_;

    INC_COUNTER(Counters_, TransactionsInfly);
}

template<typename TKikimrResultRecord>
bool TSchemeExecutionActor::ShouldRetryOnFail(const TKikimrResultRecord& record) const {
    const auto status = NKikimr::NTxProxy::TResultStatus::EStatus(record.GetStatus());
    return NTxProxy::TResultStatus::IsSoftErrorWithoutSideEffects(status) ||
           RetryOnTimeout_ && record.GetStatusCode() == NKikimrIssues::TStatusIds::TIMEOUT ||
           (record.HasSchemeShardStatus() && record.GetSchemeShardStatus() == NKikimrScheme::EStatus::StatusMultipleModifications);
}

void TSchemeExecutionActor::HandleResponse(TResponse::TPtr& ev) {
    const TDuration executionDuration = TActivationContext::Now() - StartExecutionTs_;
    auto& response = *ev->Get();
    auto& record = response.Record;
    const auto status = NKikimr::NTxProxy::TResultStatus::EStatus(record.GetStatus());
    RLOG_SQS_TRACE(GetRequestType() << " Queue " << TLogQueueName(QueuePath_) << " HandleResponse " << record);
    RLOG_SQS_DEBUG(GetRequestType() << " Queue " << TLogQueueName(QueuePath_) << " Attempt " << AttemptNumber_ << " execution duration: " << executionDuration.MilliSeconds() << "ms");
    if (Counters_) {
        DEC_COUNTER(Counters_, TransactionsInfly);
        INC_COUNTER(Counters_, TransactionsCount);
    }

    bool retryableError = false;
    bool failed = false;
    if (status != TEvTxUserProxy::TEvProposeTransactionStatus::EStatus::ExecComplete
        && status != TEvTxUserProxy::TEvProposeTransactionStatus::EStatus::ExecInProgress
        && status != TEvTxUserProxy::TEvProposeTransactionStatus::EStatus::ExecAlready) {
        failed = true;
        retryableError = ShouldRetryOnFail(record);
        if (retryableError) {
            RLOG_SQS_WARN(GetRequestType() << " Queue " << TLogQueueName(QueuePath_) << " Retryable error in scheme execution result: " << response.Record);
        } else {
            RLOG_SQS_ERROR(GetRequestType() << " Queue " << TLogQueueName(QueuePath_) << " Error in scheme execution result: " << response.Record);
        }
    } else {
        PrevAttemptWaitTime_ = TDuration::Zero();
        if (status != TEvTxUserProxy::TEvProposeTransactionStatus::EStatus::ExecInProgress) {
            RLOG_SQS_TRACE(GetRequestType() << " Queue " << TLogQueueName(QueuePath_) << " Sending scheme execution result: " << response.Record);
        }
    }

    const bool timeout = failed && RetryTimeoutExpired();
    if (retryableError && timeout) {
        INC_COUNTER(Counters_, TransactionRetryTimeouts);
        RLOG_SQS_ERROR(GetRequestType() << " Queue " << TLogQueueName(QueuePath_) << " Can't retry. Timeout.");
    }
    if (retryableError && !timeout) {
        ScheduleRetry();
    } else {
        if (failed && Counters_) {
            INC_COUNTER(Counters_, TransactionsFailed);
        }
        if (status == TEvTxUserProxy::TEvProposeTransactionStatus::EStatus::ExecInProgress) {
            ResponseEvent_ = std::move(ev);
            WaitForCompletion();
        } else {
            Send(Sender_, MakeHolder<TSqsEvents::TEvExecuted>(response.Record, Cb_, ui64(0)));
            LogRequestDuration();
            PassAway();
        }
    }
}

void TSchemeExecutionActor::HandleWakeup(TEvWakeup::TPtr& ev) {
    Y_ABORT_UNLESS(ev->Get()->Tag == EXECUTE_RETRY_WAKEUP_TAG);
    ProceedWithExecution();
}

TDuration TSchemeExecutionActor::NextAttemptWaitDuration() const {
    const auto& cfg = Cfg();
    const TDuration attemptWaitTime = ClampVal(PrevAttemptWaitTime_ * 2,
                                               TDuration::MilliSeconds(cfg.GetTransactionRetryWaitDurationMs()),
                                               TDuration::MilliSeconds(cfg.GetTransactionMaxRetryWaitDurationMs()));
    return attemptWaitTime;
}

bool TSchemeExecutionActor::RetryTimeoutExpired() {
    const auto& cfg = Cfg();
    return TActivationContext::Now() + NextAttemptWaitDuration() >= StartTs_ + TDuration::MilliSeconds(cfg.GetTransactionTimeoutMs());
}

void TSchemeExecutionActor::ScheduleRetry() {
    INC_COUNTER(Counters_, TransactionRetries);
    const auto& cfg = Cfg();
    const TDuration randomComponent = TDuration::MilliSeconds(RandomNumber<ui64>(cfg.GetTransactionRetryWaitDurationMs() / 2));
    const TDuration attemptWaitTime = NextAttemptWaitDuration();
    PrevAttemptWaitTime_ = attemptWaitTime;
    const TDuration waitTime = attemptWaitTime + randomComponent;
    RLOG_SQS_WARN(GetRequestType() << " Queue " << TLogQueueName(QueuePath_) << " Retry scheme transaction in " << waitTime.MilliSeconds() << "ms");
    this->Schedule(waitTime, NActors::NewEvent<TEvWakeup>(EXECUTE_RETRY_WAKEUP_TAG));
}

void TSchemeExecutionActor::LogRequestDuration() {
    const TInstant endTime = TActivationContext::Now();
    const TDuration duration = endTime - StartTs_;
    RLOG_SQS_DEBUG(GetRequestType() << " Queue " << TLogQueueName(QueuePath_) << " scheme execution duration: " << duration.MilliSeconds() << "ms");
}

TString TSchemeExecutionActor::GetRequestType() const {
    TStringBuilder ret;
    const auto& trans = Request_->Record.GetTransaction();
    if (trans.HasModifyScheme() && trans.GetModifyScheme().HasOperationType()) {
        ret << "ModifyScheme(op=" << EOperationType_Name(trans.GetModifyScheme().GetOperationType()) << ")";
    } else {
        ret << "Scheme transaction";
    }
    return std::move(ret);
}

void TSchemeExecutionActor::PassAway() {
    if (TabletPipeClient_) {
        NTabletPipe::CloseClient(SelfId(), TabletPipeClient_);
        TabletPipeClient_ = TActorId();
    }
    TActorBootstrapped<TSchemeExecutionActor>::PassAway();
}

void TSchemeExecutionActor::WaitForCompletion(bool retry) {
    const ui64 schemeShardId = ResponseEvent_->Get()->Record.GetSchemeShardTabletId();
    NTabletPipe::TClientConfig clientConfig;
    clientConfig.RetryPolicy = {.RetryLimitCount = 5, .MinRetryTime = TDuration::MilliSeconds(100), .DoFirstRetryInstantly = !retry};
    TabletPipeClient_ = RegisterWithSameMailbox(NTabletPipe::CreateClient(SelfId(), schemeShardId, clientConfig));

    TAutoPtr<NSchemeShard::TEvSchemeShard::TEvNotifyTxCompletion> request(new NSchemeShard::TEvSchemeShard::TEvNotifyTxCompletion());
    request->Record.SetTxId(ResponseEvent_->Get()->Record.GetTxId());
    NTabletPipe::SendData(SelfId(), TabletPipeClient_, request.Release());

    RLOG_SQS_DEBUG(GetRequestType() << " Queue " << TLogQueueName(QueuePath_) << " Waiting for transaction to complete. TxId: " << ResponseEvent_->Get()->Record.GetTxId() << ". Scheme shard id: " << schemeShardId);
}

void TSchemeExecutionActor::HandleResult(NSchemeShard::TEvSchemeShard::TEvNotifyTxCompletionResult::TPtr& ev) {
    Y_ABORT_UNLESS(ev->Get()->Record.GetTxId() == ResponseEvent_->Get()->Record.GetTxId());
    ResponseEvent_->Get()->Record.SetStatus(TEvTxUserProxy::TEvProposeTransactionStatus::EStatus::ExecComplete);
    RLOG_SQS_TRACE(GetRequestType() << " Queue " << TLogQueueName(QueuePath_) << " Sending scheme execution result: " << ResponseEvent_->Get()->Record);

    Send(Sender_, MakeHolder<TSqsEvents::TEvExecuted>(ResponseEvent_->Get()->Record, Cb_, ui64(0)));
    LogRequestDuration();
    PassAway();
}

void TSchemeExecutionActor::HandlePipeClientConnected(TEvTabletPipe::TEvClientConnected::TPtr& ev) {
    if (ev->Get()->Status != NKikimrProto::OK) {
        RLOG_SQS_WARN(GetRequestType() << " Queue " << TLogQueueName(QueuePath_) << " Failed to connect to pipe: " << ev->Get()->Status << ". Reconnecting");
        WaitForCompletion(true);
    }
}

void TSchemeExecutionActor::HandlePipeClientDisconnected(TEvTabletPipe::TEvClientDestroyed::TPtr&) {
    RLOG_SQS_WARN(GetRequestType() << " Queue " << TLogQueueName(QueuePath_) << " Pipe disconnected. Reconnecting");
    WaitForCompletion(true);
}

} // namespace NKikimr::NSQS
