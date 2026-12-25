#pragma once
#include <ydb/core/ymq/actor/cfg/defs.h>
#include "events.h"

#include <ydb/core/base/tablet_pipe.h>
#include <ydb/core/kqp/common/events/events.h>
#include <ydb/core/tx/schemeshard/schemeshard.h>
#include <ydb/core/ymq/actor/params.h>
#include <ydb/core/ymq/base/counters.h>
#include <ydb/core/ymq/base/query_id.h>

#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/core/actor.h>
#include <ydb/library/actors/core/hfunc.h>
#include <library/cpp/monlib/dynamic_counters/counters.h>

#include <util/generic/maybe.h>

namespace NKikimr::NSQS {

// Builds a YQL query request and executes it.
// Can either send TEvExecute to queue leader or create an execution actor.
class TExecutorBuilder {
public:
    explicit TExecutorBuilder(TActorId parent, const TString& requestId);

    TExecutorBuilder& User(const TString& user) {
        UserName_ = user;
        return *this;
    }
    TExecutorBuilder& Queue(const TString& queue) {
        QueueName_ = queue;
        return *this;
    }
    TExecutorBuilder& QueueVersion(ui64 version) {
        QueueVersion_ = version;
        return *this;
    }
    TExecutorBuilder& QueueLeader(const TActorId& queueLeaderActor) {
        QueueLeaderActor_ = queueLeaderActor;
        return *this;
    }
    TExecutorBuilder& TablesFormat(ui32 tablesFormat) {
        TablesFormat_ = tablesFormat;
        return *this;
    }
    TExecutorBuilder& Text(const TString& text) {
        QueryText_ = text;
        return *this;
    }
    TExecutorBuilder& QueryId(EQueryId id) {
        QueryId_ = id;
        return *this;
    }
    TExecutorBuilder& Fifo(bool isFifo) {
        IsFifoQueue_ = isFifo;
        return *this;
    }
    TExecutorBuilder& RetryOnTimeout(bool retry = true) {
        RetryOnTimeout_ = retry;
        return *this;
    }
    TExecutorBuilder& OnExecuted(TSqsEvents::TYqlExecutedCallback cb) {
        Callback_ = std::move(cb);
        return *this;
    }
    TExecutorBuilder& Counters(TIntrusivePtr<TTransactionCounters> counters) {
        if (counters) {
            TransactionCounters_ = std::move(counters);
        }
        return *this;
    }
    TExecutorBuilder& Counters(const TIntrusivePtr<TQueueCounters>& queueCounters) {
        if (queueCounters) {
            TransactionCounters_ = queueCounters->GetTransactionCounters();
        }
        return *this;
    }
    TExecutorBuilder& Counters(const TIntrusivePtr<TUserCounters>& userCounters) {
        if (userCounters) {
            TransactionCounters_ = userCounters->GetTransactionCounters();
        }
        return *this;
    }
    TExecutorBuilder& CreateExecutorActor(bool create) {
        CreateExecutorActor_ = create;
        return *this;
    }

    TParameters& Params() {
        if (!Parameters_) {
            Parameters_.ConstructInPlace(this);
        }
        return *Parameters_;
    }

    // Start transaction
    // Invalidates all internal data
    void Start(); // choose execution way automatically
    void StartExecutorActor(); // explicitly choose a way to start actor

private:
    void SendToQueueLeader();
    TString ResolveQueryText() const;
    NYdb::TParams BuildParams();

    bool HasQueryId() const {
        return QueryId_ != EQueryId::QUERY_VECTOR_SIZE;
    }

private:
    const TActorId Parent_;
    TString RequestId_;
    TString QueryText_;
    TMaybe<TParameters> Parameters_;
    bool RetryOnTimeout_ = false;
    bool IsFifoQueue_ = false;
    TString UserName_;
    TString QueueName_;
    ui64 QueueVersion_ = 0;
    TActorId QueueLeaderActor_;
    ui32 TablesFormat_ = 0;
    TSqsEvents::TYqlExecutedCallback Callback_;
    EQueryId QueryId_ = EQueryId::QUERY_VECTOR_SIZE;
    TIntrusivePtr<TTransactionCounters> TransactionCounters_;
    bool CreateExecutorActor_ = false;
};

class TYqlExecutionActor
    : public TActorBootstrapped<TYqlExecutionActor>
{
public:
    TYqlExecutionActor(
        const TActorId sender,
        TString requestId,
        TString query,
        NYdb::TParams params,
        bool retryOnTimeout,
        const TQueuePath& path,
        const TIntrusivePtr<TTransactionCounters>& counters,
        TSqsEvents::TYqlExecutedCallback cb = TSqsEvents::TYqlExecutedCallback(),
        TMaybe<EQueryId> queryId = Nothing());

    void Bootstrap();

    static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
        return NKikimrServices::TActivity::SQS_EXECUTOR_ACTOR;
    }

private:
    STATEFN(AwaitState) {
        switch (ev->GetTypeRewrite()) {
            hFunc(NKqp::TEvKqp::TEvQueryResponse, HandleResponse);
            hFunc(TEvWakeup, HandleWakeup);
        }
    }

    void PassAway();
    void Execute();
    void HandleResponse(NKqp::TEvKqp::TEvQueryResponse::TPtr& ev);
    void HandleWakeup(TEvWakeup::TPtr& ev);
    bool ShouldRetry(Ydb::StatusIds::StatusCode status) const;
    TDuration NextAttemptWaitDuration() const;
    void ScheduleRetry();
    bool RetryTimeoutExpired();
    void Reply(NKqp::TEvKqp::TEvQueryResponse::TPtr& ev);
    void LogRequestDuration();
    TString GetRequestType() const;

private:
    const TActorId Sender_;
    const TString RequestId_;
    const TSqsEvents::TYqlExecutedCallback Cb_;
    TString Query_;
    NYdb::TParams Params_;
    TMaybe<EQueryId> QueryId_;
    TInstant StartTs_;
    TInstant StartExecutionTs_ = TInstant::Zero();
    size_t AttemptNumber_ = 0;
    TDuration PrevAttemptWaitTime_ = TDuration::Zero();
    TIntrusivePtr<TTransactionCounters> Counters_;
    TQueuePath QueuePath_;
    bool RetryOnTimeout_;
};

class TSchemeExecutionActor
    : public TActorBootstrapped<TSchemeExecutionActor>
{
    using TRequest  = TEvTxUserProxy::TEvProposeTransaction;
    using TResponse = TEvTxUserProxy::TEvProposeTransactionStatus;

public:
    TSchemeExecutionActor(
        const TActorId sender,
        TString requestId,
        THolder<TRequest> req,
        bool retryOnTimeout,
        const TQueuePath& path,
        const TIntrusivePtr<TTransactionCounters>& counters,
        TSqsEvents::TExecutedCallback cb = TSqsEvents::TExecutedCallback());

    void Bootstrap();

    static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
        return NKikimrServices::TActivity::SQS_EXECUTOR_ACTOR;
    }

private:
    STATEFN(AwaitState) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvTxUserProxy::TEvProposeTransactionStatus, HandleResponse);
            hFunc(NSchemeShard::TEvSchemeShard::TEvNotifyTxCompletionResult, HandleResult);
            hFunc(TEvTabletPipe::TEvClientDestroyed, HandlePipeClientDisconnected);
            hFunc(TEvTabletPipe::TEvClientConnected, HandlePipeClientConnected);
            hFunc(TEvWakeup, HandleWakeup);
        }
    }

    void PassAway();

    template<typename TKikimrResultRecord>
    bool ShouldRetryOnFail(const TKikimrResultRecord& record) const;

    void HandleResponse(TResponse::TPtr& ev);
    void HandleWakeup(TEvWakeup::TPtr& ev);
    void HandleResult(NSchemeShard::TEvSchemeShard::TEvNotifyTxCompletionResult::TPtr& ev);
    void HandlePipeClientConnected(TEvTabletPipe::TEvClientConnected::TPtr& ev);
    void HandlePipeClientDisconnected(TEvTabletPipe::TEvClientDestroyed::TPtr& ev);

    TDuration NextAttemptWaitDuration() const;
    void ScheduleRetry();
    bool RetryTimeoutExpired();
    void WaitForCompletion(bool retry = false);
    void ProceedWithExecution();
    void LogRequestDuration();
    TString GetRequestType() const;

private:
    const TActorId Sender_;
    const TString RequestId_;
    const TSqsEvents::TExecutedCallback Cb_;
    THolder<TRequest> Request_;
    TInstant StartTs_;
    TInstant StartExecutionTs_ = TInstant::Zero();
    size_t AttemptNumber_ = 0;
    TDuration PrevAttemptWaitTime_ = TDuration::Zero();
    TIntrusivePtr<TTransactionCounters> Counters_;
    TQueuePath QueuePath_;
    bool RetryOnTimeout_;

    TResponse::TPtr ResponseEvent_;
    TActorId TabletPipeClient_;
};

} // namespace NKikimr::NSQS
