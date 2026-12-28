#include "datashard_impl.h"
#include "datashard_direct_transaction.h"
#include "datashard_txs.h"

#include <ydb/core/base/statestorage.h>
#include <ydb/core/tx/data_events/common/error_codes.h>
#include <yql/essentials/public/issue/yql_issue_message.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::TX_DATASHARD

namespace NKikimr {
namespace NDataShard {

using namespace NTabletFlatExecutor;

template <typename TEvRequest>
class TTxDirectBase : public TTransactionBase<TDataShard> {
    TEvRequest Ev;
    const std::optional<TIndexBuildUploadTarget> IndexBuildUploadTarget;

    TOperation::TPtr Op;
    TVector<EExecutionUnitKind> CompleteList;
    bool WaitComplete = false;
    bool KeyedOperation = false;

public:
    TTxDirectBase(TDataShard* ds, TEvRequest ev, std::optional<TIndexBuildUploadTarget> indexBuildUploadTarget = {})
        : TBase(ds, std::move(ev->TraceId))
        , Ev(ev)
        , IndexBuildUploadTarget(indexBuildUploadTarget)
    {
    }

    bool IsKeyedOperation() const override { return KeyedOperation; }

    bool Execute(TTransactionContext& txc, const TActorContext& ctx) override {
        YDB_LOG_INFO_CTX(ctx, "TTxDirectBase Execute",
            {"txType", GetTxType()},
            {"tabletId", Self->TabletID()});

        if (Self->IsFollower()) {
            return true; // TODO: report error
        }

        if (Ev) {
            const ui64 tieBreaker = Self->NextTieBreakerIndex++;
            if constexpr (std::is_same_v<TEvRequest, TEvDataShard::TEvUploadRowsRequest::TPtr>) {
                Op = new TDirectTransaction(ctx.Now(), tieBreaker, Ev, IndexBuildUploadTarget);
            } else {
                Op = new TDirectTransaction(ctx.Now(), tieBreaker, Ev);
            }
            KeyedOperation = Op->HasUserTableKeys();
            Op->BuildExecutionPlan(false);
            Self->Pipeline.GetExecutionUnit(Op->GetCurrentUnit()).AddOperation(Op);

            Ev = nullptr;
            Op->IncrementInProgress();
        }

        Y_ENSURE(Op && Op->IsInProgress() && !Op->GetExecutionPlan().empty());

        auto status = Self->Pipeline.RunExecutionPlan(Op, CompleteList, txc, ctx);

        switch (status) {
            case EExecutionStatus::Restart:
                return false;

            case EExecutionStatus::Reschedule:
                Y_ENSURE(false, "Unexpected Reschedule status while handling a direct operation");

            case EExecutionStatus::Executed:
            case EExecutionStatus::Continue:
                Op->DecrementInProgress();
                break;

            case EExecutionStatus::WaitComplete:
                WaitComplete = true;
                break;

            case EExecutionStatus::ExecutedNoMoreRestarts:
            case EExecutionStatus::DelayComplete:
            case EExecutionStatus::DelayCompleteNoMoreRestarts:
                Y_ENSURE(false, "unexpected execution status " << status << " for operation "
                        << *Op << " " << Op->GetKind() << " at " << Self->TabletID());
        }

        if (WaitComplete || !CompleteList.empty()) {
            // Keep current operation
        } else {
            Op = nullptr;
        }

        return true;
    }

    void Complete(const TActorContext& ctx) override {
        YDB_LOG_INFO_CTX(ctx, "TTxDirectBase Complete",
            {"txType", GetTxType()},
            {"tabletId", Self->TabletID()});

        if (Op) {
            if (!CompleteList.empty()) {
                Self->Pipeline.RunCompleteList(Op, CompleteList, ctx);
            }

            if (WaitComplete) {
                Op->DecrementInProgress();

                if (!Op->IsInProgress() && !Op->IsExecutionPlanFinished()) {
                    Self->Pipeline.AddCandidateOp(Op);

                    if (Self->Pipeline.CanRunAnotherOp()) {
                        Self->PlanQueue.Progress(ctx);
                    }
                }
            }
        }
    }

}; // TTxDirectBase

class TDataShard::TTxUploadRows : public TTxDirectBase<TEvDataShard::TEvUploadRowsRequest::TPtr> {
public:
    using TTxDirectBase::TTxDirectBase;
    TTxType GetTxType() const override { return TXTYPE_UPLOAD_ROWS; }
};

class TDataShard::TCheckIndexBuildUpload : public TActorBootstrapped<TCheckIndexBuildUpload> {
    const TActorId DataShard;
    TEvDataShard::TEvUploadRowsRequest::TPtr Request;
    const TIndexBuildUploadTarget Target;

public:
    TCheckIndexBuildUpload(TActorId dataShard, TEvDataShard::TEvUploadRowsRequest::TPtr request, TIndexBuildUploadTarget target)
        : DataShard(dataShard)
        , Request(std::move(request))
        , Target(target)
    {}

    void Bootstrap() {
        const auto& fence = Request->Get()->Record.GetFencedRows().GetFence();
        Send(MakeStateStorageProxyID(), new TEvStateStorage::TEvLookup(fence.GetSchemeShardId(), 0),
            IEventHandle::FlagTrackDelivery);
        Schedule(TDuration::Seconds(5), new TEvents::TEvWakeup);
        Become(&TThis::StateWork);
    }

private:
    STFUNC(StateWork) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvStateStorage::TEvInfo, Handle);
            cFunc(TEvents::TSystem::Undelivered, Retry);
            cFunc(TEvents::TSystem::Wakeup, Retry);
        }
    }

    void Handle(TEvStateStorage::TEvInfo::TPtr& ev) {
        const auto& info = *ev->Get();
        const auto& fence = Request->Get()->Record.GetFencedRows().GetFence();
        if (info.Status != NKikimrProto::OK || info.CurrentGeneration < fence.GetGeneration()) {
            Retry();
        } else if (info.CurrentGeneration > fence.GetGeneration()) {
            Finish(NKikimrTxDataShard::TError::BAD_ARGUMENT);
        } else if (info.Locked || !info.CurrentLeader) {
            Retry();
        } else {
            Finish(NKikimrTxDataShard::TError::OK);
        }
    }

    void Retry() {
        Finish(NKikimrTxDataShard::TError::WRONG_SHARD_STATE);
    }

    void Finish(NKikimrTxDataShard::TError::EKind status) {
        Send(DataShard, new TEvPrivate::TEvIndexBuildUploadChecked(std::move(Request), Target, status));
        PassAway();
    }
};

class TDataShard::TTxCheckIndexBuildUpload : public TTransactionBase<TDataShard> {
    TEvDataShard::TEvUploadRowsRequest::TPtr Request;
    TIndexBuildUploadTarget Target{};

public:
    TTxCheckIndexBuildUpload(TDataShard* self, TEvDataShard::TEvUploadRowsRequest::TPtr request)
        : TBase(self)
        , Request(std::move(request))
    {}

    TTxType GetTxType() const override { return TXTYPE_UPLOAD_ROWS; }
    bool IsKeyedOperation() const override { return false; }

    bool Execute(TTransactionContext& txc, const TActorContext&) override {
        const auto& record = Request->Get()->Record;
        const TTableId table(Self->GetPathOwnerId(), record.GetTableId());
        const ui64 localTableId = Self->GetLocalTableId(table);
        if (localTableId) {
            const ui64 shadowTableId = Self->GetShadowTableId(table);
            Target.TableId = record.GetWriteToTableShadow() && shadowTableId ? shadowTableId : localTableId;
            Target.Head = txc.DB.Head(Target.TableId);
        }
        return true;
    }

    void Complete(const TActorContext& ctx) override {
        if (!Target.TableId) {
            auto response = MakeHolder<TEvDataShard::TEvUploadRowsResponse>(Self->TabletID(), NKikimrTxDataShard::TError::SCHEME_ERROR);
            response->Record.SetErrorDescription("Index build upload target is missing");
            ctx.Send(Request->Sender, response.Release(), 0, Request->Cookie);
            return;
        }
        ctx.Register(new TCheckIndexBuildUpload(Self->SelfId(), std::move(Request), Target));
    }
};

class TDataShard::TTxEraseRows : public TTxDirectBase<TEvDataShard::TEvEraseRowsRequest::TPtr> {
public:
    using TTxDirectBase::TTxDirectBase;
    TTxType GetTxType() const override { return TXTYPE_ERASE_ROWS; }
};

static void OutOfSpace(TEvDataShard::TEvUploadRowsResponse& response) {
    response.Record.SetStatus(NKikimrTxDataShard::TError::DISK_GROUP_OUT_OF_SPACE);
}

static void WrongShardState(TEvDataShard::TEvUploadRowsResponse& response) {
    response.Record.SetStatus(NKikimrTxDataShard::TError::WRONG_SHARD_STATE);
}

static void Replicated(TEvDataShard::TEvUploadRowsResponse& response) {
    response.Record.SetStatus(NKikimrTxDataShard::TError::READONLY);
}

static void Overloaded(TEvDataShard::TEvUploadRowsResponse& response) {
    response.Record.SetStatus(NKikimrTxDataShard::TError::SHARD_IS_BLOCKED);
}

ECumulativeCounters OverloadedCounter(TEvDataShard::TEvUploadRowsRequest::TPtr&) {
    return COUNTER_BULK_UPSERT_OVERLOADED;
}

static bool TryDelayS3UploadRows(TDataShard*, TEvDataShard::TEvUploadRowsRequest::TPtr&, ERejectReasons) {
    // not a S3 upload rows
    return false;
}

static void OutOfSpace(TEvDataShard::TEvS3UploadRowsResponse& response) {
    response.Record.SetStatus(NKikimrTxDataShard::TError::DISK_GROUP_OUT_OF_SPACE);
}

static void WrongShardState(TEvDataShard::TEvS3UploadRowsResponse& response) {
    response.Record.SetStatus(NKikimrTxDataShard::TError::WRONG_SHARD_STATE);
}

static void Replicated(TEvDataShard::TEvS3UploadRowsResponse& response) {
    response.Record.SetStatus(NKikimrTxDataShard::TError::READONLY);
}

static void Overloaded(TEvDataShard::TEvS3UploadRowsResponse& response) {
    response.Record.SetStatus(NKikimrTxDataShard::TError::SHARD_IS_BLOCKED);
}

ECumulativeCounters OverloadedCounter(TEvDataShard::TEvS3UploadRowsRequest::TPtr&) {
    return COUNTER_BULK_UPSERT_OVERLOADED;
}

static bool TryDelayS3UploadRows(TDataShard* self, TEvDataShard::TEvS3UploadRowsRequest::TPtr& ev, ERejectReasons rejectReasons) {
    if (rejectReasons == ERejectReasons::OverloadByProbability) {
        self->DelayS3UploadRows(ev);
        return true;
    }
    return false;
}

static void WrongShardState(TEvDataShard::TEvEraseRowsResponse& response) {
    response.Record.SetStatus(NKikimrTxDataShard::TEvEraseRowsResponse::WRONG_SHARD_STATE);
}

static void Replicated(TEvDataShard::TEvEraseRowsResponse& response) {
    response.Record.SetStatus(NKikimrTxDataShard::TEvEraseRowsResponse::EXEC_ERROR);
}

static void Overloaded(TEvDataShard::TEvEraseRowsResponse& response) {
    response.Record.SetStatus(NKikimrTxDataShard::TEvEraseRowsResponse::SHARD_OVERLOADED);
}

ECumulativeCounters OverloadedCounter(TEvDataShard::TEvEraseRowsRequest::TPtr&) {
    return COUNTER_ERASE_ROWS_OVERLOADED;
}

static bool TryDelayS3UploadRows(TDataShard*, TEvDataShard::TEvEraseRowsRequest::TPtr&, ERejectReasons) {
    // not a S3 upload rows
    return false;
}

template <typename TEvRequest>
static bool AllowExecuteAtReplicated(TDataShard*, TEvRequest&) {
    return false;
}

static bool AllowExecuteAtReplicated(TDataShard* self, TEvDataShard::TEvUploadRowsRequest::TPtr& ev) {
    return self->IsImportingReplica() && ev->Get()->Record.GetWriteToTableShadow();
}

static bool AllowExecuteAtReplicated(TDataShard* self, TEvDataShard::TEvS3UploadRowsRequest::TPtr&) {
    return self->IsImportingReplica();
}

template <typename TEvResponse, typename TEvRequest, typename TSetStatusFunc = void(*)(TEvResponse&)>
static void Reject(TDataShard* self, TEvRequest& ev, const TString& txDesc,
        ERejectReasons rejectReasons, const TString& rejectDescription,
        TSetStatusFunc setStatusFunc, const TActorContext& ctx,
        TDataShard::ELogThrottlerType logThrottlerType)
{
    if (self->GetLogThrottler(logThrottlerType).Kick()) {
        YDB_LOG_NOTICE_CTX(ctx, "Rejecting request on datashard",
            {"txDesc", txDesc},
            {"tabletId", self->TabletID()},
            {"error", rejectDescription}
        );
    }

    auto response = MakeHolder<TEvResponse>();
    setStatusFunc(*response);
    response->Record.SetTabletID(self->TabletID());
    response->Record.SetErrorDescription(rejectDescription);

    std::optional<ui64> overloadSubscribe = ev->Get()->Record.HasOverloadSubscribe() ? ev->Get()->Record.GetOverloadSubscribe() : std::optional<ui64>{};
    self->SetOverloadSubscribed(overloadSubscribe, ev->Recipient, ev->Sender, rejectReasons, response->Record);

    ctx.Send(ev->Sender, std::move(response));
}

template <typename TEvResponse, bool IsWrite, typename TEvRequest>
static bool MaybeReject(TDataShard* self, TEvRequest& ev, const TActorContext& ctx, const TString& txDesc, TDataShard::ELogThrottlerType logThrottlerType) {
    ERejectReasons rejectReasons = ERejectReasons::None;
    TString rejectDescription;

    if (self->IsReplicated() && !AllowExecuteAtReplicated(self, ev)) {
        rejectReasons = ERejectReasons::WrongState;
        rejectDescription = TStringBuilder() << "Can't execute " << txDesc << " at replicated table";
        Reject<TEvResponse, TEvRequest>(self, ev, txDesc, rejectReasons, rejectDescription, &Replicated, ctx, logThrottlerType);
        return true;
    }

    NKikimrTxDataShard::TEvProposeTransactionResult::EStatus rejectStatus;
    if (self->CheckDataTxReject(txDesc, ctx, rejectStatus, rejectReasons, rejectDescription)) {
        self->IncCounter(OverloadedCounter(ev));

        // FIXME: it seems that s3 upload should work via TUploadRowsInternal
        // this will deduplicate code and support overload subscribed
        if (TryDelayS3UploadRows(self, ev, rejectReasons)) {
            return true;
        }

        Reject<TEvResponse, TEvRequest>(self, ev, txDesc, rejectReasons, rejectDescription, &WrongShardState, ctx, logThrottlerType);
        return true;
    }

    if (self->CheckChangesQueueOverflow()) {
        self->IncCounter(OverloadedCounter(ev));
        rejectReasons = ERejectReasons::ChangesQueueOverflow;
        rejectDescription = TStringBuilder() << "Change queue overflow at tablet " << self->TabletID();
        Reject<TEvResponse, TEvRequest>(self, ev, txDesc, rejectReasons, rejectDescription, &Overloaded, ctx, logThrottlerType);
        return true;
    }

    if constexpr (IsWrite) {
        if (self->IsAnyChannelYellowStop()) {
            self->IncCounter(COUNTER_PREPARE_DISK_GROUP_OUT_OF_SPACE);
            rejectReasons = ERejectReasons::YellowChannels;
            rejectDescription = TStringBuilder() << "Cannot perform writes: out of disk space at tablet " << self->TabletID();
            Reject<TEvResponse, TEvRequest>(self, ev, txDesc, rejectReasons, rejectDescription, &OutOfSpace, ctx, logThrottlerType);
            return true;
        } else if (self->IsSubDomainOutOfSpace()) {
            const bool quota = self->IsSubDomainDiskQuotaExceeded();
            const bool storage = self->IsSubDomainStorageSpaceExhausted();
            const auto setStatus = [quota, storage](TEvResponse& response) {
                response.Record.SetStatus(storage && !quota
                    ? NKikimrTxDataShard::TError::DATABASE_STORAGE_SPACE_EXHAUSTED
                    : NKikimrTxDataShard::TError::DATABASE_DISK_SPACE_QUOTA_EXCEEDED);
                if (quota || storage) {
                    NYql::IssuesToMessage(NKikimr::NEvWrite::NErrorCodes::DatabaseSpaceIssues(quota, storage), response.Record.MutableIssues());
                }
            };
            Reject<TEvResponse, TEvRequest>(self, ev, txDesc, ERejectReasons::DiskSpace,
                self->RecordSubDomainSpaceRejection(), setStatus, ctx, logThrottlerType);
            return true;
        }
    }

    return false;
}

void TDataShard::Handle(TEvDataShard::TEvUploadRowsRequest::TPtr& ev, const TActorContext& ctx) {
    if (ShouldDelayOperation(ev)) {
        return;
    }

    if (!MaybeReject<TEvDataShard::TEvUploadRowsResponse, true>(this, ev, ctx, "bulk upsert", TDataShard::ELogThrottlerType::UploadRows_Reject)) {
        if (ev->Get()->Record.HasFencedRows()) {
            const auto& fence = ev->Get()->Record.GetFencedRows().GetFence();
            if (fence.GetSchemeShardId() != GetCurrentSchemeShardId() || !fence.GetGeneration()) {
                auto response = MakeHolder<TEvDataShard::TEvUploadRowsResponse>(TabletID(), NKikimrTxDataShard::TError::BAD_ARGUMENT);
                response->Record.SetErrorDescription("Invalid fenced index build upload");
                ctx.Send(ev->Sender, response.Release(), 0, ev->Cookie);
                return;
            }
            Executor()->Execute(new TTxCheckIndexBuildUpload(this, ev), ctx);
        } else {
            Executor()->Execute(new TTxUploadRows(this, ev), ctx);
        }
    }
}

void TDataShard::Handle(TEvPrivate::TEvIndexBuildUploadChecked::TPtr& ev, const TActorContext& ctx) {
    auto& result = *ev->Get();
    if (result.Status != NKikimrTxDataShard::TError::OK) {
        auto response = MakeHolder<TEvDataShard::TEvUploadRowsResponse>(TabletID(), result.Status);
        response->Record.SetErrorDescription(result.Status == NKikimrTxDataShard::TError::BAD_ARGUMENT
            ? "Stale index build upload" : "Cannot verify the index build upload generation");
        ctx.Send(result.Request->Sender, response.Release(), 0, result.Request->Cookie);
        return;
    }

    if (!MaybeReject<TEvDataShard::TEvUploadRowsResponse, true>(
            this, result.Request, ctx, "bulk upsert", TDataShard::ELogThrottlerType::UploadRows_Reject)) {
        Executor()->Execute(new TTxUploadRows(this, result.Request, result.Target), ctx);
    }
}

void TDataShard::Handle(TEvDataShard::TEvS3UploadRowsRequest::TPtr& ev, const TActorContext& ctx) {
    if (ShouldDelayOperation(ev)) {
        return;
    }

    if (!MaybeReject<TEvDataShard::TEvS3UploadRowsResponse, true>(this, ev, ctx, "s3 bulk upsert", TDataShard::ELogThrottlerType::S3UploadRows_Reject)) {
        Executor()->Execute(new TTxS3UploadRows(this, ev), ctx);
    }
}

void TDataShard::Handle(TEvDataShard::TEvEraseRowsRequest::TPtr& ev, const TActorContext& ctx) {
    if (ShouldDelayOperation(ev)) {
        return;
    }

    if (!MaybeReject<TEvDataShard::TEvEraseRowsResponse, false>(this, ev, ctx, "erase", TDataShard::ELogThrottlerType::EraseRows_Reject)) {
        Executor()->Execute(new TTxEraseRows(this, ev), ctx);
    }
}

} // NDataShard
} // NKikimr


#undef YDB_LOG_THIS_FILE_COMPONENT

