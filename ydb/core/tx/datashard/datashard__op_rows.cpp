#include "datashard_impl.h"
#include "datashard_direct_transaction.h"
#include "datashard_txs.h"

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::TX_DATASHARD

namespace NKikimr {
namespace NDataShard {

using namespace NTabletFlatExecutor;

template <typename TEvRequest>
class TTxDirectBase : public TTransactionBase<TDataShard> {
    TEvRequest Ev;

    TOperation::TPtr Op;
    TVector<EExecutionUnitKind> CompleteList;
    bool WaitComplete = false;
    bool KeyedOperation = false;

public:
    TTxDirectBase(TDataShard* ds, TEvRequest ev)
        : TBase(ds, std::move(ev->TraceId))
        , Ev(ev)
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
            Op = new TDirectTransaction(ctx.Now(), tieBreaker, Ev);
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

class TDataShard::TTxEraseRows : public TTxDirectBase<TEvDataShard::TEvEraseRowsRequest::TPtr> {
public:
    using TTxDirectBase::TTxDirectBase;
    TTxType GetTxType() const override { return TXTYPE_ERASE_ROWS; }
};

static void OutOfSpace(const TDataShard&, TEvDataShard::TEvUploadRowsResponse& response) {
    response.Record.SetStatus(NKikimrTxDataShard::TError::DISK_GROUP_OUT_OF_SPACE);
}

static void WrongShardState(const TDataShard&, TEvDataShard::TEvUploadRowsResponse& response) {
    response.Record.SetStatus(NKikimrTxDataShard::TError::WRONG_SHARD_STATE);
}

static void Replicated(const TDataShard&, TEvDataShard::TEvUploadRowsResponse& response) {
    response.Record.SetStatus(NKikimrTxDataShard::TError::READONLY);
}

static void Overloaded(const TDataShard&, TEvDataShard::TEvUploadRowsResponse& response) {
    response.Record.SetStatus(NKikimrTxDataShard::TError::SHARD_IS_BLOCKED);
}

ECumulativeCounters OverloadedCounter(TEvDataShard::TEvUploadRowsRequest::TPtr&) {
    return COUNTER_BULK_UPSERT_OVERLOADED;
}

static bool TryDelayS3UploadRows(TDataShard*, TEvDataShard::TEvUploadRowsRequest::TPtr&, ERejectReasons) {
    // not a S3 upload rows
    return false;
}

static void OutOfSpace(const TDataShard&, TEvDataShard::TEvS3UploadRowsResponse& response) {
    response.Record.SetStatus(NKikimrTxDataShard::TError::DISK_GROUP_OUT_OF_SPACE);
}

static void WrongShardState(const TDataShard&, TEvDataShard::TEvS3UploadRowsResponse& response) {
    response.Record.SetStatus(NKikimrTxDataShard::TError::WRONG_SHARD_STATE);
}

static void Replicated(const TDataShard&, TEvDataShard::TEvS3UploadRowsResponse& response) {
    response.Record.SetStatus(NKikimrTxDataShard::TError::READONLY);
}

static void Overloaded(const TDataShard&, TEvDataShard::TEvS3UploadRowsResponse& response) {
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

static void WrongShardState(const TDataShard&, TEvDataShard::TEvEraseRowsResponse& response) {
    response.Record.SetStatus(NKikimrTxDataShard::TEvEraseRowsResponse::WRONG_SHARD_STATE);
}

static void Replicated(const TDataShard&, TEvDataShard::TEvEraseRowsResponse& response) {
    response.Record.SetStatus(NKikimrTxDataShard::TEvEraseRowsResponse::EXEC_ERROR);
}

static void Overloaded(const TDataShard&, TEvDataShard::TEvEraseRowsResponse& response) {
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

template <typename TEvResponse>
static void DatabaseSpaceExhausted(const TDataShard& shard, TEvResponse& response) {
    const bool quota = shard.IsSubDomainDiskQuotaExceeded();
    const bool storage = shard.IsSubDomainStorageSpaceExhausted();
    NKikimrTxDataShard::TEvUploadRowsResponse& record = response.Record;
    record.SetStatus(quota
        ? NKikimrTxDataShard::TError::DATABASE_DISK_SPACE_QUOTA_EXCEEDED
        : NKikimrTxDataShard::TError::DATABASE_STORAGE_SPACE_EXHAUSTED);
    NYql::IssuesToMessage(NKikimr::NEvWrite::NErrorCodes::DatabaseSpaceIssues(quota, storage), record.MutableIssues());
}

template <typename TEvResponse, typename TEvRequest>
static void Reject(TDataShard* self, TEvRequest& ev, const TString& txDesc,
        ERejectReasons rejectReasons, const TString& rejectDescription,
        void(*setStatusFunc)(const TDataShard&, TEvResponse&), const TActorContext& ctx,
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
    setStatusFunc(*self, *response);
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
            self->CountSubDomainSpaceRejection();
            rejectReasons = ERejectReasons::DiskSpace;
            rejectDescription = NKikimr::NEvWrite::NErrorCodes::DatabaseSpaceErrorMessage(
                self->IsSubDomainDiskQuotaExceeded(), self->IsSubDomainStorageSpaceExhausted());
            Reject<TEvResponse, TEvRequest>(self, ev, txDesc, rejectReasons, rejectDescription, &DatabaseSpaceExhausted<TEvResponse>, ctx, logThrottlerType);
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
        Executor()->Execute(new TTxUploadRows(this, ev), ctx);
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

