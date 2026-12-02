#include "datashard_txs.h"
#include <util/generic/scope.h>

namespace NKikimr::NDataShard {

TDataShard::TTxS3UploadRows::TTxS3UploadRows(TDataShard* ds, TEvDataShard::TEvS3UploadRowsRequest::TPtr& ev, TBackgroundWriteThrottler::TGo admission)
    : TBase(ds)
    , TCommonUploadOps(ev, false, false)
    , Admission(std::move(admission))
{
    ++Self->DatabaseFreezeLocalWrites;
}

bool TDataShard::TTxS3UploadRows::Execute(TTransactionContext& txc, const TActorContext&) {
    auto& throttler = Self->BackgroundWriteThrottler;
    if (throttler) {
        if (Started) {
            Admission = throttler->ForceBegin();
        } else {
            Admission = throttler->TryBegin();
            if (!std::holds_alternative<TBackgroundWriteThrottler::TGo>(Admission)) {
                return true;
            }
        }
    }
    Started = true;
    const auto start = GetCycleCountFast();
    Y_DEFER {
        if (throttler) {
            std::get<TBackgroundWriteThrottler::TGo>(Admission).Quota.ReturnQuota(GetCycleCountFast() - start);
        }
    };
    auto mvccVersion = Self->GetMvccVersion();
    
    // NOTE: will not throw TNeedGlobalTxId since we set breakLocks to false
    if (!TCommonUploadOps::Execute(Self, txc, mvccVersion,
            /* globalTxId */ 0, /* volatile read dependencies */ nullptr))
    {
        return false;
    }

    auto* result = GetResult();
    if (result->Record.GetStatus() == NKikimrTxDataShard::TError::OK) {
        NIceDb::TNiceDb db(txc.DB);
        result->Info = Self->S3Downloads.Store(db, GetRequest()->TxId, GetRequest()->Info);
    }

    // Note: we always wait for completion, so we can ignore the result
    Self->PromoteImmediatePostExecuteEdges(mvccVersion, TDataShard::EPromotePostExecuteEdges::ReadWrite, txc);
    MvccVersion = mvccVersion;

    return true;
}

void TDataShard::TTxS3UploadRows::Complete(const TActorContext& ctx) {
    --Self->DatabaseFreezeLocalWrites;
    if (!Started) {
        auto ev = ReleaseRequest();
        Self->DeferBackgroundWrite(ev, Admission, ctx);
        return;
    }
    TActorId target;
    THolder<IEventBase> event;
    ui64 cookie;
    TCommonUploadOps::GetResult(Self, target, event, cookie);

    Self->SendImmediateWriteResult(MvccVersion, target, event.Release(), cookie);
}

}
