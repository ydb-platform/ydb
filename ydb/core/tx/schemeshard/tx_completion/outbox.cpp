#include "outbox.h"

#include <algorithm>

namespace NKikimr::NSchemeShard {

TTxCompletionOutbox::TTxCompletionOutbox(ui64 maxEntries)
    : MaxEntries(std::max<ui64>(1, maxEntries))
{
}

NKikimrScheme::TCompletedTx TTxCompletionOutbox::RegisterTxCompletion(
    NKikimrScheme::TCompletedTx record)
{
    ++LastSeqNo;
    record.SetSeqNo(LastSeqNo);

    PendingChanges.Upserts.push_back(record);
    PendingChanges.MetadataDirty = true;

    if (LastSeqNo - TruncatedUpToSeqNo > MaxEntries) {
        AdvanceTruncatedUpTo(LastSeqNo - MaxEntries);
    }

    return record;
}

NKikimrScheme::TEvTxCompletionsBatch TTxCompletionOutbox::BuildBatchHeader(ui64 fromSeqNo) const {
    NKikimrScheme::TEvTxCompletionsBatch batch;
    batch.SetTruncatedUpToSeqNo(TruncatedUpToSeqNo);
    batch.SetLastSeqNo(LastSeqNo);
    batch.SetTruncated(std::max<ui64>(1, fromSeqNo) <= TruncatedUpToSeqNo);
    return batch;
}

NKikimrScheme::TEvTxCompletionsBatch TTxCompletionOutbox::BuildLiveBatch(
    const TVector<NKikimrScheme::TCompletedTx>& records) const
{
    NKikimrScheme::TEvTxCompletionsBatch batch;
    batch.SetTruncated(false);
    batch.SetTruncatedUpToSeqNo(TruncatedUpToSeqNo);
    batch.SetLastSeqNo(records.empty() ? LastSeqNo : records.back().GetSeqNo());
    for (const auto& record : records) {
        *batch.AddItems() = record;
    }
    return batch;
}

bool TTxCompletionOutbox::ConfirmBatch(ui64 upToSeqNo, ui64 maxDeleteCount) {
    const ui64 effectiveUpTo = std::min(upToSeqNo, LastSeqNo);
    if (effectiveUpTo <= TruncatedUpToSeqNo) {
        return false;
    }

    const ui64 deleteLimit = std::max<ui64>(1, maxDeleteCount);
    const ui64 remaining = effectiveUpTo - TruncatedUpToSeqNo;
    const ui64 stepUpTo = TruncatedUpToSeqNo + std::min(remaining, deleteLimit);
    AdvanceTruncatedUpTo(stepUpTo);
    return stepUpTo < effectiveUpTo;
}

void TTxCompletionOutbox::Clear() {
    LastSeqNo = 0;
    TruncatedUpToSeqNo = 0;
    PendingChanges = {};
}

void TTxCompletionOutbox::AdvanceTruncatedUpTo(ui64 newTruncated) {
    if (newTruncated <= TruncatedUpToSeqNo) {
        return;
    }

    if (PendingChanges.DeleteFromSeqNo == 0) {
        PendingChanges.DeleteFromSeqNo = TruncatedUpToSeqNo + 1;
    }
    PendingChanges.DeleteToSeqNo = newTruncated;
    TruncatedUpToSeqNo = newTruncated;
    PendingChanges.MetadataDirty = true;
}

}
