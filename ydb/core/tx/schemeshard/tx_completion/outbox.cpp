#include "outbox.h"

#include <util/system/yassert.h>

#include <algorithm>

namespace NKikimr::NSchemeShard {

TTxCompletionOutbox::TTxCompletionOutbox(ui64 maxEntries)
    : MaxEntries(std::max<ui64>(1, maxEntries))
{
}

const NKikimrScheme::TCompletedTx& TTxCompletionOutbox::RegisterTxCompletion(
    NKikimrScheme::TCompletedTx record)
{
    ++LastSeqNo;
    record.SetSeqNo(LastSeqNo);

    const auto [inserted, wasInserted] = SeqNoToRecord.emplace(LastSeqNo, std::move(record));
    Y_ABORT_UNLESS(wasInserted);
    PendingChanges.UpsertedSeqNos.push_back(LastSeqNo);
    PendingChanges.MetadataDirty = true;

    while (SeqNoToRecord.size() > MaxEntries) {
        auto oldest = SeqNoToRecord.begin();
        const ui64 evictedSeqNo = oldest->first;
        TruncatedUpToSeqNo = std::max(TruncatedUpToSeqNo, evictedSeqNo);
        PendingChanges.DeletedSeqNos.push_back(evictedSeqNo);
        SeqNoToRecord.erase(oldest);
    }

    return inserted->second;
}

NKikimrScheme::TEvTxCompletionsBatch TTxCompletionOutbox::GetNextBatch(
    ui64 fromSeqNo,
    ui64 maxBatchSize) const
{
    NKikimrScheme::TEvTxCompletionsBatch batch;
    batch.SetTruncatedUpToSeqNo(TruncatedUpToSeqNo);
    batch.SetLastSeqNo(LastSeqNo);

    const ui64 effectiveFromSeqNo = std::max<ui64>(1, fromSeqNo);
    if (effectiveFromSeqNo <= TruncatedUpToSeqNo) {
        batch.SetTruncated(true);
        return batch;
    }

    batch.SetTruncated(false);
    const ui64 itemLimit = std::max<ui64>(1, maxBatchSize);
    for (auto entry = SeqNoToRecord.lower_bound(effectiveFromSeqNo);
        entry != SeqNoToRecord.end();
        ++entry)
    {
        *batch.AddItems() = entry->second;
        if (batch.ItemsSize() >= itemLimit) {
            break;
        }
    }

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

void TTxCompletionOutbox::ConfirmBatch(ui64 upToSeqNo) {
    const ui64 effectiveUpTo = std::min(upToSeqNo, LastSeqNo);
    auto entry = SeqNoToRecord.begin();
    while (entry != SeqNoToRecord.end() && entry->first <= effectiveUpTo) {
        PendingChanges.DeletedSeqNos.push_back(entry->first);
        entry = SeqNoToRecord.erase(entry);
    }

    if (effectiveUpTo > TruncatedUpToSeqNo) {
        TruncatedUpToSeqNo = effectiveUpTo;
        PendingChanges.MetadataDirty = true;
    }
}

void TTxCompletionOutbox::Clear() {
    LastSeqNo = 0;
    TruncatedUpToSeqNo = 0;
    SeqNoToRecord.clear();
    PendingChanges = {};
}

}
