#include "tx_completion_log.h"

#include <algorithm>

namespace NKikimr::NSchemeShard {

bool TTxCompletionLog::TSubscriptionFilter::IsEmpty() const {
    return TxTypes.empty() && OperationTypes.empty();
}

bool TTxCompletionLog::TSubscriptionFilter::MatchesRecord(const TTxCompletionRecord& record) const {
    if (IsEmpty()) {
        return true;
    }
    if (!TxTypes.empty() && record.TxType != ETxType::TxInvalid
        && TxTypes.contains(static_cast<ui32>(record.TxType)))
    {
        return true;
    }
    if (!OperationTypes.empty() && record.OperationType.has_value()
        && OperationTypes.contains(static_cast<ui32>(*record.OperationType)))
    {
        return true;
    }
    return false;
}

TTxCompletionLog::TTxCompletionLog(ui64 maxEntries)
    : MaxEntries(std::max<ui64>(1, maxEntries))
{
}

TTxCompletionLog::TAppendDiff TTxCompletionLog::AppendCompletion(TTxCompletionRecord record) {
    ++LastSeqNo;
    record.SeqNo = LastSeqNo;

    TAppendDiff diff;
    diff.Inserted = record;
    SeqNoToRecord.emplace(record.SeqNo, std::move(record));

    while (SeqNoToRecord.size() > MaxEntries) {
        auto oldest = SeqNoToRecord.begin();
        const ui64 evictedSeqNo = oldest->first;
        TruncatedUpToSeqNo = std::max(TruncatedUpToSeqNo, evictedSeqNo);
        diff.EvictedSeqNos.push_back(evictedSeqNo);
        SeqNoToRecord.erase(oldest);
    }

    return diff;
}

void TTxCompletionLog::MarkCommitted(ui64 upToSeqNo) {
    const ui64 clampedSeqNo = std::min(upToSeqNo, LastSeqNo);
    CommittedSeqNo = std::max(CommittedSeqNo, clampedSeqNo);
}

TTxCompletionLog::TAckDiff TTxCompletionLog::AcknowledgeUpTo(ui64 upToSeqNo) {
    TAckDiff diff;
    const ui64 effectiveUpTo = std::min(upToSeqNo, CommittedSeqNo);
    auto entry = SeqNoToRecord.begin();
    while (entry != SeqNoToRecord.end() && entry->first <= effectiveUpTo) {
        diff.DeletedSeqNos.push_back(entry->first);
        entry = SeqNoToRecord.erase(entry);
    }

    const ui64 previousTruncated = TruncatedUpToSeqNo;
    TruncatedUpToSeqNo = std::max(TruncatedUpToSeqNo, effectiveUpTo);
    diff.TruncatedUpToSeqNo = TruncatedUpToSeqNo;
    diff.MetadataChanged = (TruncatedUpToSeqNo != previousTruncated);
    return diff;
}

TTxCompletionLog::TReadResult TTxCompletionLog::ReadFrom(
    ui64 fromSeqNo,
    const TSubscriptionFilter& filter,
    ui64 maxBatchSize) const
{
    TReadResult result;
    result.TruncatedUpToSeqNo = TruncatedUpToSeqNo;
    result.LastSeqNo = CommittedSeqNo;

    const ui64 effectiveFromSeqNo = std::max<ui64>(1, fromSeqNo);
    if (effectiveFromSeqNo <= TruncatedUpToSeqNo) {
        result.Truncated = true;
        return result;
    }

    const ui64 itemLimit = std::max<ui64>(1, maxBatchSize);
    for (auto entry = SeqNoToRecord.lower_bound(effectiveFromSeqNo);
        entry != SeqNoToRecord.end() && entry->first <= CommittedSeqNo;
        ++entry)
    {
        if (filter.MatchesRecord(entry->second)) {
            result.Items.push_back(entry->second);
            if (result.Items.size() >= itemLimit) {
                break;
            }
        }
    }

    return result;
}

void TTxCompletionLog::RestoreMetadata(ui64 lastSeqNo, ui64 truncatedUpToSeqNo) {
    LastSeqNo = std::max(LastSeqNo, lastSeqNo);
    CommittedSeqNo = std::max(CommittedSeqNo, LastSeqNo);
    TruncatedUpToSeqNo = std::max(TruncatedUpToSeqNo, truncatedUpToSeqNo);
}

void TTxCompletionLog::RestoreEntry(TTxCompletionRecord record) {
    LastSeqNo = std::max(LastSeqNo, record.SeqNo);
    CommittedSeqNo = std::max(CommittedSeqNo, LastSeqNo);
    SeqNoToRecord.emplace(record.SeqNo, std::move(record));
}

void TTxCompletionLog::Clear() {
    LastSeqNo = 0;
    CommittedSeqNo = 0;
    TruncatedUpToSeqNo = 0;
    SeqNoToRecord.clear();
}

ui64 TTxCompletionLog::GetLastSeqNo() const {
    return LastSeqNo;
}

ui64 TTxCompletionLog::GetCommittedSeqNo() const {
    return CommittedSeqNo;
}

ui64 TTxCompletionLog::GetTruncatedUpToSeqNo() const {
    return TruncatedUpToSeqNo;
}

}
