#include "model.h"

#include <util/generic/ylimits.h>

#include <algorithm>

namespace NKikimr::NSchemeShard {

TTxEventLog::TTxEventLog(
    ui64 firstStoredSeqNo,
    ui64 startSeqNo,
    ui64 endSeqNo,
    bool overflowed,
    bool resyncRequired)
    : FirstStoredSeqNo(std::max<ui64>(1, firstStoredSeqNo))
    , StartSeqNo(std::max<ui64>(1, startSeqNo))
    , EndSeqNo(std::max(StartSeqNo, endSeqNo))
    , Overflowed(overflowed)
    , ResyncRequired(overflowed || resyncRequired)
    , Activated(true)
{
    if (Overflowed) {
        StartSeqNo = EndSeqNo;
    }
}

void TTxEventLog::ReopenAfterOverflow() {
    Overflowed = false;
    ResyncPositionReported = true;
    PendingChanges.HeaderDirty = true;
}

std::optional<NKikimrScheme::TTxEvent> TTxEventLog::RegisterTxEvent(
    NKikimrScheme::TTxEvent event,
    const TTxEventLogSettings& settings)
{
    if (Overflowed) {
        return std::nullopt;
    }

    const ui64 effectiveLimit = std::max<ui64>(1, settings.MaxEntries);
    if (EndSeqNo - StartSeqNo >= effectiveLimit) {
        StartSeqNo = EndSeqNo;
        Overflowed = true;
        ResyncRequired = true;
        ResyncPositionReported = false;
        PendingChanges.HeaderDirty = true;
        return std::nullopt;
    }

    event.SetSeqNo(EndSeqNo);
    ++EndSeqNo;

    Activated = true;
    PendingChanges.InsertedEvents.push_back(event);
    PendingChanges.HeaderDirty = true;
    return event;
}

void TTxEventLog::ConfirmSentUpTo(ui64 seqNo, const TTxEventLogSettings& settings) {
    if (Overflowed || seqNo < StartSeqNo) {
        return;
    }

    const ui64 candidateStart = seqNo == Max<ui64>() ? EndSeqNo : seqNo + 1;
    const ui64 newStart = std::min(candidateStart, EndSeqNo);
    if (newStart <= StartSeqNo) {
        return;
    }

    StartSeqNo = newStart;
    PendingChanges.HeaderDirty = true;
    DeleteStaleEvents(settings.MaxBatchSize);
}

void TTxEventLog::DeleteStaleEvents(ui64 maxDeleteCount) {
    if (!HasStaleEvents()) {
        return;
    }

    const ui64 deleteCount = std::min(StartSeqNo - FirstStoredSeqNo, std::max<ui64>(1, maxDeleteCount));
    if (PendingChanges.DeleteFromSeqNo == 0) {
        PendingChanges.DeleteFromSeqNo = FirstStoredSeqNo;
    }
    FirstStoredSeqNo += deleteCount;
    PendingChanges.DeleteToSeqNo = FirstStoredSeqNo - 1;
    PendingChanges.HeaderDirty = true;
}

void TTxEventLog::Activate() {
    if (Activated) {
        return;
    }
    Activated = true;
    PendingChanges.HeaderDirty = true;
}

bool TTxEventLog::SkipTxEvent() {
    if (!Activated || (ResyncRequired && !ResyncPositionReported)) {
        return false;
    }
    ++EndSeqNo;
    StartSeqNo = EndSeqNo;
    ResyncRequired = true;
    ResyncPositionReported = false;
    PendingChanges.HeaderDirty = true;
    return true;
}

void TTxEventLog::ReportResyncPosition() {
    ResyncPositionReported = true;
}

void TTxEventLog::RequireResync() {
    if (ResyncRequired) {
        return;
    }
    ResyncRequired = true;
    PendingChanges.HeaderDirty = true;
}

void TTxEventLog::CompleteResync() {
    if (Overflowed || !ResyncRequired) {
        return;
    }
    ResyncRequired = false;
    PendingChanges.HeaderDirty = true;
}

ui64 TTxEventLog::GetStartSeqNo() const {
    return StartSeqNo;
}

ui64 TTxEventLog::GetEndSeqNo() const {
    return EndSeqNo;
}

bool TTxEventLog::IsOverflowed() const {
    return Overflowed;
}

bool TTxEventLog::IsResyncRequired() const {
    return ResyncRequired;
}

bool TTxEventLog::HasStaleEvents() const {
    return FirstStoredSeqNo < StartSeqNo;
}

}
