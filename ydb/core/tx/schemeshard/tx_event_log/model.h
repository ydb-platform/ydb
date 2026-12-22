#pragma once

#include <ydb/core/protos/flat_tx_scheme.pb.h>

#include <util/datetime/base.h>
#include <util/generic/vector.h>
#include <util/system/types.h>

#include <optional>

namespace NKikimr::NSchemeShard {

class TTxEventLogRepository;

struct TTxEventLogSettings {
    ui64 MaxEntries = 100000;
    ui64 MaxBatchSize = 1000;
    bool ReadEnabled = true;
    TDuration ReadIntervalDelay = TDuration::Zero();
};

class TTxEventLog {
public:
    TTxEventLog() = default;
    TTxEventLog(ui64 startSeqNo, ui64 endSeqNo, bool overflowed, bool resyncRequired);

    static TTxEventLog OpenFromSeqNo(ui64 startSeqNo);

    std::optional<NKikimrScheme::TTxEvent> RegisterTxEvent(
        NKikimrScheme::TTxEvent event,
        const TTxEventLogSettings& settings);
    void ConfirmSentUpTo(ui64 seqNo, const TTxEventLogSettings& settings);
    void Activate();
    bool SkipTxEvent();
    void RequireResync();
    void ReportResyncPosition();
    void CompleteResync();

    ui64 GetStartSeqNo() const;
    ui64 GetEndSeqNo() const;
    bool IsOverflowed() const;
    bool IsResyncRequired() const;

private:
    friend class TTxEventLogRepository;

    struct TPendingChanges {
        TVector<NKikimrScheme::TTxEvent> InsertedEvents;
        ui64 DeleteFromSeqNo = 0;
        ui64 DeleteToSeqNo = 0;
        bool HeaderDirty = false;
    };

    ui64 StartSeqNo = 1;
    ui64 EndSeqNo = 1;
    bool Overflowed = false;
    bool ResyncRequired = false;
    bool ResyncPositionReported = true;
    bool Activated = false;
    TPendingChanges PendingChanges;
};

}
